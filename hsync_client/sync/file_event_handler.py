# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Base watchdog handler shared by Remote sync and P2P master.

``RemoteFileEventHandler`` (push to central server over HTTP/WebSocket)
and ``P2PMasterFileEventHandler`` (broadcast metadata over P2P WebSocket)
both observe the local bucket via the same watchdog events. The bulk of
that logic — hidden-path filtering, directory rename normalisation, file
debouncing on platforms without ``on_closed`` — is identical. This module
factors it out into ``BaseFileEventHandler`` and exposes two extension
points so each transport plugs in its own behaviour:

* ``_broadcast_event(event, src_abs_path, dst_abs_path)`` sends event
  metadata to peers/server.
* ``_on_file_ready(file, src_path)`` is invoked once a file's bytes are
  ready to propagate; Remote uploads via HTTP, P2P master broadcasts a
  ``modified`` event so slaves can pull.
"""

from __future__ import annotations

import os
import sys
import threading
from copy import deepcopy
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, ClassVar

from hsync_common.format import format_bytes
from hsync_common.labels import ActionLabel, resolve_label
from hsync_common.models.dir import Dir, is_hidden_dir
from hsync_common.models.event import Event, EventName
from hsync_common.models.file import File, invalidate_sha256_cache, is_hidden_file
from hsync_common.models.symlink import Symlink
from hsync_common.path_validation import is_safe_symlink_target
from loguru import logger as log
from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirMovedEvent,
    FileDeletedEvent,
    FileMovedEvent,
    FileSystemEvent,
    FileSystemEventHandler,
)

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.config.model import CONFIG, deletions_are_kept
from hsync_client.sync.sentinels import prune_parent_sentinel
from hsync_client.sync.temporary import temporary_active
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.utils import cid_suffix, ensure_str_path, is_same_paths, path_present

if TYPE_CHECKING:
    from hsync_client.sync.watcher import WatcherManager

# on_closed is delivered by watchdog only on Linux (inotify).
SUPPORTS_ON_CLOSED = sys.platform == "linux"

# Debounce interval for on_modified fallback on platforms without on_closed.
MODIFIED_DEBOUNCE_INTERVAL = 1.0

# Coalescing window for `deleted` events. inotify emits one delete event per
# child BEFORE the directory event (bottom-up), so a `rm -rf` on a tree with
# thousands of entries produced thousands of WS messages. Deletes are buffered
# for this window and then flushed as a single recursive `deleted` event for
# the topmost deleted directory(s); descendants are folded away.
DELETE_COALESCE_WINDOW = 0.2


def split_stale_deletes(
    pending: list[tuple[str, bool]],
) -> tuple[list[tuple[str, bool]], list[tuple[str, bool]]]:
    """Split *pending* deletes into still-valid entries and stale ones.

    Deletes are buffered for ``DELETE_COALESCE_WINDOW`` before being
    propagated, so a path deleted and re-created inside that window still has
    its delete queued when the fresh file already exists on disk. Propagating
    it would wipe the re-created file on every peer — and, through the peer's
    delete echo, on the source itself — so the stale entry is dropped: the
    re-creation already propagated on its own event.

    A path counts as present when it exists as a file/dir or as a (possibly
    dangling) symlink entry: see ``hsync_client.utils.path_present``.

    Returns ``(valid, stale)``; callers that recorded a causal tombstone when
    buffering the delete must clear it for the *stale* entries, otherwise the
    marker outlives the deletion its premise refers to.

    Consumers: ``BaseFileEventHandler._flush_pending_deletes`` (master/remote
    broadcast) and ``P2PSlaveFileEventHandler._flush_pending_deletes`` (slave
    delete requests to the master).
    """
    valid: list[tuple[str, bool]] = []
    stale: list[tuple[str, bool]] = []
    for entry in pending:
        src_path = entry[0]
        if path_present(src_path):
            log.debug(f'Stale delete dropped, path exists again: "{src_path}"')
            stale.append(entry)
        else:
            valid.append(entry)
    return valid, stale


def classify_stat_change(
    target: str, last_mode: dict[str, int], last_mtime: dict[str, int]
) -> str | None:
    """Update the mode/mtime baselines for *target* and classify the change.

    Shared by ``BaseFileEventHandler._process_permission_only`` (master/remote)
    and ``P2PSlaveFileEventHandler.on_modified`` (slave): a chmod or touch fires
    only IN_ATTRIB with no close, so both inspect mode then mtime against the
    recorded baselines. Returns ``"first"`` (first observation), ``"mode"``
    (mode changed), ``"mtime"`` (content-identical touch) or ``None`` (no change
    / stat failed); the caller decides the transport-specific action. Content is
    never uploaded from here (a partial write would be unsafe).
    """
    try:
        st = Path(target).stat()
    except OSError:
        return None
    mode = st.st_mode & 0o7777
    mtime_ns = st.st_mtime_ns
    prev_mode = last_mode.get(target)
    prev_mtime = last_mtime.get(target)
    last_mode[target] = mode
    last_mtime[target] = mtime_ns
    if prev_mode is None:
        return "first"
    if prev_mode != mode:
        return "mode"
    if prev_mtime is not None and mtime_ns != prev_mtime:
        return "mtime"
    return None


# Minimum quiet window for directory MODIFY events. inotify fires IN_ATTRIB on
# a directory once per child create/write/rename/remove, so a single recursive
# operation (rmtree of an inbound delete, a deep download, a mkdir burst) emits
# a burst of MODIFY events for the same directory within milliseconds, each
# with a distinct mtime. The stat-only dedup cannot collapse them (mtime changes
# every time); within this window a second MODIFY whose mode is unchanged is
# folded. A mode change (chmod) is never folded.
DIR_MODIFY_WINDOW = 0.1

# Maximum entries kept in the broadcast dedup dicts (_last_broadcast_stat /
# _last_broadcast_hash). Mirrors SHA256_CACHE_MAX_SIZE so memory stays bounded
# (~2 MB at ~200 bytes/entry) even in long-running watch sessions.
DEDUP_MAX_ENTRIES: int = 10_000

# Window that folds repeated metadata-only (mtime) changes for the same path.
# A writer emits a burst of IN_MODIFY/IN_ATTRIB events within milliseconds,
# each with a DISTINCT mtime (so the stat dedup cannot collapse them); when the
# content already matches what was propagated, every one would log a [TOUCH]
# line and push a metadata-only update. Mirrors DIR_MODIFY_WINDOW for the same
# reason: one line (and one propagation) per window. The final mtime still
# propagates on the close event or on the first change after the window.
TOUCH_FOLD_WINDOW = 0.5


def fold_metadata_touch(last_ts: dict[str, float], path: str) -> bool:
    """Return True when a metadata-only change is a repeat inside the fold window.

    Records ``path``'s timestamp on the first call of a burst, so a writer's
    burst of mtime changes logs and propagates once per window instead of once
    per event. Shared by ``BaseFileEventHandler`` (Server Mode and p2p master)
    and ``P2PSlaveFileEventHandler`` (p2p slave), so the label reads the same in
    every mode.
    """
    now = monotonic()
    previous = last_ts.get(path)
    if previous is not None and now - previous < TOUCH_FOLD_WINDOW:
        return True
    last_ts[path] = now
    return False


def content_unchanged(current_hash: str | None, propagated_hash: str | None) -> bool:
    """True when a file's content still matches the version already propagated.

    The single rule behind a metadata-only ``[TOUCH]``: a chmod/utime — or a
    writer's mid-write mtime burst — must propagate metadata only while the bytes
    are still those the peers hold. Shared by ``BaseFileEventHandler`` (Server
    Mode and p2p master, against the in-memory ``_last_broadcast_hash``) and
    ``P2PSlaveFileEventHandler`` (p2p slave, against the recorded merge base
    ``sync_state.get_base_hash``), so every mode decides the same way.
    """
    return bool(current_hash) and current_hash == propagated_hash


def touch_log_line(src_path: str, size: int, cid_suffix: str = "") -> str:
    """Build the ``[TOUCH]`` line: the path plus the bytes currently on disk.

    The figure is the file's *current* on-disk size, never a final one — a
    writer may still be appending, and the growing value is what tells an
    operator that the event is a write in progress rather than a settled
    metadata-only touch. Shared by the Server Mode / p2p master handler and the
    p2p slave handler so the label reads identically in every mode.
    """
    return f'[TOUCH] mtime change: "{src_path}" {format_bytes(size)}{cid_suffix}'


class BaseFileEventHandler(FileSystemEventHandler):
    """Common watchdog handler shared by Remote sync and P2P master."""

    # Shared cache of resolved ``(prefix, name) -> label`` pairs. ``resolve_label``
    # is deterministic and the key space is tiny (both prefixes × a handful of
    # event names), so one class-level cache saves the enum lookup and bracket
    # formatting on every watchdog event (the hottest path).
    _label_cache: ClassVar[dict[tuple[str, str], str]] = {}

    def _label(
        self,
        name: str,
        src_path: str | None = None,
        dst_path: str | None = None,
    ) -> str:
        """Return the origin-aware bracketed label for *name*.

        The prefix encodes where the event originated: ``"REMOTE "`` when
        :meth:`_origin_cid` attributes it to a peer (the master's
        inbound-origin map), ``"LOCAL "`` otherwise (this node's own
        watcher). Delegates to :func:`hsync_common.labels.resolve_label` so
        the label is resolved through :class:`ActionLabel` and colorized
        consistently with the inbound event dispatcher (no duplicated
        tag-formatting logic).
        """
        prefix = "REMOTE " if self._origin_cid(src_path, dst_path) else "LOCAL "
        key = (prefix, name)
        cached = self._label_cache.get(key)
        if cached is None:
            cached = resolve_label(prefix, name)
            self._label_cache[key] = cached
        return cached

    def _origin_cid(self, src_path: str | None = None, dst_path: str | None = None) -> str | None:
        """Return the originator CID for a filesystem event, if known.

        The base implementation returns ``None`` (no origin attribution).
        The P2P master overrides this to peek the inbound-origin map so the
        log line can attribute the event to the peer that triggered it via
        the HTTP API. The CID is *not* consumed here: the subsequent
        ``_broadcast_event`` still needs it for echo suppression.
        """
        return None

    def _cid_suffix(self, src_path: str | None = None, dst_path: str | None = None) -> str:
        """Return a ``(CID: xxx)`` suffix for log lines, or ``""`` when unknown."""
        return cid_suffix(self._origin_cid(src_path, dst_path))

    def _make_event(self, name: EventName, src, dst=None) -> Event:
        """Build an ``Event`` with the three CONFIG identity fields."""
        return Event(
            CONFIG["CID"],
            CONFIG["LOCAL_BUCKET"],
            CONFIG["REMOTE_BUCKET"],
            name,
            src,
            dst,
        )

    def _invalidate_dedup(self, path: str) -> None:
        """Drop the dedup caches for *path* so a re-created entry is re-evaluated."""
        self._last_broadcast_stat.pop(path, None)
        self._last_broadcast_hash.pop(path, None)
        self._last_broadcast_ts.pop(path, None)
        self._last_mode.pop(path, None)
        self._last_mtime.pop(path, None)
        self._last_touch_ts.pop(path, None)

    def _uses_polling_backend(self) -> bool:
        """Return whether the active watcher backend is the polling fallback.

        The polling observer emits no close-write event, so file content must
        be propagated from ``on_created``/``on_modified`` there — the
        ``SUPPORTS_ON_CLOSED`` shortcut assumes the inotify backend. Without a
        watcher reference (unit-test construction) the inotify behavior is
        assumed.
        """
        watcher = self._watcher
        return watcher is not None and getattr(watcher, "backend", "inotify") == "polling"

    def __init__(self, watcher: WatcherManager | None = None) -> None:
        # Delete coalescing: buffered (path, is_directory) pairs pending a flush.
        # Guarded by _delete_lock; _delete_timer is the pending threading.Timer.
        self._pending_deletes: list[tuple[str, bool]] = []
        # O(1) duplicate detection set (same tuples as _pending_deletes).
        self._pending_delete_set: set[tuple[str, bool]] = set()
        # O(1) ancestor lookup for _is_covered_by_pending_delete:
        # normalized directory paths (rstrip("/")) currently buffered.
        self._pending_delete_dir_paths: set[str] = set()
        self._delete_timer: threading.Timer | None = None
        self._delete_lock = threading.Lock()

        # Two-stage content dedup for file-ready events:
        # 1. stat pre-check (mtime, size, mode): cheap filter that avoids
        #    re-hashing on no-op closes where the editor opened/closed without
        #    saving. st_mode is included (masked to the permission bits) so a
        #    permission-only change (chmod) is never mistaken for a no-op.
        # 2. hash compare: precise filter that skips broadcasts when the file
        #    content matches what was last propagated (catches mtime-touch
        #    without content change, and the spurious close that precedes an
        #    editor safe-save rename). A hash match with a mode difference
        #    still propagates as a permission-only event.
        self._last_broadcast_stat: dict[str, tuple[int, int, int]] = {}
        self._last_broadcast_hash: dict[str, str] = {}
        # Last-broadcast monotonic timestamp per path, for the directory MODIFY
        # window. Set and evicted in lockstep with _last_broadcast_stat/hash.
        self._last_broadcast_ts: dict[str, float] = {}
        # Per-path timestamp of the last propagated metadata-only touch, for the
        # file TOUCH fold window (a writer's burst of distinct mtimes would
        # otherwise log and push once per event). Kept beside the mode/mtime
        # baselines (same lifecycle: invalidated on rename/delete).
        self._last_touch_ts: dict[str, float] = {}
        # Mode-only dedup for the IN_ATTRIB (chmod) path. Deliberately SEPARATE
        # from _last_broadcast_stat: the latter is the content-upload dedup key
        # and must only be written by _record_broadcast (after a real
        # propagation). Recording the first-observed stat there poisoned stage 1
        # of _process_file_ready: a fast single-syscall write (e.g.
        # Path.write_bytes of a small file) reaches its final size before the
        # handler runs, so on_modified and on_closed observe the SAME stat; the
        # poisoned entry made on_closed skip the file as "unchanged" and the
        # upload was silently lost.
        self._last_mode: dict[str, int] = {}
        # Per-path mtime baseline for the inotify ``IN_ATTRIB`` path: a plain
        # ``touch`` changes only the mtime (no close), so it must be detected
        # here and propagated as a metadata-only change. Kept beside ``_last_mode``
        # (same lifecycle: recorded on first sight, invalidated on rename/delete).
        self._last_mtime: dict[str, int] = {}
        # Optional watcher manager reference: when set, newly created directories
        # are watched recursively through it (with graceful degradation on a
        # kernel limit) instead of waiting for the next full sync cycle.
        self._watcher: WatcherManager | None = watcher

    # ----- subclass hooks -----

    def _broadcast_event(
        self,
        event: Event,
        src_abs_path: str | None = None,
        dst_abs_path: str | None = None,
    ) -> None:
        """Send event metadata to peers/server."""
        raise NotImplementedError

    def _on_file_ready(
        self,
        file: File,
        src_path: str,
        from_closed: bool = False,
        *,
        trigger: str | None = None,
    ) -> None:
        """Called after a file's bytes are ready to propagate.

        ``from_closed`` is True when the originating event was ``on_closed``
        (``IN_CLOSE_WRITE`` on Linux), letting upload paths trust the close and
        shorten the stability re-check. ``trigger`` overrides the log trigger
        label (e.g. ``"safe-save"`` for an atomic editor temp→final rename).
        """
        raise NotImplementedError

    def _on_permissions_changed(self, file: File, src_path: str) -> None:
        """Called when only the permissions changed (content hash unchanged).

        A ``chmod`` changes ``st_mode`` without touching ``mtime``/``size`` or
        the content hash, so the regular content dedup would discard it. This
        hook lets each transport propagate the permission-only change as a
        normal ``modified`` event: the Remote handler uploads the file (the
        server applies the new permissions on its same-SHA branch) and the P2P
        master broadcasts the updated ``File`` so slaves converge.
        """
        raise NotImplementedError

    def _on_metadata_changed(self, file: File, src_path: str) -> None:
        """Called when only the mtime changed (a plain ``touch``).

        Content and mode are identical, so the regular content dedup would
        discard it. This hook lets each transport propagate the new mtime: the
        Remote handler pushes a metadata-only upload (the server applies the
        mtime on its same-SHA branch) and the P2P master broadcasts the updated
        ``File`` so slaves converge on the mtime.
        """
        raise NotImplementedError

    def _on_deleted(self, src_path: str, is_directory: bool) -> None:
        """Called after a non-hidden deletion has been observed and broadcast.

        Default no-op. The P2P master overrides this to record a deletion
        marker (tombstone); the Remote handler leaves it unimplemented because
        the central server records tombstones itself.
        """
        return

    def _is_covered_by_pending_delete(self, path: str) -> bool:
        """Return True when *path* equals or descends from a buffered dir delete,
        OR when a descendant of *path* is buffered for deletion.

        inotify fires ``IN_ATTRIB`` on a directory whenever a child entry is
        removed, so an ``rmtree`` of a deep tree produces one spurious
        directory MODIFY per removed child before the tree's own ``deleted``
        events are coalesced. Those modifies are noise, not metadata changes:
        a path equal to, or under, a directory already buffered for deletion
        is skipped by ``on_modified``.

        The ancestor-only check (original) works for self-originated deletes
        when the observer fires modify events *after* the directory itself has
        been buffered.  During an inbound delete (applied via ``rmtree``),
        inotify delivers ``IN_ATTRIB`` (modify) *before* ``IN_DELETE_SELF``
        (delete), so the path is not yet buffered.  The descendant check
        covers this by recognising that a directory from which entries are
        *already* buffered for deletion is itself being emptied by the same
        recursive delete: any ``IN_ATTRIB`` on it is noise, not a change.

        Instead of scanning every pending delete (O(n) per MODIFY event,
        O(n+m) in the worst case), the ancestor path walk is O(depth) ≈ O(1)
        and the descendant prefix check iterates the small set of buffered
        paths (m items, bounded by DELETE_COALESCE_WINDOW).
        """
        norm = path.rstrip("/")
        with self._delete_lock:
            dir_paths = self._pending_delete_dir_paths
            pending_paths = [p.rstrip("/") for p, _ in self._pending_delete_set] + list(dir_paths)
        # Walk ancestors bottom-up: /a/b/c/d → /a/b/c → /a/b → /a
        while True:
            if norm in dir_paths:
                return True
            idx = norm.rfind("/")
            if idx <= 0:
                break
            norm = norm[:idx]
        # Descendant check: if *any* buffered delete — a directory or one of the
        # files inside it — starts with this path + "/", the path is being
        # emptied by the same removal and its IN_ATTRIB events are noise. The
        # file half matters: a recursive delete removes the children first, so a
        # directory losing its files has no pending entry of its own yet.
        prefix = path.rstrip("/") + "/"
        return any(p.startswith(prefix) for p in pending_paths)

    @staticmethod
    def _stat_key(st: os.stat_result) -> tuple[int, int, int]:
        """Return the dedup key for a stat result: (mtime_ns, size, mode).

        The permission bits are masked with ``0o7777`` so the key stable
        across unrelated stat fields (device/inode/uid/gid) while still
        detecting ``chmod`` changes, which alter neither mtime nor size.
        """
        return (st.st_mtime_ns, st.st_size, st.st_mode & 0o7777)

    def _process_permission_only(self, src_path: str) -> None:
        """Handle a file event that may be a pure ``chmod`` or ``touch`` on Linux.

        On inotify platforms content changes propagate via ``on_closed``
        (``IN_CLOSE_WRITE``); a ``chmod`` or a ``utime`` (``touch``) only fires
        ``IN_ATTRIB``, which watchdog delivers as a file ``modified`` event with
        no close. This path inspects the mode and the mtime only:
        - first observation of the path: records both baselines;
        - neither changed: no-op;
        - mode changed: re-reads the file and delegates to the
          ``_on_permissions_changed`` transport hook;
        - only the mtime changed with identical content: delegates to the
          ``_on_metadata_changed`` transport hook (a plain ``touch``; the master
          broadcasts it, the server-mode client pushes it).
        Content is NEVER uploaded from here (a partial write would be unsafe):
        the mtime branch only fires when the content hash still equals the last
        propagated one, so a mid-write ``IN_MODIFY`` burst is not mistaken for a
        touch (``on_closed`` handles the real content change).

        The mode baseline lives in the dedicated ``_last_mode`` map — never in
        ``_last_broadcast_stat`` (see the init comment for why); ``_last_mtime``
        shares that lifecycle.
        """
        if CONFIG.get("SYNC_DIRECTION") == "download-only":
            return
        if is_hidden_file(src_path) or Path(src_path).is_symlink():
            return
        change = classify_stat_change(src_path, self._last_mode, self._last_mtime)
        if change == "mode":
            file_obj = File.get(src_path)
            if file_obj is None:
                return
            if temporary_active():
                log.info(
                    f"{ActionLabel.SKIP} Permission-only change not shared in a "
                    f'temporary session: "{src_path}"'
                )
                return
            log.info(f'[PERMISSION] mode change: "{src_path}"{self._cid_suffix(src_path)}')
            self._on_permissions_changed(file_obj, src_path)
            return
        if change == "mtime":
            # A newer mtime with no close: a plain ``touch``. Only propagate when
            # the content is unchanged (a write's IN_MODIFY burst hashes
            # differently and is handled by on_closed), so a partial read is
            # never broadcast as a metadata-only change.
            file_obj = File.get(src_path)
            if file_obj and content_unchanged(
                file_obj.sha256sum, self._last_broadcast_hash.get(src_path)
            ):
                if fold_metadata_touch(self._last_touch_ts, src_path):
                    log.debug(f'Fold repeated touch: "{src_path}"')
                    return
                log.info(touch_log_line(src_path, file_obj.size, self._cid_suffix(src_path)))
                self._on_metadata_changed(file_obj, src_path)

    def _record_broadcast(self, src_path: str, stat: tuple[int, int, int], sha256: str) -> None:
        """Record a broadcast for content dedup, evicting oldest if at capacity.

        Both ``_last_broadcast_stat`` and ``_last_broadcast_hash`` are updated
        atomically. When the cap (``DEDUP_MAX_ENTRIES``) is reached, the
        oldest-inserted entry is evicted from both dicts (FIFO; Python 3.7+
        ``dict`` preserves insertion order). Evicting a path means its next
        close will re-broadcast — correct, not data loss.
        """
        if (
            src_path not in self._last_broadcast_stat
            and len(self._last_broadcast_stat) >= DEDUP_MAX_ENTRIES
        ):
            oldest = next(iter(self._last_broadcast_stat))
            self._invalidate_dedup(oldest)
        self._last_broadcast_stat[src_path] = stat
        self._last_broadcast_hash[src_path] = sha256
        self._last_broadcast_ts[src_path] = monotonic()
        # Keep the mode baseline in step with the last PROPAGATED content, so a
        # later chmod is detected relative to the uploaded mode and not to a
        # stale pre-upload observation. stat is the 3-tuple produced by
        # _stat_key; tolerate a 2-tuple (legacy callers/tests) by skipping the
        # mode baseline update (the _last_mode map is only read by the chmod
        # path, which always goes through _stat_key).
        if len(stat) >= 3:
            self._last_mode[src_path] = stat[2]
            # Keep the mtime baseline in step with the propagated content so a
            # later touch is detected against the propagated mtime, not a stale
            # pre-upload observation.
            self._last_mtime[src_path] = stat[0]

    # ----- watchdog event handlers -----

    def _scan_existing_files(self, dir_path: str) -> None:
        """Scan *dir_path* for already-present visible files and process them.

        Called right after an ``observer.schedule()`` so that files created
        between ``mkdir()`` and the moment the inotify watch becomes active
        are picked up immediately.  Subdirectories are NOT recursed into —
        each of them will receive its own ``DirCreatedEvent`` and trigger
        another scan.
        """
        try:
            for name in os.listdir(dir_path):
                full = str(Path(dir_path) / name)
                if is_hidden_file(full) or Path(full).is_dir():
                    continue
                self._process_file_ready(full)
        except OSError:
            pass

    def on_any_event(self, event: FileSystemEvent) -> None:
        """Debug-log skipped hidden paths (both ``src_path`` and ``dest_path``)."""
        if self._watcher is not None:
            self._watcher.note_change(str(Path(ensure_str_path(event.src_path)).parent))
        hidden_prefix = "dir" if event.is_directory else "file"
        src_path = ensure_str_path(event.src_path)
        dest_path = ensure_str_path(getattr(event, "dest_path", None))
        paths = {"src": src_path, "dest": dest_path}

        for kind, path in paths.items():
            if path and (
                (event.is_directory and is_hidden_dir(path))
                or (not event.is_directory and is_hidden_file(path))
            ):
                log.debug(f"Skip hidden {kind} {hidden_prefix}: {path}")

    def _broadcast_symlink(self, src_path: str) -> None:
        """Broadcast a ``symlink`` event, with escaping-target guard."""
        link = Symlink.get(src_path)
        if link is not None and not is_safe_symlink_target(
            src_path, link.target, CONFIG["LOCAL_BUCKET"]
        ):
            log.warning(
                f"{self._label('SECURITY', src_path)} Symlink target escapes bucket, "
                f'not broadcasting: "{src_path}" -> "{link.target}"'
            )
            return
        log.info(f'{self._label("SYMLINK", src_path)} "{src_path}"{self._cid_suffix(src_path)}')
        if link is not None:
            self._broadcast_event(
                self._make_event(EventName.symlink, link),
                src_abs_path=src_path,
            )

    def on_created(self, event: FileSystemEvent) -> None:
        src_path = ensure_str_path(event.src_path)

        # Symlink check BEFORE directory check: a dir-symlink is a symlink,
        # not a directory (invariant: never dereference).
        if not is_hidden_file(src_path) and Path(src_path).is_symlink():
            self._broadcast_symlink(src_path)
            return

        if event.is_directory and not is_hidden_dir(src_path):
            # Dedup directory create events the same way directory modifies
            # are: watchdog emits a synthetic DirCreatedEvent for children
            # already present whenever a watch is scheduled on a fresh
            # directory (the observer.schedule below), so a chain of mkdirs
            # can fire two DirCreatedEvent for the same directory within
            # milliseconds. Directories carry no content hash, so a stat
            # pre-check (mtime_ns + size + mode) against the last broadcast is
            # sufficient and cheap (one stat()). The stat is recorded
            # *before* logging/broadcasting: recording up front lets the
            # pre-check catch the sibling immediately (same pattern as the
            # directory-modify dedup); a later delete invalidates the entry
            # (_flush_pending_deletes), so a re-created directory with the
            # same stat is never skipped.
            try:
                file_stat = Path(src_path).stat()
            except OSError:
                log.debug(f'Skip dir create, directory gone: "{src_path}"')
                return
            current_stat = self._stat_key(file_stat)
            if current_stat == self._last_broadcast_stat.get(src_path):
                log.debug(f'Skip duplicate create (stat): "{src_path}" (dir)')
                return
            self._record_broadcast(src_path, current_stat, "")
            log.info(f'{self._label("CREATE", src_path)} "{src_path}"{self._cid_suffix(src_path)}')
            dir_obj = Dir.get(src_path)
            if dir_obj:
                self._broadcast_event(
                    self._make_event(EventName.added, dir_obj),
                    src_abs_path=src_path,
                )
            # Start watching the new directory recursively so files created
            # inside it are picked up immediately rather than waiting for the
            # next periodic resync to discover them. The watcher manager skips
            # the watch and degrades gracefully if a kernel limit is reached.
            if self._watcher is not None:
                self._watcher.schedule_directory(self, src_path)
                # Scan for files already present inside the directory.  The
                # watch registered above only captures events that happen
                # *after* the watch is active; files created between
                # mkdir() and schedule() are invisible.  Iterating
                # the directory contents once guarantees they are picked up.
                self._scan_existing_files(src_path)

        # Polling fallback only: a regular file appearing in the snapshot diff
        # (fresh creation, or a move-in from outside the tree) has no
        # close-write event to rely on, so it must be propagated here. A file
        # still being written is re-propagated by the next poll's
        # FileModifiedEvent; the two-stage dedup collapses no-op repeats.
        elif self._uses_polling_backend() and not is_hidden_file(src_path):
            invalidate_sha256_cache(src_path)
            self._process_file_ready(src_path)

    def on_attrib(self, event: FileSystemEvent) -> None:
        """Handle a metadata-only event (watchdog >= 7 ``attrib``).

        A chmod or a touch raises ``IN_ATTRIB``, which watchdog 7 reports as a
        dedicated ``FileAttribEvent``/``DirAttribEvent`` instead of a
        ``FileModifiedEvent``. The metadata handling is exactly what
        ``on_modified`` already implements (permission/touch classification on
        the inotify backend, the mode-split content path on the others), so
        route it there rather than duplicating the branch.
        """
        self.on_modified(event)

    def _handle_directory_modify(self, src_path: str) -> None:
        """Broadcast a directory modify, deduplicating the IN_ATTRIB burst."""
        if not is_hidden_dir(src_path) and not is_same_paths(CONFIG["LOCAL_BUCKET"], src_path):
            # Suppress the IN_ATTRIB burst of a recursive delete: inotify
            # fires IN_ATTRIB on a directory whenever a child entry is
            # removed, so an rmtree of a deep tree emits one spurious
            # directory MODIFY per removed child before the tree's deleted
            # events are coalesced. A path already covered by a pending
            # delete — or no longer present on disk — is noise, not a
            # metadata change, and must not be logged or broadcast.
            if self._is_covered_by_pending_delete(src_path):
                log.debug(f'Skip dir modify, pending delete: "{src_path}"')
                return
            # Dedup directory modify events the same way as files: inotify
            # fires IN_ATTRIB on a directory whenever a child is created,
            # written, renamed or removed, so a single file save can emit
            # several identical directory MODIFY lines. Directories carry no
            # content hash, so a stat pre-check (mtime_ns + size + mode)
            # against the last broadcast is sufficient and cheap (one
            # stat()); the mode half also detects a directory chmod.
            # The (dir) annotation disambiguates these directory-level
            # metadata broadcasts from file content changes.
            try:
                file_stat = Path(src_path).stat()
            except OSError:
                file_stat = None
            if file_stat is None:
                log.debug(f'Skip dir modify, directory gone: "{src_path}"')
                return
            current_stat = self._stat_key(file_stat)
            prev_stat = self._last_broadcast_stat.get(src_path)
            if current_stat == prev_stat:
                log.debug(f'Skip unchanged (stat): "{src_path}" (dir)')
                return
            # Time-window dedup for directory metadata churn: a recursive
            # operation (rmtree of an inbound delete, a deep download, a
            # mkdir burst) fires IN_ATTRIB once per child change, each with
            # a DISTINCT mtime the stat check above cannot collapse. A
            # follow-up MODIFY within DIR_MODIFY_WINDOW whose mode is
            # unchanged is folded; a mode change (chmod) never folds and
            # falls through to broadcast.
            last_ts = self._last_broadcast_ts.get(src_path)
            last_mode = prev_stat[2] if prev_stat is not None else 0
            if (
                last_ts is not None
                and monotonic() - last_ts < DIR_MODIFY_WINDOW
                and current_stat[2] == last_mode
            ):
                log.debug(f'Skip dir modify (window): "{src_path}"')
                return
            # A chmod changes only st_mode: mtime+size unchanged with a mode
            # change is a pure permission change (not a child add/remove), so
            # it is labelled [PERMISSION] like the file-chmod path instead
            # of [LOCAL/REMOTE MODIFY].
            permission_only = (
                prev_stat is not None
                and current_stat[2] != prev_stat[2]
                and current_stat[0] == prev_stat[0]
                and current_stat[1] == prev_stat[1]
            )
            # Record the stat *before* logging/broadcasting: mkdir emits a
            # burst of IN_ATTRIB events ~1ms apart, and the second one can
            # be dispatched before Dir.get + broadcast of the first has
            # completed. Recording up front lets the dedup pre-check catch
            # that sibling immediately; a later genuine content change
            # updates the directory mtime and is never skipped.
            self._record_broadcast(src_path, current_stat, "")
            if permission_only:
                log.info(
                    f'{ActionLabel.PERMISSION} mode change: "{src_path}" (dir)'
                    f"{self._cid_suffix(src_path)}"
                )
            else:
                log.info(
                    f'{self._label("MODIFY", src_path)} "{src_path}" (dir)'
                    f"{self._cid_suffix(src_path)}"
                )
            dir_obj = Dir.get(src_path)
            if dir_obj:
                self._broadcast_event(
                    self._make_event(EventName.modified, dir_obj),
                    src_abs_path=src_path,
                )

    def on_modified(self, event: FileSystemEvent) -> None:
        src_path = ensure_str_path(event.src_path)

        if event.is_directory:
            self._handle_directory_modify(src_path)
            return

        # A real content write (``modified``, not the ``attrib`` event on_attrib
        # routes here) drops the cached digest: a same-size rewrite in the same
        # timestamp tick leaves the identity unchanged, so only the event can
        # force a re-hash.
        if event.event_type == "modified" and not is_hidden_file(src_path):
            invalidate_sha256_cache(src_path)

        if SUPPORTS_ON_CLOSED and not self._uses_polling_backend():
            # Content changes propagate via on_closed on the inotify backend;
            # a chmod (IN_ATTRIB) never fires a close, so inspect mode-only
            # changes here without touching file bytes. On the polling
            # fallback there is no close-write event at all: fall through to
            # _process_file_ready so content changes are still propagated
            # (the two-stage dedup collapses the repeated mid-write diffs).
            if not is_hidden_file(src_path):
                self._process_permission_only(src_path)
            return
        if is_hidden_file(src_path):
            return
        if CONFIG.get("SYNC_DIRECTION") == "download-only":
            return

        self._process_file_ready(src_path)

    def on_closed(self, event: FileSystemEvent) -> None:
        src_path = ensure_str_path(event.src_path)
        if event.is_directory or is_hidden_file(src_path):
            return
        if CONFIG.get("SYNC_DIRECTION") == "download-only":
            return
        # A write finished: drop any cached digest so the re-hash below cannot
        # serve a pre-write digest for a same-size rewrite that landed in the
        # same timestamp tick (which the identity check alone would miss).
        invalidate_sha256_cache(src_path)
        self._process_file_ready(src_path, from_closed=True)

    def _process_file_ready(
        self,
        src_path: str,
        from_closed: bool = False,
        *,
        trigger: str | None = None,
    ) -> None:
        """Build ``File`` and delegate to subclass, skipping no-op changes.

        Two-stage content dedup suppresses spurious broadcasts:

        1. **Stat pre-check** — if ``(mtime, size, mode)`` matches the last
           broadcast for this path, skip without hashing (catches an editor
           open/close with no write; cost: one ``stat()``).
        2. **Hash compare** — if the stat changed, compute the SHA-256 (via
           ``File.get``) and compare with the last broadcast hash. If the
           content is identical (e.g. mtime touched but bytes unchanged),
           skip the broadcast. Only a genuine content change propagates.

        This replaces a naive time-based debounce, which was counter-
        productive in the no-op-close-before-safe-save scenario: it suppressed
        the real rename event (within the debounce window of the spurious
        close) while keeping the false positive.
        """
        try:
            # .hsynckeep is a per-peer local sentinel: the periodic reconcile
            # already excludes it from sync actions in both directions, so the
            # event-driven broadcast path must too. Each peer maintains its own
            # sentinels (ensure_hsynckeep_files / _ensure_sentinel*), and the
            # directory itself is propagated by the directory event — broadcasting
            # the sentinel only produces a spurious `modified` event and a
            # broadcast round-trip.
            # One Path object for the metadata probes below: constructing it
            # four times per event (name/is_symlink/exists/stat) cost ~4.6 us.
            path = Path(src_path)
            if path.name == HSYNCKEEP_FILENAME:
                log.debug(f'Skip sentinel event: "{src_path}"')
                return

            # The file this event is about may be the first content of a
            # directory that still carries the marker of a momentary emptiness
            # (a copy creates the directory before its files). One stat when no
            # marker exists; the marker itself is never content.
            prune_parent_sentinel(src_path, label=ActionLabel.LOCAL_KEEP)

            # Symlink branch: a symlink modify/close (retarget) is a symlink
            # event, never a file event. Handle immediately and return.
            # Covers dangling links too (is_symlink() is True even when the
            # target is missing — `exists()` would reject them).
            if path.is_symlink():
                self._broadcast_symlink(src_path)
                return

            # Stage 1: stat pre-check (cheap, avoids re-hash on no-op close).
            # Uses st_mtime_ns (nanosecond precision) so two writes within the
            # same second with the same size are NOT falsely skipped. The mode
            # is part of the key so a pure chmod is never a stat no-op.
            # A single stat() replaces the previous path.exists() + path.stat()
            # pair (one syscall saved); on OSError the file is gone.
            try:
                file_stat = path.stat()
            except OSError:
                log.warning(
                    f'File "{src_path}" not found. It might have been altered by an external tool.'
                )
                return
            current_stat = self._stat_key(file_stat)
            if current_stat == self._last_broadcast_stat.get(src_path):
                log.debug(f'Skip unchanged (stat): "{src_path}"')
                return

            # Stage 2: hash compare (precise, catches mtime-touch without
            # content change and splits permission-only changes). File.get()
            # validates its own cache by the change identity
            # (hsync_common.fs_identity.content_identity); stage 1 already
            # detected a stat change, so the cache misses on a changed field,
            # while a chmod-only change (identity unchanged) hits and skips the
            # full-file re-hash.
            file_obj = File.get(src_path)
            if file_obj:
                if content_unchanged(file_obj.sha256sum, self._last_broadcast_hash.get(src_path)):
                    prev = self._last_broadcast_stat.get(src_path)
                    if prev is not None and current_stat[2] != prev[2]:
                        # Identical content, different mode: a chmod-only
                        # change on a non-inotify platform (or a close after
                        # it). The transport broadcasts it as a modified
                        # event; record the new stat so the next event with
                        # the same mode is suppressed again.
                        self._last_broadcast_stat[src_path] = current_stat
                        log.info(f'[PERMISSION] mode change: "{src_path}"')
                        self._on_permissions_changed(file_obj, src_path)
                        return
                    if prev is not None and current_stat[0] != prev[0]:
                        # Identical content and mode, newer mtime: a plain
                        # ``touch``. Propagate the metadata so replicas converge
                        # on the mtime without re-transferring bytes.
                        self._last_broadcast_stat[src_path] = current_stat
                        if fold_metadata_touch(self._last_touch_ts, src_path):
                            log.debug(f'Fold repeated touch: "{src_path}"')
                            return
                        log.info(touch_log_line(src_path, current_stat[1]))
                        self._on_metadata_changed(file_obj, src_path)
                        return
                    log.debug(f'Skip unchanged (hash): "{src_path}"')
                    # Update stat so the next no-op close with this mtime is
                    # caught by the cheap stage-1 filter. Key already exists
                    # (hash matched), so no capacity check needed.
                    self._last_broadcast_stat[src_path] = current_stat
                    return
                self._on_file_ready(file_obj, src_path, from_closed, trigger=trigger)
                # Record what we propagated so subsequent no-op closes are
                # suppressed by either stage.
                self._record_broadcast(src_path, current_stat, file_obj.sha256sum)
        except Exception as e:
            log.error(f'Error handling file event for "{src_path}": {e}')

    def _on_moved_dir(self, src_path: str, dest_path: str) -> Event | None:
        """Handle a directory move; the rename event, or None when reframed."""
        if not src_path:
            # Move-in from outside the tree: same handling as a fresh directory.
            self.on_created(DirCreatedEvent(dest_path))
            return None
        if not dest_path:
            # Move-out to outside the tree: same handling as a delete.
            self.on_deleted(DirDeletedEvent(src_path))
            return None
        if is_hidden_dir(src_path) and is_hidden_dir(dest_path):
            return None
        if is_hidden_dir(src_path) and not is_hidden_dir(dest_path):
            self.on_created(DirCreatedEvent(dest_path))
            return None
        if is_hidden_dir(dest_path):
            self.on_deleted(DirDeletedEvent(src_path))
            return None
        # A renamed directory vacates its source path: invalidate the dedup entry
        # so a later re-create at that path is re-evaluated (renaming preserves the
        # mtime, so an undone rename would otherwise be stat-suppressed).
        self._invalidate_dedup(src_path)
        log.info(
            f'{self._label("RENAME", src_path, dest_path)} "{src_path}" -> "{dest_path}"'
            f"{self._cid_suffix(src_path, dest_path)}"
        )
        dst = Dir.get(dest_path)
        if not dst:
            return None
        src = deepcopy(dst)
        src.path = src_path
        # Directories carry no tombstones: mark every file the rename vacated under
        # the old prefix, or an offline peer re-uploads the whole subtree.
        self._mark_dir_rename_vacated(src_path, dest_path)
        return self._make_event(EventName.renamed, src, dst)

    def _on_moved_file(self, src_path: str, dest_path: str) -> Event | None:
        """Handle a file move; the rename event, or None when reframed."""
        if not src_path:
            # Move-in from outside the tree: the file arrives already final (no
            # close-write follows), so propagate it exactly like a close.
            if not is_hidden_file(dest_path):
                self._process_file_ready(dest_path, trigger="move-in")
            return None
        if not dest_path:
            # Move-out to outside the tree: route through on_deleted.
            self.on_deleted(FileDeletedEvent(src_path))
            return None
        if is_hidden_file(src_path):
            # Safe-save: an editor renamed a temp file over the final file, so
            # reframe it as a content modification of the destination.
            if not is_hidden_file(dest_path):
                self._process_file_ready(dest_path, trigger="safe-save")
            return None
        log.info(
            f'{self._label("RENAME", src_path, dest_path)} "{src_path}" -> "{dest_path}"'
            f"{self._cid_suffix(src_path, dest_path)}"
        )
        invalidate_sha256_cache(src_path)
        invalidate_sha256_cache(dest_path)
        if Path(dest_path).is_symlink():
            # A symlink is replicated structurally, never as its target's bytes.
            self.on_deleted(FileDeletedEvent(src_path))
            self._broadcast_symlink(dest_path)
            return None
        dst = File.get(dest_path)
        if not dst:
            return None
        src = deepcopy(dst)
        src.filepath = src_path
        # A rename vacates the source path exactly like a delete: record the causal
        # marker or an offline peer re-uploads it (resurrection).
        self._on_deleted(src_path, is_directory=False)
        self._invalidate_dedup(src_path)
        return self._make_event(EventName.renamed, src, dst)

    def on_moved(self, event: DirMovedEvent | FileMovedEvent) -> None:
        src_path = ensure_str_path(event.src_path)
        dest_path = ensure_str_path(getattr(event, "dest_path", None))
        if not src_path and not dest_path:
            return

        if temporary_active():
            bucket = str(CONFIG.get("LOCAL_BUCKET") or "")
            src_inside = (
                bool(bucket)
                and bool(src_path)
                and (
                    os.path.realpath(src_path) == os.path.realpath(bucket)
                    or os.path.realpath(src_path).startswith(os.path.realpath(bucket) + os.sep)
                )
            )
            dest_inside = (
                bool(bucket)
                and bool(dest_path)
                and (
                    os.path.realpath(dest_path) == os.path.realpath(bucket)
                    or os.path.realpath(dest_path).startswith(os.path.realpath(bucket) + os.sep)
                )
            )
            if event.is_directory and (src_inside or dest_inside):
                log.info(
                    f"{ActionLabel.SKIP} Directory rename not shared in a "
                    f'temporary session: "{src_path}" -> "{dest_path}"'
                )
                return
            if src_inside and dest_inside:
                # An editor safe-save renames a hidden temp over the final file;
                # propagate it as a content modification, never as a rename.
                if not (is_hidden_file(src_path) and not is_hidden_file(dest_path)):
                    log.info(
                        f"{ActionLabel.SKIP} Rename not shared in a temporary "
                        f'session: "{src_path}" -> "{dest_path}"'
                    )
                    return
            elif src_inside and not dest_inside:
                log.info(
                    f'{ActionLabel.SKIP} Move-out not shared in a temporary session: "{src_path}"'
                )
                return

        # Internal debug trace (not the propagated event): deliberately NOT
        # origin-prefixed — the RENAME line that follows carries the origin.
        log.debug(f'{ActionLabel.MOVE} "{src_path}" -> "{dest_path}"')

        # Full-event emitter (inotify): a move whose other end lies *outside*
        # the watched tree arrives with an empty source or destination (an
        # unmatched IN_MOVED_TO / IN_MOVED_FROM). These are ordinary
        # publishing operations — a file moved into the synced folder from
        # elsewhere (drag & drop, mv, extraction tools, atomic writers) and a
        # file moved out of it — and must be propagated as a create/delete:
        # the standard emitter would collapse the former into
        # ``FileCreatedEvent``, which ``on_created`` deliberately does not
        # handle (on inotify a plain IN_CREATE fires while the file is still
        # being written, so content propagates via ``on_closed`` instead; a
        # move-in has no close-write, so this is its only event).
        if event.is_directory:
            message: Event | None = self._on_moved_dir(src_path, dest_path)
        else:
            message = self._on_moved_file(src_path, dest_path)

        if message:
            # The originating side must publish the same rename to its own UI as
            # the receiver does when it applies the event (event_dispatch), so
            # consumers that track file identity (the desktop distinct-file
            # counters and the file panel) follow a locally renamed file too.
            # Use the absolute paths: Event.__init__ has already stripped the
            # bucket prefix from message.src/dst.
            if message.name == EventName.renamed:
                emit_event(UiEventName.rename, src=src_path, dst=dest_path)
            self._broadcast_event(message, src_abs_path=src_path, dst_abs_path=dest_path)

    def _mark_dir_rename_vacated(self, src_path: str, dest_path: str) -> None:
        """Record a deletion marker for each file a directory rename vacated.

        Directories never carry tombstones, so without one marker per vacated
        file an offline peer would treat the old paths as newly missing and
        re-upload them, resurrecting the renamed subtree. One walk of the new
        tree costs what a directory delete already pays.
        """
        for dirpath, _dirnames, filenames in os.walk(dest_path):
            for name in filenames:
                old_path = os.path.join(
                    src_path, os.path.relpath(os.path.join(dirpath, name), dest_path)
                )
                self._on_deleted(old_path, is_directory=False)

    def _flush_pending_deletes(self) -> None:
        """Flush the coalesced delete buffer at most once per window.

        inotify emits the per-descendant delete events before the directory
        event itself, so by the time the timer fires every path under a
        removed directory is present in the buffer. Any path covered by a
        deleted ancestor directory is folded into that ancestor's single
        recursive ``deleted`` event (one message instead of N+1). Folded
        FILE paths still pass through :meth:`_on_deleted` so the P2P master
        records their tombstones; folded directory paths need no marker
        (directories never carry tombstones).

        The filesystem is re-checked at flush time: a buffered path that
        exists again was re-created while its delete sat in the window
        (``rm`` + immediate rewrite of the same name — an ordinary atomic
        writer pattern). That delete is stale: the re-creation already
        propagated on its own event, and broadcasting the delete would wipe
        the fresh file on every peer — and, through the P2P delete echo, on
        the source itself. The ancestor-folding prefixes are built from the
        surviving entries, so a re-created directory never swallows the
        individual deletes of genuinely removed descendants.
        """
        with self._delete_lock:
            pending = self._pending_deletes
            self._pending_deletes = []
            self._pending_delete_set = set()
            self._pending_delete_dir_paths = set()
            self._delete_timer = None
        if not pending:
            return

        # Invalidate the content-dedup cache for every buffered path: a
        # re-created file must be re-evaluated against a fresh stat/hash, not
        # skipped because it happens to share mtime+size (stage 1) or sha256
        # (stage 2) with the pre-deletion version. Without this, create ->
        # delete -> re-create of the same file (same content, preserved mtime)
        # silently drops the third event as "Skip unchanged (stat)".
        for src_path, _is_directory in pending:
            self._invalidate_dedup(src_path)

        pending, _stale = split_stale_deletes(pending)
        if not pending:
            return

        # Pre-computed ancestor prefixes so a huge delete burst (thousands of
        # descendants) folds in O(n) instead of O(n·m) string scans.
        deleted_dir_prefixes = [p.rstrip("/") + "/" for p, is_dir in pending if is_dir]

        def covered_by_deleted_ancestor(path: str) -> bool:
            prefix = path.rstrip("/") + "/"
            return any(prefix.startswith(d) and d != prefix for d in deleted_dir_prefixes)

        for src_path, is_directory in pending:
            if covered_by_deleted_ancestor(src_path):
                log.debug(f'Folded into ancestor delete: "{src_path}"')
                if not is_directory:
                    self._on_deleted(src_path, False)
                continue

            log.info(f'{self._label("DELETE", src_path)} "{src_path}"{self._cid_suffix(src_path)}')
            obj: Dir | File
            if is_directory:
                dir_obj = Dir(src_path)
                # A directory `deleted` event is recursive (single message per tree) —
                # every descendant is removed along with the directory itself.
                dir_obj.recursive = True
                obj = dir_obj
            else:
                obj = File(src_path)
            self._broadcast_event(
                self._make_event(EventName.deleted, obj),
                src_abs_path=src_path,
            )
            # Mirror the remote-delete path: the desktop learns about a
            # locally-originated deletion through the same UI event, otherwise
            # the row stays stale until the filesystem scan.
            emit_event(UiEventName.transfer, op="delete", file=src_path)
            self._on_deleted(src_path, is_directory)

    def on_deleted(self, event: FileSystemEvent) -> None:
        src_path = ensure_str_path(event.src_path)

        if event.is_directory and is_hidden_dir(src_path):
            return
        if not event.is_directory and is_hidden_file(src_path):
            return

        if not event.is_directory and Path(src_path).name == HSYNCKEEP_FILENAME:
            # The marker is per-device housekeeping, never user content: neither
            # a user removing it nor the prune that follows a file landing in
            # the directory may ask the peer to delete ITS marker (on a serving
            # peer that also removes the now-empty directory). The directory
            # itself is propagated by the directory event.
            log.debug(f'Skip sentinel delete: "{src_path}"')
            return

        if temporary_active():
            log.info(f'{ActionLabel.SKIP} Deletion not shared in a temporary session: "{src_path}"')
            return

        if deletions_are_kept(CONFIG):
            # INFO, not DEBUG: a discarded deletion leaves the peers holding the
            # file, and this line is the only trace of why nothing propagated
            # (the inbound directory MODIFY that follows is unrelated noise).
            log.info(
                f'{self._label("DEL KEPT", src_path)} "{src_path}" (deletion policy: keep)'
                f"{self._cid_suffix(src_path)}"
            )
            return

        # Buffer the event instead of broadcasting immediately: the sibling
        # descendent events (and the directory event itself) arrive within
        # the coalescing window and fold into a single recursive message.
        # An identical buffered pair is a duplicate (a directory with its own
        # watch fires both IN_DELETE, from the parent's watch, and
        # IN_DELETE_SELF, from its own watch on the same path) and would emit
        # two identical [LOCAL DELETE] lines and two identical broadcasts.
        with self._delete_lock:
            entry = (src_path, event.is_directory)
            if entry in self._pending_delete_set:
                log.debug(f'Duplicate delete skipped: "{src_path}"')
            else:
                self._pending_deletes.append(entry)
                self._pending_delete_set.add(entry)
                if event.is_directory:
                    self._pending_delete_dir_paths.add(src_path.rstrip("/"))
            if self._delete_timer is None:
                self._delete_timer = threading.Timer(
                    DELETE_COALESCE_WINDOW, self._flush_pending_deletes
                )
                self._delete_timer.daemon = True
                self._delete_timer.start()
