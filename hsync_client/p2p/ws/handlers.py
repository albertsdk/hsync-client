# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Watchdog file-system handlers for the master and the slave."""

from __future__ import annotations

import os
import threading
from collections.abc import Callable
from concurrent.futures import Future, wait
from functools import partial
from pathlib import Path
from time import time
from typing import TYPE_CHECKING

from hsync_common.endpoint import build_url
from hsync_common.models.dir import is_hidden_dir
from hsync_common.models.event import Event, EventName
from hsync_common.models.file import (
    File,
    invalidate_sha256_cache,
    is_hidden_file,
    is_partial_file,
)
from hsync_common.models.tombstone import relpath_in_bucket
from hsync_common.protocol.rest import (
    REST_DIRS_SUFFIX,
    REST_FILES_PERMISSIONS_SUFFIX,
    REST_FILES_SUFFIX,
    rest_bucket_path,
)
from loguru import logger as log
from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirMovedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileMovedEvent,
    FileSystemEvent,
    FileSystemEventHandler,
)

from hsync_client.config.constants import (
    HSYNCKEEP_FILENAME,
    MASTER_MUTATION_RETRY_ATTEMPTS,
    MASTER_MUTATION_RETRY_MAX_WAIT_S,
    MASTER_MUTATION_RETRY_MIN_WAIT_S,
    METADATA_RETRY_INTERVAL_S,
    MIN_BANDWIDTH_BPS,
    STABILITY_DELAY_ON_CLOSED,
    ActionLabel,
)
from hsync_client.config.model import deletions_are_kept
from hsync_client.p2p.inventory import (
    NOOP_INVENTORY_OBSERVER,
    InventoryObserver,
)
from hsync_client.p2p.ws import runtime
from hsync_client.p2p.ws.events import (
    _attach_effective_version,
    _record_deletion_marker,
    consume_inbound_origin,
    peek_inbound_origin,
)
from hsync_client.p2p.ws.runtime import _get_realtime_executor
from hsync_client.runtime.errors import ServerBusyError
from hsync_client.runtime.pools import log_future_error
from hsync_client.sync.delete_coalescer import (
    DeleteCoalescer,
    covered_by_deleted_ancestor_fn,
    split_stale_deletes,
)
from hsync_client.sync.file_event_handler import (
    MODIFIED_DEBOUNCE_INTERVAL,
    SUPPORTS_ON_CLOSED,
    BaseFileEventHandler,
    classify_stat_change,
    content_unchanged,
    fold_metadata_touch,
    touch_log_line,
    uses_polling_backend,
)
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.transfer.early_transfer import early_transfers
from hsync_client.transfer.upload_scheduler import PerPathUploadScheduler
from hsync_client.utils.cid import cid_suffix
from hsync_client.utils.http import request_headers
from hsync_client.utils.paths import consume_sync_made_dir, ensure_str_path

if TYPE_CHECKING:
    from hsync_client.p2p.ws.server import P2PWebSocketServer
    from hsync_client.sync.watcher import WatcherManager


# Hard cap on the dynamic ``wait_pending`` timeout to avoid waiting forever
# if a transfer stalls (30 minutes). ``MIN_BANDWIDTH_BPS`` — the conservative
# bandwidth the drain budget is derived from — lives with the other transfer
# policy in ``hsync_client/config/constants.py``.
MAX_WAIT_PENDING_SECONDS = 30 * 60

# Short window an ``on_created`` upload is deferred so that ``on_closed``
# (``IN_CLOSE_WRITE``) — the reliable "fd closed, content complete" trigger —
# can cancel it and take precedence (it also enables the fast stability
# re-check). Files that arrive already complete with no writer fd (atomic
# rename from outside the watch tree, hard-links, ``mv`` from a sibling
# directory) never receive ``on_closed``, so after this window the deferred
# upload fires as a fallback via the conservative stability poll.
CREATE_UPLOAD_DEFER_S = STABILITY_DELAY_ON_CLOSED


class P2PMasterFileEventHandler(BaseFileEventHandler):
    """Watchdog handler for P2P master: broadcasts file system events to all
    connected slaves via WebSocket. File contents are pulled by slaves, so
    ``_on_file_ready`` emits a ``modified`` event instead of uploading bytes.
    """

    _sends_early = True

    def __init__(self, ws_server: P2PWebSocketServer, watcher=None) -> None:
        """
        Args:
            ws_server: WebSocket server for broadcasting events.
            watcher: Optional WatcherManager for dynamic subdirectory watching.
        """
        super().__init__(watcher=watcher)
        self._ws_server = ws_server

    def on_created(self, event: FileSystemEvent) -> None:
        """Broadcast a local creation, keeping the empty-dir sentinel in place.

        The serving share has no peer to compare with, so this watcher is what
        keeps its empty-directory markers accurate between the role's local
        passes (``hsync_client/p2p/master_maintenance.py::local_reconcile`` is the
        periodic safety net). Without the sentinel the
        empty-directory verdict every peer computes (``empty_dir_states`` matches
        the sentinel identity) can never report the folder as synced, and the
        folder row stays pending on the device that created it; without the prune
        a marker a momentary emptiness left behind would keep reporting a
        populated directory as empty.
        """
        src_path = ensure_str_path(event.src_path)
        if event.is_directory and not is_hidden_dir(src_path) and Path(src_path).is_dir():
            # A new subdirectory is content for its parent, exactly as a file is.
            from hsync_client.sync.sentinels import ensure_sentinel, prune_parent_sentinel

            prune_parent_sentinel(src_path, label=ActionLabel.LOCAL_KEEP)
            if peek_inbound_origin(src_path) is None:
                # Not for a directory a peer asked us to create:
                # ``_handle_create_dir`` already created its sentinel, and its
                # create event is the echo.
                ensure_sentinel(src_path, label=ActionLabel.LOCAL_KEEP)
        super().on_created(event)

    def _origin_cid(self, src_path: str | None = None, dst_path: str | None = None) -> str | None:
        """Return the originator CID for a filesystem event, if known.

        Peeks the inbound-origin map (without consuming) so the log line can
        attribute the event to the peer that triggered it via the HTTP API.
        The CID is *not* consumed here: the subsequent ``_broadcast_event``
        still needs it for echo suppression.
        """
        if src_path:
            cid = peek_inbound_origin(src_path)
            if cid:
                return cid
        if dst_path:
            return peek_inbound_origin(dst_path)
        return None

    def _broadcast_event(
        self,
        event: Event,
        src_abs_path: str | None = None,
        dst_abs_path: str | None = None,
    ) -> None:
        """Send an event to all connected slaves.

        Skipped when SYNC_DIRECTION is 'download-only' (master should not
        broadcast local changes to slaves).

        Every change reports itself to the serving role first: the files a
        device uploads land in the served share, so the status classification
        has to see them even when nothing is broadcast.

        If ``src_abs_path`` (or ``dst_abs_path``) matches a path that was
        recently written/deleted/renamed on behalf of a peer via the P2P
        HTTP API, the originator's CID is substituted into the broadcast
        so the sender can recognise and discard its own echo.
        """
        self._ws_server._notify_local_change()
        if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
            log.debug("Download-only mode: master event not broadcast.")
            return
        # Attach the effective causal version to File entities so slaves can
        # run the causal matrix on realtime events (ADR-0022). The src/dst
        # paths are still absolute here (Event.to_dict normalizes them after).
        if src_abs_path:
            _attach_effective_version(event.src, src_abs_path)
        if event.dst and dst_abs_path:
            _attach_effective_version(event.dst, dst_abs_path)
        event_dict = event.to_dict()
        origin_cid = None
        origin_source = "none"
        if src_abs_path:
            origin_cid = consume_inbound_origin(src_abs_path)
            if origin_cid:
                origin_source = "src"
        if origin_cid is None and dst_abs_path:
            origin_cid = consume_inbound_origin(dst_abs_path)
            if origin_cid:
                origin_source = "dst"
        if origin_cid:
            event_dict["cid"] = origin_cid
        # Diagnostic: a "master-fallback" cid means the originator will NOT
        # recognise its own echo (echo suppression misses). Tracked to confirm
        # whether the missed mark is a child of an rmtree'd directory or an
        # already-deleted early-return path.
        log.debug(
            f"[ECHO-SUPPR] name={event_dict.get('name')} "
            f"path={src_abs_path or dst_abs_path} "
            f"cid={'substituted:' + origin_cid if origin_cid else 'master-fallback'} "
            f"via={origin_source}"
        )
        self._ws_server.broadcast_sync(event_dict)

    def _record_local_edit(
        self, file: File, src_path: str, label: str, *, touch: bool = False
    ) -> None:
        """Persist a local edit before broadcasting (anti-aliasing invariant)."""
        try:
            if peek_inbound_origin(src_path) is None and file.sha256sum:
                from hsync_client.state.sync_state import flush, note_local_edit

                note_local_edit(src_path, file.sha256sum, touch=touch)
                flush()
        except Exception as e:  # pragma: no cover - defensive
            log.debug(f"Could not self-record {label} for {src_path}: {e}")

    def _modified_event(self, file: File) -> Event:
        """Build the transport's ``modified`` event from its CONFIG binding."""
        return Event(
            runtime.CONFIG["CID"],
            runtime.CONFIG["LOCAL_BUCKET"],
            runtime.CONFIG["REMOTE_BUCKET"],
            EventName.modified,
            file,
        )

    def _publish_modified(
        self, file: File, src_path: str, label: str = "local edit", *, touch: bool = False
    ) -> None:
        """Self-record a local edit and broadcast the corresponding event.

        ``touch`` marks a bare-``touch`` (content-identical) publication whose
        self-record must mint a version even with no measured clock (ADR-0054);
        it is an explicit signal, never inferred from the display ``label``.
        """
        self._record_local_edit(file, src_path, label, touch=touch)
        self._broadcast_event(
            self._modified_event(file),
            src_abs_path=src_path,
        )

    def _on_permissions_changed(self, file: File, src_path: str) -> None:
        """Broadcast a ``modified`` event so slaves converge the new mode.

        The payload carries the current content hash (unchanged) and the new
        permissions: a slave whose copy matches by hash applies only the
        permissions locally (see ``update_file``), without re-downloading
        bytes.
        """
        self._publish_modified(file, src_path, "local edit")

    def _on_metadata_changed(self, file: File, src_path: str) -> None:
        """Broadcast a ``modified`` event so slaves converge the new mtime.

        Content and mode are unchanged (a plain ``touch``); the slave applies
        the advertised corrected mtime locally without re-downloading bytes
        (see ``update_file``).
        """
        self._publish_modified(file, src_path, "metadata edit", touch=True)

    def _on_file_ready(
        self,
        file: File,
        src_path: str,
        from_closed: bool = False,
        *,
        trigger: str | None = None,
    ) -> None:
        """Broadcast a ``modified`` event so slaves can pull the new bytes.

        The master only propagates metadata (slaves pull the bytes), so
        ``from_closed`` carries no upload semantics here and is accepted purely
        to honour the :class:`BaseFileEventHandler` hook contract. ``trigger``
        overrides the log trigger label (e.g. ``"safe-save"``).
        """
        # Distinguish a genuinely new file (first time this watcher sees it)
        # from an update to an already-known path.  The broadcast is always
        # ``EventName.modified`` (slaves must pull the bytes either way);
        # only the log label changes so the operator sees the right verb.
        label = "CREATE" if src_path not in self._last_broadcast_stat else "MODIFY"
        actual_trigger = trigger or ("closed" if from_closed else "modified")
        log.info(
            f'{self._label(label, src_path)} "{src_path}"'
            f" ({actual_trigger}){self._cid_suffix(src_path)}"
        )
        # Anti-aliasing invariant (ADR-0022 §6): persist the self-record for a
        # *local* edit before broadcasting. Inbound edits (written on behalf
        # of a peer via the HTTP API) are skipped — their clock was already
        # registered with the merged history at upload acceptance (ADR-0022 §5), and a
        # tick here would mis-attribute the edit to the master.
        early_transfers().publish_local(file, src_path)
        self._publish_modified(file, src_path, "local edit")
        # Order matters: the broadcast resolves the file's version by reading
        # the path's deletion marker so the new clock can supersede it. Clearing
        # the marker first would restart the clock from scratch, and the peers —
        # which still hold theirs — would prove the fresh file stale and delete
        # it on both sides. The local marker is obsolete only after the mint.
        # Best-effort: tombstone bookkeeping must never break event propagation.
        try:
            from hsync_client.state.tombstones import clear_deletion

            clear_deletion(src_path)
        except Exception as e:  # pragma: no cover - defensive
            log.debug(f"Could not clear tombstone for {src_path}: {e}")

    def _on_deleted(self, src_path: str, is_directory: bool) -> None:
        """Record a deletion marker so offline peers do not resurrect the path.

        Fires both for the master's own local removals and for slave-initiated
        deletes applied via the HTTP API (which trigger the same filesystem
        event). Directories carry no content hash so only files are recorded.
        """
        if is_directory:
            return
        _record_deletion_marker(src_path)


# =============================================================================
# Client File Event Handler (for bidirectional sync)
# =============================================================================


class _TtlMap[K]:
    """Lock-guarded map with prune-on-write TTL."""

    def __init__(self, ttl: float) -> None:
        self._ttl = ttl
        self._lock = threading.Lock()
        self._items: dict[K, float] = {}

    def record(self, key: K) -> None:
        now = time()
        with self._lock:
            self._items[key] = now
            cutoff = now - self._ttl
            expired = [k for k, ts in self._items.items() if ts < cutoff]
            for k in expired:
                del self._items[k]

    def get_live(self, key: K) -> float | None:
        now = time()
        with self._lock:
            ts = self._items.get(key)
            if ts is None:
                return None
            if now - ts > self._ttl:
                del self._items[key]
                return None
            return ts

    def live_items(self) -> list[tuple[K, float]]:
        now = time()
        live: list[tuple[K, float]] = []
        with self._lock:
            for k, ts in list(self._items.items()):
                if now - ts > self._ttl:
                    del self._items[k]
                else:
                    live.append((k, ts))
        return live


def _rename_descendant_match(src: str, dst: str, r_src: str, r_dst: str) -> bool:
    """True when ``(src, dst)`` is the same-suffix descendant of ``(r_src, r_dst)``."""
    if not dst.startswith(r_dst):
        return False
    suffix = dst.removeprefix(r_dst)
    return (not suffix or suffix.startswith("/")) and src == r_src + suffix


class _MasterRefusal(ServerBusyError):
    """A transient master refusal (5xx/429), carrying the response to judge.

    ``retry_after_s`` is None when the master named no ``Retry-After``: the
    retry policy then counts the refusal as a failed attempt.
    """

    def __init__(self, response, retry_after_s: float | None) -> None:
        super().__init__(f"Master refused: {response.status_code}", retry_after_s=retry_after_s)
        self.response = response


def _dir_mode(path: str) -> int | None:
    """Permission bits of the directory at *path*; None when it is gone."""
    try:
        return os.stat(path).st_mode & 0o7777
    except OSError:
        return None


class P2PSlaveFileEventHandler(FileSystemEventHandler):
    """
    File system event handler for P2P client mode.

    Monitors the local bucket directory for file system changes and
    uploads changes to the master server for propagation to other slaves.
    """

    def __init__(
        self,
        master_host: str,
        master_port: int,
        use_https: bool = False,
        inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
        watcher: WatcherManager | None = None,
    ) -> None:
        """
        Initialize the client file event handler.

        Args:
            master_host: Master's IP address or hostname.
            master_port: The master's single HTTPS/WSS port (REST and the
                realtime control plane share it).
            use_https: Whether to use HTTPS for uploads.
            watcher: The event source, asked whether it is polling.
        """
        self._watcher = watcher
        self._master_host = master_host
        self._master_port = master_port
        self._use_https = use_https
        self._inventory_observer = inventory_observer
        self._last_modified: dict[str, float] = {}
        # Track the last observed permission mode per file so a pure ``chmod``
        # (IN_ATTRIB, which inotify delivers without a close) is recognised and
        # propagated as a permission-only upload. Pop the entry on delete/rename
        # so a re-created path with a different mode is never suppressed.
        self._last_mode: dict[str, int] = {}
        # Same idea for a content-identical ``touch`` (utime also fires only
        # IN_ATTRIB on Linux): the mtime is tracked separately so a slave-local
        # touch is pushed to the master as a metadata-only PATCH instead of
        # being silently discarded. Popped on delete/rename like ``_last_mode``.
        self._last_mtime: dict[str, int] = {}
        # Per-path timestamp of the last propagated metadata-only touch, for the
        # shared TOUCH fold window (a writer's burst of distinct mtimes would
        # otherwise log and PATCH once per event). Same lifecycle as the
        # mode/mtime baselines above.
        self._last_touch_ts: dict[str, float] = {}
        # Touches the master could not take yet, re-sent together by one timer
        # (see ``_defer_metadata``); ``None`` once the session is closing.
        self._deferred_metadata: set[str] | None = set()
        self._metadata_timer: threading.Timer | None = None
        self._metadata_lock = threading.Lock()
        # Same dedup, for directories: a directory chmod fires only IN_ATTRIB
        # (no close, no content hash), so the mode is tracked separately and a
        # change triggers a /dirs call to the master (directory-permission
        # propagation — the master then re-broadcasts it to the other slaves).
        self._last_dir_mode: dict[str, int] = {}
        # Track files we're currently receiving from master to avoid echo
        self._receiving_files: set[str] = set()
        self._receiving_lock = threading.Lock()
        # Track recently applied inbound renames (exact (src,dst) pair) so
        # a watchdog echo of the same rename can be distinguished from a real
        # 404 divergence when the slave re-sends it to the master.  The echo
        # always carries the identical (src,dst) of the inbound rename; a
        # genuine user rename that collides with the source path does not.
        self._inbound_renames: _TtlMap[tuple[str, str]] = _TtlMap(10.0)
        # Track directory renames this slave has just sent to the master (or
        # about to send). When the local watcher renames a directory it emits
        # an `on_moved` for the directory AND one for each child (e.g. the
        # `.hsynckeep` sentinel); but a single PATCH of a directory rename on
        # the master already renames the whole tree, so the child PATCHes are
        # redundant and fail with 404. This map lets `on_moved` skip those
        # redundant child PATCHes (outbound direction, same `/`-suffix guard).
        self._outbound_dir_renames: _TtlMap[tuple[str, str]] = _TtlMap(10.0)
        # Track inbound directory deletes this slave just applied on behalf of
        # the master (recursive `deleted` → `rmtree`). The `rmtree` only
        # marks the tree root for echo suppression, so the slave's own
        # watcher fires `deleted` events for every descendant: those echoes
        # must not be re-sent to the master. A path equal to, or under, a
        # cached directory delete is recognised as a benign echo (same
        # `/`-suffix guard as the rename descendant match).
        self._inbound_deletes: _TtlMap[str] = _TtlMap(10.0)
        # Track directories this slave just materialised on behalf of an
        # inbound event. The watcher's `created` for that mkdir arrives after
        # the apply returned (and after `mark_receiving` was released), so
        # without this record the slave would announce the master's own
        # directory back to it as a local create — and a *stale* directory
        # event would thereby ratify the resurrection of a removed tree.
        self._applied_dirs: _TtlMap[str] = _TtlMap(10.0)
        # Track pending operations (rename, upload, delete) for graceful
        # shutdown.  Each entry is ``(future, bytes_estimate)`` so that
        # ``wait_pending`` can derive a timeout proportional to the volume
        # still in flight (large uploads can legitimately take minutes).
        self._pending_ops: list[tuple[Future, int]] = []
        self._pending_ops_lock = threading.Lock()
        # One upload attempt per path: watcher bursts are coalesced to the
        # latest file state, so a slow delta scan cannot race a concurrent full
        # upload for the same path (base_file_changed).
        self._upload_scheduler = PerPathUploadScheduler(
            lambda: _get_realtime_executor(),
            # Resolve the bound method at call time so tests/subclasses can
            # replace ``_upload_to_master``.
            lambda file, *, permissions_only, from_closed: self._upload_to_master(
                file, from_closed=from_closed, permissions_only=permissions_only
            ),
        )
        # Deferred ``on_created`` uploads: a short daemon ``Timer`` per path
        # that fires only if no ``on_closed`` arrives in time. ``on_closed``
        # is the reliable trigger (fd closed → content complete, fast
        # stability re-check) and takes precedence by cancelling the timer;
        # the timer is the fallback for files that arrive already complete
        # with no writer fd to close (atomic rename / hard-link / mv-in).
        self._pending_create_timers: dict[str, threading.Timer] = {}
        self._pending_create_timers_lock = threading.Lock()
        self._deletes = DeleteCoalescer(self._flush_pending_deletes)

    def mark_receiving(self, filepath: str) -> None:
        """Mark a file as being received from master (to avoid upload echo)."""
        with self._receiving_lock:
            self._receiving_files.add(filepath)

    def unmark_receiving(self, filepath: str) -> None:
        """Unmark a file after receiving is complete."""
        with self._receiving_lock:
            self._receiving_files.discard(filepath)

    def is_receiving(self, filepath: str) -> bool:
        """Check if a file is currently being received from master."""
        with self._receiving_lock:
            return filepath in self._receiving_files

    def record_inbound_rename(self, src: str, dst: str) -> None:
        """Record a rename applied locally on behalf of an inbound master event.

        The exact ``(src, dst)`` pair is cached for a short TTL so a later
        watchdog echo of the *same* rename can be recognised as benign when
        the master responds 404 (source already renamed).  A genuine user
        rename that re-uses one of the paths will have a different pair and
        will not match.
        """
        self._inbound_renames.record((src, dst))

    def record_inbound_dir_created(self, path: str) -> None:
        """Record a directory this slave materialised for an inbound event.

        The watcher's ``created`` for that mkdir lands after the apply released
        its echo-suppression mark, so ``on_created`` consults this record to
        skip announcing the peer's own directory back to it.
        """
        self._applied_dirs.record(path)

    def record_inbound_dir_mode(self, path: str) -> None:
        """Take the mode an inbound event left on *path* as its chmod baseline.

        Called while the apply's echo mark still holds, so the IN_ATTRIB the
        apply fired finds no change instead of being pushed back to the master
        as a local chmod (which would also re-assert a mode the writer may
        already have changed).
        """
        mode = _dir_mode(path)
        if mode is not None:
            self._last_dir_mode[path] = mode

    def is_inbound_rename_echo(self, src: str, dst: str) -> bool:
        """Return True if ``(src, dst)`` matches a recent inbound rename.

        Matches either the exact ``(src, dst)`` pair cached when the rename
        was applied on behalf of an inbound master event, or a *descendant*
        echo of a cached directory rename: if the master renamed
        ``r_src -> r_dst``, the slave's own watcher may also emit echo events
        for children under the old path (e.g. ``r_src/.hsynckeep ->
        r_dst/.hsynckeep``). A descendant is recognised only when the trailing
        suffix (empty, or starting with ``/``) is byte-identical on both
        sides, so a genuine rename that merely shares a path prefix
        (``ABC-keeper -> ABC-123-keeper``) is never suppressed.
        """
        if self._inbound_renames.get_live((src, dst)) is not None:
            return True
        return any(
            _rename_descendant_match(src, dst, r_src, r_dst)
            for (r_src, r_dst), _ts in self._inbound_renames.live_items()
        )

    def record_inbound_delete(self, path: str) -> None:
        """Record a directory delete applied locally on behalf of an inbound event.

        Cached for a short TTL so the watchdog echo of the resulting
        ``rmtree`` (one ``deleted`` event per descendant, fired by our own
        watcher outside the mark/unmark window of the tree root) is
        recognised as benign and not re-sent to the master.
        """
        self._inbound_deletes.record(path)

    def is_inbound_delete_echo(self, path: str) -> bool:
        """Return True if *path* is an echo of a recent inbound directory delete.

        Matches the exact cached root or a descendant: ``rmtree(root)`` makes
        the slave's own watcher report every removed child as a local delete.
        A descendant is recognised only when the trailing suffix is empty or
        starts with ``/``, so a genuine deletion that merely shares a path
        prefix (``ABC -> ABC-1``) is never suppressed.
        """
        for root, _ts in self._inbound_deletes.live_items():
            if path == root:
                return True
            suffix = path.removeprefix(root)
            if suffix != path and (suffix.startswith("/") or not suffix):
                return True
        return False

    def _record_outbound_dir_rename(self, src: str, dst: str) -> None:
        """Record a directory rename this slave is about to send to the master.

        The callback chain is: watchdog fires ``on_moved`` for the directory
        first, then for each child. Recording the directory pair lets the
        subsequent child events be recognised as redundant (the single PATCH
        of the directory already renamed the whole tree on the master).
        """
        self._outbound_dir_renames.record((src, dst))

    def is_outbound_dir_descendant(self, src: str, dst: str) -> bool:
        """Return True if ``(src, dst)`` is a child of a recent outbound dir rename.

        If the slave sent ``r_src -> r_dst`` for a directory, a later child
        event ``r_src/<suffix> -> r_dst/<suffix>`` (e.g. the ``.hsynckeep``
        sentinel) is redundant: the master already renamed the whole tree.
        The trailing suffix must start with ``/`` (or be empty), so a genuine
        rename sharing a path prefix (``ABC-keeper -> ABC-123-keeper``) is
        never suppressed.
        """
        return any(
            _rename_descendant_match(src, dst, r_src, r_dst)
            for (r_src, r_dst), _ts in self._outbound_dir_renames.live_items()
        )

    def _start_operation(
        self,
        target,
        args: tuple = (),
        kwargs: dict | None = None,
        bytes_estimate: int = 0,
    ) -> Future:
        """Schedule a background operation on the bounded realtime pool.

        The pool (``REALTIME_MAX_WORKERS`` workers) keeps long-lived workers
        that reuse their keep-alive HTTP sessions to the master instead of
        opening a fresh TCP+TLS connection per event, and bursts are queued
        instead of spawning unbounded threads.

        Args:
            target: Callable to run on the pool.
            args: Arguments to pass to target.
            kwargs: Keyword arguments to pass to target.
            bytes_estimate: Expected payload size in bytes (used by
                ``wait_pending`` to derive a proportional timeout).
                Defaults to 0 for fast metadata operations (delete/rename).

        Returns:
            The Future for the scheduled operation.
        """
        future = _get_realtime_executor().submit(target, *args, **(kwargs or {}))
        self._track_operation(future, bytes_estimate)
        return future

    def _track_operation(self, future: Future, bytes_estimate: int) -> None:
        """Track a realtime future for graceful shutdown (``wait_pending``)."""
        future.add_done_callback(partial(log_future_error, label="Realtime operation failed"))
        with self._pending_ops_lock:
            self._pending_ops = [(f, b) for f, b in self._pending_ops if not f.done()]
            self._pending_ops.append((future, max(bytes_estimate, 0)))

    def _start_upload(self, file_obj: File, *, from_closed: bool = False) -> None:
        """Schedule a coalesced upload to the master on the realtime pool."""
        try:
            size_hint = os.stat(file_obj.filepath).st_size if file_obj.filepath else 0
        except OSError:
            size_hint = 0
        future = self._upload_scheduler.submit(file_obj, from_closed=from_closed)
        if future is not None:
            self._track_operation(future, size_hint)

    def wait_pending(self, timeout: float = 30.0) -> int:
        """Wait for all pending operations to complete.

        Called before reconnect sync to avoid race conditions between
        pending client→master operations and the full sync.  The effective
        timeout is scaled by the total bytes still in flight so that
        multi-gigabyte uploads are not cut short.

        Args:
            timeout: Base timeout in seconds; the actual deadline is
                ``max(timeout, total_bytes / MIN_BANDWIDTH_BPS + timeout)``
                capped at ``MAX_WAIT_PENDING_SECONDS``.

        Returns:
            Number of operations that timed out (0 = all completed).
        """
        with self._pending_ops_lock:
            active = [(f, b) for f, b in self._pending_ops if not f.done()]

        if not active:
            return 0

        total_bytes = sum(b for _, b in active)
        if total_bytes > 0:
            bandwidth_seconds = total_bytes / MIN_BANDWIDTH_BPS
            effective_timeout = min(
                max(timeout, bandwidth_seconds + timeout),
                MAX_WAIT_PENDING_SECONDS,
            )
            log.info(
                f"Waiting up to {effective_timeout:.0f}s for {len(active)} "
                f"pending operation(s) (~{total_bytes / (1024 * 1024):.1f} MB)..."
            )
        else:
            effective_timeout = timeout
            log.info(f"Waiting for {len(active)} pending operation(s) to complete...")

        _, not_done = wait(
            fs=[future for future, _ in active],
            timeout=effective_timeout,
        )
        timed_out = len(not_done)

        if timed_out:
            log.warning(f"{timed_out} pending operation(s) timed out")
        else:
            log.info("All pending operations completed")

        return timed_out

    def _is_temp_file(self, filepath: str) -> bool:
        """Check if a file is a temporary file that should be ignored."""
        # .part files are used during downloads
        return is_partial_file(filepath)

    def _ignore_watcher_paths(self, *paths: str) -> bool:
        """Whether an event on any of *paths* must not be broadcast back.

        A path we own (an in-flight ``.part`` artifact) or are receiving from
        the master must not echo back as a local change. One predicate so the
        five watcher handlers cannot drift on the suppression policy.
        """
        return any(self._is_temp_file(path) or self.is_receiving(path) for path in paths)

    def _upload_to_master(
        self, file_obj: File, from_closed: bool = False, permissions_only: bool = False
    ) -> None:
        """Upload a file to the master server.

        ``from_closed`` is True when the upload was triggered by an ``on_closed``
        (``IN_CLOSE_WRITE``) event, enabling the fast stability re-check that
        cuts the Slave -> Master latency to sub-second.
        """
        from hsync_client.transfer.upload import upload_file

        try:
            upload_file(
                file_obj,
                check_size=True,
                from_closed=from_closed,
                permissions_only=permissions_only,
                inventory_observer=self._inventory_observer,
            )
        except Exception as e:
            log.error(f"Failed to upload to master: {e}")

    def _rel_in_bucket(self, abs_path: str) -> str:
        """Bucket-relative path via the component-aware SSOT helper.

        Delegates to :func:`hsync_common.models.tombstone.relpath_in_bucket`
        so a sibling-prefix directory (e.g. ``/data/bucket2`` vs
        ``/data/bucket``) is never stripped into a bogus relative path
        (``2/x``). A path outside the bucket raises ``ValueError``; the
        caller's broad ``except`` logs and skips the operation.
        """
        rel = relpath_in_bucket(abs_path, str(runtime.CONFIG["LOCAL_BUCKET"]))
        if rel is None:
            raise ValueError(f"Path outside local bucket: {abs_path}")
        return rel

    def _master_url(self, suffix: str) -> str:
        protocol = "https" if self._use_https else "http"
        return build_url(
            protocol,
            self._master_host,
            self._master_port,
            rest_bucket_path(runtime.CONFIG["REMOTE_BUCKET"], suffix),
        )

    def _master_params(self, **extra: str) -> dict[str, str]:
        params = dict(extra)
        own_cid = runtime.CONFIG.get("CID")
        if own_cid:
            params["cid"] = str(own_cid)
        return params

    def _call_master(self, http_fn, suffix: str, params: dict[str, str]):
        from hsync_client.utils.http import get_ssl_verify

        return http_fn(
            self._master_url(suffix),
            params=params,
            headers=request_headers(),
            verify=get_ssl_verify(),
            timeout=30,
        )

    def _call_master_retrying(self, http_fn, suffix: str, params: dict[str, str]):
        """Call the master, re-sending a transiently refused request.

        A 5xx/429 is the master shedding load or failing transiently, so the
        request goes through the transfer retry policy
        (``retry_on_transient_transfer_error`` with ``MASTER_MUTATION_RETRY_*``):
        a ``Retry-After`` refusal is a deferral, anything else spends an attempt.
        The last response is returned for the caller to judge.
        """
        from hsync_client.runtime.retry import retry_on_transient_transfer_error

        retrying = retry_on_transient_transfer_error(
            MASTER_MUTATION_RETRY_ATTEMPTS,
            MASTER_MUTATION_RETRY_MIN_WAIT_S,
            MASTER_MUTATION_RETRY_MAX_WAIT_S,
        )(self._call_master_once)
        try:
            return retrying(http_fn, suffix, params)
        except _MasterRefusal as refusal:
            return refusal.response

    def _call_master_once(self, http_fn, suffix: str, params: dict[str, str]):
        """One master call; a transient refusal is raised for the retry policy."""
        from hsync_client.utils.http import parse_retry_after

        response = self._call_master(http_fn, suffix, params)
        code = response.status_code
        if code >= 500 or code == 429:
            raise _MasterRefusal(response, parse_retry_after(response.headers.get("Retry-After")))
        return response

    def _create_dir_on_master(self, dir_path: str) -> None:
        """Push a directory, with its current mode, to the master.

        POSTs to the master's ``/dirs`` endpoint so the directory (and any
        missing parents) is created on the master, or its mode applied to the
        existing one (owner-floor preserved), and propagated to other slaves.
        Serves both a new directory and a directory chmod. Respects
        ``SYNC_DIRECTION == "download-only"``.

        The mode is read when the request is sent, under the path lock, never
        captured at event time: a ``mkdir`` + ``chmod`` queues two requests that
        run in parallel, and with event-time modes the older one could reach the
        master last and win. Serialised and read late, the last request sent
        always carries the directory's final mode.
        """
        from hsync_client.utils.http import http_post
        from hsync_client.utils.paths import path_lock

        if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
            return

        try:
            with path_lock(dir_path):
                mode = _dir_mode(dir_path)
                if mode is None:
                    return
                params = self._master_params(path=self._rel_in_bucket(dir_path))
                params["permissions"] = f"{mode:o}"
                log.info(f'{ActionLabel.LOCAL_CREATE} "{dir_path}" (dir)')
                response = self._call_master_retrying(http_post, REST_DIRS_SUFFIX, params)
            if response.status_code not in (200, 201, 204):
                log.warning(f"Create dir request failed: {response.status_code}")
                return
            # The master confirmed it holds the directory: materialise the local
            # empty-dir sentinel (so the peers' verdict can match it) and settle
            # the folder row here. This request path emits no apply event, so
            # without this the row stays at the scan default ("Local") or at the
            # preview's pending verdict ("To sync") for good.
            from hsync_client.sync.sentinels import ensure_sentinel

            ensure_sentinel(dir_path, label=ActionLabel.LOCAL_KEEP)
            self._publish_sentinel(dir_path)
            emit_event(UiEventName.dir_status, path=dir_path, state="synced")
        except Exception as e:
            log.error(f"Failed to create dir on master: {e}")

    def _flush_pending_deletes(self) -> None:
        """Flush the coalesced delete buffer at most once per window.

        inotify emits the per-descendant delete events before the directory
        event itself, so a removed tree produces one ``deleted`` per entry.
        Any path covered by a deleted ancestor directory is folded into that
        ancestor's single ``DELETE`` request (``is_dir=true`` → the master
        applies ``rmtree``), so a whole tree removal costs ONE message.

        A path re-created inside the window is dropped (and its causal
        tombstone cleared) instead of being sent: the DELETE would make the
        master remove the fresh file — the source losing data on a stale
        delete echo.
        """
        from hsync_client.state.tombstones import clear_deletion

        pending = self._deletes.drain()
        if not pending:
            return

        pending, stale = split_stale_deletes(pending)
        for src_path, is_directory in stale:
            # Files only: directories never carry a tombstone marker (mirrors
            # the record side in on_deleted).
            if not is_directory:
                try:
                    clear_deletion(src_path)
                except Exception as e:  # pragma: no cover - defensive
                    log.debug(f"Could not clear tombstone for {src_path}: {e}")
        if not pending:
            return

        covered_by_deleted_ancestor = covered_by_deleted_ancestor_fn(pending)

        for src_path, is_directory in pending:
            if covered_by_deleted_ancestor(src_path):
                log.debug(f'Folded into ancestor delete (slave): "{src_path}"')
                continue
            self._start_operation(
                target=self._delete_on_master,
                args=(src_path, is_directory),
            )

    def _delete_on_master(self, filepath: str, is_dir: bool = False) -> None:
        """Notify master about a file/directory deletion.

        A 5xx is transient by contract (the master could not complete the
        removal — e.g. content appeared inside a tree it was removing), so it
        is retried a bounded number of times instead of dropping the user's
        deletion: one lost DELETE leaves the two sides diverged until the next
        reconcile, which then re-downloads what should have been removed.
        """
        from hsync_client.utils.http import http_delete

        try:
            params = self._master_params(
                path=self._rel_in_bucket(filepath), is_dir=str(is_dir).lower()
            )
            log.info(f'{ActionLabel.LOCAL_DELETE} "{filepath}"')
            response = self._call_master_retrying(http_delete, REST_FILES_SUFFIX, params)
            code = response.status_code
            if code in (200, 204, 404):
                return
            if code >= 500 or code == 429:
                log.error(
                    f"Delete request failed: {code} "
                    f'(gave up after {MASTER_MUTATION_RETRY_ATTEMPTS} attempts): "{filepath}"'
                )
            else:
                log.warning(f'Delete request failed: {code}: "{filepath}"')
        except Exception as e:
            log.error(f"Failed to delete on master: {e}")

    def _rename_on_master(self, src_path: str, dst_path: str) -> None:
        """Notify master about a file/directory rename."""
        from hsync_client.utils.http import http_patch

        try:
            params = self._master_params(
                src=self._rel_in_bucket(src_path), dst=self._rel_in_bucket(dst_path)
            )
            log.info(f'{ActionLabel.LOCAL_RENAME} "{src_path}" -> "{dst_path}"')
            response = self._call_master_retrying(http_patch, REST_FILES_SUFFIX, params)
            if response.status_code not in (200, 204):
                if response.status_code == 404 and (
                    self.is_inbound_rename_echo(src_path, dst_path)
                    or self.is_outbound_dir_descendant(src_path, dst_path)
                ):
                    log.debug(
                        f"Rename source already gone on master (redundant echo): "
                        f'"{src_path}" -> "{dst_path}"'
                    )
                else:
                    log.warning(f"Rename request failed: {response.status_code}")
        except Exception as e:
            log.error(f"Failed to rename on master: {e}")

    def on_created(self, event: FileSystemEvent) -> None:
        """Handle file/directory creation events."""
        src_path = ensure_str_path(event.src_path)

        # Skip temp files (.part files used during downloads) and files we are
        # receiving from the master (no echo back).
        if self._ignore_watcher_paths(src_path):
            return

        if event.is_directory and not is_hidden_dir(src_path):
            # Create a .hsynckeep sentinel so the empty directory is
            # synced to the master.  The watchdog will pick up the new
            # file and trigger an upload via on_closed / on_modified.
            # A subdirectory is content for its parent, exactly as a file is: a
            # marker the parent still carries from a momentary emptiness is stale.
            from hsync_client.sync.sentinels import prune_parent_sentinel

            prune_parent_sentinel(src_path, label=ActionLabel.LOCAL_KEEP)
            self._ensure_sentinel(src_path)
            if self._applied_dirs.get_live(src_path) or consume_sync_made_dir(src_path):
                # Materialised by an inbound event or as the missing parent of
                # a download a moment ago: the master owns this directory.
                # Announcing it back would report a create nobody asked for
                # (for a stale event, the very creation that ratifies a
                # resurrection) and push the umask mode it was born with over
                # the folder's real mode. Its mode is still the chmod baseline.
                log.debug(f'{ActionLabel.SKIP} Applied directory, not announced: "{src_path}"')
                self.record_inbound_dir_mode(src_path)
                emit_event(UiEventName.dir_status, path=src_path, state="synced")
                return
            log.debug(f'{ActionLabel.LOCAL_CREATE} "{src_path}" (dir)')
            # Notify the master to create the directory (and any missing
            # parents) so it is propagated to other slaves.  The sentinel
            # upload is skipped by _handle_file_upload, so the directory
            # itself must be propagated via the dedicated /dirs endpoint.
            # Its mode travels with it (read at send time) and is the chmod
            # baseline: without one, the first IN_ATTRIB (`mkdir` then `chmod`)
            # is taken as a first observation and the mode never reaches the
            # master.
            mode = _dir_mode(src_path)
            if mode is None:
                return
            self._last_dir_mode[src_path] = mode
            self._start_operation(target=self._create_dir_on_master, args=(src_path,))
        elif not event.is_directory and not is_hidden_file(src_path):
            # The new entry may be the first content of a directory that still
            # carries the marker of a momentary emptiness (the directory is
            # created here before its files are downloaded or copied into it).
            from hsync_client.sync.sentinels import prune_parent_sentinel

            prune_parent_sentinel(src_path, label=ActionLabel.LOCAL_KEEP)
            if Path(src_path).is_symlink():
                # Symlink - skip if its target escapes the bucket (a
                # file-symlink to /etc/passwd must never be dereferenced and
                # exfiltrated). An in-bucket symlink is replicated
                # STRUCTURALLY: the (path, target) pair goes to the master,
                # never the target content. The symlink is created in one
                # atomic syscall, so no stability wait is needed.
                from hsync_common.models.symlink import Symlink
                from hsync_common.path_validation import is_safe_symlink_target

                try:
                    link = Symlink.get(src_path)
                except OSError:
                    link = None
                if link is not None and not is_safe_symlink_target(
                    src_path, link.target, runtime.CONFIG["LOCAL_BUCKET"]
                ):
                    log.warning(
                        f"{ActionLabel.SECURITY} Symlink target escapes bucket, "
                        f'not uploading: "{src_path}" -> "{link.target}"'
                    )
                    return
                # Symlink - upload structurally (single atomic op, no wait).
                if link is not None and runtime.CONFIG.get("TEMPORARY_ACTIVE"):
                    # A temporary share never transfers links or special
                    # entries: the receiving policy refuses them on every path.
                    log.info(
                        f"{ActionLabel.SKIP} Symlink not shared in a temporary session: "
                        f'"{src_path}"'
                    )
                elif link is not None:
                    from hsync_client.transfer.symlink import upload_symlink

                    self._start_operation(
                        target=upload_symlink,
                        args=(link,),
                    )
            else:
                # Files placed via an atomic rename from outside the watched
                # tree (e.g. file managers using `IN_MOVED_TO` without a
                # corresponding `IN_MOVED_FROM`, hard-links, `mv` from a
                # sibling directory, etc.) arrive already complete and will
                # not generate a subsequent on_closed / on_modified event.
                # Defer the upload for a short window so that, when the file
                # WAS opened for writing, on_closed (the reliable, fd-closed
                # trigger) can cancel this fallback and take precedence. If
                # no on_closed arrives (atomic rename / hard-link), the timer
                # fires and uploads the already-complete file. Empty files are
                # no exception: a file already inside a directory when its
                # watch is added is reported only by watchdog's simulated
                # IN_CREATE, so an empty one would get no other event at all.
                log.debug(f'{ActionLabel.LOCAL_CREATE} "{src_path}" (deferred to on_closed)')
                self._schedule_create_upload(src_path)

    def on_attrib(self, event: FileSystemEvent) -> None:
        """Handle a metadata-only event (watchdog >= 7 ``attrib``).

        A chmod or a touch raises ``IN_ATTRIB``, which watchdog 7 reports as a
        dedicated ``FileAttribEvent``/``DirAttribEvent``. The permission/touch
        classification below is already the correct handling for it, so route
        the event to ``on_modified`` instead of duplicating the branch.
        """
        self.on_modified(event)

    def on_modified(self, event: FileSystemEvent) -> None:
        """Handle file/directory modification events."""
        src_path = ensure_str_path(event.src_path)

        # Skip temp files (.part files used during downloads) and files we are
        # receiving from the master (no echo back).
        if self._ignore_watcher_paths(src_path):
            return

        if event.is_directory:
            if not is_hidden_dir(src_path):
                # Suppress the IN_ATTRIB burst of an inbound recursive delete:
                # inotify fires IN_ATTRIB on a directory whenever a child is
                # removed, so rmtree of a deep tree produces one spurious
                # directory modify per removed child.  A path equal to, or
                # under, a directory already cached as an inbound delete is
                # noise, not a permission change, and must not be propagated
                # to the master.
                if self.is_inbound_delete_echo(src_path):
                    return
                self._propagate_dir_permission_change(src_path)
            return

        if is_hidden_file(src_path):
            return

        written = event.event_type == "modified"
        if written:
            early_transfers().observe(src_path)

        # The polling fallback reports no close, so there a write is the trigger.
        if SUPPORTS_ON_CLOSED and not uses_polling_backend(self._watcher):
            # On inotify platforms content changes propagate via on_closed; a
            # chmod or a touch fires only IN_ATTRIB (no close). Inspect the mode
            # first (chmod -> permission-only upload), then the mtime (a
            # content-identical touch -> metadata-only PATCH); the master's
            # watcher then broadcasts the change to the other slaves.
            change = classify_stat_change(src_path, self._last_mode, self._last_mtime)
            if change == "mode":
                log.info(f'[PERMISSION] mode change: "{src_path}"')
                self._handle_file_upload(src_path)
                return
            # A write also moves the mtime, but on_closed owns that change, and
            # hashing here would read a growing file again at every write.
            if change == "mtime" and not written:
                file_obj = File.get(src_path)
                if file_obj is None:
                    return
                # Metadata-only propagation is for a content-identical touch: if
                # the bytes differ from the version the peers hold, the content
                # path (on_closed → upload) owns the change — pushing the
                # metadata here would advertise a version that never
                # corresponded to real content.
                from hsync_client.state.sync_state import get_base_hash

                if not content_unchanged(file_obj.sha256sum, get_base_hash(src_path)):
                    return
                if fold_metadata_touch(self._last_touch_ts, src_path):
                    log.debug(f'Fold repeated touch: "{src_path}"')
                    return
                log.info(touch_log_line(src_path, file_obj.size))
                self._propagate_metadata_change(src_path)
            return

        # A file-symlink created via a deferred path (e.g. atomic rename of a
        # symlink, or a symlink modified in place) is uploaded by
        # ``_handle_file_upload`` → ``upload_file``, which refuses targets
        # escaping the bucket. No extra guard needed here.
        now = time()
        last_time = self._last_modified.get(src_path, 0)
        if now - last_time < MODIFIED_DEBOUNCE_INTERVAL:
            return
        self._last_modified[src_path] = now

        # Without close events, on_modified is the fallback for file completion
        self._handle_file_upload(src_path)

    def _propagate_dir_permission_change(self, src_path: str) -> None:
        """Propagate a directory permission-only change to the master.

        A directory ``chmod`` fires only ``IN_ATTRIB`` (no close, no content);
        the master's watcher would never see it from this slave. On a mode
        change (after the first observation), the directory is pushed through
        the existing ``POST /dirs`` surface with its current permissions: the
        master applies the mode (owner-floor preserved) and its watcher
        re-broadcasts the change to the other slaves.
        """
        mode = _dir_mode(src_path)
        if mode is None:
            return
        prev = self._last_dir_mode.get(src_path)
        self._last_dir_mode[src_path] = mode
        if prev is None:
            return
        if prev == mode:
            return
        log.info(f'[PERMISSION] mode change: "{src_path}" (dir)')
        self._start_operation(target=self._create_dir_on_master, args=(src_path,))

    def _propagate_metadata_change(self, src_path: str) -> None:
        """Push a content-identical local ``touch`` to the master.

        Linux fires only IN_ATTRIB for a utime (no close), so the content path
        never sees it. The slave sends a metadata-only PATCH — the corrected
        mtime plus the effective vclock, or the **raw** mtime when no reference
        measured the clock — to the master's ``/files/permissions`` route; the
        master applies it and re-broadcasts to the other slaves. Inbound
        adoptions run while ``update_file`` holds the receiving mark, so they
        never echo back here.
        """
        if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
            return
        self._start_operation(target=self._send_metadata, args=(src_path,))

    def _send_metadata(self, src_path: str) -> bool:
        """Send the current metadata of *src_path*; ``False`` when it was deferred.

        The state is read here, not at event time, so a deferred change always
        carries the latest value, and is dropped when the content path took over
        (an edit in the meantime travels with its own mtime).
        """
        from requests import RequestException

        from hsync_client.state.sync_state import get_synced_hash
        from hsync_client.utils.http import http_patch
        from hsync_client.utils.paths import path_lock

        refusal = ""
        with path_lock(src_path):
            file_obj = File.get(src_path)
            if (
                file_obj is None
                or not file_obj.sha256sum
                or not content_unchanged(file_obj.sha256sum, get_synced_hash(src_path))
            ):
                self._settle_metadata(src_path)
                return True
            params = self._metadata_params(src_path, file_obj)
            if params is None:
                return True
            try:
                response = self._call_master_retrying(
                    http_patch, REST_FILES_PERMISSIONS_SUFFIX, params
                )
            except RequestException as exc:
                refusal = type(exc).__name__
            else:
                code = response.status_code
                if code >= 500 or code == 429:
                    refusal = f"HTTP {code}"
                elif code in (404, 409):
                    # The master holds no such file, or other content: the
                    # content sync decides, and its version carries the mtime.
                    log.info(f'Metadata change not applied by the master ({code}): "{src_path}"')
                elif code != 200:
                    log.warning(f'Metadata change refused by the master ({code}): "{src_path}"')
            if refusal:
                self._defer_metadata(src_path, file_obj.sha256sum, refusal)
                return False
        self._settle_metadata(src_path)
        return True

    def _metadata_params(self, src_path: str, file_obj: File) -> dict[str, str] | None:
        """Record the local touch and build its PATCH; None when it cannot be."""
        try:
            from hsync_client.state.sync_state import (
                flush,
                note_local_edit,
                resolve_upload_version_fields,
            )

            rel = self._rel_in_bucket(src_path)
            # No ``touch`` mint here: the master applies the value below and its
            # own watcher re-broadcasts the ``modified`` event, minting the
            # master's version when it observes the change. A local mint would
            # only leave this replica causally ahead of that record.
            note_local_edit(src_path, file_obj.sha256sum or "")
            flush()
            vclock_json, version_id, corrected_mtime = resolve_upload_version_fields(file_obj)
        except Exception as e:  # pragma: no cover - bookkeeping must never break propagation
            log.debug(f"Could not self-record metadata edit for {src_path}: {e}")
            return None

        params = self._master_params(
            filename=rel,
            permissions=file_obj.permissions or "",
            # The master may hold other bytes by the time a deferred change
            # lands: this mtime belongs to these ones only.
            expected_sha256=file_obj.sha256sum or "",
        )
        if corrected_mtime > 0:
            params["mtime"] = str(corrected_mtime)
        else:
            # No measured clock: send the raw on-disk mtime so the master can
            # still apply the touch (the corrected ``mtime`` param would be
            # interpreted as an ADR-0023 corrected value).
            try:
                raw_mtime = int(os.stat(src_path).st_mtime)
            except OSError:
                raw_mtime = 0
            if raw_mtime > 0:
                params["raw_mtime"] = str(raw_mtime)
        if vclock_json and vclock_json != "{}":
            params["vclock"] = vclock_json
        if version_id:
            params["version_id"] = version_id
        return params

    def _defer_metadata(self, src_path: str, sha256sum: str, reason: str) -> None:
        """Keep a touch the master could not take, and re-send it later.

        The change is minted in the state store, which survives a restart: this
        replica then dominates causally, so whichever comes first (the timer, a
        reconnect, a resync) pushes the value. Without the mint a host with no
        measured clock ties with the master and the greater mtime wins, which
        would revert a touch into the past.
        """
        from hsync_client.state.sync_state import flush, note_local_edit

        with self._metadata_lock:
            pending = self._deferred_metadata
            known = pending is not None and src_path in pending
            if pending is not None:
                pending.add(src_path)
                self._arm_metadata_timer()
        if known:
            log.debug(f'Metadata change still not sent ({reason}): "{src_path}"')
            return
        log.warning(f'Metadata change not sent yet ({reason}), will retry: "{src_path}"')
        note_local_edit(src_path, sha256sum, touch=True)
        flush()

    def _settle_metadata(self, src_path: str) -> None:
        """Forget a deferred touch: it was sent, or it no longer applies."""
        with self._metadata_lock:
            if self._deferred_metadata is not None:
                self._deferred_metadata.discard(src_path)

    def _arm_metadata_timer(self) -> None:
        """Schedule the next re-send (``_metadata_lock`` held)."""
        if self._metadata_timer is None:
            self._metadata_timer = threading.Timer(
                METADATA_RETRY_INTERVAL_S,
                self._start_operation,
                args=(self._resend_deferred_metadata,),
            )
            self._metadata_timer.daemon = True
            self._metadata_timer.start()

    def _resend_deferred_metadata(self) -> None:
        """Re-send the deferred touches one by one, up to the first new refusal.

        Stopping there spares a master that is still shedding load; the refusal
        has already armed the next round.
        """
        with self._metadata_lock:
            self._metadata_timer = None
            pending = sorted(self._deferred_metadata or ())
        for src_path in pending:
            if self._deferred_metadata is None or not self._send_metadata(src_path):
                return

    def cancel_metadata_retries(self) -> None:
        """Stop re-sending (session end): the next session's sync takes over."""
        with self._metadata_lock:
            self._deferred_metadata = None
            timer, self._metadata_timer = self._metadata_timer, None
        if timer is not None:
            timer.cancel()

    def on_closed(self, event: FileSystemEvent) -> None:
        """Handle file close events (Linux only)."""
        if not SUPPORTS_ON_CLOSED:
            return

        src_path = ensure_str_path(event.src_path)

        # Skip temp files (.part files used during downloads) and files we are
        # receiving from the master (no echo back).
        if self._ignore_watcher_paths(src_path):
            return

        if event.is_directory or is_hidden_file(src_path):
            return

        # Cancel any on_created-deferred upload for this path: on_closed is
        # the reliable trigger (fd closed → content complete) and takes
        # precedence, using the fast stability re-check. If the deferred
        # timer already fired its upload is in flight; the stability check
        # converges both on the final content (redundant, not data-losing).
        self._cancel_create_upload(src_path)
        self._handle_file_upload(src_path, from_closed=True)

    def _schedule_create_upload(self, src_path: str) -> None:
        """Defer an ``on_created`` upload so a later ``on_closed`` can win.

        ``on_closed`` (``IN_CLOSE_WRITE``) is the reliable trigger — the
        writer fd is closed so the content is guaranteed complete, and it
        uses the fast stability re-check. By deferring for a short window we
        let ``on_closed`` cancel this fallback and take over. If
        ``on_closed`` never arrives (atomic rename from outside the watch
        tree, hard-link, ``mv`` from a sibling directory — no writer fd to
        close), the timer fires and uploads the already-complete file via
        the conservative stability poll.
        """
        with self._pending_create_timers_lock:
            # Replace any prior pending timer for this path (rapid
            # create/create) so only the latest creation uploads.
            prior = self._pending_create_timers.pop(src_path, None)
            if prior is not None:
                prior.cancel()
            timer = threading.Timer(
                CREATE_UPLOAD_DEFER_S,
                self._handle_file_upload,
                args=(src_path,),
            )
            timer.daemon = True
            timer.name = f"create-upload-{src_path}"
            self._pending_create_timers[src_path] = timer
            to_start = timer
        to_start.start()

    def _cancel_create_upload(self, src_path: str) -> None:
        """Cancel a pending ``on_created``-deferred upload for *src_path*.

        Called from ``on_closed`` (the reliable trigger takes precedence) and
        from ``on_deleted`` / ``on_moved(src)`` (the file no longer exists at
        that path). If the timer already fired its upload is in flight and
        cannot be stopped, which is acceptable: the stability check converges
        both the fallback and the close-triggered upload on the final content.
        """
        with self._pending_create_timers_lock:
            timer = self._pending_create_timers.pop(src_path, None)
        if timer is not None:
            timer.cancel()

    def cancel_all_create_timers(self) -> None:
        """Cancel every pending ``on_created``-deferred upload (e.g. shutdown)."""
        with self._pending_create_timers_lock:
            timers = list(self._pending_create_timers.values())
            self._pending_create_timers.clear()
        for timer in timers:
            timer.cancel()

    def _handle_file_upload(self, src_path: str, from_closed: bool = False) -> None:
        """Handle a file modification - upload to master.

        ``from_closed`` is forwarded to :meth:`_upload_to_master` so an
        ``on_closed`` (``IN_CLOSE_WRITE``) trigger uses the fast re-check.
        """
        if not Path(src_path).exists():
            return

        # .hsynckeep is a per-peer local sentinel: the periodic reconcile
        # already excludes it from sync actions in both directions, so the
        # event-driven upload path must too. Each peer maintains its own
        # sentinels (ensure_hsynckeep_files / _ensure_sentinel*), and the
        # directory itself is propagated by the directory event — uploading
        # the sentinel only produces a 0-byte [UPLOAD] line and a broadcast
        # round-trip.
        if Path(src_path).name == HSYNCKEEP_FILENAME:
            log.debug(f'Skip sentinel upload: "{src_path}"')
            return

        invalidate_sha256_cache(src_path)
        early = early_transfers()
        if not from_closed and early.defer(src_path, self._resume_early(src_path)):
            return
        early.note_closed(src_path)
        file_obj = File.get(src_path)
        if file_obj:
            if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
                self._inventory_observer.upsert(file_obj)
                return
            from hsync_client.transfer.common import is_temporary_conflict_suppressed

            if is_temporary_conflict_suppressed(file_obj):
                log.info(
                    f"{ActionLabel.CONFLICT} {ActionLabel.SKIP} Receive-only host kept a "
                    f'different version of "{src_path}"; change the local file to submit again'
                )
                return
            # One upload per path (coalesced), off the watcher thread. The
            # scheduler tracks the future so ``wait_pending`` can scale its
            # timeout by the bytes still in flight.
            self._start_upload(file_obj, from_closed=from_closed)

    def _resume_early(self, path: str) -> Callable[[bool], None]:
        """The upload trigger an early-transfer session repeats for *path*."""
        return lambda stable: self._handle_file_upload(path, from_closed=stable)

    def _ensure_sentinel(self, dir_path: str) -> None:
        """Create a ``.hsynckeep`` sentinel in *dir_path* if it is empty.

        The sentinel is the only record of an empty directory: it is what the
        peers' verdict matches and what keeps the directory from being pruned.
        The watcher skips uploading it, so it must be announced in the inventory
        here — until the next full sync cycle the peers would otherwise have no
        evidence the directory exists and keep reporting it as pending.
        """
        from hsync_client.sync.sentinels import ensure_sentinel

        ensure_sentinel(dir_path, label=ActionLabel.LOCAL_KEEP)
        self._publish_sentinel(dir_path)

    def settle_inbound_dir(self, dir_path: str) -> None:
        """Settle a directory this slave materialised for an inbound event.

        Runs on the apply path (``sync.event_dispatch``) instead of the watcher:
        the mkdir's ``created`` event is consumed as an echo whenever it lands
        before the apply releases ``mark_receiving``, and ``on_created`` returns
        before any housekeeping. The marker is what the peers' empty-directory
        verdict matches, so without it the folder reads "To sync" on every peer
        until the resync interval (minutes) repairs the gap.

        The apply also reports a directory it skipped because its path exceeds
        the platform limit (``update_dir`` returns the ``Dir`` without creating
        it): only a directory that exists gets a marker and a verdict.
        """
        if not os.path.isdir(dir_path):
            return
        from hsync_client.sync.sentinels import prune_parent_sentinel

        # A new subdirectory is content for its parent, exactly as a file is: a
        # marker the parent still carries from a momentary emptiness is stale.
        prune_parent_sentinel(dir_path, label=ActionLabel.LOCAL_KEEP)
        self._ensure_sentinel(dir_path)
        emit_event(UiEventName.dir_status, path=dir_path, state="synced")

    def _publish_sentinel(self, dir_path: str) -> None:
        """Put *dir_path*'s sentinel in the inventory snapshot right away."""
        sentinel = Path(dir_path) / HSYNCKEEP_FILENAME
        if not sentinel.exists():
            return
        file_obj = File.get(str(sentinel))
        if file_obj:
            self._inventory_observer.upsert(file_obj)

    def _reset_path_tracking(self, path: str) -> None:
        """Cancel a deferred create-upload and drop cached mode/mtime for *path*.

        Shared by ``on_deleted``/``on_moved``: a path that disappears or moves
        away must not leave a stale deferred-upload timer or a stale mode/mtime
        baseline behind.
        """
        self._cancel_create_upload(path)
        self._last_mode.pop(path, None)
        self._last_mtime.pop(path, None)
        self._last_touch_ts.pop(path, None)
        self._last_dir_mode.pop(path, None)

    def on_deleted(self, event: FileSystemEvent) -> None:
        """Handle file/directory deletion events."""
        src_path = ensure_str_path(event.src_path)

        # The file no longer exists: cancel any on_created-deferred upload so
        # a stale timer does not try to upload a deleted file.
        self._reset_path_tracking(src_path)

        # Skip temp files and the echo of an inbound receiving write.
        if self._ignore_watcher_paths(src_path):
            return

        if not event.is_directory and Path(src_path).name == HSYNCKEEP_FILENAME:
            # The marker is per-device housekeeping: the inventory must stop
            # advertising it (this node pruned it, or the user removed it), but
            # the master must never be asked to delete its own — on the serving
            # side that also removes the now-empty directory.
            self._inventory_observer.remove_file(src_path)
            log.debug(f'Skip sentinel delete: "{src_path}"')
            return

        # Skip the echo of an inbound recursive delete: `apply_inbound_event`
        # marks only the tree root (target of `rmtree`), so the slave's own
        # watcher still fires `deleted` per descendant. Sending them back to
        # the master is redundant noise (the master already deleted the whole
        # tree; each request would just 404 as benign).
        if self.is_inbound_delete_echo(src_path):
            log.debug(f'Delete echo of inbound recursive delete skipped: "{src_path}"')
            return

        # Skip hidden files/dirs
        if event.is_directory and is_hidden_dir(src_path):
            return
        if not event.is_directory and is_hidden_file(src_path):
            return

        early_transfers().deleted(src_path, is_directory=event.is_directory)
        if event.is_directory:
            self._inventory_observer.remove_prefix(src_path)
        else:
            self._inventory_observer.remove_file(src_path)

        # Skip in download-only mode (don't propagate local deletions)
        if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
            return

        # Skip when the policy keeps deletions. INFO (not DEBUG): the master keeps
        # its copy, so this line is the only trace of why nothing propagated.
        if deletions_are_kept(runtime.CONFIG):
            log.info(f'{ActionLabel.LOCAL_DEL_KEPT} "{src_path}" (deletion policy: keep)')
            return

        # Causal tombstone (ADR-0003): the deletion must survive locally even
        # when the master is unreachable. The DELETE below is best-effort, but
        # the marker guarantees the next reconciliation recognises the deletion
        # instead of resurrecting the file from the master's listing.
        if not event.is_directory:
            _record_deletion_marker(src_path)

        # Buffer instead of notifying immediately: the sibling descendant events
        # (and the directory event itself) arrive within the coalescing window
        # and fold into a single recursive DELETE.
        self._deletes.add(src_path, event.is_directory)

    def _handle_hidden_move(self, src_path: str, dest_path: str, event) -> bool:
        """Apply the hidden/visible rename rules; True when the move is handled.

        Both hidden → ignore; hidden→visible → creation; visible→hidden →
        deletion (with the causal tombstone unless deletions are kept).
        """
        if event.is_directory:
            src_hidden = is_hidden_dir(src_path)
            dest_hidden = is_hidden_dir(dest_path)
        else:
            src_hidden = is_hidden_file(src_path)
            dest_hidden = is_hidden_file(dest_path)
        if src_hidden and dest_hidden:
            return True
        if src_hidden and not dest_hidden:
            # Hidden to visible: treat as creation.
            if event.is_directory:
                from hsync_client.sync.listings import get_files_local

                self._inventory_observer.replace_snapshot(get_files_local())
            if not event.is_directory and Path(dest_path).exists():
                invalidate_sha256_cache(dest_path)
                file_obj = File.get(dest_path)
                if file_obj:
                    self._inventory_observer.upsert(file_obj)
                    if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
                        return True
                    self._start_upload(file_obj)
            return True
        if not src_hidden and dest_hidden:
            # Visible to hidden: treat as deletion.
            if event.is_directory:
                self._inventory_observer.remove_prefix(src_path)
            else:
                self._inventory_observer.remove_file(src_path)
            if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
                return True
            if not deletions_are_kept(runtime.CONFIG):
                # Causal tombstone (ADR-0003): a hide/move-away is a local deletion
                # and must survive locally even when the master is unreachable.
                if not event.is_directory:
                    _record_deletion_marker(src_path)
                self._start_operation(
                    target=self._delete_on_master,
                    args=(src_path, event.is_directory),
                )
            return True
        return False

    def on_moved(self, event: DirMovedEvent | FileMovedEvent) -> None:
        """Handle file/directory move/rename events."""
        src_path = ensure_str_path(event.src_path)
        dest_path = ensure_str_path(getattr(event, "dest_path", None))

        if not dest_path:
            # A move whose other end is outside the watched tree (the OS trash,
            # another folder, another volume) vacates this path. The full-event
            # inotify emitter reports it with an empty destination; propagate it
            # as a deletion so the causal tombstone is recorded and the master
            # removes its copy. The master and remote handlers already do this.
            if src_path:
                self.on_deleted(
                    DirDeletedEvent(src_path) if event.is_directory else FileDeletedEvent(src_path)
                )
            return
        if not src_path:
            # A move into the tree from outside arrives complete (there is no
            # close-write event): treat it as a creation, mirroring the base
            # handler. Files get the deferred upload; directories get the
            # sentinel and the /dirs notification.
            self.on_created(
                DirCreatedEvent(dest_path) if event.is_directory else FileCreatedEvent(dest_path)
            )
            return

        # The file moved away from src_path: cancel any on_created-deferred
        # upload for it so a stale timer does not upload a moved file.
        self._reset_path_tracking(src_path)
        # The destination is a fresh path: reset any mode tracking so the
        # first event for it records the current mode instead of comparing
        # against the stale one from the source.
        self._reset_path_tracking(dest_path)

        # Skip temp files and the echo of an inbound receiving write (both ends).
        if self._ignore_watcher_paths(src_path, dest_path):
            return

        # The peer does not have a file whose session is still open: the commit
        # names its final path, so there is nothing to rename there.
        kept = early_transfers().moved(
            src_path,
            dest_path,
            is_directory=event.is_directory,
            resume=self._resume_early,
        )

        # Hidden vs visible transitions are handled as create/delete/ignore.
        if self._handle_hidden_move(src_path, dest_path, event):
            return

        if event.is_directory:
            self._inventory_observer.rename_prefix(src_path, dest_path)
        else:
            self._inventory_observer.rename_file(src_path, dest_path)
        if kept:
            return

        # Inventory tracks local state even when this direction does not push
        # local renames to the master.
        if runtime.CONFIG.get("SYNC_DIRECTION") == "download-only":
            return

        # Normal rename - use PATCH endpoint, unless this rename is redundant:
        # - the echo of an inbound `renamed` event we just applied locally
        #   (the master already performed the rename), or
        # - a child of a directory rename this slave just sent (the single
        #   PATCH of the directory already renamed the whole tree on the
        #   master, so the child PATCH would 404).
        # `is_inbound_rename_echo` / `is_outbound_dir_descendant` cover both
        # the exact pair and descendants (same `/`-suffix guard).
        if self.is_inbound_rename_echo(src_path, dest_path) or self.is_outbound_dir_descendant(
            src_path, dest_path
        ):
            own_cid = runtime.CONFIG.get("CID")
            log.debug(
                f'{ActionLabel.LOCAL_RENAME} "{src_path}" -> "{dest_path}"'
                f"{cid_suffix(own_cid)} (redundant rename, skipped)"
            )
            return

        # Record a directory rename before sending its PATCH: the watchdog
        # will also emit an `on_moved` for each child, which a single PATCH on
        # the master already covers (renaming the whole tree). This lets those
        # child events be skipped above as redundant instead of 404-ing.
        if event.is_directory:
            self._record_outbound_dir_rename(src_path, dest_path)

        self._start_operation(
            target=self._rename_on_master,
            args=(src_path, dest_path),
        )
