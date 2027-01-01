# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Unified inbound event application for HSYNC Client.

Both Remote sync (events from the central server) and P2P slave mode
(events from the master) need to apply the same set of file system
operations — add/modify a file or directory, rename, delete, recreate a
symlink — in response to events received over a WebSocket. This module
factors that logic out so each transport only needs to provide a small
``EventDispatchContext`` describing its peculiarities (optional
echo-suppression callbacks, fallback policy when a rename
source is missing, symlink handling strategy).

Blocking I/O runs on a worker thread via ``asyncio.to_thread``; scheduling,
per-path ordering and bounded concurrency of the applied events live in
:mod:`hsync_client.sync.inbound_queue`.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from os import readlink
from os.path import samefile
from pathlib import Path
from shutil import rmtree

from hsync_common.deletions import covered_by_tree_delete
from hsync_common.ignore import should_skip
from hsync_common.labels import resolve_label
from hsync_common.models.dir import Dir
from hsync_common.models.event import EventName
from hsync_common.models.file import File
from hsync_common.models.symlink import Symlink
from hsync_common.models.tombstone import relpath_in_bucket, tombstone_key
from hsync_common.path_validation import (
    is_safe_symlink_target,
    links_stay_confined,
    resolve_within,
    validate_remote_relpath,
    wire_relpaths,
)
from hsync_common.permissions import same_shared_permissions
from hsync_common.symlink_fs import SymlinkResult
from loguru import logger as log

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.config.model import CONFIG, deletions_are_kept
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p.sources import P2PSourceResolver
from hsync_client.state import sync_state
from hsync_client.state.lineage import (
    record_deletions,
    record_dir_rename,
    record_rename,
)
from hsync_client.sync.deletion_guard import live_batch_held
from hsync_client.sync.inbound_echo import InboundEchoes
from hsync_client.sync.paths import _in_subdir_rel, _parse_advertised_version
from hsync_client.sync.trash import delete_local_file, delete_local_tree, store_for_local_bucket
from hsync_client.sync.tree_delete import holds_unsent_edit, remove_listed_tree
from hsync_client.sync.update import materialize_symlink_preserving, update_dir, update_file
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.utils.cid import cid_suffix
from hsync_client.utils.fs_ops import (
    remove_with_retry,
    replace_with_retry,
)
from hsync_client.utils.paths import (
    make_dirs_recorded,
    path_lock,
    path_present,
    safe_rmdir_if_empty,
)


def _remove_locked(filepath: str, ctx: EventDispatchContext, deleted_hash: object = None) -> bool:
    """Park the bytes of *filepath*, then remove it, under its per-path lock.

    Re-checks existence inside the lock so a concurrent transfer that just
    (re)wrote the same path is not torn by the delete. A dangling symlink is
    a real directory entry and is removed too. The bytes go to the device-local
    trash first (ADR-0056): a deletion applied from an inbound event must stay as
    recoverable as one the periodic cycle applies.

    Returns:
        False when the file holds an edit no peer has: it is kept, and the next
        reconcile uploads it (add-wins, ADR-0003).
    """
    with path_lock(filepath):
        if path_present(filepath):
            if holds_unsent_edit(filepath, deleted_hash):
                log.info(f'{_tag("SKIP")} Not deleting "{filepath}": it has unsent changes')
                return False
            if ctx.echoes is not None:
                ctx.echoes.record_delete(filepath, is_directory=False)
            delete_local_file(store_for_local_bucket(CONFIG), filepath)
            record_deletions([filepath], tracked_only=True)
    return True


def _remove_tree(root: str, listed: list[File] | None, ctx: EventDispatchContext) -> bool:
    """Apply a recursive deletion to the tree at *root*, parking files (ADR-0056).

    Returns:
        False when something the deletion does not cover stays behind.
    """

    def remove_file(path: str, deleted_hash: str | None) -> bool:
        removed = _remove_locked(path, ctx, deleted_hash)
        if removed:
            ctx.inventory_observer.remove_file(path)
        return removed

    def remove_whole(covered: list[str]) -> None:
        if ctx.echoes is not None:
            ctx.echoes.record_delete(root, is_directory=True)
        delete_local_tree(store_for_local_bucket(CONFIG), root)
        rmtree(root)
        record_deletions(covered, tracked_only=True)

    return remove_listed_tree(
        root, listed, CONFIG["LOCAL_BUCKET"], remove_file=remove_file, remove_whole=remove_whole
    )


class _DirDedup:
    """Per-connection cache suppressing duplicate no-op directory events.

    Maps ``absolute dir path -> permissions`` for inbound directory events
    that were already applied without change. ``mkdir`` on a peer produces a
    burst of near-identical ``added``/``modified`` directory events (inotify
    fires several ``IN_ATTRIB`` per operation); each would otherwise be
    re-logged and re-emitted as a fresh change. Thread-safe because the
    dispatch loop and ``asyncio.to_thread`` workers can touch it concurrently.
    """

    _MAX_ENTRIES = 10_000

    def __init__(self) -> None:
        self._seen: dict[str, str | None] = {}
        self._lock = threading.Lock()

    def is_duplicate(self, path: str, permissions: str | None) -> bool:
        """Return True if *path* was already applied with these *permissions*."""
        with self._lock:
            return self._seen.get(path, _MISSING) == permissions

    def record(self, path: str, permissions: str | None) -> None:
        """Remember *path* as applied with *permissions* (evicting oldest at cap)."""
        with self._lock:
            if path not in self._seen and len(self._seen) >= self._MAX_ENTRIES:
                self._seen.pop(next(iter(self._seen)), None)
            self._seen[path] = permissions

    def forget(self, path: str) -> None:
        """Drop *path* (delete/rename) so a later re-create is applied fresh."""
        with self._lock:
            self._seen.pop(path, None)


#: Sentinel distinct from any real permissions value (including ``None``).
_MISSING = object()

_ADD_OR_MODIFY_EVENTS = frozenset((EventName.added.value, EventName.modified.value))


@dataclass(frozen=True)
class EventDispatchContext:
    """Per-transport behaviour for inbound event application.

    Attributes:
        mark_receiving: Optional callback invoked before a local write
            to suppress the self-induced watchdog event.
        unmark_receiving: Optional callback invoked after a local write
            to release the suppression.
        echoes: Optional record of the renames and deletions about to be applied,
            so the transport's own watcher can recognise the events they cause
            (``hsync_client/sync/inbound_echo.py``).
        record_inbound_dir: Optional callback invoked with the confined
            absolute path of every directory this node *materialised* on behalf
            of an inbound event. The watcher's ``created`` event for that mkdir
            lands after the apply returned, so without this record the applying
            peer would announce the peer's own directory back to it as a local
            create (and, for a stale event, ratify a resurrection).
        record_inbound_dir_mode: Optional callback invoked with the confined
            absolute path of every directory an inbound event created or
            re-moded, while the echo mark still holds, so the node's chmod
            detection takes the applied mode as its baseline.
        settle_inbound_dir: Optional callback invoked with the confined absolute
            path of every directory this node *created* for an inbound event, to
            run the transport's local housekeeping for it (the empty-directory
            sentinel with its inventory announcement, and the folder verdict).
            The mkdir's own watcher event can be consumed as an echo while the
            mark above still holds, so the marker cannot depend on it: the peers'
            empty-directory verdict matches that sentinel, and the periodic
            rescan that would repair the gap runs on the resync interval.
        recover_on_missing_rename_src: If ``True`` and a rename's source
            does not exist locally, the destination is materialised
            (downloaded or resynced) instead of being silently dropped.
        dir_dedup: Mutable per-connection cache of ``dir path -> permissions``
            for inbound directory events already applied without change, so a
            duplicate ``added``/``modified`` burst for the same directory
            (inotify fires several ``IN_ATTRIB`` per mkdir) is not re-logged
            and re-emitted as if it were a fresh change. ``None`` disables the
            dedup (each event is applied and logged). The default factory
            provides a shared cache per context instance.
    """

    mark_receiving: Callable[[str], None] | None = None
    unmark_receiving: Callable[[str], None] | None = None
    echoes: InboundEchoes | None = None
    record_inbound_dir: Callable[[str], None] | None = None
    record_inbound_dir_mode: Callable[[str], None] | None = None
    settle_inbound_dir: Callable[[str], None] | None = None
    recover_on_missing_rename_src: bool = False
    dir_dedup: _DirDedup | None = field(default_factory=lambda: _DirDedup())
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER
    source_resolver: P2PSourceResolver | None = None


def event_path_keys(event_data: dict) -> tuple[str, ...]:
    """Return every bucket-relative path an inbound event mutates.

    The per-path ordering of the applied mutations is keyed on this: a rename
    touches two paths (source and destination), every other event one. Paths go
    through ``wire_relpaths``, the same payload reader the dispatcher validates
    with, so a rename whose destination is missing yields just its source and an
    unparseable event yields nothing — it is rejected before touching the
    filesystem, so running it unsequenced is harmless.
    """
    keys: list[str] = []
    for payload in (event_data.get("src"), event_data.get("dst")):
        if isinstance(payload, dict):
            keys.extend(wire_relpaths(payload))
    return tuple(dict.fromkeys(keys))


#: Prefix for every inbound-dispatch label: the event is always caused by a
#: remote peer (the master for a P2P slave, the central server in remote
#: mode), so the origin prefix is constant for this whole module.
INBOUND_PREFIX = "REMOTE "


def _tag(name: str) -> str:
    """Format an inbound-dispatch log tag (e.g. ``[REMOTE RENAME]``).

    Thin wrapper over :func:`hsync_common.labels.resolve_label`, which resolves
    the label through :class:`ActionLabel` so the colorization system in
    ``hsync_common.labels`` can match it. Shared with the watchdog handlers
    via ``BaseFileEventHandler._label`` to keep the two transports in sync.
    """
    return resolve_label(INBOUND_PREFIX, name)


def _confined_local(
    rel: object,
    event_name: object,
    *,
    resolve_final: bool = True,
) -> str | None:
    """Resolve a wire path inside ``LOCAL_BUCKET``, rejecting symlink escapes.

    The inbound gate validates paths lexically, but lexical safety cannot stop
    a symlink *inside* the bucket from redirecting the operation outside it
    (e.g. the bucket legitimately contains ``docs -> /home/user`` and a
    hostile peer sends ``deleted`` for ``docs/passwd``). Returns the confined
    absolute path, or ``None`` after logging/emitting the rejection.

    With *resolve_final=False* the final component is not dereferenced: used
    by delete/rename so the operation acts on the LINK entry itself (a
    dangling link must be removable), never on its target.
    """
    bucket = CONFIG.get("LOCAL_BUCKET", "")
    local = (
        resolve_within(bucket, rel, resolve_final=resolve_final)
        if isinstance(rel, str) and bucket
        else None
    )
    if local is None:
        _reject_unsafe(event_name, rel if isinstance(rel, str) else None)
    return local


def _reject_unsafe(event_name: object, rel: str | None) -> None:
    """Log and surface the rejection of an unsafe remote-supplied path."""
    log.warning(f"{_tag('SECURITY')} Rejected unsafe {event_name} path: {rel!r}")
    emit_event(
        UiEventName.security_rejected,
        op=str(event_name),
        path=rel or "",
        message="unsafe remote path rejected",
    )


def _mark(ctx: EventDispatchContext, path: str) -> None:
    if ctx.mark_receiving:
        ctx.mark_receiving(path)


def _unmark(ctx: EventDispatchContext, path: str) -> None:
    if ctx.unmark_receiving:
        ctx.unmark_receiving(path)


async def _update_file_with_echo(ctx: EventDispatchContext, src: dict, target: str | None) -> None:
    """Run ``update_file`` with echo-suppression bracketing and thread offload.

    The landed file is content for its directory, so a ``.hsynckeep`` the
    directory still carries from a momentary emptiness is pruned afterwards: the
    echo mark suppresses the watcher's own prune.
    """
    if target:
        _mark(ctx, target)
    try:
        await asyncio.to_thread(
            update_file,
            src,
            inventory_observer=ctx.inventory_observer,
            source_resolver=ctx.source_resolver,
        )
    finally:
        if target:
            _unmark(ctx, target)
    if not target:
        return
    # The file is content for its directory: a marker a momentary emptiness left
    # there (the directory is materialised before its files) is stale. The echo
    # mark above suppresses the watcher's own prune, so run it here — one stat
    # when the directory carries no marker. Without a mark the watcher still
    # prunes it, and the transport installs none.
    from hsync_client.sync.sentinels import prune_parent_sentinel

    prune_parent_sentinel(target)


def _in_scope(payload: object) -> bool:
    """Whether a payload names a path this node syncs.

    A path outside ``--subdir`` or excluded by the ignore rules is never
    downloaded, overwritten or deleted on behalf of a peer.
    """
    if not isinstance(payload, dict):
        return False
    filter_path = CONFIG.get("FILTER_PATH")
    is_dir = "path" in payload
    return any(
        (not filter_path or _in_subdir_rel(rel, filter_path))
        and not should_skip(rel, is_dir=is_dir)
        for rel in wire_relpaths(payload)
    )


async def _handle_scope(src, dst, event_name, ctx: EventDispatchContext, origin_cid) -> bool:
    """Apply the sync scope to a live event; True when handled here.

    The listing is filtered, but the peer can still push events for paths outside
    the scope. They are ignored, and a rename crossing the boundary is a delete
    (the entry left the scope) or an add (it entered it).
    """
    src_in = _in_scope(src)
    if event_name != EventName.renamed.value:
        return not src_in
    dst_in = _in_scope(dst)
    if src_in and dst_in:
        return False
    if src_in:
        await _apply_delete(src, ctx, origin_cid, whole_tree=True)
    elif dst_in and isinstance(dst, dict):
        await _apply_add_or_modify(dst, ctx, EventName.added.value, origin_cid)
    return True


async def apply_inbound_event(event_data: dict, ctx: EventDispatchContext) -> None:
    """Apply an event received from a remote peer (central server or P2P master).

    Performs CID-based echo suppression and upload-only filtering, then
    dispatches to the appropriate per-action helper. Unknown event names
    are silently ignored (caller-side validation is expected).
    """
    event_name = event_data.get("name")
    src = event_data.get("src")
    dst = event_data.get("dst")
    origin_cid = event_data.get("cid")

    own_cid = CONFIG.get("CID")
    if own_cid and origin_cid == own_cid:
        log.debug(f"{_tag('ECHO')} Ignoring own event: {event_name}")
        return

    if CONFIG.get("SYNC_DIRECTION") == "upload-only":
        log.debug("Upload-only mode: remote-origin event ignored.")
        return

    if not src:
        log.warning("Event missing 'src' field")
        return

    # Paths arriving from a remote peer are untrusted input: reject
    # traversal, absolute paths, backslashes and internal engine artifacts
    # before any local filesystem operation is derived from them. This is the
    # single choke point covering remote mode (hostile server) and P2P slave
    # mode (hostile master) alike.
    for payload in (p for p in (src, dst) if isinstance(p, dict)):
        rels = wire_relpaths(payload)
        if not rels or any(validate_remote_relpath(rel) is None for rel in rels):
            _reject_unsafe(event_name, rels[0] if rels else None)
            return

    # A symlinked parent that leaves the bucket is refused before anything is
    # read, hashed or written through it.
    bucket = CONFIG.get("LOCAL_BUCKET")
    if bucket:
        for payload in (p for p in (src, dst) if isinstance(p, dict)):
            for rel in wire_relpaths(payload):
                if resolve_within(bucket, rel, resolve_final=False) is None:
                    _reject_unsafe(event_name, rel)
                    return

    if await _handle_scope(src, dst, event_name, ctx, origin_cid):
        return

    if event_name in _ADD_OR_MODIFY_EVENTS:
        await _apply_add_or_modify(src, ctx, event_name, origin_cid)
    elif event_name == EventName.renamed.value:
        await _apply_rename(src, dst, ctx, origin_cid)
    elif event_name == EventName.deleted.value:
        await _apply_delete(src, ctx, origin_cid)
    elif event_name == EventName.symlink.value:
        await _apply_symlink(src, ctx, origin_cid)


async def _apply_add_or_modify(
    src: dict, ctx: EventDispatchContext, event_name: object, origin_cid: object = None
) -> None:
    """Materialise an added/modified directory or file locally."""
    # A subtree the serving peer is removing right now is closed to
    # materialisation: an event landing inside it recreates content the caller
    # asked to delete, and the removal then fails with ENOTEMPTY (abandoned
    # half done). Checked here rather than in the dispatcher so every caller is
    # covered, including the `--subdir` branch that synthesises an add.
    inside = _path_inside_tree_delete(src)
    if inside:
        log.debug(f'{_tag("SKIP")} Inside an in-flight delete: "{inside}"')
        return
    if "path" in src:
        # Always resolve the absolute local path: it keys the dedup cache
        # consistently with the delete/rename invalidation (which uses the
        # confined absolute path), so a re-created directory is never wrongly
        # suppressed. ``target`` separately stays gated on mark_receiving.
        abs_local = _resolve_local_path(src, "path")
        target = abs_local if ctx.mark_receiving else None
        # Key on the absolute path so it matches the delete/rename
        # invalidation (which uses the confined absolute path); fall back
        # to the wire path only if resolution failed.
        path_key = abs_local or str(src.get("path") or "")
        permissions = src.get("permissions")
        # Snapshot BEFORE the apply so a converged no-op can be recognised
        # after update_dir: a directory that already exists with the same
        # permissions this event carries is NOT a change — it is the echo of
        # an inbound event looping back (typically the master broadcasting
        # the very directory this node asked it to create, when no P2P key
        # enables CID echo suppression). Presenting it as INFO + a transfer
        # UI event would fake an operation that never happened locally; it
        # degrades to DEBUG below (same pattern as the inbound-delete
        # benign echo). update_dir still runs first: it owns the security
        # confinement, so a rejected path returns None and never reaches
        # the classification.
        pre_dir = await asyncio.to_thread(
            Dir.get, str(src.get("path") or ""), CONFIG.get("LOCAL_BUCKET")
        )
        _mark(ctx, target) if target else None
        try:
            # Directories carry no content hash, so update_dir only ever
            # creates the directory or adjusts its permissions; log the
            # inbound create/modify explicitly so the slave's log shows the
            # directory event (the file branch is already covered by
            # download_file's [DOWNLOAD] line). The log is emitted only after
            # update_dir succeeds: a security-rejected path (symlink escape)
            # returns None and is logged by update_dir itself as [SECURITY],
            # so we must not pre-log it here as [CREATE]/[MODIFY] (misleading).
            #
            # Only `added` may materialise: a `modified` presupposes the
            # directory exists, so a stale one (the IN_ATTRIB burst a deletion
            # emits on every directory it empties) must not bring a removed
            # tree back.
            result = await asyncio.to_thread(
                update_dir, src, create=event_name == EventName.added.value
            )
            if result is not None and abs_local and ctx.record_inbound_dir_mode:
                # Inside the echo mark: the IN_ATTRIB the apply fired is read
                # after the unmark, and must find the applied mode as its
                # baseline instead of propagating it back as a local chmod.
                ctx.record_inbound_dir_mode(abs_local)
        finally:
            if target:
                _unmark(ctx, target)
        if result is not None and pre_dir is None and abs_local and ctx.record_inbound_dir:
            # The watcher's `created` for this mkdir lands after the apply
            # returned: record it so the creating peer's own directory is not
            # announced back to it as a local create.
            ctx.record_inbound_dir(abs_local)
        if result is not None and pre_dir is None and abs_local and ctx.settle_inbound_dir:
            # The mkdir's watcher event can also land *inside* the echo mark
            # released above, and that echo is dropped: the local housekeeping
            # (empty-directory sentinel, its inventory announcement and the
            # folder verdict) must not depend on an event that may never be
            # seen, or the folder stays pending on every peer until the rescan.
            ctx.settle_inbound_dir(abs_local)
        if result is not None:
            label = "CREATE" if event_name == EventName.added.value else "MODIFY"
            # Already-converged no-op: the directory existed before the apply
            # and either the event carries no permissions (nothing to adjust)
            # or the permissions it carries already match — the apply mutated
            # nothing. Log at DEBUG and record the path in the dedup cache so
            # a concurrent duplicate burst stays suppressed. A directory that
            # did NOT exist before is a real creation and stays INFO.
            if pre_dir is not None and (
                not permissions or same_shared_permissions(permissions, pre_dir.permissions or "")
            ):
                if ctx.dir_dedup is not None and path_key:
                    ctx.dir_dedup.record(path_key, permissions)
                log.debug(f'{_tag(label)} Already converged: "{path_key}"')
                # The peer announced a directory this node already holds, which is
                # proof the two sides agree on it: report the verdict so a folder
                # row left at the scan default ("Local") settles. ``update_dir``
                # cannot emit it (it only reports the mkdir it performs), so the
                # converged branch is the only apply path that can.
                if abs_local:
                    emit_event(UiEventName.dir_status, path=abs_local, state="synced")
                return
            # Suppress the duplicate added/modified burst a single mkdir
            # produces (the master's watcher emits several IN_ATTRIB-driven
            # events ~1ms apart for the same directory). Record *before*
            # acting so a sibling event dispatched concurrently is caught;
            # a genuine later change carries different permissions and is
            # never skipped. A security-rejected path (result is None) is
            # never recorded, so it is also never silenced.
            if ctx.dir_dedup is not None and path_key:
                if ctx.dir_dedup.is_duplicate(path_key, permissions):
                    log.debug(f'{_tag(label)} Duplicate directory event: "{path_key}"')
                    return
                ctx.dir_dedup.record(path_key, permissions)
            log.info(f'{_tag(label)} "{path_key}"{cid_suffix(origin_cid)}')
            emit_event(
                UiEventName.transfer,
                op="create" if label == "CREATE" else "modify",
                dir=target or "",
            )
    elif "filepath" in src:
        target = _resolve_local_path(src, "filepath") if ctx.mark_receiving else None
        await _update_file_with_echo(ctx, src, target)


def _path_inside_tree_delete(payload: dict) -> str | None:
    """Return the event's local path when it sits inside an in-flight delete."""
    target = _resolve_local_path(payload, "path" if "path" in payload else "filepath")
    return target if target and covered_by_tree_delete(target) else None


def _resolve_local_path(src: dict, key: str) -> str | None:
    """Return the LOCAL_BUCKET-prefixed path for ``src``, or ``None`` on failure."""
    bucket = CONFIG.get("LOCAL_BUCKET")
    if not bucket:
        return None
    if key == "path":
        return Dir.from_dict(src, bucket).path
    return File.from_dict(src, bucket, False).filepath


async def _apply_rename(
    src: dict, dst: dict | None, ctx: EventDispatchContext, origin_cid: object = None
) -> None:
    """Apply a rename event for either a directory or a file."""
    if not dst:
        log.warning("Rename event missing 'dst' field")
        return

    destination = _path_inside_tree_delete(dst)
    if destination:
        log.debug(f'{_tag("SKIP")} Rename into an in-flight delete: "{destination}"')
        return

    if "path" in src:
        src_local = _confined_local(src.get("path"), EventName.renamed.value)
        dst_local = _confined_local(dst.get("path"), EventName.renamed.value)
        if src_local is None or dst_local is None:
            return
        await _rename_path(
            src_local,
            dst_local,
            ctx,
            is_directory=True,
            recover=lambda: update_dir(dst),
            record=partial(record_dir_rename, confirmed=True),
            origin_cid=origin_cid,
        )
    elif "filepath" in src:
        src_local = _confined_local(
            src.get("filepath"), EventName.renamed.value, resolve_final=False
        )
        dst_local = _confined_local(dst.get("filepath"), EventName.renamed.value)
        if src_local is None or dst_local is None:
            return
        await _rename_path(
            src_local,
            dst_local,
            ctx,
            is_directory=False,
            recover=lambda: update_file(
                dst,
                inventory_observer=ctx.inventory_observer,
                source_resolver=ctx.source_resolver,
            ),
            record=partial(
                record_rename,
                confirmed=True,
                advertised=(
                    str(dst.get("sha256sum") or ""),
                    _parse_advertised_version(dst.get("version"))[0],
                ),
            ),
            origin_cid=origin_cid,
        )


def _ensure_parent_dir(path: str) -> None:
    """Create the parent directory of *path* if it does not exist."""
    parent = str(Path(path).parent)
    if parent and not Path(parent).exists():
        make_dirs_recorded(parent)


def _same_local_entry(a: str, b: str) -> bool:
    """Whether two existing paths are the same filesystem entry.

    A case-only rename addresses one file under two spellings, so the guard
    against clobbering an existing destination must not treat it as a
    collision.
    """
    try:
        return samefile(a, b)
    except OSError:
        return False


async def _rename_path(
    src_path: str | None,
    dst_path: str | None,
    ctx: EventDispatchContext,
    is_directory: bool,
    recover: Callable[[], object],
    record: Callable[[str, str], object],
    origin_cid: object = None,
) -> None:
    """Rename ``src_path`` to ``dst_path``, with optional recovery on missing source."""
    if not (src_path and dst_path):
        return
    # A renamed directory must not stay in the dedup cache under either its
    # old or new path: a later event for the destination (or a re-created
    # source) with unchanged permissions would be wrongly skipped. Forgetting
    # a file path is a harmless no-op (files are never recorded).
    if ctx.dir_dedup is not None:
        ctx.dir_dedup.forget(src_path)
        ctx.dir_dedup.forget(dst_path)
    _mark(ctx, src_path)
    _mark(ctx, dst_path)
    try:
        if path_present(src_path):
            if path_present(dst_path) and not _same_local_entry(src_path, dst_path):
                # The destination already holds local content. ``os.replace``
                # would clobber it silently; leaving the divergence to the
                # causal reconcile (the pre-change ``os.rename`` behaviour on
                # Windows) is the only non-destructive choice.
                log.warning(
                    f"{_tag('RENAME')} Destination already exists, leaving the "
                    f'overwrite to the reconcile: "{dst_path}"'
                )
                return
            if not links_stay_confined(Path(src_path), Path(dst_path), CONFIG["LOCAL_BUCKET"]):
                log.warning(
                    f"{_tag('SECURITY')} Refused rename: a link inside would resolve "
                    f'outside the bucket: "{src_path}" -> "{dst_path}"'
                )
                return
            log.info(f'{_tag("RENAME")} "{src_path}" -> "{dst_path}"{cid_suffix(origin_cid)}')
            _ensure_parent_dir(dst_path)
            if ctx.echoes is not None:
                ctx.echoes.record_rename(src_path, dst_path, is_directory)
            await asyncio.to_thread(replace_with_retry, src_path, dst_path)
            # Emit only after the rename is applied: consumers that observe the
            # filesystem (e.g. the desktop reading the destination mtime) must
            # see the file at its new path, not a transient missing state.
            emit_event(UiEventName.rename, src=src_path, dst=dst_path)
            await asyncio.to_thread(
                record,
                src_path,
                dst_path,
            )
            if is_directory:
                ctx.inventory_observer.rename_prefix(src_path, dst_path)
            else:
                ctx.inventory_observer.rename_file(src_path, dst_path)
        elif ctx.recover_on_missing_rename_src:
            log.warning(f'Cannot rename: "{src_path}" -> "{dst_path}"')
            log.warning(f'Not found: "{src_path}"')
            await asyncio.to_thread(recover)
    finally:
        _unmark(ctx, src_path)
        _unmark(ctx, dst_path)


def _deleted_files(src: dict) -> list[File] | None:
    """Return the descendants a directory deletion lists, or ``None`` if malformed."""
    try:
        return Dir.from_dict(src, str(CONFIG.get("LOCAL_BUCKET", ""))).files
    except ValueError:
        return None


def _inbound_tree_held(listed: list[File]) -> bool:
    """Whether the guard holds a peer's directory deletion (ADR-0015).

    It counts the listed files. The deletions stay pending as markers, which the
    next cycle judges against the same limits.
    """
    entries = {
        tombstone_key(str(file.filepath)): file.sha256sum or ""
        for file in listed
        if Path(str(file.filepath)).name != HSYNCKEEP_FILENAME
    }
    return live_batch_held(CONFIG, "local", entries, sync_state.tracked_count())


def _inbound_file_held(local: str, deleted_hash: object) -> bool:
    """Whether the guard holds a peer's deletion of one file (ADR-0015).

    A burst of single deletions counts like a batch. A file already gone costs
    nothing to delete, so it is not counted.
    """
    relpath = relpath_in_bucket(local, CONFIG["LOCAL_BUCKET"])
    if not relpath or Path(local).name == HSYNCKEEP_FILENAME or not path_present(local):
        return False
    entries = {tombstone_key(relpath): str(deleted_hash or sync_state.get_base_hash(local) or "")}
    return live_batch_held(CONFIG, "local", entries, sync_state.tracked_count())


async def _delete_directory(
    src: dict, ctx: EventDispatchContext, origin_cid: object, whole_tree: bool
) -> None:
    """Apply a directory deletion to what the sender listed."""
    local = _confined_local(src.get("path"), EventName.deleted.value)
    if local is None:
        return
    listed = None if whole_tree else _deleted_files(src)
    if listed is None and not whole_tree:
        _reject_unsafe(EventName.deleted.value, str(src.get("path")))
        return
    if listed and _inbound_tree_held(listed):
        return
    # A deleted directory must not stay in the dedup cache: re-creating it
    # later with the same permissions would be wrongly skipped as a no-op.
    if ctx.dir_dedup is not None:
        ctx.dir_dedup.forget(local)
    _mark(ctx, local)
    try:
        if path_present(local):
            log.info(f'{_tag("DELETE")} "{local}"{cid_suffix(origin_cid)}')
            if Path(local).is_symlink():
                # A symlinked directory arrives as a LINK entry: remove
                # the link, never descend into its target.
                if ctx.echoes is not None:
                    ctx.echoes.record_delete(local, is_directory=False)
                await asyncio.to_thread(remove_with_retry, local)
            elif not await asyncio.to_thread(_remove_tree, local, listed, ctx):
                return
            emit_event(UiEventName.transfer, op="delete", file=local)
        else:
            # The path is already absent locally: this is a benign echo
            # (the originator deleted it, or a peer's delete converged
            # after a local deletion, or the path never existed here).
            # Mirrors the master's "File already deleted" success branch
            # (p2p_server.py:_handle_delete) and the rename 404-echo
            # degradation (_rename_on_master): a WARNING here is noise
            # because there is nothing to act on; the periodic resync
            # catches genuine divergences.
            log.debug(f'{_tag("DELETE")} Already absent (benign echo): "{local}"')
    finally:
        _unmark(ctx, local)
    ctx.inventory_observer.remove_prefix(local)


async def _apply_delete(
    src: dict,
    ctx: EventDispatchContext,
    origin_cid: object = None,
    *,
    whole_tree: bool = False,
) -> None:
    """Apply a delete event for either a directory or a file.

    *whole_tree* is set for a directory that left the sync scope as a whole, so
    the event carries no list of descendants.
    """
    if deletions_are_kept(CONFIG):
        # INFO (not DEBUG): the peer keeps its copy, so this line is the only
        # trace of why the inbound deletion was discarded.
        kept_path = src.get("path") if "path" in src else src.get("filepath")
        log.info(
            f'{_tag("DEL KEPT")} "{kept_path}" (deletion policy: keep){cid_suffix(origin_cid)}'
        )
        return

    if "path" in src:
        await _delete_directory(src, ctx, origin_cid, whole_tree)
    elif "filepath" in src:
        local = _confined_local(src.get("filepath"), EventName.deleted.value, resolve_final=False)
        if local is None or _inbound_file_held(local, src.get("sha256sum")):
            return
        _mark(ctx, local)
        try:
            if path_present(local):
                if not await asyncio.to_thread(_remove_locked, local, ctx, src.get("sha256sum")):
                    return
                log.info(f'{_tag("DELETE")} "{local}"{cid_suffix(origin_cid)}')
                emit_event(UiEventName.transfer, op="delete", file=local)
                if Path(local).name == HSYNCKEEP_FILENAME:
                    parent = str(Path(local).parent)
                    if safe_rmdir_if_empty(parent):
                        log.debug(f'Removed empty directory "{parent}"')
            else:
                # The path is already absent locally: this is a benign echo
                # (the originator deleted it, or a peer's delete converged
                # after a local deletion, or the path never existed here).
                # Mirrors the master's "File already deleted" success branch
                # (p2p_server.py:_handle_delete) and the rename 404-echo
                # degradation (_rename_on_master): a WARNING here is noise
                # because there is nothing to act on; the periodic resync
                # catches genuine divergences.
                log.debug(f'{_tag("DELETE")} Already absent (benign echo): "{local}"')
        finally:
            _unmark(ctx, local)
        ctx.inventory_observer.remove_file(local)


async def _apply_symlink(src: dict, ctx: EventDispatchContext, origin_cid: object = None) -> None:
    """Apply a symlink event: always recreate the link locally."""
    if src.get("type") != "symlink":
        return
    link = Symlink.from_dict(src, strip_dir_prefix=False)
    # The link location must be confined WITHOUT dereferencing the final
    # component: if the path already exists as a link, the operation below
    # unlinks/replaces the LINK entry — a full resolve would follow it and
    # could delete or clobber the target file instead. The target must also
    # stay inside the bucket, otherwise a hostile peer could plant a
    # symlink to arbitrary local files (e.g. /etc/passwd).
    local = _confined_local(link.filepath, EventName.symlink.value, resolve_final=False)
    if local is None:
        return
    if covered_by_tree_delete(local):
        log.debug(f'{_tag("SKIP")} Symlink inside an in-flight delete: "{local}"')
        return
    target = link.target
    if not target:
        return
    if not is_safe_symlink_target(local, target, CONFIG["LOCAL_BUCKET"]):
        _reject_unsafe(EventName.symlink.value, target)
        return
    # Idempotency: a link already present with the SAME target is a converged
    # echo (this node applied the very same event before, or its own re-upload
    # looped back). Skipping the mutation produces no watcher events at all,
    # which breaks the echo feedback loop even when the mark/unmark window
    # below misses a watchdog event (inotify often delivers the deleted/
    # created pair after the unmark). Missing the link means a real change.
    if Path(local).is_symlink():
        try:
            if readlink(local) == target:
                ctx.inventory_observer.remove_file(local)
                log.debug(f'{_tag("SYMLINK")} Already exists with same target: "{local}"')
                return
        except OSError:
            pass
    # Mark the path as being mutated on behalf of a peer so the local
    # watcher can suppress the resulting deleted/created events instead of
    # rebroadcasting them as fresh local changes (echo suppression). Without
    # this mark a P2P peer that materialises an inbound link re-uploads it to
    # the master, which broadcasts it back: an infinite ping-pong loop. Every
    # validation has passed by this point, so a rejected path is never marked.
    _mark(ctx, local)
    try:
        result = await asyncio.to_thread(
            materialize_symlink_preserving, local, target, CONFIG["LOCAL_BUCKET"]
        )
        if result is SymlinkResult.CREATED:
            log.info(
                f'{_tag("SYMLINK")} Created symlink: "{local}" -> "{target}"'
                f"{cid_suffix(origin_cid)}"
            )
            ctx.inventory_observer.remove_file(local)
        elif result is SymlinkResult.UNCHANGED:
            # A converged echo: skipping the mutation produces no watcher
            # events, breaking the feedback loop even when the mark window
            # misses a watchdog event.
            ctx.inventory_observer.remove_file(local)
            log.debug(f'{_tag("SYMLINK")} Already exists with same target: "{local}"')
        elif result is SymlinkResult.REFUSED_NON_EMPTY:
            log.warning(
                f"{_tag('SECURITY')} Refusing to replace non-empty directory with symlink: "
                f'"{local}"{cid_suffix(origin_cid)}'
            )
        elif result is SymlinkResult.UNSAFE_TARGET:
            _reject_unsafe(EventName.symlink.value, target)
    finally:
        _unmark(ctx, local)
