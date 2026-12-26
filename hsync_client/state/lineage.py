# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Causal bookkeeping of the paths that vanish: deletions and renames.

Both leave a deletion marker for the vacated path and drop its merge base, so a
file re-created there starts a version of its own instead of passing for the one
that was removed (ADR-0003). A rename also carries the recorded version to the
new path: the content did not change, only its name.

The callers are the watchers, the inbound event dispatch and the P2P rename
endpoint. Several of them may report the same rename, in any order, so every
function here can be repeated. A bookkeeping failure is logged and never breaks
the propagation of the event.

A rename may return to a path that was deleted or renamed away before. Its version
must then be newer than that marker: a device that still holds the marker would
otherwise prove the file stale and delete it everywhere.
"""

import os
from collections.abc import Iterable
from pathlib import Path

from hsync_common.models.file import File
from hsync_common.models.tombstone import relpath_in_bucket, tombstone_key
from hsync_common.models.version import (
    FileVersion,
    SyncStateStore,
    VClockOrder,
    VersionInfo,
    compare_vclocks,
    merge_vclocks,
    tick_vclock,
    version_info_from_mapping,
)
from loguru import logger as log

from hsync_client.state import tombstones
from hsync_client.state.backend import bucket_dir, local_cid
from hsync_client.state.sync_state import _lock, get_sync_state_store, move_base
from hsync_client.utils.paths import path_present

# ``(content_hash, vclock)`` of the version the other side holds.
type Advertised = tuple[str, dict[str, int] | None]
type _Marker = tuple[str, str | None, str | None, dict[str, int] | None, int | float | None]


def _vacate(store: SyncStateStore, relpath: str, entry: FileVersion | None) -> _Marker:
    """Drop the merge base of *relpath* and return the marker to record for it.

    The store merges the clock of an earlier marker and ticks the result with this
    device, so the marker dominates the version that was removed.
    """
    cid = local_cid()
    # A device that only serves a path never recorded a clock for it, and the peers
    # pinned the version it advertised: its first tick.
    vclock = entry["vclock"] if entry else {cid: 1} if cid else None
    store.clear(relpath)
    return tombstone_key(relpath), entry["base_hash"] if entry else None, cid or None, vclock, None


def _persist(store: SyncStateStore, markers: list[_Marker]) -> None:
    # Markers first: a crash in between leaves a marker with a merge base, which
    # the next cycle reads as the same deletion.
    tombstones.record_deletions_by_key(markers)
    store.save()


def record_deletions(abs_paths: Iterable[str], *, tracked_only: bool = False) -> None:
    """Record a deletion marker for each path and drop its merge base.

    *tracked_only* skips the paths without a merge base. It is meant for a
    deletion a peer sent: the peer holds the marker of a path unknown here.
    """
    try:
        with _lock:
            store = get_sync_state_store()
            markers = []
            for path in abs_paths:
                relpath = relpath_in_bucket(path, bucket_dir())
                entry = store.get(relpath) if relpath else None
                if relpath and (entry is not None or not tracked_only):
                    markers.append(_vacate(store, relpath, entry))
            if markers:
                _persist(store, markers)
    except Exception as e:  # bookkeeping must never break event propagation
        log.warning(f"Could not record deletion markers: {e}")


def last_known_version(abs_path: str) -> tuple[str | None, VersionInfo | None]:
    """Return ``(content_hash, version)`` this device last knew for *abs_path*.

    Falls back to the deletion marker when the merge base is already gone.
    """
    relpath = relpath_in_bucket(abs_path, bucket_dir())
    if not relpath:
        return None, None
    with _lock:
        entry = get_sync_state_store().get(relpath)
        if entry is not None:
            return entry["base_hash"], version_info_from_mapping(entry)
        marker = tombstones.get_tombstone_store().get(relpath)
    if marker is None:
        return None, None
    return marker["sha256"], version_info_from_mapping(marker)


def _recreated(abs_src: str, abs_dst: str) -> bool:
    """Whether the vacated path holds a new entry (not a case-only rename)."""
    if not path_present(abs_src):
        return False
    try:
        return not os.path.samefile(abs_src, abs_dst)
    except OSError:
        return True


def _set_vclock(store: SyncStateStore, relpath: str, vclock: dict[str, int]) -> None:
    """Replace the clock of a recorded version, which keeps its confirmed state."""
    entry = store.get(relpath)
    if entry is None or entry["vclock"] == vclock:
        return
    store.record_local_edit(
        relpath,
        entry["base_hash"],
        vclock=vclock,
        origin_cid=entry["origin_cid"],
        corrected_mtime=entry["corrected_mtime"],
    )


def _adopt(store: SyncStateStore, relpath: str, advertised: Advertised | None) -> None:
    """Merge the clock the other side gave to the same content."""
    entry = store.get(relpath)
    if entry is not None and advertised is not None and entry["base_hash"] == advertised[0]:
        _set_vclock(store, relpath, merge_vclocks(entry["vclock"], advertised[1]))


def _supersede_marker(store: SyncStateStore, relpath: str) -> None:
    """Make the version moved to *relpath* newer than the deletion it replaces."""
    entry = store.get(relpath)
    marker = tombstones.marker_vclock(relpath)
    if entry is None or not marker:
        return
    vclock = merge_vclocks(entry["vclock"], marker)
    if compare_vclocks(vclock, marker) is not VClockOrder.dominates and local_cid():
        vclock = tick_vclock(vclock, local_cid())
    _set_vclock(store, relpath, vclock)


def _carry(
    store: SyncStateStore,
    abs_src: str,
    abs_dst: str,
    *,
    confirmed: bool,
    advertised: Advertised | None = None,
) -> tuple[bool, list[_Marker]]:
    """Move one version; return ``(carried, markers to record)``."""

    def holds(version: FileVersion) -> bool:
        # Hashed only when two records compete for the renamed file.
        renamed = File.get(abs_dst)
        return renamed is not None and renamed.sha256sum == version["base_hash"]

    src = relpath_in_bucket(abs_src, bucket_dir())
    dst = relpath_in_bucket(abs_dst, bucket_dir())
    if not src or not dst or src == dst:
        return True, []
    entry = store.get(src)
    held = store.get(dst)
    vacated = True
    if _recreated(abs_src, abs_dst) and (entry is None or not holds(entry)):
        # What is recorded there, if anything, belongs to the new file.
        entry, vacated = None, False
    if held is not None and (entry is None or not confirmed):
        if entry is not None or not holds(held):
            return False, []
        # Already carried by another report of the same rename.
        if confirmed:
            store.confirm(dst, held["base_hash"])
            _adopt(store, dst, advertised)
        return True, []
    if entry is not None:
        if confirmed:
            move_base(abs_src, abs_dst)
        else:
            store.record_local_edit(
                dst,
                entry["base_hash"],
                vclock=entry["vclock"],
                origin_cid=entry["origin_cid"],
                corrected_mtime=entry["corrected_mtime"],
            )
        _adopt(store, dst, advertised)
        _supersede_marker(store, dst)
    if entry is not None or confirmed:
        tombstones.clear_deletion(abs_dst)
    return True, [_vacate(store, src, entry)] if vacated else []


def record_rename(
    abs_src: str, abs_dst: str, *, confirmed: bool, advertised: Advertised | None = None
) -> bool:
    """Carry the version of a renamed file to its new path, vacating the old one.

    Args:
        abs_src: The path the file left.
        abs_dst: The path that now holds it.
        confirmed: Whether the other side already moved its copy. A rename made
            here is not confirmed: until it is, a different file the other side
            holds at *abs_dst* is a conflict, never a newer version.
        advertised: The content hash and the clock the other side recorded at the
            new path, when it said so.

    Returns:
        False when *abs_dst* already had a recorded version: the move replaced a
        shared file, nothing was recorded, and the caller must propagate it as a
        deletion plus a content change.
    """
    try:
        with _lock:
            store = get_sync_state_store()
            carried, markers = _carry(
                store, abs_src, abs_dst, confirmed=confirmed, advertised=advertised
            )
            if carried:
                _persist(store, markers)
            return carried
    except Exception as e:  # bookkeeping must never break event propagation
        log.warning(f'Could not record the rename "{abs_src}" -> "{abs_dst}": {e}')
        return True


def confirm_rename(abs_dst: str, advertised: Advertised) -> None:
    """Record that the other side moved its copy to *abs_dst* too."""
    try:
        relpath = relpath_in_bucket(abs_dst, bucket_dir())
        with _lock:
            store = get_sync_state_store()
            if relpath and store.confirm(relpath, advertised[0]):
                _adopt(store, relpath, advertised)
                store.save()
    except Exception as e:  # bookkeeping must never break event propagation
        log.warning(f'Could not confirm the rename to "{abs_dst}": {e}')


def record_dir_rename(abs_src: str, abs_dst: str, *, confirmed: bool) -> None:
    """Carry the version of every file under a renamed directory.

    Directories hold no version and no marker of their own: without one marker
    per vacated file, an offline peer would upload the old subtree again.
    """
    try:
        with _lock:
            store = get_sync_state_store()
            markers: list[_Marker] = []
            for path in files_under(abs_dst):
                old = os.path.join(abs_src, os.path.relpath(path, abs_dst))
                carried, vacated = _carry(store, old, path, confirmed=confirmed)
                if not carried and (relpath := relpath_in_bucket(old, bucket_dir())):
                    vacated = [_vacate(store, relpath, store.get(relpath))]
                markers.extend(vacated)
            _persist(store, markers)
    except Exception as e:  # bookkeeping must never break event propagation
        log.warning(f'Could not record the rename "{abs_src}" -> "{abs_dst}": {e}')


def files_under(directory: str) -> list[str]:
    """Absolute paths of the files under *directory*, never following a link."""
    return [str(Path(root) / name) for root, _dirs, files in os.walk(directory) for name in files]
