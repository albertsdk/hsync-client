# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Resolve the per-folder SQLite backend for a local bucket (ADR-0025).

Shared by :mod:`hsync_client.state.sync_state` and :mod:`hsync_client.state.tombstones`
so both stores key the same per-folder DB by the same folder UUID. The DB is
``<device_dir>/syncstate/<uuid>.db`` (named by the ``.hsyncfolder`` UUID); a
per-device ``index.db`` maps ``canonical_path → uuid`` so a marker-less folder
re-anchors. ``HSYNC_STATE_DB``, when set, replaces the whole layout with one
DB for the process.
"""

from __future__ import annotations

import os
import sqlite3
import uuid
from enum import StrEnum
from pathlib import Path

from hsync_common.models.folder import (
    client_state_db_path,
    client_state_index_db_path,
    ensure_folder_marker,
    read_folder_marker,
    state_db_override,
    write_folder_marker,
)
from hsync_common.models.sqlstore import StateDb, get_state_db

from hsync_client.config.model import CONFIG
from hsync_client.runtime.identity import default_device_dir

__all__ = [
    "FolderAvailability",
    "bucket_dir",
    "canonical_path",
    "folder_availability",
    "local_cid",
    "reset_bucket_folder_cache",
    "resolve_bucket_folder",
    "state_index_db",
]

# Cache of ``(folder_id, db_path)`` resolutions, keyed by the raw ``bucket_dir``
# string. The folder id is deterministic for a given bucket path + device dir for
# the life of the process: move/copy/delete-marker re-anchoring is resolved at
# first sighting (see ``resolve_bucket_folder``), and changing the bucket path
# (move/copy) means a new ``bucket_dir`` string, hence a new key.
# ``sync_state`` / ``tombstones`` call this resolver on every per-file operation,
# so the cache-hit path must stay a bare dict lookup: keying on the raw string
# avoids the ``Path.resolve()`` syscall and the env reads that would otherwise
# re-run per call.
_folder_cache: dict[str, tuple[str, str]] = {}


def reset_bucket_folder_cache() -> None:
    """Drop every cached folder resolution (tests; folder re-rendezvous)."""
    _folder_cache.clear()


def canonical_path(path: str | Path) -> str:
    """Best-effort canonical (symlink-resolved) path; the given string on failure.

    One definition for the two readers of the per-device index: this module's
    folder resolution and ``hsync_client/state/reset.py``, which must derive the
    same key or a reset would look up a folder the engine recorded under another
    spelling (``/var`` vs ``/private/var`` on macOS).
    """
    try:
        return str(Path(path).resolve())
    except OSError:
        return str(path)


def state_index_db() -> StateDb | None:
    """Return the folder-index DB (or the ``HSYNC_STATE_DB`` override), read-only.

    Opened only when the file already exists: opening a missing DB would create
    it, and every caller is a diagnostic or reset path (ADR-0025).

    Consumers: this module and ``hsync_client/state/reset.py``.
    """
    override = state_db_override()
    path = (
        Path(override)
        if override is not None
        else client_state_index_db_path(Path(default_device_dir()))
    )
    return get_state_db(path) if path.exists() else None


def _resolved_with_state(folder_id: str) -> bool:
    """Return whether *folder_id* still tracks synchronised paths.

    A marker-less folder that tracks state must not be re-anchored: an unmounted
    drive leaves its mount point behind as an empty directory, and re-anchoring
    there reopens the old DB against nothing, turning every tracked path into an
    offline deletion (ADR-0025). A folder with no merge base has nothing a
    re-anchor could lose, so it is re-anchored normally.

    Consumers: :func:`folder_availability` and :func:`resolve_bucket_folder`.
    """
    from hsync_client.state import sync_state

    loaded = sync_state.loaded_store(folder_id)
    if loaded is not None:
        return len(loaded) > 0

    override = state_db_override()
    db_path = (
        Path(override)
        if override is not None
        else client_state_db_path(folder_id, Path(default_device_dir()))
    )
    if not db_path.exists():
        return False
    return get_state_db(str(db_path)).count_versions(folder_id) > 0


class FolderAvailability(StrEnum):
    """Whether the bucket root and its ``.hsyncfolder`` marker let a pass run.

    Consumers: ``hsync_client.sync.cycle.sync`` and ``hsync_client.sync.preview._run_preview``
    (they gate the cycle and the preview) and
    ``hsync_client.p2p.master_maintenance.local_reconcile``.
    """

    available = "available"
    root_missing = "root_missing"
    marker_missing = "marker_missing"


def folder_availability(bucket_dir_path: str) -> FolderAvailability:
    """Classify the bucket root before any pass touches its state (ADR-0025).

    Read-only and uncached: the per-process resolution is memoized, so it cannot
    see an unmount that happens after the first cycle, and a pass must re-read
    the marker on disk every time. A marker that names a different folder than
    the cached resolution (a swapped drive) drops that cache entry so the next
    resolution re-runs instead of reusing a foreign folder's state.
    """
    if not bucket_dir_path or not os.path.isdir(bucket_dir_path):
        return FolderAvailability.root_missing
    current = canonical_path(bucket_dir_path)
    marker = read_folder_marker(bucket_dir_path)
    if marker is not None:
        cached = _folder_cache.get(bucket_dir_path)
        if cached is not None and cached[0] != marker:
            _folder_cache.pop(bucket_dir_path, None)
        return FolderAvailability.available

    known: str | None = None
    cached = _folder_cache.get(bucket_dir_path)
    if cached is not None:
        known = cached[0]
    else:
        index = state_index_db()
        found = index.find_folder_by_path(current) if index is not None else None
        known = str(found) if found is not None else None
    if known is not None and _resolved_with_state(known):
        return FolderAvailability.marker_missing
    return FolderAvailability.available


def _open_folder_db(db_path: str, bucket_dir: str) -> StateDb:
    """Open a folder's state DB; an unreadable one names the command that resets it."""
    try:
        return get_state_db(db_path)
    except sqlite3.OperationalError:
        raise
    except sqlite3.DatabaseError as exc:
        raise sqlite3.DatabaseError(
            f'State DB "{db_path}" is unreadable ({exc}). Move it aside with: '
            f'hsync state reset --folder "{bucket_dir}" --quarantine'
        ) from exc


def resolve_bucket_folder(bucket_dir: str) -> tuple[str, str] | None:
    """Return ``(folder_id, db_path)`` for *bucket_dir*, or ``None`` if unset.

    Resolves the folder UUID (creating ``.hsyncfolder`` on first use), then the
    per-folder DB path. A duplicated marker (copy of a still-reachable folder)
    gets a new UUID. A missing marker whose ``canonical_path`` is still indexed
    is re-anchored through the per-device ``index.db`` **only when the folder
    tracks no state**: a folder that still has merge bases but lost its marker is
    an unavailable mount point, not a folder to re-anchor (ADR-0025), so this
    returns ``None`` there and writes nothing. A pass never reaches that case
    because :func:`folder_availability` gates it first. With ``HSYNC_STATE_DB``
    set, that single DB is used for every folder (the marker still anchors the
    UUID).

    The result is memoized per raw ``bucket_dir`` string (see
    :data:`_folder_cache`). Consumers: ``sync_state`` / ``tombstones`` /
    ``state_maintenance``.
    """
    if not bucket_dir:
        return None
    cached = _folder_cache.get(bucket_dir)
    if cached is not None:
        return cached

    current = canonical_path(bucket_dir)

    override = state_db_override()
    if override is not None:
        db_path = str(override)
        db = _open_folder_db(db_path, bucket_dir)
        marker = read_folder_marker(bucket_dir)
        if marker is None:
            existing = db.find_folder_by_path(current)
            if existing is not None and _resolved_with_state(existing):
                return None
            folder_id = existing if existing is not None else ensure_folder_marker(bucket_dir)
            if existing is not None:
                write_folder_marker(bucket_dir, existing)
        else:
            folder_id = marker
        db.ensure_folder(folder_id, current)
        result = (folder_id, db_path)
        _folder_cache[bucket_dir] = result
        return result

    device_dir = Path(default_device_dir())
    index = get_state_db(str(client_state_index_db_path(device_dir)))

    marker = read_folder_marker(bucket_dir)
    if marker is None:
        existing = index.find_folder_by_path(current)
        if existing is not None:
            if _resolved_with_state(existing):
                return None
            folder_id = existing
            write_folder_marker(bucket_dir, existing)
        else:
            folder_id = ensure_folder_marker(bucket_dir)
        index.ensure_folder(folder_id, current)
    else:
        stored = index.folder_canonical_path(marker)
        if stored is None:
            folder_id = marker
        else:
            stored_real = canonical_path(stored)
            if stored_real == current or os.path.normpath(stored) == os.path.normpath(current):
                folder_id = marker
            elif os.path.isdir(stored_real):
                other_marker = read_folder_marker(stored_real)
                if other_marker == marker:
                    folder_id = write_folder_marker(bucket_dir, str(uuid.uuid4()))
                else:
                    folder_id = marker
            else:
                folder_id = marker
        index.ensure_folder(folder_id, current)

    db_path = str(client_state_db_path(folder_id, device_dir))
    # The per-folder DB needs its own ``folders`` row for the version/tombstone
    # foreign keys (one folder per file).
    _open_folder_db(db_path, bucket_dir).ensure_folder(folder_id, current)

    result = (folder_id, db_path)
    _folder_cache[bucket_dir] = result
    return result


def bucket_dir() -> str:
    """Return the configured local bucket directory (empty when unset).

    Shared by :mod:`hsync_client.state.sync_state`, :mod:`hsync_client.state.tombstones`
    and :mod:`hsync_client.sync.arbitration` so the bucket resolution has a single
    definition.
    """
    return str(CONFIG.get("LOCAL_BUCKET", "") or "")


def local_cid() -> str:
    """Return this node's cid (empty string when unconfigured).

    Shared by :mod:`hsync_client.state.sync_state`, :mod:`hsync_client.sync.arbitration`
    and :mod:`hsync_client.sync` as the author identity for self-recorded edits
    and minted deletion markers.
    """
    return str(CONFIG.get("CID", "") or "")
