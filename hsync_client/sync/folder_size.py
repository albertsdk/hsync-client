# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Per-folder size accounting."""

import os
from os.path import basename

from hsync_common.models.tombstone import relpath_in_bucket

from hsync_client.config.constants import (
    HSYNCKEEP_FILENAME,
)
from hsync_client.sync import paths
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)

_last_folder_size: tuple[int, int] | None = None


def _bucket_key(path: str, bucket_dir: str) -> str:
    """Return the bucket-relative key used to compare the two listings.

    The local listing carries **absolute** paths (``File.get`` keeps the path it
    was given) while the server/master listing is bucket-relative. Comparing the
    raw values made every local file look "local-only", so the sync-set total
    added the whole local copy a second time (exactly 2x once both sides are in
    sync). Normalise both to the bucket-relative form, with "/" separators.
    """
    if not path:
        return ""
    relative = relpath_in_bucket(path, bucket_dir)
    if relative is None:
        # Already relative (or outside the bucket): keep the entry as given.
        relative = path.lstrip("/")
    return relative.replace(os.sep, "/")


def folder_size_totals(local_files: list[dict], remote_files: list[dict]) -> tuple[int, int]:
    """Return ``(local_bytes, total_bytes)`` for a fetched listing pair.

    ``total_bytes`` is the sync-set union: remote listing sizes plus local-only
    files pending upload. For a path present on both sides the remote size is
    used (the served set), so a size conflict makes the number approximate.
    Symlinks carry no payload and ``.hsynckeep`` sentinels are internal: both
    are skipped.
    """
    bucket_dir = str(paths.CONFIG.get("LOCAL_BUCKET") or "")
    remote_paths: set[str] = set()
    remote_total = 0
    for entry in remote_files:
        path = _bucket_key(str(entry.get("filepath", "") or ""), bucket_dir)
        if not path or entry.get("type") == "symlink" or basename(path) == HSYNCKEEP_FILENAME:
            continue
        remote_paths.add(path)
        remote_total += max(int(entry.get("size", 0) or 0), 0)

    local_total = 0
    local_only = 0
    for entry in local_files:
        path = _bucket_key(str(entry.get("filepath", "") or ""), bucket_dir)
        if not path or entry.get("type") == "symlink" or basename(path) == HSYNCKEEP_FILENAME:
            continue
        size = max(int(entry.get("size", 0) or 0), 0)
        local_total += size
        if path not in remote_paths:
            local_only += size

    return local_total, remote_total + local_only


def emit_folder_size(local_files: list[dict], remote_files: list[dict]) -> None:
    """Emit the aggregate folder sizes once per distinct value."""
    global _last_folder_size
    if paths.CONFIG.get("FILTER_PATH") is not None:
        # Scoped run: a subfolder total must not replace the full-share values.
        return
    totals = folder_size_totals(local_files, remote_files)
    if totals == _last_folder_size:
        return
    _last_folder_size = totals
    emit_event(UiEventName.folder_size, local_bytes=totals[0], total_bytes=totals[1])
