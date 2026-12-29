# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Bucket availability and cleanup warnings."""

import os
import threading
from os import walk

from hsync_common.constants import (
    HSYNCFOLDER_FILENAME,
)
from hsync_common.disk import check_free_space
from hsync_common.format import format_bytes
from hsync_common.models.dir import is_hidden_dir
from hsync_common.models.file import (
    is_partial_file,
)
from loguru import logger as log

from hsync_client.state.backend import FolderAvailability, folder_availability
from hsync_client.sync import paths
from hsync_client.sync.paths import _RENAME_TEMP_SUFFIX
from hsync_client.telemetry.events import (
    WarningReason,
    WarningSource,
    emit_warning,
    emit_warning_cleared,
)
from hsync_client.utils.fs_ops import remove_with_retry, replace_with_retry
from hsync_client.utils.paths import is_inflight_partial

_unreadable_total = 0
_unreadable_lock = threading.Lock()


def _count_unreadable_file() -> None:
    """Record one file the local scan could not read."""
    global _unreadable_total
    with _unreadable_lock:
        _unreadable_total += 1


def _warn_invalid_names(names: list[str]) -> None:
    """Report entries the scan left out because of their names.

    The shared namespace must be representable identically on every device, so a
    name outside that policy is neither uploaded nor renamed: it stays on disk
    and the user renames it. The condition is standing until a scan finds none.
    """
    examples = ", ".join(f'"{name}"' for name in names[:3])
    more = f" (+{len(names) - 3} more)" if len(names) > 3 else ""
    message = (
        f"{len(names)} item(s) stay out of the sync because their names cannot be "
        f"stored identically on every device: {examples}{more}. Rename them to remove "
        '< > : " / \\ | ? *, trailing dots or spaces, and reserved names such as CON.'
    )
    log.warning(message)
    emit_warning(
        message,
        source=WarningSource.names,
        reason=WarningReason.invalid_names,
        count=len(names),
    )


def _warn_unreadable_files(count: int) -> None:
    """Report a scan batch's unreadable files once, as a transient warning."""
    if count <= 0:
        return
    emit_warning(
        "Some files in the shared folder could not be read and stay out of the "
        "synchronisation: check their permissions or that no program is holding "
        "them open.",
        source=WarningSource.scan,
        reason=WarningReason.scan_unreadable,
        count=count,
        transient=True,
    )


def _warn_missing_bucket(bucket: str) -> None:
    """Report a shared folder that disappeared at runtime (unmounted, renamed).

    A cycle with an inaccessible bucket still "succeeds" with nothing to do, so
    without this the user cannot tell a healthy idle share from a dead one.
    """
    emit_warning(
        f"The shared folder '{bucket}' is not accessible: nothing can be "
        "synchronised until it is back (check the drive or network mount).",
        source=WarningSource.path,
        reason=WarningReason.folder_missing,
        path=bucket,
    )


def _warn_folder_marker_missing(bucket: str) -> None:
    """Report a tracked folder that lost its ``.hsyncfolder`` marker (ADR-0025).

    A mount point left behind by an unmounted drive looks exactly like an empty
    share whose marker was deleted, so nothing runs until the marker returns; the
    remedy names both ways out (reconnect it, or reset the sync state on purpose).
    """
    emit_warning(
        f"The shared folder '{bucket}' has no {HSYNCFOLDER_FILENAME} marker: "
        "synchronisation is stopped until it is back (reconnect the drive or "
        "network mount, or reset the sync state if the folder was emptied on "
        "purpose).",
        source=WarningSource.path,
        reason=WarningReason.folder_marker_missing,
        path=bucket,
    )


def bucket_availability() -> FolderAvailability:
    """Return the availability of the configured bucket root (ADR-0025).

    Every pass (cycle, preview, serving reconcile) consults this before touching
    the state store, and warns through the same channels, so they agree on when a
    folder is unavailable.

    Consumers: :func:`sync`, ``hsync_client.sync.preview._run_preview`` and
    ``hsync_client.p2p.master_maintenance.local_reconcile``.
    """
    state = folder_availability(paths.CONFIG["LOCAL_BUCKET"])
    if state is FolderAvailability.root_missing:
        _warn_missing_bucket(paths.CONFIG["LOCAL_BUCKET"])
    elif state is FolderAvailability.marker_missing:
        _warn_folder_marker_missing(paths.CONFIG["LOCAL_BUCKET"])
    return state


def _warn_disk_reserve(local_bucket: str) -> None:
    """Warn once per cycle when free space is below the configured reserve."""
    reserve = int(paths.CONFIG.get("MIN_FREE_DISK_SPACE", 0) or 0)
    if reserve <= 0:
        # No reserve is configured, so the condition cannot hold.
        emit_warning_cleared("storage")
        return
    space = check_free_space(local_bucket, reserve_bytes=reserve)
    if space.error is not None:
        # The measurement failed: it says nothing about the condition either way.
        return
    if space.ok:
        # The reserve is met again: the condition the warning described is gone.
        emit_warning_cleared("storage")
        return
    log.warning(
        f"Free disk space below the reserve: {format_bytes(space.free_bytes)} available, "
        f"{format_bytes(space.required_bytes)} required; incoming files will be skipped"
    )
    emit_warning(
        "Free disk space is below the configured reserve: incoming files are "
        "skipped until space is freed.",
        source=WarningSource.storage,
        reason=WarningReason.disk_reserve,
    )


def _cleanup_partial_files() -> int:
    """
    Remove the leftovers of interrupted transfers.

    This is called at the start of each sync. Only names in the HSYNC artifact
    namespace (``PARTIAL_DOWNLOAD_SUFFIX``) are removed, and ignored directories
    are never entered.

    Artifacts currently being written by a live transfer are skipped: inbound
    downloads (P2P fan-out, remote event loop) run outside the sync cycle that
    owns this sweep, so without the check the sweep would delete the artifact
    of a stream in flight — the transfer then fails at its final atomic rename
    (logged as "Error saving file", no retry) and the path stays unsynced until
    the next cycle.

    Returns:
        Number of partial files removed.
    """
    removed_count = 0
    local_bucket = paths.CONFIG["LOCAL_BUCKET"]

    for root, dirs, files in walk(local_bucket):
        dirs[:] = [d for d in dirs if not is_hidden_dir(os.path.join(root, d))]
        for file in files:
            if is_partial_file(file):
                partial_path = os.path.join(root, file)
                if is_inflight_partial(partial_path):
                    log.debug(f"Keeping in-flight partial: {partial_path}")
                    continue
                if file.endswith(_RENAME_TEMP_SUFFIX):
                    # An interrupted case-only rename: the bytes are the user's
                    # own file one rename away from its final name, so restore
                    # them instead of deleting them as an abandoned partial.
                    target_path = os.path.join(root, file[: -len(_RENAME_TEMP_SUFFIX)])
                    if not os.path.lexists(target_path):
                        try:
                            replace_with_retry(partial_path, target_path)
                            log.info(f"Recovered interrupted rename: {target_path}")
                        except OSError as e:
                            log.warning(f"Could not recover interrupted rename {partial_path}: {e}")
                        continue
                try:
                    remove_with_retry(partial_path)
                    log.debug(f"Removed incomplete download: {partial_path}")
                    removed_count += 1
                except OSError as e:
                    log.warning(f"Could not remove partial file {partial_path}: {e}")

    if removed_count > 0:
        log.info(f"Cleaned up {removed_count} incomplete download(s)")

    return removed_count
