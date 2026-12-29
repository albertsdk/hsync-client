# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Causal upload arbitration for the P2P master.

Mirrors the central server's gate using the client's own sync-state store
(``state DB``) and the master's CID. The P2P master is a transport coordinator,
not an authority: every slave upload is arbitrated causally against the stored
version for the path (ADR-0022), exactly as the central server does.

The decision and the self-record step are the shared reference implementation in
:mod:`hsync_common.models.arbitration`; this module supplies only the
client-side store/CID binding.
"""

from __future__ import annotations

import os
from pathlib import Path

from hsync_common.labels import ActionLabel
from hsync_common.models.arbitration import (
    ArbitrationOutcome,
    ArbitrationResult,
    arbitrate_upload_for_store,
    unused_conflicted_copy_name,
)
from loguru import logger as log

from hsync_client.state.sync_state import get_sync_state_store

__all__ = [
    "ArbitrationOutcome",
    "ArbitrationResult",
    "arbitrate_upload",
    "preserve_conflict_copy",
    "record_accepted_version",
]


def preserve_conflict_copy(
    source: str,
    dest_path: str,
    loser_cid: str | None,
    *,
    side: str,
    ensure_parent: bool = False,
) -> str | None:
    """Move *source* aside as the conflicted copy of *dest_path*.

    A concurrent edit must never destroy the losing side, so the bytes are moved
    (``os.replace``) to ``<name>_conflicted_copy_<cid>_<ts>`` before the winner
    is committed. *side* names the losing side in the warning ("incoming" /
    "local"); *ensure_parent* creates the destination directory first (only the
    accepted-winner site needs it). Returns the name of the stored copy; a failed
    move is logged and returns ``None`` (the caller keeps its own
    response/cleanup handling).
    """
    conflict_path = unused_conflicted_copy_name(dest_path, loser_cid)
    try:
        if ensure_parent:
            Path(conflict_path).parent.mkdir(parents=True, exist_ok=True)
        os.replace(source, conflict_path)
    except OSError as exc:
        log.error(f'Could not save conflict copy for "{dest_path}": {exc}')
        return None
    log.warning(
        f'{ActionLabel.CONFLICT} "{dest_path}" concurrent edit; '
        f'{side} version saved as "{conflict_path}"'
    )
    return Path(conflict_path).name


def record_accepted_version(
    abs_path: str,
    content_hash: str,
    arbitration: ArbitrationResult,
    *,
    version_id: str,
    origin_cid: str | None,
) -> None:
    """Record a committed peer version with the merged clock (ADR-0022 §5).

    Consumers: ``hsync_client/p2p/endpoints/upload.py`` (full uploads) and
    ``hsync_client/p2p/delta.py`` (delta applies).
    """
    from hsync_common.models.tombstone import relpath_in_bucket

    from hsync_client.state.backend import bucket_dir

    relpath = relpath_in_bucket(abs_path, bucket_dir())
    if relpath:
        get_sync_state_store().record(
            relpath,
            base_hash=content_hash,
            vclock=arbitration.record_vclock,
            version_id=version_id or None,
            origin_cid=origin_cid,
            corrected_mtime=arbitration.record_corrected_mtime,
        )


def arbitrate_upload(
    abs_path: str,
    incoming_hash: str,
    incoming_vclock_raw: object,
    incoming_version_id: str,
    incoming_origin_cid: str | None,
    disk_hash: str | None,
    incoming_corrected_mtime: int = 0,
) -> ArbitrationResult:
    """Arbitrate an incoming slave upload against the stored version.

    Args:
        abs_path: Absolute path of the file in the master's bucket.
        incoming_hash: SHA-256 of the incoming content.
        incoming_vclock_raw: Raw parsed ``vclock`` payload (validated here).
        incoming_version_id: Version id from the uploader.
        incoming_origin_cid: Origin cid from the uploader (may be None).
        disk_hash: SHA-256 of the current file on disk (None if no file).
        incoming_corrected_mtime: ADR-0023 corrected mtime advertised by the
            uploader (0 ⇒ unknown ⇒ the hash fallback applies).

    Returns:
        The :class:`ArbitrationResult`; the caller writes the file / copy /
        response based on ``outcome`` and records ``record_vclock`` on accept.
    """
    from hsync_common.models.tombstone import relpath_in_bucket

    from hsync_client.state.backend import bucket_dir, local_cid

    relpath = relpath_in_bucket(abs_path, bucket_dir())
    return arbitrate_upload_for_store(
        get_sync_state_store(),
        relpath,
        cid=local_cid(),
        disk_hash=disk_hash,
        incoming_hash=incoming_hash,
        incoming_vclock_raw=incoming_vclock_raw,
        incoming_version_id=incoming_version_id,
        incoming_origin_cid=incoming_origin_cid,
        incoming_corrected_mtime=incoming_corrected_mtime,
    )
