# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Inbound-origin tracking and master/slave progress application."""

from __future__ import annotations

import os
from time import time

from hsync_common.protocol.transfer_progress import (
    P2P_FILE_PROGRESS_TYPE,
    validate_p2p_file_progress,
)
from loguru import logger as log

from hsync_client.p2p.ws import runtime
from hsync_client.p2p.ws.runtime import INBOUND_ORIGIN_TTL, _inbound_origin, _inbound_origin_lock
from hsync_client.telemetry.events import UiEventName, emit_progress
from hsync_client.telemetry.progress import mark_delivery_if_serving, note_delivery_progress


def deletion_mark(path: str) -> str:
    """The key that marks the deletion of *path*, not what is written there next."""
    return f"{path}\0deleted"


def rename_mark(src_path: str, dst_path: str) -> str:
    """The key that marks one rename, not a later change of either path."""
    return f"{src_path}\0{dst_path}"


def mark_inbound_origin(
    filepath: str,
    cid: str,
    ttl: float = INBOUND_ORIGIN_TTL,
    authenticated: bool = True,
) -> None:
    """Record that ``filepath`` was just written/changed on behalf of ``cid``.

    A deletion and a rename are recorded under :func:`deletion_mark` and
    :func:`rename_mark`: a local change that follows on the same path is another
    event, and with the peer's CID that peer would discard it as its own echo.

    ``authenticated`` controls whether the CID can be used for echo
    suppression (only on authenticated requests).  The CID is always
    stored so that logging can show the correct origin even in the
    absence of a shared secret.
    """
    if not filepath or not cid:
        return
    now = time()
    with _inbound_origin_lock:
        # Opportunistic GC of expired entries
        expired = [k for k, (_, exp, _) in _inbound_origin.items() if exp <= now]
        for k in expired:
            _inbound_origin.pop(k, None)
        _inbound_origin[filepath] = (cid, now + ttl, authenticated)


def consume_inbound_origin(filepath: str) -> str | None:
    """Return and remove the originator CID for ``filepath`` if still fresh.

    The CID is returned **only** when the entry was marked as authenticated
    (i.e. the request carried a valid ``P2P_KEY``).  Unauthenticated CIDs
    are consumed without returning so they cannot be injected into the
    WebSocket broadcast — the master's own CID is used instead.
    """
    if not filepath:
        return None
    with _inbound_origin_lock:
        entry = _inbound_origin.pop(filepath, None)
    if entry is None:
        return None
    cid, expiry, authenticated = entry
    if expiry < time():
        return None
    if not authenticated:
        return None
    return cid


def peek_inbound_origin(filepath: str) -> str | None:
    """Return the originator CID for ``filepath`` without consuming it.

    Unlike :func:`consume_inbound_origin`, this does not remove the entry
    and does **not** require authentication: the CID is returned regardless
    of whether the request was authenticated.  Used by the master's watchdog
    log lines and the ``on_modified`` directory dedup so the ``REMOTE``
    prefix and CID suffix are accurate even without ``P2P_KEY``.
    """
    if not filepath:
        return None
    with _inbound_origin_lock:
        entry = _inbound_origin.get(filepath)
    if entry is None:
        return None
    cid, expiry, _ = entry
    if expiry < time():
        return None
    return cid


# =============================================================================
# File Event Handler for P2P Master
# =============================================================================


def _attach_effective_version(entity, abs_path: str) -> None:
    """Attach the effective causal version to a File entity (in place).

    Only File entities carry a ``version`` field; Dir/Symlink are skipped. The
    version is resolved via ``sync_state.local_version_for_compare`` (pure: no
    store mutation) so the broadcast advertises an honest clock (ADR-0022). A
    deletion already names the version it removed, which is kept.
    """
    from hsync_common.models.file import File as _File
    from hsync_common.models.version import version_info_from_mapping

    if not isinstance(entity, _File) or entity.version is not None:
        return
    try:
        from hsync_client.state.sync_state import local_version_for_compare

        eff = local_version_for_compare(abs_path, entity.sha256sum)
        version = version_info_from_mapping(eff)
        if version is not None:
            entity.version = version
    except Exception as e:  # pragma: no cover - bookkeeping must never break broadcast
        log.debug(f"Could not attach version to broadcast for {abs_path}: {e}")


# =============================================================================
# WebSocket Client for P2P Client
# =============================================================================


def _apply_master_progress(event_data: dict) -> bool:
    """Render the master's delivery progress for this node's own upload.

    The master reports the bytes it stored (``file_progress``) — the only honest
    measure of an upload, since this node's own counter measures what it handed
    to its transport. The path is also marked so the local counter stops feeding
    the same row. Returns ``True`` when the frame was a progress report.
    """
    if event_data.get("type") != P2P_FILE_PROGRESS_TYPE:
        return False
    frame = validate_p2p_file_progress(event_data)
    if frame is None:
        log.warning("Invalid file_progress frame from master")
        return True
    rel = frame["file"]
    bucket = runtime.CONFIG.get("LOCAL_BUCKET", "")
    if bucket:
        # The local counter knows the file by its absolute path.
        note_delivery_progress(os.path.normpath(os.path.join(bucket, rel)))
    note_delivery_progress(rel)
    emit_progress(
        UiEventName.progress,
        file=rel,
        transferred=frame["transferred"],
        total=frame["total"],
        op="upload",
        transfer_id=str(frame.get("transfer_id") or ""),
    )
    return True


def _apply_slave_progress(event_data: dict, cid: str) -> bool:
    """Render a slave's delivery progress for a file this master is serving.

    The mirror of :func:`_apply_master_progress` for the opposite direction: the
    slave reports the bytes it stored (``file_progress``) — the only honest
    measure of a serve, since the master's own counter measures what it handed to
    its transport. The frame is applied only to the serve *this* peer requested
    (the serve registry is keyed by path and CID), so a concurrent serve of the
    same file, a seeder-served peer, or a stale frame cannot drive the row. The
    path is marked so the serve reporter stops feeding the same row with wire
    bytes.
    """
    if event_data.get("type") != P2P_FILE_PROGRESS_TYPE:
        return False
    frame = validate_p2p_file_progress(event_data)
    if frame is None:
        log.warning("Invalid file_progress frame from slave")
        return True
    rel = frame["file"]
    if not mark_delivery_if_serving(rel, cid):
        return True
    emit_progress(
        UiEventName.progress,
        file=rel,
        transferred=frame["transferred"],
        total=frame["total"],
        op="upload",
        peer_cid=cid,
        transfer_id=str(frame.get("transfer_id") or ""),
    )
    return True
