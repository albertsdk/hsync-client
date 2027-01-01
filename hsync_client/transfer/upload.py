# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Upload path: compression, multipart, permissions, rename/delete."""

import os
import threading
from collections.abc import Sized
from contextlib import suppress
from os import remove
from pathlib import Path
from time import monotonic
from time import sleep as time_sleep
from typing import Any, cast
from uuid import uuid4

from hsync_common.clock import parse_incoming_corrected_mtime
from hsync_common.compression import (
    compress_to_temp_file,
    compression_level,
    should_compress,
)
from hsync_common.constants import (
    CHUNK_SIZE_SMALL,
)
from hsync_common.format import format_bytes, format_duration
from hsync_common.fs import file_signature
from hsync_common.hashing import compute_sha256
from hsync_common.models.file import File
from hsync_common.models.symlink import Symlink
from hsync_common.models.tombstone import relpath_in_bucket
from hsync_common.models.version import FileVersion, parse_version_info
from hsync_common.path_validation import (
    is_safe_symlink_target,
)
from hsync_common.text import escape_loguru_markup, safe_json_for_log
from loguru import logger as log
from requests import RequestException

from hsync_client.config.constants import (
    HTTP_TIMEOUT_DEFAULT,
    MAX_WAIT_TIMEOUT_DEFAULT,
    STABILITY_DELAY_ON_CLOSED,
    UPLOAD_MAX_RESCHEDULES_DEFAULT,
    UPLOAD_RESCHEDULE_DELAY_DEFAULT,
    ActionLabel,
)
from hsync_client.config.model import CONFIG
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.runtime.errors import (
    PermanentUploadError,
    RateLimitedError,
    ServerBusyError,
    ServerError,
)
from hsync_client.runtime.retry import (
    retry_on_transient_transfer_error,
    transfer_retry_params,
)
from hsync_client.state.sync_state import (
    abs_in_bucket,
    confirm_local_edit,
    flush,
    get_sync_state_store,
    local_version_for_compare,
    note_local_edit,
    resolve_upload_version_fields,
)
from hsync_client.telemetry.events import (
    UiEventName,
    WarningReason,
    WarningSource,
    emit_event,
    emit_warning,
)
from hsync_client.telemetry.progress import (
    ProgressReporter,
    current_transfer_id,
    emit_completed_transfer,
    transfer_attempt,
)
from hsync_client.transfer.common import (
    _apply_stat_metadata,
    _build_multipart_streaming,
    _emit_auth_error,
    _emit_transfer_failed,
    _file_already_settled,
    _record_synced_base,
    _suppress_temporary_conflict,
    is_file_stable,
    server_error,
)
from hsync_client.transfer.delta import (
    DeltaTransferError,
    prepare_delta_upload,
    upload_file_delta,
)
from hsync_client.transfer.early_transfer import SourceChangedError, early_transfers
from hsync_client.utils.http import bucket_uri, get_ssl_verify, parse_retry_after
from hsync_client.utils.http import http_get as get
from hsync_client.utils.http import http_patch as patch
from hsync_client.utils.http import http_post as post
from hsync_client.utils.http import upload_timeout as _upload_timeout
from hsync_client.utils.paths import path_lock

# Upload streaming chunk size (multipart bodies, plain and compressed spool).
# Derived from the shared small tier so the client and the master never drift on
# the per-chunk buffering; the download read tiers are chosen separately (see
# ``adaptive_chunk_size``).
_UPLOAD_CHUNK_SIZE = CHUNK_SIZE_SMALL

# Below this size a fresh upload is cheaper than the resumable-upload status
# probe (one extra HTTP round trip per file), so the probe is skipped and the
# transfer starts at offset 0. Correctness is unaffected: a stale server-side
# partial is discarded by the offset=0 POST (upload.py removes it), and an
# already-complete file is caught by the 409 dedup response. Resume is kept for
# larger files, where re-sending costs real bandwidth. Permission-only uploads
# never use this short-circuit (their fast path depends on probing).
UPLOAD_STATUS_PREFLIGHT_MIN_SIZE = 1024 * 1024


# =============================================================================
# Upload Operations
# =============================================================================


def _get_upload_status(filename: str, sha256sum: str, size: int) -> tuple[str, int]:
    """
    Check upload status for resumable uploads.

    Args:
        filename: Path to the file within the bucket.
        sha256sum: Expected SHA-256 checksum of the complete file.
        size: Total file size.

    Returns:
        Tuple of (status, offset) where:
        - status: "complete", "resumable", or "new"
        - offset: Number of bytes already uploaded (0 if new)
    """
    try:
        uri = bucket_uri(CONFIG, "files/upload-status")

        params: dict[str, str | int] = {
            "filename": filename,
            "sha256sum": sha256sum,
            "size": size,
        }
        response = get(
            uri,
            headers=CONFIG["REQUEST_HEADERS"],
            params=params,
            verify=get_ssl_verify(),
            timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
        )
        if response.status_code == 200:
            data = response.json()
            status, offset = data.get("status", "new"), data.get("offset", 0)
            # The server is untrusted: a negative, non-integer or oversized
            # offset would corrupt the resumed stream (mismatched
            # Content-Length) — clamp anything suspicious back to a fresh
            # upload. (bool is an int subclass: exclude it explicitly.)
            offset_is_int = isinstance(offset, int) and not isinstance(offset, bool)
            if status == "resumable" and (
                not offset_is_int or offset < 0 or (size > 0 and offset > size)
            ):
                log.warning(f"Ignoring invalid resumable offset from server: {offset!r}")
                return "new", 0
            return status, offset if offset_is_int else 0
    except RequestException:
        pass
    return "new", 0


def _wait_for_stable_file(file: File, from_closed: bool = False) -> bool:
    """
    Block until *file* has stopped being written to, or give up.

    On Linux an ``on_closed`` (``IN_CLOSE_WRITE``) event already signals that
    the writer closed the descriptor, so a single short re-check
    (``STABILITY_DELAY_ON_CLOSED``) is enough to absorb edge cases (NFS chunked
    writes, rapid multi-close, non-atomic saves) before trusting the close and
    uploading immediately. When the trigger is not a close event, a file whose
    mtime is already older than ``STABILITY_DELAY`` is treated as settled
    without the 5s poll. Otherwise, or if the short re-check still sees the
    file changing, fall back to the conservative poll bounded by
    ``MAX_WAIT_TIMEOUT``.

    Args:
        file: File object to check.
        from_closed: True when the upload was triggered by an ``on_closed``
                     (``IN_CLOSE_WRITE``) event, enabling the fast re-check.

    Returns:
        True if the file stabilized, False if it never settled within the wait
        window (the caller should defer the upload).
    """
    # Fast path: trust the close after a single short re-check.
    if from_closed and is_file_stable(file, STABILITY_DELAY_ON_CLOSED):
        return True

    # Already-settled shortcut (conservative path only): if mtime is older
    # than STABILITY_DELAY the file has not been written recently, so the
    # 5s size+mtime poll would only confirm what we already know. Fresh
    # mtimes (atomic rename just landed, still-open writer) still poll.
    if not from_closed and _file_already_settled(file):
        return True

    # Conservative path: poll until size/mtime settle, bounded by the timeout.
    # ``is_file_stable`` itself sleeps ``STABILITY_DELAY``, so the budget is a
    # monotonic deadline: counting iterations would stretch the documented
    # "seconds" by that delay (120 iterations ≈ 12 minutes, not 2). The last
    # probe may overshoot the deadline by at most one stability interval.
    max_wait = CONFIG.get("MAX_WAIT_TIMEOUT", MAX_WAIT_TIMEOUT_DEFAULT)
    deadline = monotonic() + max_wait
    while not is_file_stable(file):
        remaining = deadline - monotonic()
        if remaining <= 0:
            return False
        time_sleep(min(1.0, remaining))
    return True


def _file_settled(file: File, from_closed: bool) -> bool:
    """The quick half of :func:`_wait_for_stable_file`: no long poll."""
    if from_closed:
        return is_file_stable(file, STABILITY_DELAY_ON_CLOSED)
    return _file_already_settled(file)


def _reschedule_upload(
    file: File,
    reschedules_left: int | None = None,
    permissions_only: bool = False,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> None:
    """
    Defer an upload whose file never stabilized within the configured
    "MAX_WAIT_TIMEOUT".

    A file still being written is not uploaded ("torn" upload); instead a new
    attempt is scheduled after the configured "UPLOAD_RESCHEDULE_DELAY" seconds
    via a daemon ``threading.Timer``, which keeps the worker/observer thread
    free. The number of deferrals is bounded by the configured
    "UPLOAD_MAX_RESCHEDULES": once exhausted the
    file is skipped and left to the next file-system event (``on_closed``) or the
    periodic resync.

    Args:
        file: File object whose upload is being deferred.
        reschedules_left: Remaining deferrals; resolved from CONFIG on the first
                          call (None) and decremented on each subsequent one.
    """
    if reschedules_left is None:
        reschedules_left = cast(
            int, CONFIG.get("UPLOAD_MAX_RESCHEDULES", UPLOAD_MAX_RESCHEDULES_DEFAULT)
        )

    if reschedules_left <= 0:
        log.warning(
            f'File "{file.filepath}" did not stabilize after max reschedules; '
            "skipping (will retry on next file-system event or periodic resync)"
        )
        # Self-healing (the next change or resync retries it), so it is a
        # transient notice rather than a persistent problem: the user usually
        # just has the file open in a program that keeps writing it.
        emit_warning(
            "A file kept changing while it was being sent and was skipped: it is "
            "retried on its next change or the next full sync.",
            source=WarningSource.upload,
            reason=WarningReason.upload_changing,
            transient=True,
        )
        return

    delay = cast(float, CONFIG.get("UPLOAD_RESCHEDULE_DELAY", UPLOAD_RESCHEDULE_DELAY_DEFAULT))
    log.info(
        f'File "{file.filepath}" still being written; rescheduling upload in '
        f"{delay}s ({reschedules_left} attempt(s) left)"
    )
    timer_kwargs: dict[str, object] = {
        "_reschedules_left": reschedules_left - 1,
        "permissions_only": permissions_only,
        "inventory_observer": inventory_observer,
    }
    timer = threading.Timer(delay, upload_file, args=(file,), kwargs=timer_kwargs)
    timer.daemon = True
    timer.start()


def wire_relpath(file: File) -> str:
    """Return *file*'s bucket-relative path for a peer mutation request.

    A ``File`` reaches the transfer layer either from a remote listing (already
    bucket-relative) or from a local scan (absolute): both are normalised
    against ``LOCAL_BUCKET`` so the peer only ever receives a path inside the
    bucket it is allowed to touch.
    """
    raw = str(file.filepath or "")
    # Component-aware: a Windows path mixes ``\`` and ``/``, so a plain string
    # prefix strip leaves the absolute path in place and the peer rejects it as
    # invalid. A relative path (remote listing) is not under the bucket and is
    # kept as-is.
    rel = relpath_in_bucket(raw, str(CONFIG["LOCAL_BUCKET"]))
    if rel is None:
        rel = raw
    return rel.replace(os.sep, "/").lstrip("/")


def delete_file_remote(file: File) -> None:
    """Delete *file* on the server via the REST ``DELETE …/files`` endpoint.

    Invoked for ``SyncActionName.delete_remote`` actions: the file was deleted
    locally while this peer was offline and the (tombstone-verified) copy left
    on the server is stale, so it must be removed instead of being downloaded
    back. ``file.filepath`` is the bucket-relative path from the remote listing
    (it must not resolve to a local file).

    The two transports speak different contracts for this endpoint: the
    central server expects form fields (``filename`` + ``cid``) while the P2P
    master reads query parameters (``path`` + ``is_dir`` + ``cid``, see
    ``p2p_server._handle_delete``). The branch below picks the wire shape
    from ``CONFIG["P2P_MODE"]`` so the same action works in both modes.

    ``expected_sha256`` names the listed content the reconcile judged. A peer
    that received another version meanwhile answers 409 and keeps it (add-wins,
    ADR-0003); the next cycle compares that version with the marker.

    Raises:
        NetworkError: On a connection-level error.
        ServerError: On a server-side error response (except 404: the file is
            already gone, which is the desired end state).
    """
    from hsync_client.utils.http import get_ssl_verify, http_delete

    uri = bucket_uri(CONFIG, "files")
    filename = wire_relpath(file)

    p2p_mode = bool(CONFIG.get("P2P_MODE", False))
    fields = {"cid": CONFIG["CID"]}
    fields |= {"path": filename, "is_dir": "false"} if p2p_mode else {"filename": filename}
    if file.sha256sum:
        fields["expected_sha256"] = file.sha256sum
    response = http_delete(
        uri,
        params=fields if p2p_mode else None,
        data=None if p2p_mode else fields,
        headers=dict(CONFIG["REQUEST_HEADERS"]),
        verify=get_ssl_verify(),
        timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
    )
    if response.status_code == 404:
        log.debug(f'"{filename}" already absent on server')
        return
    if response.status_code == 409:
        log.info(f'"{filename}" has a newer version on server: not deleted')
        return
    if response.status_code not in (200, 204):
        raise ServerError(
            message=f"Remote delete failed for {filename}: status {response.status_code}",
            details={"status_code": response.status_code, "response": response.text},
        )
    log.info(f'{ActionLabel.DELETE} "{filename}" (on server)')
    emit_event(UiEventName.transfer, op="delete_remote", file=filename)


def rename_file_remote(old_file: File, new_file: File) -> dict | None:
    """Move *old_file* to *new_file* on the remote without transferring bytes.

    Invoked for the reconcile-time rename shortcut: a file renamed while this
    peer was offline arrives as a tombstone-confirmed deletion of the stale
    remote path plus an upload of the new one, and both sides already advertise
    the same content hash. Moving the remote copy yields exactly the same
    result as DELETE + re-upload, and no byte crosses the wire.

    The wire shape is the one the P2P master already exposes
    (``PATCH …/files?src=&dst=``), now served by the central server too, so one
    contract covers both transports. ``expected_sha256`` makes the peer verify
    the content it is about to move: a stale listing must not relocate bytes
    nobody checked. ``mtime``/``permissions`` carry the local metadata an
    upload would have applied.

    Args:
        old_file: The remote-listing entry being vacated.
        new_file: The local entry holding the same content at the new path.

    Returns:
        The decoded response body (``file`` and the carried ``version``), or
        ``None`` when the peer refused the move (destination appeared, source
        gone, checksum no longer matches, endpoint unavailable). The caller
        falls back to DELETE + upload in that case.

    Raises:
        NetworkError: On a connection-level error.
        ServerError: On any other unexpected response.
    """
    uri = bucket_uri(CONFIG, "files")
    params: dict[str, str] = {
        "src": wire_relpath(old_file),
        "dst": wire_relpath(new_file),
        "cid": CONFIG["CID"],
    }
    if old_file.sha256sum:
        params["expected_sha256"] = old_file.sha256sum
    if new_file.mtime and int(new_file.mtime) > 0:
        params["mtime"] = str(int(new_file.mtime))
    if new_file.permissions:
        params["permissions"] = new_file.permissions

    response = patch(
        uri,
        params=params,
        headers=dict(CONFIG["REQUEST_HEADERS"]),
        verify=get_ssl_verify(),
        timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
    )
    if response.status_code == 200:
        try:
            return dict(response.json())
        except ValueError:
            # A 200 without a decodable body still moved the file: the caller
            # records the base from the local hash and the next listing
            # supplies the version.
            return {}
    if response.status_code in (404, 405, 409):
        # 404/405: the peer does not serve the rename contract (or the source
        # is already gone). 409: the destination appeared or the content no
        # longer matches. Both converge through the ordinary delete + upload.
        log.debug(
            f'Remote rename "{params["src"]}" -> "{params["dst"]}" refused '
            f"(status {response.status_code}); falling back to delete + upload"
        )
        return None
    raise ServerError(
        message=f"Remote rename failed for {params['src']}: status {response.status_code}",
        details={"status_code": response.status_code, "response": response.text},
    )


def _parent_leaves_bucket(filepath: str, bucket: str) -> bool:
    """Whether a path under *bucket* reaches outside it through a symlinked parent."""
    root = os.path.abspath(bucket)
    parent = os.path.dirname(os.path.abspath(filepath))
    if parent != root and not parent.startswith(root + os.sep):
        return False
    real_root = os.path.realpath(root)
    real = os.path.realpath(parent)
    return real != real_root and not real.startswith(real_root + os.sep)


def _refused_outside_bucket(filepath: str) -> bool:
    """Refuse (and report) a path that leaves the bucket through a symlink."""
    if not _parent_leaves_bucket(filepath, CONFIG["LOCAL_BUCKET"]):
        return False
    log.warning(
        f'{ActionLabel.SECURITY} Path leaves the bucket through a symlink, not uploading: "{filepath}"'
    )
    emit_event(
        UiEventName.security_rejected,
        op="upload",
        path=filepath,
        message="path leaves the bucket through a symlink",
    )
    return True


def _refused_symlink(filepath: str) -> bool:
    """Refuse (and report) a symlink that must not be dereferenced.

    This covers the realtime (watch/P2P slave) upload path, which builds the
    ``File`` directly from the watchdog event without the ``get_files_local``
    scan guard. A symlink that stays inside the bucket is uploaded as the link
    entry itself (its dereferenced metadata), not as a symlink object.
    """
    if not Path(filepath).is_symlink():
        return False
    try:
        link = Symlink.get(filepath)
        if link is None or is_safe_symlink_target(filepath, link.target, CONFIG["LOCAL_BUCKET"]):
            return False
        log.warning(
            f"{ActionLabel.SECURITY} Symlink target escapes bucket, "
            f'not uploading: "{filepath}" -> "{link.target}"'
        )
        emit_event(
            UiEventName.security_rejected,
            op="upload",
            path=filepath,
            message="symlink target escapes bucket",
        )
    except OSError:
        log.warning(f'{ActionLabel.SECURITY} Cannot inspect symlink, not uploading: "{filepath}"')
    return True


def upload_file(
    file: File,
    check_size: bool = True,
    from_closed: bool = False,
    permissions_only: bool = False,
    _reschedules_left: int | None = None,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> bool:
    """
    Upload a file to the remote server with per-file retry/backoff.

    If check_size is True, waits for the file to stop being written to before
    uploading. When ``from_closed`` is True the trigger was an ``on_closed``
    (``IN_CLOSE_WRITE``) event, so a single short re-check
    (``STABILITY_DELAY_ON_CLOSED``) replaces the conservative poll, cutting the
    Slave -> Master latency to sub-second; if that re-check still sees the file
    changing it degrades to the full guard. The actual transfer is wrapped in an
    exponential-backoff retry policy so a single transient blip (timeout,
    connection reset, 5xx) does not leave the file unsynced; permanent errors
    (4xx) are never retried. When every attempt is exhausted the failure is
    surfaced as a ``transfer_failed`` event.

    A file that does not stabilize within the configured "MAX_WAIT_TIMEOUT" is
    not uploaded in a half-written ("torn") state: the upload is rescheduled for
    a later attempt via :func:`_reschedule_upload`, bounded by the configured
    "UPLOAD_MAX_RESCHEDULES".

    If a previous upload was interrupted, resumes from where it left off.

    A symlink *inside* the bucket whose target escapes ``LOCAL_BUCKET`` must
    never be dereferenced: the guard below refuses the upload entirely, so an
    out-of-bucket target such as ``secret -> /etc/passwd`` is never hashed,
    read or exfiltrated to the peer (matches the ``get_files_local`` scan
    guard in ``sync.py``). Symlinks whose target stays inside the bucket keep
    their current semantic (treated as a regular file, i.e. the link itself,
    not the target), consistent with the periodic reconcile.

    Args:
        file: File object to upload.
        check_size: If True, wait for file writes to complete first.
        from_closed: If True, the upload was triggered by an ``on_closed``
                     (``IN_CLOSE_WRITE``) event; enables the fast re-check.
        _reschedules_left: Internal; remaining deferred attempts when this call
                           originates from a rescheduled Timer.

    Returns:
        ``False`` when the upload failed after retries or was refused by the
        security guard; every other outcome (completed, or skipped as a benign
        no-op/deferral) returns ``True``.
    """
    if not file.filepath:
        log.error("Cannot upload file: missing filepath")
        return True

    if _refused_outside_bucket(file.filepath) or _refused_symlink(file.filepath):
        return False

    early = early_transfers()
    if permissions_only and early.owns(file.filepath):
        return True  # the commit of the session carries the mode

    if check_size:
        if early.owns(file.filepath) and not _file_settled(file, from_closed):

            def resume(stable: bool) -> None:
                current = File.get(file.filepath)
                if current is not None:
                    upload_file(current, from_closed=stable, inventory_observer=inventory_observer)

            # The session keeps streaming and completes the file once it is stable.
            if early.defer(file.filepath, resume):
                return True

        pre_identity = file_signature(file.filepath)
        if not _wait_for_stable_file(file, from_closed):
            # File never stopped being written within the wait window: defer the
            # upload instead of transferring a half-written file.
            _reschedule_upload(file, _reschedules_left, permissions_only, inventory_observer)
            return True

        # Refresh metadata after the write is complete. Reuse the digest
        # already on *file* (watcher / reconcile scan) only when size and
        # nanosecond mtime are unchanged — File.get's cache is keyed on
        # int(mtime)+size and would miss a same-second same-size rewrite.
        try:
            st = Path(file.filepath).stat()
        except OSError:
            log.warning(f'File "{file.filepath}" disappeared after stability wait')
            return True
        post_identity = (st.st_size, st.st_mtime_ns)
        if file.sha256sum and pre_identity == post_identity:
            _apply_stat_metadata(file, st)
        else:
            file.sha256sum = compute_sha256(file.filepath)
            _apply_stat_metadata(file, st)

        log.debug(f'Written file: "{file.filepath}" ({format_bytes(file.size)})')
        inventory_observer.upsert(file)

    try:
        return _dispatch_upload(file, permissions_only)
    except SourceChangedError:
        _reschedule_upload(file, _reschedules_left, permissions_only, inventory_observer)
        return True


def _finish_early_transfer(file: File) -> bool:
    """Complete and publish the early-transfer session of *file*, if it has one.

    ``False`` sends the file with the ordinary upload (ADR-0070).
    """
    t0 = monotonic()
    early = early_transfers()
    session = early.complete(file)
    if session is None:
        return False
    _self_record_local_edit(file)
    response = early.commit(session, file, resolve_upload_version_fields(file))
    return response is not None and _handle_upload_response(file, response, t0)


def _dispatch_upload(file: File, permissions_only: bool) -> bool:
    """Run the retry-wrapped upload attempt for an already-stabilized file.

    Returns ``False`` when the attempt fails after retries or the peer refuses the
    file (either way logged and surfaced as a ``transfer_failed`` event), ``True``
    otherwise.

    Raises:
        SourceChangedError: The file is being written again (early transfer only).
    """
    max_attempts, min_wait, max_wait = transfer_retry_params(CONFIG)
    attempt = retry_on_transient_transfer_error(max_attempts, min_wait, max_wait)(
        _upload_file_attempt
    )
    try:
        # One logical upload attempt for the activity row, not one per retry:
        # every retry reuses the same transfer_id.
        # An early transfer that gave up already has a row: continue that one.
        row = early_transfers().take_transfer_id(file.filepath)
        with transfer_attempt(row), path_lock(file.filepath):
            if not permissions_only and _finish_early_transfer(file):
                return True
            # Only an explicit False is a refusal the attempt already reported.
            return attempt(file, permissions_only=permissions_only) is not False
    except (RequestException, ServerError, PermanentUploadError) as exc:
        log.error(
            f'Upload failed after retries for "{file.filepath}": {escape_loguru_markup(str(exc))}'
        )
        _emit_transfer_failed(
            "upload",
            file.filepath,
            str(exc),
            transfer_id=getattr(exc, "transfer_id", None),
        )
        return False


def _resolve_effective_version(file: File) -> FileVersion | None:
    """Return the effective local version dict for *file* (pure, no mutation).

    Used to record the merge base after a successful transfer. Mirrors
    ``sync_state.local_version_for_compare`` but returns ``None`` (rather than
    a fresh tick) when no version is recorded, so callers can fall back to the
    stored clock.
    """
    try:
        if not file.filepath:
            return None
        abs_path = abs_in_bucket(file.filepath)
        eff = local_version_for_compare(abs_path, file.sha256sum)
        if eff is not None:
            return eff

        relpath = relpath_in_bucket(abs_path, str(CONFIG["LOCAL_BUCKET"]))
        if relpath:
            return get_sync_state_store().get(relpath)
    except Exception as e:  # pragma: no cover - bookkeeping must never break upload
        log.debug(f'Could not resolve upload version for "{file.filepath}": {e}')
    return None


def _resolve_local_version_pair(file: File) -> tuple[dict[str, int] | None, int]:
    """Return ``(vclock, corrected_mtime)`` of the effective local version.

    One resolution serves both merge-base fields: resolving them separately ran
    ``_resolve_effective_version`` twice per completed upload, and that helper
    hits the version map twice (compare view + stored clock).
    """
    eff = _resolve_effective_version(file)
    if eff is None:
        return None, 0
    return eff["vclock"], int(eff.get("corrected_mtime", 0) or 0)


def _resolve_local_vclock(file: File) -> dict[str, int] | None:
    """Return the effective local vclock for *file*, or ``None``."""
    return _resolve_local_version_pair(file)[0]


def _remote_vclock(file: File) -> dict[str, int] | None:
    """Return the remote-advertised vclock attached to *file*, if any.

    A downloaded ``File`` carries the version metadata from the remote listing
    or event; recording it as the merge base keeps the clock honest on the
    receiving side (convergence invariant, ADR-0022 §5).
    """
    version = getattr(file, "version", None)
    if isinstance(version, dict):
        vclock = version.get("vclock")
        if isinstance(vclock, dict):
            return vclock
    return None


def patch_permissions_remote(
    filename: str,
    permissions: str,
    mtime: int = 0,
    vclock_json: str = "",
    version_id: str = "",
    expected_sha256: str = "",
    raw_mtime: int = 0,
) -> bool:
    """Apply a metadata-only change on the remote WITHOUT sending file bytes.

    Hits the server's metadata-only ``PATCH …/files/permissions`` endpoint
    (the same route the P2P master exposes), so a chmod or a plain ``touch`` on
    a large file does not re-upload its content. ``mtime`` is the ADR-0023
    *corrected* timestamp to apply remotely; ``vclock_json``/``version_id``
    carry this node's effective causal version so the remote records the
    metadata change as a real version (listings and events then advertise it,
    instead of the peer re-detecting the divergence every sync).
    ``expected_sha256`` makes the peer verify that the path still holds the
    content this node compared against — a concurrent write turns the call into
    a ``False`` (409) and the caller re-uploads. Best-effort by
    construction: any transport error or non-200 status degrades to ``False``
    and the caller falls back to the regular upload path.

    Args:
        filename: Bucket-relative remote path of the file.
        permissions: Octal permission string to apply (remote-sanitized).
        mtime: Corrected modification time to propagate (0 = leave unchanged).
        vclock_json: JSON-encoded effective vector clock ("" = none).
        version_id: Effective version id ("" = none).
        expected_sha256: Content hash this node compared against ("" = no guard).
        raw_mtime: Raw on-disk mtime for a node with no measured clock (0 =
            none). The peer applies it verbatim, clamped, when ``mtime`` is
            absent.

    Returns:
        True when the remote applied the change, False otherwise.
    """
    uri = bucket_uri(CONFIG, "files/permissions")
    params: dict[str, str] = {"filename": filename, "permissions": permissions}
    if mtime > 0:
        params["mtime"] = str(mtime)
    if vclock_json and vclock_json != "{}":
        params["vclock"] = vclock_json
    if version_id:
        params["version_id"] = version_id
    if expected_sha256:
        params["expected_sha256"] = expected_sha256
    if raw_mtime > 0:
        params["raw_mtime"] = str(raw_mtime)
    own_cid = CONFIG.get("CID")
    if own_cid:
        params["cid"] = own_cid
    try:
        response = patch(
            uri,
            params=params,
            headers=CONFIG["REQUEST_HEADERS"],
            verify=get_ssl_verify(),
            timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
        )
    except RequestException as e:
        log.debug(f'Permission PATCH failed for "{filename}": {e}')
        return False
    if response.status_code == 200:
        return True
    log.debug(f'Permission PATCH for "{filename}": status {response.status_code}')
    return False


def _patch_permissions_only(file: File, filename: str) -> bool:
    """Resolve a content-unchanged metadata divergence through the PATCH endpoint.

    Covers every metadata-only change (permissions and/or mtime). Records the
    local touch first (so the advertised clock and corrected mtime are honest),
    sends them alongside the mode, and returns ``True`` when the upload is fully
    resolved (metadata applied remotely, merge base recorded, UI event
    emitted). Returns ``False`` when the endpoint is unavailable and the caller
    must fall back to the full-upload same-SHA branch.
    """
    abs_path = abs_in_bucket(file.filepath) if file.filepath else ""
    if abs_path and file.sha256sum:
        try:
            note_local_edit(abs_path, file.sha256sum)
        except Exception as e:  # pragma: no cover - bookkeeping must never break a transfer
            log.debug(f'Could not self-record metadata edit for "{file.filepath}": {e}')
    vclock_json, version_id, corrected_mtime = resolve_upload_version_fields(file)
    raw_mtime = 0
    if corrected_mtime <= 0 and abs_path:
        # No measured clock: carry the raw on-disk mtime so the peer can still
        # apply the touch (the corrected ``mtime`` param would be absent).
        try:
            raw_mtime = int(os.stat(abs_path).st_mtime)
        except OSError:
            raw_mtime = 0
    if not patch_permissions_remote(
        filename,
        file.permissions or "",
        corrected_mtime,
        vclock_json,
        version_id,
        file.sha256sum or "",
        raw_mtime=raw_mtime,
    ):
        return False
    log.info(f'{ActionLabel.PERMISSION} "{file.filepath}" (metadata updated)')
    _record_synced_base(file, vclock=_resolve_local_vclock(file))
    emit_completed_transfer("upload", file.filepath, file.size or 0)
    return True


def _remote_corrected_mtime(file: File) -> int:
    """Return the remote-advertised corrected mtime for *file*, or 0.

    The receiver-side guard of ADR-0023 applies: a far-future peer value is
    clamped against this process's corrected clock, so a malicious peer cannot
    win every tie-break (conflict engineering).
    """
    version = getattr(file, "version", None)
    if not isinstance(version, dict):
        return 0
    return parse_incoming_corrected_mtime(version.get("corrected_mtime"))


def _record_201_upload(file: File, response) -> None:
    """Record the merge base after a 201 upload success.

    The server's 201 may carry a ``version`` field with the recorded causal
    version (merged vclock + ADR-0023 corrected mtime) to mirror locally
    (convergence invariant, ADR-0022 §5); when absent, the local effective clock is
    recorded via ``merge_and_record``.
    """
    record_vclock: dict[str, int] | None = None
    record_corrected: int = 0
    try:
        payload = response.json() if response.text else None
        if isinstance(payload, dict):
            # The canonical "version" object carries the recorded causal
            # version (merged vclock + ADR-0023 corrected mtime).
            version = parse_version_info(payload.get("version"))
            if version is not None:
                record_vclock = version["vclock"]
                record_corrected = version["corrected_mtime"]
    except (ValueError, TypeError):
        pass
    if record_vclock is not None:
        _record_synced_base(file, vclock=record_vclock, corrected_mtime=record_corrected)
    else:
        # Fall back to the local effective clock (merge with stored).
        vclock, corrected_mtime = _resolve_local_version_pair(file)
        _record_synced_base(file, vclock=vclock, corrected_mtime=corrected_mtime)


def _handle_upload_conflict_response(file: File, response) -> bool:
    """Handle a 409 upload response; return ``True`` when the file was refused.

    Only an explicit "already present" reply means the peer holds this content
    (the base is recorded as in-sync, ``False``). Every other 409 leaves the edit
    unconfirmed, so the next cycle uploads it again or resolves the conflict. A
    hub that kept the losing bytes as a conflicted copy names it in the reply:
    the edit is then safe there and the next cycle simply takes the winner.
    """
    body = (response.text or "")[:500]
    lower = body.lower()
    if "superseded" in lower or "conflict_lost" in lower or "destination_changed" in lower:
        # loguru re-applies ``str.format_map`` to the rendered sink line, so
        # literal braces in a message (a JSON error body here) are read as format
        # fields and the record is dropped ("key ... not found") unless doubled.
        # ``BaseInterceptHandler`` already escapes braces for stdlib records; a
        # direct loguru call must do the same itself.
        safe_body = body.replace("{", "{{").replace("}", "}}")
        log.info(
            f'{ActionLabel.CONFLICT} Upload of "{file.filepath}" was '
            f"rejected by the remote arbitration; another cycle must reconcile it "
            f"({safe_body})"
        )
        if '"conflicted_copy"' in (response.text or "") and file.sha256sum:
            confirm_local_edit(abs_in_bucket(file.filepath), file.sha256sum)
            flush()
        _suppress_temporary_conflict(file)
        emit_event(
            UiEventName.transfer_failed,
            op="upload",
            file=file.filepath,
            message=f"rejected by the remote version: {body}",
            transfer_id=current_transfer_id(),
        )
        return True
    if "already present" not in lower:
        reason = _refusal_reason(response, body)
        log.error(
            f'Upload of "{file.filepath}" refused by the peer, will retry: '
            f"{escape_loguru_markup(reason)}"
        )
        _emit_transfer_failed("upload", file.filepath, reason)
        return True
    # The peer already holds this exact content, so local and remote agree —
    # record the base and close the row. Without the terminal event a retried
    # upload that lands here (common over a relay, where the commit can precede a
    # dropped connection) would leave the Desktop row in flight at its last sample.
    log.debug(f'"{file.filepath}" (already present)')
    _record_synced_base(file)
    emit_completed_transfer("upload", file.filepath, file.size or 0)
    return False


def _handle_upload_response(file: File, response, t0: float) -> bool:
    """Handle the shared upload response cases (201/200/401/403/409/≥500/other).

    Used by both the compressed and the streaming-multipart upload branches;
    the streaming branch handles the ``202`` partial-upload case itself before
    delegating here. Returns ``False`` when the peer refused the file.
    """
    status = response.status_code
    match status:
        case 201:
            log.info(
                f'{ActionLabel.UPLOAD} "{file.filepath}" {format_bytes(file.size)} '
                f"{format_duration(monotonic() - t0, subsecond=True)}"
            )
            emit_completed_transfer("upload", file.filepath, file.size or 0)
            _record_201_upload(file, response)
        case 200:
            # Permissions updated on the same-SHA branch (permission-only
            # change): local and remote content agree; record the base. The
            # remote has the file, so this is a committed outcome like 201 and
            # publishes the same terminal event — a progress stream without it
            # would leave the Desktop row in flight forever.
            log.info(f'{ActionLabel.PERMISSION} "{file.filepath}" (permissions updated)')
            _record_synced_base(file, vclock=_resolve_local_vclock(file))
            emit_completed_transfer("upload", file.filepath, file.size or 0)
        case 401:
            _emit_auth_error("Authentication failed", "uploading", file.filepath)
            # The body was already streamed, so the row is in flight: close it
            # with the matching terminal event (the auth prompt is a separate
            # signal, not a substitute).
            _emit_transfer_failed("upload", file.filepath, "authentication failed")
            return False
        case 403:
            # The server names the refusal (e.g. a storage or bucket quota): show
            # it, since "access denied" alone sends the user to the wrong fix.
            reason = _server_error_message(response) or "access denied"
            log.error(f'Access denied uploading "{file.filepath}": {escape_loguru_markup(reason)}')
            _emit_transfer_failed("upload", file.filepath, reason)
            return False
        case 409:
            return not _handle_upload_conflict_response(file, response)
        case 429:
            # Transient: the server rate-limited the upload. Raise a retryable
            # error (not a permanent 4xx) so the wrapper waits and re-attempts
            # instead of dropping the file until the next cycle/RESYNC.
            raise RateLimitedError(
                f'Server rate-limited uploading "{file.filepath}"',
                retry_after_s=parse_retry_after(response.headers.get("Retry-After")),
            )
        case code if code >= 500:
            # Transient server-side failure: raise so the wrapper backs off.
            raise server_error(
                f'Server error uploading "{file.filepath}": {code}',
                response.headers.get("Retry-After"),
            )
        case code:
            # 4xx (not 401/403/409): permanent — log the server's
            # diagnostic body and raise a non-retryable error. Escape
            # braces so loguru does not interpret JSON bodies (e.g.
            # {"error": "..."}) as format placeholders.
            body = (response.text or "")[:500]
            log.error(
                f'Upload rejected (HTTP {code}) for "{file.filepath}": {escape_loguru_markup(body)}'
            )
            raise PermanentUploadError(
                f'Upload rejected (HTTP {code}) for "{file.filepath}": {body}'
            )
    return True


def _refusal_reason(response: Any, body: str) -> str:
    """The ``error`` text of a p2p refusal, or the start of its *body*."""
    try:
        payload = response.json()
    except ValueError:
        payload = None
    error = payload.get("error") if isinstance(payload, dict) else None
    return error[:200] if isinstance(error, str) else body[:200] or "refused"


def _server_error_message(response: Any) -> str:
    """The ``message`` of a server error envelope, or ``""`` when absent."""
    try:
        body = response.json()
    except ValueError:
        return ""
    message = body.get("message") if isinstance(body, dict) else None
    return message[:200] if isinstance(message, str) else ""


def _post_streaming_body(uri: str, headers: dict[str, str], body: Any) -> Any:
    """POST a streamed multipart body with the transfer SSL/timeout policy.

    The inactivity window is derived from the body length (``_SizedStreamingBody``
    exposes the exact ``Content-Length`` ``requests`` frames the request with), so
    a large upload is not failed for being slow while a peer that stops accepting
    is. A body without a length falls back to the window's floor.
    """
    return post(
        uri,
        headers=headers,
        data=body,
        verify=get_ssl_verify(),
        timeout=_upload_timeout(len(body) if isinstance(body, Sized) else 0),
    )


def _self_record_local_edit(file: File) -> None:
    """Record this node's content edit before advertising it (ADR-0022 §6)."""
    try:
        from hsync_client.sync.cycle_state import is_sync_cycle_active

        if file.sha256sum:
            note_local_edit(file.filepath, file.sha256sum)
            # Full sync cycles defer persistence to their single end flush;
            # real-time watcher uploads persist immediately.
            if not is_sync_cycle_active():
                flush()
    except Exception as e:  # pragma: no cover - bookkeeping must never break upload
        log.debug(f'Could not self-record content edit for "{file.filepath}": {e}')


def _try_delta_upload(file: File, delta_ctx, t0: float) -> bool:
    """Send only the changed blocks via the delta endpoint; False to fall back."""
    try:
        upload_file_delta(file, delta_ctx)
    except ServerBusyError:
        raise
    except (DeltaTransferError, ServerError, OSError) as exc:
        log.warning(f'Delta upload for "{file.filepath}" fell back to full transfer ({exc})')
        return False
    log.info(
        f'{ActionLabel.UPLOAD} "{file.filepath}" {format_bytes(file.size)} '
        f"{format_duration(monotonic() - t0, subsecond=True)}"
    )
    emit_completed_transfer("upload", file.filepath, file.size or 0)
    vclock, corrected_mtime = _resolve_local_version_pair(file)
    _record_synced_base(file, vclock=vclock, corrected_mtime=corrected_mtime)
    return True


def _resolve_upload_status(file: File, filename: str, permissions_only: bool) -> tuple[str, int]:
    """Resolve the ``(status, offset)`` pair, probing the peer only when due."""
    if file.sha256sum is None or (
        not permissions_only and (file.size or 0) < UPLOAD_STATUS_PREFLIGHT_MIN_SIZE
    ):
        return "new", 0
    return _get_upload_status(filename, file.sha256sum, file.size)


def _upload_compressed(file: File, data: dict, headers: dict, uri: str, t0: float) -> bool | None:
    """Try the compressed upload; the response outcome, or None to fall back.

    On a fall-back the ``compressed`` form fields are removed so the peer does not
    try to zstd-decompress the raw bytes.
    """
    # Compress STREAMING to a temporary file (memory stays bounded by one chunk),
    # then send it as a regular file part: a real file object lets requests frame
    # the multipart body with an exact Content-Length while streaming from disk.
    compressed_tmp = compress_to_temp_file(
        file.filepath, level=compression_level(transfer_type="upload"), prefix="hsync-upload-"
    )
    try:
        compressed_size = Path(compressed_tmp).stat().st_size
        if file.size and compressed_size >= file.size:
            # Compressing did not help: sending the larger frame would waste
            # bandwidth and route the body through the whole-file reader.
            log.debug(
                f'Compression not beneficial for "{file.filepath}" '
                f"({format_bytes(compressed_size)} >= {format_bytes(file.size)}); "
                "sending the original"
            )
            return None
        if file.size:
            compression_ratio = compressed_size / file.size * 100
            log.debug(
                f"Compressed {format_bytes(file.size)} -> {format_bytes(compressed_size)} "
                f"({compression_ratio:.1f}%)"
            )
        # Do NOT send ``Content-Encoding: zstd``: only the multipart file part is
        # compressed, not the request body, and both servers key decompression off
        # the ``compressed`` form field.
        data["compressed"] = "true"
        data["compressed_size"] = compressed_size
        ul_bw_limit = CONFIG.get("MAX_BANDWIDTH_UPLOAD")
        reporter = ProgressReporter(file.filepath, compressed_size, "upload")
        boundary = uuid4().hex
        body, content_type = _build_multipart_streaming(
            compressed_tmp,
            dict(data),
            boundary=boundary,
            filename=Path(file.filepath).name,
            offset=0,
            bandwidth_limit=ul_bw_limit,
            on_progress=reporter.update,
        )
        headers["Content-Type"] = content_type
        response = _post_streaming_body(uri, headers, body)
        if response.status_code == 202:
            # The peer stored only part of the compressed frame; a compressed
            # upload is not resumable, so fall through to the standard upload. Drop
            # the form fields or the peer would try to zstd-decompress raw bytes
            # ("Unknown frame descriptor").
            data.pop("compressed", None)
            data.pop("compressed_size", None)
            log.warning(
                f"Compressed upload was only partially received for "
                f'"{file.filepath}"; retrying uncompressed'
            )
            return None
        return _handle_upload_response(file, response, t0)
    finally:
        with suppress(OSError):
            remove(compressed_tmp)


def _upload_standard(
    file: File, data: dict, headers: dict, uri: str, offset: int, t0: float
) -> bool:
    """Stream the multipart body directly from disk (no full buffer in RAM)."""
    ul_bw_limit = CONFIG.get("MAX_BANDWIDTH_UPLOAD")
    boundary = uuid4().hex
    # The local counter always feeds the row (identical scale to the receiver's
    # echo here); the echo takes over only while its frames keep arriving.
    reporter = ProgressReporter(file.filepath, file.size or 0, "upload")
    if offset > 0:
        # Anchor the resumed position BEFORE the first chunk so the rate window
        # does not read a first-sample burst.
        reporter.update(offset)
    body, content_type = _build_multipart_streaming(
        file.filepath,
        dict(data),
        boundary=boundary,
        filename=Path(file.filepath).name,
        offset=offset,
        bandwidth_limit=ul_bw_limit,
        on_progress=lambda sent: reporter.update(offset + sent),
    )
    headers["Content-Type"] = content_type
    response = _post_streaming_body(uri, headers, body)
    if response.status_code == 202:
        # The peer stored only part of the file: raise a retryable error so the
        # wrapper re-probes and resumes from the peer's reported offset.
        try:
            new_offset = int(response.json().get("offset", 0) or 0)
        except (ValueError, TypeError):
            new_offset = 0
        log.info(
            f'Partial upload for "{file.filepath}": '
            f"{format_bytes(new_offset)} uploaded; re-probing and retrying"
        )
        raise ServerError(f"Upload accepted partially; resuming from offset {new_offset}")
    return _handle_upload_response(file, response, t0)


def _upload_file_attempt(file: File, permissions_only: bool = False) -> bool:
    """Run one upload attempt under its own transfer id."""
    with transfer_attempt() as transfer_id:
        try:
            return _upload_file_attempt_inner(file, permissions_only=permissions_only)
        except Exception as exc:
            exc.transfer_id = transfer_id  # type: ignore[attr-defined]
            raise


def _upload_file_attempt_inner(file: File, permissions_only: bool = False) -> bool:
    """
    Perform a single upload attempt with resume support.

    Transient failures are raised (``RequestException`` for connection-level
    errors, ``ServerError`` for 5xx) so the caller's retry policy can react;
    permanent local errors (missing file, permission denied) are logged and
    reported.

    Args:
        file: File object to upload.

    Returns:
        ``False`` when the file did not reach the peer, ``True`` otherwise.

    Raises:
        RequestException: On a connection-level error (retryable).
        ServerError: On a server-side 5xx response (retryable).
    """
    t0 = monotonic()
    try:
        # Prepare upload request
        uri = bucket_uri(CONFIG, "files")
        # Bucket-relative and POSIX-separated (the wire contract rejects
        # backslashes); ``path`` is the subdirectory, ``filename`` the full
        # relative path used by the status/delta probes.
        rel = wire_relpath(file)
        path = rel.rpartition("/")[0]
        filename = rel or Path(file.filepath).name

        # Delta branch: when the peer still holds the recorded base, only the
        # changed blocks need to cross the wire. Any recoverable failure falls
        # through to the full-upload body below (same attempt, retry unchanged).
        # A permission-only upload carries no content change, so it skips the
        # delta path entirely (the same-SHA branch applies the mode server-side).
        delta_ctx = None
        if not permissions_only:
            delta_ctx = prepare_delta_upload(file, filename)

        # Self-record the local content edit before advertising it (ADR-0022
        # §6). Capture the delta context FIRST: it needs the OLD base hash
        # for the signatures; the tick then advances the version the delta/full
        # upload advertises, so the server's causal arbitration accepts it
        # instead of rejecting it as superseded/conflict (409).
        _self_record_local_edit(file)

        if delta_ctx is not None and _try_delta_upload(file, delta_ctx, t0):
            return True

        # Check for resumable upload. Permission-only uploads always probe (their
        # fast path depends on learning the peer already holds the content); small
        # non-permission uploads skip the probe and start fresh.
        status, offset = _resolve_upload_status(file, filename, permissions_only)

        if status == "complete":
            if not permissions_only:
                # Identical content is already on the peer and no permission
                # change was requested: it is a genuine no-op upload, but the
                # Desktop row (created by the peer's progress echo) still needs
                # its terminal event to close.
                log.debug(f'"{file.filepath}" (already present on server)')
                _record_synced_base(file, vclock=_resolve_local_vclock(file))
                emit_completed_transfer("upload", file.filepath, file.size or 0)
                return True
            # A permission-only chmod: try the metadata-only endpoint first
            # (no bytes cross the wire). When the peer does not expose it,
            # fall through with a full upload so the same-SHA branch applies
            # the new mode (and re-broadcasts); the bytes are skipped there.
            if _patch_permissions_only(file, filename):
                return True
            log.debug(f'"{file.filepath}" (already present — converging metadata)')
            offset = 0

        if status == "resumable" and offset > 0:
            log.info(
                f'{ActionLabel.RESUME} "{file.filepath}" from '
                f"{format_bytes(offset)}/{format_bytes(file.size)}"
            )

        vclock_json, version_id, corrected_mtime = resolve_upload_version_fields(file)
        transfer_id = current_transfer_id() if CONFIG.get("P2P_MODE", False) else None
        data = {
            "cid": CONFIG["CID"],
            "path": path,
            "mtime": file.mtime,
            "size": file.size,
            "sha256sum": file.sha256sum,
            "permissions": file.permissions,
            "offset": offset,
            "vclock": vclock_json,
            "version_id": version_id,
            "corrected_mtime": corrected_mtime,
        }
        if transfer_id:
            data["transfer_id"] = transfer_id

        log.debug(f"Upload file: {file.filepath}")
        log.debug(f"        URI: {uri}")
        # safe_json_for_log escapes loguru markup but does NOT redact secrets:
        # the Authorization header (API key / P2P key) must be masked.
        from hsync_client.utils.http import redact_headers

        log.debug(f"     Header: {safe_json_for_log(redact_headers(CONFIG['REQUEST_HEADERS']))}")
        log.debug(f"       data: {safe_json_for_log(data)}")

        # Compress only a fresh, compressible upload when both sides enabled it.
        use_compression = (
            offset == 0
            and CONFIG.get("COMPRESSION_ENABLED", False)
            and CONFIG.get("SERVER_COMPRESSION_ENABLED", False)
            and should_compress(file.filepath, file.size, transfer_type="upload")
        )
        headers = dict(CONFIG["REQUEST_HEADERS"])
        if use_compression:
            outcome = _upload_compressed(file, data, headers, uri, t0)
            if outcome is not None:
                return outcome
        return _upload_standard(file, data, headers, uri, offset, t0)
    except FileNotFoundError:
        log.error(f'File not found: "{file.filepath}"')
        _emit_transfer_failed("upload", file.filepath, "the local file disappeared while uploading")
        return False
    except PermissionError:
        log.error(f'Permission denied reading: "{file.filepath}"')
        _emit_transfer_failed("upload", file.filepath, "permission denied reading the local file")
        return False
