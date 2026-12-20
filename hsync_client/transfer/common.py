# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Shared transfer helpers: retries, digests, progress echoes, stability."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import suppress
from os import close, remove, stat_result, utime
from pathlib import Path
from tempfile import mkstemp
from time import sleep as time_sleep
from time import time as wall_time
from typing import Any

from hsync_common.compression import (
    compress_file_to_file,
    compression_level,
)
from hsync_common.constants import (
    CONTENT_TYPE_OCTET_STREAM,
)
from hsync_common.format import format_bytes
from hsync_common.fs import file_signature
from hsync_common.models.file import File
from hsync_common.permissions import mode_to_octal
from loguru import logger as log

from hsync_client.config.constants import (
    FILE_STABILITY_INTERVAL_DEFAULT,
    TRANSFER_RETRY_ATTEMPTS_DEFAULT,
    TRANSFER_RETRY_MAX_WAIT_DEFAULT,
    TRANSFER_RETRY_MIN_WAIT_DEFAULT,
)
from hsync_client.config.model import CONFIG
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.telemetry.progress import (
    current_transfer_id,
)
from hsync_client.utils import (
    get_throttle_delay,
    set_permissions,
)


def apply_remote_metadata(file: File, part_path: str) -> None:
    """Apply the listing's mtime and mode to a verified ``.part`` before its commit.

    Applied before the rename so the file enters the watched tree with its final
    metadata in one event: a ``chmod`` after the rename raises a separate
    ``IN_ATTRIB`` that a slave's watcher can classify as a local edit and upload
    back to the master.
    """
    if file.mtime is not None:
        utime(part_path, (file.mtime, file.mtime))
    if file.permissions:
        set_permissions(part_path, file.permissions)


def _transfer_retry_params(config: Mapping[str, Any]) -> tuple[int, float, float]:
    """Return ``(max_attempts, min_wait, max_wait)`` for per-file retries."""
    return (
        config.get("TRANSFER_RETRY_ATTEMPTS", TRANSFER_RETRY_ATTEMPTS_DEFAULT),
        config.get("TRANSFER_RETRY_MIN_WAIT", TRANSFER_RETRY_MIN_WAIT_DEFAULT),
        config.get("TRANSFER_RETRY_MAX_WAIT", TRANSFER_RETRY_MAX_WAIT_DEFAULT),
    )


# Temporary receive-only participants: a 409 conflict is terminal for the
# submitted local revision. The path -> sha map suppresses re-uploading the same
# bytes on later watcher/cycle passes; a changed sha (the user replaced or edited
# the file) is a new revision and is sent again. Kept in-process: the session
# state is ephemeral, exactly like the share.
_TEMPORARY_CONFLICT_SUPPRESSED: dict[str, str] = {}
_TEMPORARY_CONFLICT_SUPPRESSED_CAP = 4096


def is_temporary_conflict_suppressed(file: File) -> bool:
    """Whether *file* is the revision a receive-only host already refused."""
    if not (CONFIG.get("TEMPORARY_ACTIVE") and CONFIG.get("SYNC_DIRECTION") == "upload-only"):
        return False
    sha = _TEMPORARY_CONFLICT_SUPPRESSED.get(file.filepath)
    if sha is None:
        return False
    if sha == file.sha256sum:
        return True
    # The source changed: the previous conflict no longer describes it.
    _TEMPORARY_CONFLICT_SUPPRESSED.pop(file.filepath, None)
    return False


def _suppress_temporary_conflict(file: File) -> None:
    """Remember a refused revision for this ephemeral session."""
    if not (CONFIG.get("TEMPORARY_ACTIVE") and CONFIG.get("SYNC_DIRECTION") == "upload-only"):
        return
    if len(_TEMPORARY_CONFLICT_SUPPRESSED) >= _TEMPORARY_CONFLICT_SUPPRESSED_CAP:
        _TEMPORARY_CONFLICT_SUPPRESSED.clear()
    if file.sha256sum is None:
        # Nothing identifies the refused revision: suppress nothing.
        _TEMPORARY_CONFLICT_SUPPRESSED.pop(file.filepath, None)
        return
    _TEMPORARY_CONFLICT_SUPPRESSED[file.filepath] = file.sha256sum


def _emit_transfer_failed(
    op: str, filepath: str, message: str, *, transfer_id: str | None = None
) -> None:
    """Surface a permanent/exhausted transfer failure as a structured event."""
    emit_event(
        UiEventName.transfer_failed,
        op=op,
        file=filepath,
        message=message,
        transfer_id=transfer_id or current_transfer_id(),
    )


def _emit_auth_error(action: str, op: str, filepath: str) -> None:
    """Log and surface an authentication failure for a transfer.

    ``action`` is the human reason (``"Authentication failed"``); ``op`` is the
    gerund direction (``"downloading"`` / ``"uploading"``). Both the log line and
    the ``auth_error`` event carry the same sentence so the GUI prompt and the
    log agree.
    """
    message = f'{action} {op} "{filepath}"'
    log.error(message)
    emit_event(UiEventName.auth_error, message=message)


def _record_synced_base(
    file: File,
    vclock: dict[str, int] | None = None,
    version_id: str | None = None,
    corrected_mtime: int = 0,
) -> None:
    """Record the just-synced content hash as the new common-ancestor base.

    After a successful transfer (or a no-op because the server already held the
    file), local and remote agree on ``file.sha256sum``; persisting it lets the
    next reconciliation use a clock-independent three-way merge.
    Bookkeeping failures are swallowed so they never abort a successful transfer.

    ``file.filepath`` may be bucket-relative (files parsed from a remote listing)
    or absolute (real-time events). ``record_base`` keys by absolute path, so a
    relative path is resolved against ``LOCAL_BUCKET`` first — a raw relative
    path would silently produce a no-op and the merge base would never exist,
    degrading every later reconciliation to the legacy mtime heuristic.

    ``vclock`` is the merged clock the receiver should record on accept
    (convergence invariant, ADR-0022 §5). On download it is the remote-advertised clock;
    on upload it is the local effective clock the client just pushed. When
    absent, ``merge_and_record`` falls back to merging the stored clock.

    Persistence: during a full reconcile cycle the record is held in memory and
    flushed once by the single ``sync_state.flush()`` at the end of the cycle
    (``sync.py``), avoiding redundant per-file rewrites of the entire version
    map. For **real-time** transfers (watcher uploads / inbound event downloads,
    detected via ``is_sync_cycle_active`` being False) the merge base is
    persisted immediately instead: a process kill between a watcher upload and
    the next cycle flush would otherwise lose the in-memory base, and a file
    then deleted while the process was dead would be resurrected on restart
    (the offline-deletion minting in ``sync()`` has no base to mint from). The
    tombstone store already persists every marker immediately (same pattern).
    """
    try:
        from hsync_client.state.sync_state import flush, merge_and_record, record_base
        from hsync_client.transfer.download import _local_dest_path

        if file.filepath and file.sha256sum:
            if Path(file.filepath).is_absolute():
                abs_path = file.filepath
            else:
                abs_path = _local_dest_path(file) or str(
                    Path(CONFIG["LOCAL_BUCKET"]) / file.filepath
                )
            if vclock is not None:
                merge_and_record(
                    abs_path, file.sha256sum, vclock, remote_corrected_mtime=corrected_mtime
                )
            else:
                record_base(
                    abs_path,
                    file.sha256sum,
                    version_id=version_id,
                    corrected_mtime=corrected_mtime,
                )
            # Real-time transfers (not inside a full-sync cycle) persist the
            # merge base durably so a crash cannot lose it. Full-sync transfers
            # defer to the single end-of-cycle flush (batch).
            from hsync_client.sync.cycle_state import is_sync_cycle_active

            if not is_sync_cycle_active():
                flush()
                # Durable-persistence marker: emitted only after the flush
                # actually hit disk. Black-box offline-change tests wait for it
                # before SIGKILLing the process so the offline-deletion minting
                # on restart has a merge base to mint from (deterministic kill
                # point; see test_bb_server_offline_changes).
                log.debug(f'Merge base persisted for "{file.filepath}"')
    except Exception as e:  # pragma: no cover - bookkeeping must never break sync
        log.debug(f'Could not record sync-state for "{file.filepath}": {e}')


def _compress_to_temp_file(filepath: str) -> str:
    """Stream-compress *filepath* into a temporary file; return its path.

    Used by the compressed-upload branch so neither the original content nor
    the zstd frame is ever fully buffered in RAM. The caller owns the returned
    path and must delete it; on compression failure the temp file is removed
    before raising.
    """
    fd, tmp_path = mkstemp(prefix="hsync-upload-", suffix=".zst")
    close(fd)
    try:
        compress_file_to_file(filepath, tmp_path, level=compression_level(transfer_type="upload"))
    except BaseException:
        with suppress(OSError):
            remove(tmp_path)
        raise
    return tmp_path


class _SizedStreamingBody:
    """Streaming request body that advertises its exact length.

    ``requests`` frames a bare generator body with ``Transfer-Encoding:
    chunked`` because it cannot measure it; paired with a manual
    ``Content-Length`` that produces a request carrying both framing headers,
    which strict HTTP/1.1 parsers (h11/uvicorn) reject as malformed ("Invalid
    HTTP request received"). Exposing ``__len__`` lets ``requests`` frame the
    request with a single ``Content-Length`` while still streaming each chunk
    from disk.
    """

    def __init__(self, chunks: Iterator[bytes], length: int) -> None:
        self._chunks = chunks
        self._length = length

    def __len__(self) -> int:
        return self._length

    def __iter__(self) -> Iterator[bytes]:
        return iter(self._chunks)


def _build_multipart_streaming(
    file_path: str,
    fields: dict,
    boundary: str,
    file_field_name: str = "file",
    filename: str | None = None,
    offset: int = 0,
    bandwidth_limit: int | None = None,
    on_progress: Callable[[int], None] | None = None,
):
    """Construct a streaming multipart/form-data body.

    Returns ``(body, content_type)`` where ``body`` is a
    :class:`_SizedStreamingBody` streaming the multipart payload from disk
    (never loaded into memory) and advertising its exact length via ``__len__``
    so ``requests`` frames the request with ``Content-Length`` instead of
    chunked transfer-encoding.
    """
    if filename is None:
        filename = Path(file_path).name

    file_size = Path(file_path).stat().st_size - offset
    file_size = max(file_size, 0)

    # Pre-compute body parts so Content-Length is exact
    field_parts: list[bytes] = [
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'
        ).encode()
        for name, value in fields.items()
    ]

    # Sanitize the filename for use in the multipart header: a double quote
    # would close the quoted-string early and CRLF sequences would inject
    # arbitrary headers into the body. Replace them with underscores so the
    # header stays well-formed even with a hostile local filename.
    safe_filename = filename.replace('"', "_").replace("\r", "_").replace("\n", "_")
    file_header = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{file_field_name}"; '
        f'filename="{safe_filename}"\r\n'
        f"Content-Type: {CONTENT_TYPE_OCTET_STREAM}\r\n\r\n"
    ).encode()
    file_trailer = b"\r\n"
    closing = f"--{boundary}--\r\n".encode()

    content_length = (
        sum(len(p) for p in field_parts)
        + len(file_header)
        + file_size
        + len(file_trailer)
        + len(closing)
    )
    content_type = f"multipart/form-data; boundary={boundary}"

    def _generator():
        yield from field_parts
        yield file_header
        sent = 0
        from hsync_client.transfer.upload import _UPLOAD_CHUNK_SIZE

        with open(file_path, "rb") as fh:
            if offset > 0:
                fh.seek(offset)
            while True:
                chunk = fh.read(_UPLOAD_CHUNK_SIZE)
                if not chunk:
                    break
                yield chunk
                sent += len(chunk)
                if on_progress is not None:
                    on_progress(sent)
                if bandwidth_limit:
                    delay = get_throttle_delay(len(chunk), bandwidth_limit, "upload")
                    if delay > 0:
                        time_sleep(delay)
        yield file_trailer
        yield closing

    return _SizedStreamingBody(_generator(), content_length), content_type


class _CountingReader:
    """Count and throttle compressed wire bytes consumed by the zstd reader."""

    def __init__(self, stream: Any, bandwidth_limit: int | None = None) -> None:
        self._stream = stream
        self._bw_limit = bandwidth_limit
        self.bytes_read = 0

    def _throttle(self, nbytes: int) -> None:
        if not self._bw_limit:
            return
        delay = get_throttle_delay(nbytes, self._bw_limit, "download")
        if delay > 0:
            time_sleep(delay)

    def read(self, size: int = -1) -> bytes:
        data = self._stream.read(size)
        if data:
            self.bytes_read += len(data)
            self._throttle(len(data))
        return data

    def readinto(self, buffer: Any) -> int:
        readinto = getattr(self._stream, "readinto", None)
        if readinto is None:
            data = self.read(len(buffer))
            count = len(data)
            buffer[:count] = data
            return count
        count = readinto(buffer) or 0
        self.bytes_read += count
        if count:
            self._throttle(count)
        return count

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)


# =============================================================================
# File Stability Check
# =============================================================================


def is_file_stable(file: File, interval: float | None = None) -> bool:
    """
    Check if a file has stopped being written to.

    Compares file size and modification time at two points in time to detect
    if the file is still being modified. Used to wait for file writes to
    complete before uploading.

    Args:
        file: File object to check.
        interval: Seconds to wait between checks. If None, uses the configured
                  STABILITY_DELAY from CONFIG, or falls back to the default.

    Returns:
        True if file size and mtime are stable, False if still changing.
    """
    # Determine interval: explicit parameter > CONFIG > default
    if interval is None:
        interval = CONFIG.get("STABILITY_DELAY", FILE_STABILITY_INTERVAL_DEFAULT)
    if not file.filepath:
        return True

    before = file_signature(file.filepath)
    if before is None:
        return True

    time_sleep(interval)

    after = file_signature(file.filepath)
    if after is None:
        return True

    log.debug(
        f'Writing file: "{file.filepath}" '
        f"(size: {format_bytes(before[0])} -> {format_bytes(after[0])}, "
        f"mtime: {before[1]} -> {after[1]})"
    )

    return before == after


def _file_already_settled(file: File) -> bool:
    """True when *file* has not been written for at least ``STABILITY_DELAY``.

    Used by the conservative stability path to skip a full size+mtime poll
    when the first ``stat`` already shows an mtime older than the configured
    delay. A writer that is still appending would have refreshed ``mtime``.
    ``from_closed`` never uses this shortcut: the 0.3s re-check stays
    mandatory after ``IN_CLOSE_WRITE``.
    """
    if not file.filepath:
        return True
    try:
        mtime = Path(file.filepath).stat().st_mtime
    except OSError:
        # Deleted / unreadable: same degradation as ``is_file_stable``.
        return True
    delay = CONFIG.get("STABILITY_DELAY", FILE_STABILITY_INTERVAL_DEFAULT)
    return (wall_time() - mtime) >= delay


def _apply_stat_metadata(file: File, st: stat_result) -> None:
    """Copy size, timestamps, and mode from a ``stat`` result onto *file*."""
    file.size = st.st_size
    file.mtime = int(st.st_mtime)
    file.ctime = int(st.st_ctime)
    file.permissions = mode_to_octal(st.st_mode)


# =============================================================================
# No-Op Logging
# =============================================================================


def nothing_to_do(file: File) -> None:
    """
    Log that a file requires no action (already in sync).

    Args:
        file: File that is already synchronized.
    """
    log.debug(f'"{file.filepath}"')
