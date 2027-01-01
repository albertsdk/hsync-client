# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""File and symlink download path (streaming, resume, verification)."""

import errno
import hashlib
import hmac
import re
from collections.abc import Callable
from dataclasses import dataclass
from os import fsync, remove
from pathlib import Path
from time import monotonic
from time import sleep as time_sleep
from typing import IO, Any, cast

import zstandard as zstd
from hsync_common.compression import (
    CONTENT_ENCODING_ZSTD,
    decompress_stream,
)
from hsync_common.constants import (
    HEADER_CHECKSUM_SHA256,
    HEADER_UNCOMPRESSED_SIZE,
    PARTIAL_DELTA_LIT_SUFFIX,
    PARTIAL_DELTA_SUFFIX,
)
from hsync_common.disk import check_free_space
from hsync_common.format import format_bytes, format_duration
from hsync_common.fs import sync_directory
from hsync_common.hashing import adaptive_chunk_size, compute_sha256, is_sha256_hex
from hsync_common.models.file import File
from hsync_common.models.sentinel import is_sentinel_file
from hsync_common.path_validation import (
    resolve_within,
)
from hsync_common.protocol.transfer_progress import P2P_TRANSFER_ID_HEADER
from hsync_common.text import safe_json_for_log
from hsync_common.transfer_paths import transfer_sidecar
from loguru import logger as log
from requests import RequestException
from requests.exceptions import SSLError
from urllib3.exceptions import HTTPError as StreamError

from hsync_client.config.constants import (
    HTTP_TIMEOUT_DEFAULT,
    PARTIAL_DOWNLOAD_SUFFIX,
    ActionLabel,
)
from hsync_client.config.model import CONFIG
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p.sources import (
    P2PCandidateMap,
    P2PPeerSource,
    P2PSourceResolver,
    PeerFailureKind,
)
from hsync_client.runtime.errors import (
    DownloadNotCommittedError,
    PermanentDownloadError,
    RateLimitedError,
    RemoteVersionChangedError,
    ServerBusyError,
    ServerError,
)
from hsync_client.runtime.retry import (
    retry_on_transient_transfer_error,
    transfer_retry_params,
)
from hsync_client.state.local_plan import (
    has_local_plan,
    local_copy_changed,
    plan_local_content,
)
from hsync_client.state.tombstones import deletion_marker_snapshot, destination_mutation_since
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.telemetry.progress import (
    ProgressReporter,
    current_transfer_id,
    transfer_attempt,
)
from hsync_client.transfer.common import (
    _CountingReader,
    _emit_auth_error,
    _emit_transfer_failed,
    _record_synced_base,
    apply_remote_metadata,
    nothing_to_do,
    server_error,
)
from hsync_client.transfer.delta import (
    DeltaTransferError,
    download_file_delta,
    prepare_delta_download,
)
from hsync_client.transfer.early_download import early_downloads
from hsync_client.utils.fs_ops import clear_read_only, replace_with_retry
from hsync_client.utils.http import bucket_uri, get_ssl_verify, parse_retry_after, request_headers
from hsync_client.utils.http import http_get as get
from hsync_client.utils.paths import (
    local_path_length_ok,
    make_dirs_recorded,
    normalize_bucket_relpath,
    path_lock,
    register_inflight_partial,
    unregister_inflight_partial,
)
from hsync_client.utils.paths import open_partial_no_follow as _open_partial_no_follow
from hsync_client.utils.throttle import get_throttle_delay

# =============================================================================
# Download Operations
# =============================================================================


def _local_dest_path(file: File) -> str | None:
    """Return the absolute local destination path for a downloaded *file*.

    The remote ``file.filepath`` is relative to the bucket; the local copy lives
    under ``LOCAL_BUCKET``. Shared by the downloader and the per-path lock key so
    a download serializes against any other operation on the same local path.

    The remote path is untrusted: it is validated (no traversal, absolute
    paths, backslashes or internal engine artifacts) and confined to
    ``LOCAL_BUCKET`` even against symlink escapes. Returns ``None`` when the
    remote path is unsafe and must be rejected.
    """
    return resolve_within(CONFIG["LOCAL_BUCKET"], file.filepath)


_CONTENT_RANGE_RE = re.compile(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)\Z")


class _PeerSourceFailure(Exception):
    """A source-local failure that must advance to the next candidate.

    ``retry_after_s`` carries the delay a saturated seeder asked for
    (``Retry-After``): the source is deferred for that interval instead of being
    counted as a health failure (ADR-0030).
    """

    def __init__(
        self,
        kind: PeerFailureKind,
        message: str,
        *,
        discard_partial: bool = False,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.discard_partial = discard_partial
        self.retry_after_s = retry_after_s


class _RestartMasterDownload(Exception):
    """Retry the canonical master once without a stale partial prefix."""


def _normalized_download_path(file: File) -> str | None:
    """Return the canonical bucket-relative path used on P2P source requests."""
    return normalize_bucket_relpath(str(file.filepath), CONFIG["LOCAL_BUCKET"])


def _download_delivery_echo(
    inventory_observer: InventoryObserver,
    file: File,
    full_save_path: str,
    write_cap: int,
    source: P2PPeerSource | None,
    transfer_id: str = "",
) -> Callable[[int], None] | None:
    """Delivery echo for a master-served download, or ``None``.

    The receiver (this node) reports the bytes it stored, so the serving master's
    row shows the delivered scale instead of its own transport counter. Only a
    canonical-master download echoes (``source is None``): a seeder-served
    download carries the same session, but the master is not the one serving it,
    so its frames would be pure noise (and, keyed by path, could land on an
    unrelated concurrent serve). The no-op observer (central server) sends
    nothing, and engine sentinels are skipped like every other progress emitter.
    """
    if source is not None:
        return None
    rel = _normalized_download_path(file)
    if rel is None or is_sentinel_file(full_save_path):
        return None

    def report(transferred: int) -> None:
        inventory_observer.report_received(rel, transferred, write_cap, transfer_id=transfer_id)

    return report


def _valid_content_range(value: str | None, *, start: int, total: int) -> bool:
    if value is None:
        return False
    match = _CONTENT_RANGE_RE.fullmatch(value.strip())
    if match is None:
        return False
    response_start, response_end, response_total = (int(part) for part in match.groups())
    return (
        response_start == start
        and response_total == total
        and response_end == total - 1
        and response_start <= response_end
    )


def _peer_transport_failure_kind(exc: RequestException) -> PeerFailureKind:
    if isinstance(exc, SSLError):
        detail = str(exc).lower()
        if "fingerprint" in detail or "certificate" in detail:
            return PeerFailureKind.pin_changed
        return PeerFailureKind.tls
    return PeerFailureKind.transport


def _discard_partial(path: str) -> bool:
    try:
        remove(path)
    except FileNotFoundError:
        return True
    except OSError as exc:
        log.error(f'{ActionLabel.DOWNLOAD} Could not remove partial file "{path}": {exc}')
        return False
    return True


def download_file(
    file: File,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    *,
    candidates: P2PCandidateMap | None = None,
    source_resolver: P2PSourceResolver | None = None,
    refresh_peer_sources: bool = False,
) -> bool:
    """
    Download a file from the remote server with per-file retry/backoff.

    Wraps :func:`_download_file_attempt` in an exponential-backoff retry policy
    so a single transient network blip (timeout, connection reset, 5xx) does not
    leave the file unsynced until the next full sync. Permanent errors (4xx) are
    never retried. When every attempt is exhausted the failure is surfaced as a
    ``transfer_failed`` event for the UI and ``False`` is returned, so the sync
    cycle counts the failure instead of reporting success.

    The whole download holds the per-path lock so a concurrent upload or
    inbound delete of the same local path cannot interleave and lose the update.

    Args:
        file: File object with remote metadata (filepath, sha256sum, etc.).

    Returns:
        ``False`` when the file did not arrive: the retries were exhausted, the
        source refused it, or the local copy changed meanwhile. ``True`` when it
        did, or when the path was skipped (platform limit, local deletion).

    Raises:
        DownloadPostponedError: The source is still receiving the file, which this
            device already copies; its commit is announced by an event.
    """
    if not file.filepath or not file.name:
        log.error("Invalid file metadata: missing filepath or name")
        return True

    # Check the names actually written: the final path and the .hsync-part /
    # .delta.hsync-part / .delta.lit.hsync-part temporaries the transfer opens (and parks)
    # before the atomic commit. ``transfer_sidecar`` bounds each artifact, so a
    # filename at the component limit is never skipped for a suffix it no longer
    # carries.
    if not all(
        local_path_length_ok(CONFIG.get("LOCAL_BUCKET", ""), name)
        for name in (
            file.filepath,
            transfer_sidecar(file.filepath, PARTIAL_DOWNLOAD_SUFFIX),
            transfer_sidecar(file.filepath, PARTIAL_DELTA_SUFFIX),
            transfer_sidecar(file.filepath, PARTIAL_DELTA_LIT_SUFFIX),
        )
    ):
        log.warning(
            f'{ActionLabel.SKIP} Path exceeds this platform limit; skipping "{file.filepath}"'
        )
        return True

    # The remote path is untrusted: refuse anything that would escape the
    # local bucket (traversal, absolute paths, symlink hops, engine files).
    dest = _local_dest_path(file)
    if dest is None:
        log.warning(f'{ActionLabel.SECURITY} Rejected unsafe download path "{file.filepath}"')
        emit_event(
            UiEventName.security_rejected,
            op="download",
            path=file.filepath,
            message="unsafe remote path rejected",
        )
        return False

    max_attempts, min_wait, max_wait = transfer_retry_params(CONFIG)
    attempt = retry_on_transient_transfer_error(max_attempts, min_wait, max_wait)(
        _download_file_attempt
    )
    try:
        with transfer_attempt(early_downloads().transfer_id(dest)), path_lock(dest):
            if not has_local_plan(file):
                local = File.get(dest)
                plan_local_content(file, local.sha256sum if local else None)
            attempt(
                file,
                inventory_observer=inventory_observer,
                candidates=candidates,
                source_resolver=source_resolver,
                refresh_peer_sources=refresh_peer_sources,
            )
    except (RequestException, ServerError) as exc:
        log.error(f'Download failed after retries for "{file.filepath}": {exc}')
        _emit_transfer_failed(
            "download",
            file.filepath,
            str(exc),
            transfer_id=getattr(exc, "transfer_id", None),
        )
        return False
    except DownloadNotCommittedError as exc:
        log.warning(f'"{file.filepath}" was not downloaded: {exc}')
        return False
    return True


def _build_download_request(
    file: File,
    normalized_path: str,
    source: P2PPeerSource | None,
    source_resolver: P2PSourceResolver | None,
    resume_offset: int,
    own_cid: Any,
) -> tuple[str, dict[str, str], dict[str, str]]:
    """Build ``(uri, headers, params)`` for a master or peer download."""
    if source is None:
        uri = bucket_uri(CONFIG, "files/download")
        headers: dict[str, str] = request_headers()
        headers["Accept-Encoding"] = (
            CONTENT_ENCODING_ZSTD if CONFIG.get("COMPRESSION_ENABLED", True) else "identity"
        )
        params: dict[str, str] = {"filename": normalized_path}
        if own_cid:
            params["cid"] = own_cid
    else:
        if source_resolver is None:
            raise RuntimeError("peer source requires a resolver")
        uri = source.download_url
        headers = source_resolver.request_headers(
            source,
            resumed=resume_offset > 0,
            compression_enabled=CONFIG.get("COMPRESSION_ENABLED", True),
        )
        params = {"filename": normalized_path}
        # ``requests`` drops a ``None`` query value: an unknown digest is omitted.
        if file.sha256sum is not None:
            params["sha256"] = file.sha256sum
        params["cid"] = own_cid or ""
    if resume_offset > 0:
        headers["Range"] = f"bytes={resume_offset}-"
        headers["Accept-Encoding"] = "identity"
    return uri, headers, params


def _peer_only_failure(
    source: P2PPeerSource | None,
    kind: PeerFailureKind,
    message: str,
    *,
    discard_partial: bool = False,
) -> None:
    """Raise the peer-channel failure when a seeder served this download.

    Every integrity check runs on two channels: a peer failure is raised so the
    resolver ranks the next source, while the master channel logs and swallows
    the same condition. Centralizing the branch keeps the two channels from
    drifting — a missing ``if source`` test used to turn a peer defect into a
    silent success.
    """
    if source is not None:
        raise _PeerSourceFailure(kind, message, discard_partial=discard_partial)


@dataclass(frozen=True, slots=True)
class _DownloadPlan:
    """Validated response headers for one download attempt.

    ``stored_length`` is the length of the *stored* body this response
    describes: ``Content-Length`` for an identity body, ``X-Uncompressed-Size``
    for a zstd one. It is authoritative over the listing's declared size (the
    response speaks for the version it is sending) and is ``None`` when the
    response does not frame its body.
    """

    content_length: int | None
    expected_sha: str
    server_sha256: str | None
    is_compressed: bool
    stored_length: int | None


@dataclass(frozen=True, slots=True)
class _DownloadTarget:
    """Resolved destination for one download attempt (pre-flight state)."""

    full_save_path: str
    partial_file_path: str
    dest_existed: bool
    dest_marker: tuple[str, tuple[tuple[str, int], ...]] | None


@dataclass(frozen=True, slots=True)
class _OpenedDownload:
    """Established upstream connection plus the validated resume offset."""

    response: Any
    headers: dict[str, str]
    resume_offset: int
    rtt_seconds: float


def _already_up_to_date(
    file: File, full_save_path: str, inventory_observer: InventoryObserver
) -> bool:
    """True when the local copy already holds the remote content.

    The mtime shortcut alone is not enough: an equal (or newer) local mtime with
    *different* content is exactly the conflict case — the caller has already
    preserved the local copy, and skipping here would prevent the master's
    version from ever arriving. Skip only when the content is genuinely
    identical, or when no well-formed hash is available to disprove the mtime
    shortcut.
    """
    if not Path(full_save_path).exists():
        return False
    if file.mtime is None or Path(full_save_path).stat().st_mtime < file.mtime:
        return False
    expected = file.sha256sum or ""
    if (
        expected
        and is_sha256_hex(expected)
        and not hmac.compare_digest(compute_sha256(full_save_path), expected)
    ):
        return False
    nothing_to_do(file)
    inventory_observer.upsert(file)
    return True


def _finalize_download(
    file: File,
    full_save_path: str,
    t0: float,
    *,
    source: P2PPeerSource | None = None,
    source_resolver: P2PSourceResolver | None = None,
    rtt_seconds: float = 0.0,
    wire_bytes: int = 0,
    body_seconds: float = 0.0,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> None:
    """Complete a committed download: log, event and merge base.

    Delta and full transfers share this post-condition so they cannot diverge on
    the recorded merge base. The metadata was applied before the commit
    (:func:`~hsync_client.transfer.common.apply_remote_metadata`).
    """
    source_detail = f" source_cid={source.cid}" if source is not None else ""
    log.info(
        f'{ActionLabel.DOWNLOAD} "{full_save_path}" {format_bytes(file.size)} '
        f"{format_duration(monotonic() - t0, subsecond=True)}{source_detail}"
    )
    extra: dict[str, Any] = {"source_cid": source.cid} if source is not None else {}
    emit_event(
        UiEventName.transfer,
        op="download",
        file=full_save_path,
        size=file.size or 0,
        transfer_id=current_transfer_id(),
        **extra,
    )
    if source is not None and source_resolver is not None:
        source_resolver.record_success(
            source,
            rtt_seconds=rtt_seconds,
            bytes_transferred=wire_bytes,
            body_seconds=body_seconds,
        )
    from hsync_client.transfer.upload import _remote_corrected_mtime, _remote_vclock

    _record_synced_base(
        file,
        vclock=_remote_vclock(file),
        corrected_mtime=_remote_corrected_mtime(file),
    )
    inventory_observer.upsert(file)


def _try_delta_download(
    file: File,
    full_save_path: str,
    t0: float,
    inventory_observer: InventoryObserver,
) -> bool:
    """Rebuild the file from its recorded base; True when the delta succeeded.

    Any recoverable failure falls through to the full-download body (same
    attempt). A busy peer is left to the retry policy, which waits as asked.
    """
    ctx = prepare_delta_download(file, full_save_path)
    if ctx is None:
        return False
    try:
        download_file_delta(file, ctx)
        _finalize_download(
            file,
            full_save_path,
            t0,
            inventory_observer=inventory_observer,
        )
    except ServerBusyError:
        raise
    except (DeltaTransferError, ServerError, OSError) as exc:
        log.warning(f'Delta download for "{file.filepath}" fell back to full transfer ({exc})')
        return False
    return True


def _resolve_resume_offset(
    file: File, partial_file_path: str, *, force_restart: bool
) -> int | None:
    """Offset to resume from, or ``None`` when the caller must skip the file."""
    if force_restart:
        return 0 if _discard_partial(partial_file_path) else None
    if not Path(partial_file_path).exists():
        return 0
    try:
        resume_offset = Path(partial_file_path).stat().st_size
    except OSError as exc:
        log.warning(f'Could not inspect partial file for "{file.filepath}": {exc}')
        _discard_partial(partial_file_path)
        return 0
    if resume_offset >= file.size:
        log.warning(f'Invalid full-size partial for "{file.filepath}", restarting download')
        return 0 if _discard_partial(partial_file_path) else None
    if resume_offset > 0:
        log.info(
            f'{ActionLabel.RESUME} "{file.filepath}" from '
            f"{format_bytes(resume_offset)}/{format_bytes(file.size)}"
        )
    return resume_offset


def _has_download_space(file: File, full_save_path: str, resume_offset: int) -> bool:
    """Size-aware disk-space guard: False when the file must be skipped.

    Skipping avoids a mid-transfer ENOSPC that would waste bandwidth and leave a
    ``.hsync-part`` behind. The rule itself lives in ``hsync-common``
    (``check_free_space``), shared with the server and the master upload guard.
    """
    space = check_free_space(
        str(Path(full_save_path).parent),
        reserve_bytes=CONFIG.get("MIN_FREE_DISK_SPACE", 0),
        incoming_bytes=max(file.size - resume_offset, 0),
    )
    if space.error is not None:
        log.warning(f"Could not check disk space: {space.error}")
        return True
    if space.ok:
        return True
    log.error(
        f'Insufficient disk space for "{file.filepath}": '
        f"{space.free_mb} MB available, {space.required_mb} MB required"
    )
    # A skipped download is a file that will not arrive: the terminal event the
    # GUI aggregates ("N transfers failed") is the only way it is not silent.
    emit_event(
        UiEventName.transfer_failed,
        op="download",
        file=file.filepath,
        message=(
            f"Insufficient disk space ({space.free_mb} MB available, "
            f"{space.required_mb} MB required)"
        ),
        transfer_id=current_transfer_id(),
    )
    return False


def _raise_source_status_failure(status: int, response) -> None:
    """Map a non-200/206 status from a peer source to a deferrable failure."""
    retry_after_s = parse_retry_after(response.headers.get("Retry-After"))
    response.close()
    if status in (400, 401, 403):
        kind = PeerFailureKind.unauthorized
    elif status == 404:
        kind = PeerFailureKind.not_found
    elif status == 409:
        kind = PeerFailureKind.conflict
    elif status in (429, 503):
        # 503 (busy) and 429 (rate limit) both mean "come back later": the source
        # is deferred for Retry-After rather than counted unhealthy.
        kind = PeerFailureKind.busy
    elif 400 <= status < 500:
        kind = PeerFailureKind.malformed
    else:
        kind = PeerFailureKind.transport
    raise _PeerSourceFailure(
        kind,
        f"Seeder returned HTTP {status}",
        discard_partial=status == 416,
        retry_after_s=retry_after_s,
    )


def _serves_another_version(response, file: File) -> bool:
    """Whether the response names a content digest other than the listed one."""
    listed = file.sha256sum
    served = response.headers.get(HEADER_CHECKSUM_SHA256)
    if not (is_sha256_hex(listed) and is_sha256_hex(served)):
        return False
    return not hmac.compare_digest(served.lower(), cast(str, listed).lower())


def _version_changed_error(file: File) -> RemoteVersionChangedError:
    """The deferral for a remote copy that is newer than its listing."""
    return RemoteVersionChangedError(
        f'"{file.filepath}" is no longer the version the listing declares; '
        "the remote copy changed since it was listed"
    )


def _accept_download_response(
    response,
    file: File,
    source: P2PPeerSource | None,
    resume_offset: int,
    partial_file_path: str,
) -> int | None:
    """Validate the response status; return the effective resume offset.

    ``None`` means the caller must skip the file. Retryable channels
    (``_PeerSourceFailure``, ``ServerError``, ``_RestartMasterDownload``,
    ``RemoteVersionChangedError``) are
    raised so the caller's retry policy reacts. A server that ignores ``Range``
    is normalized to a full restart.
    """
    status = response.status_code
    if source is not None and status not in (200, 206):
        _raise_source_status_failure(status, response)

    if status in (401, 403):
        _emit_auth_error("Authentication failed", "downloading", file.filepath)
        response.close()
        return None
    if status == 404:
        log.error(f'File not found on server: "{file.filepath}"')
        response.close()
        return None
    if status == 416:
        response.close()
        if resume_offset:
            if not _discard_partial(partial_file_path):
                return None
            raise _RestartMasterDownload
        log.error(f'Unexpected range response downloading "{file.filepath}"')
        return None
    if status == 429:
        # Transient: the server is rate-limiting (Retry-After names its window).
        # Raising makes the retry policy wait and re-attempt the file instead of
        # silently skipping it until the next cycle/RESYNC.
        retry_after_s = parse_retry_after(response.headers.get("Retry-After"))
        response.close()
        raise RateLimitedError(
            f'Server rate-limited downloading "{file.filepath}"',
            retry_after_s=retry_after_s,
        )
    if status >= 500:
        response.close()
        raise server_error(
            f'Server error downloading "{file.filepath}": {status}',
            response.headers.get("Retry-After"),
        )
    if status not in (200, 206):
        log.error(f'Unexpected status downloading "{file.filepath}": {status}')
        response.close()
        return None

    if status == 206 and source is None and _serves_another_version(response, file):
        # The partial holds the listed version: the bytes offered here belong to
        # a later one, so neither may be appended to the other.
        response.close()
        _discard_partial(partial_file_path)
        raise _version_changed_error(file)

    if status == 206 and (
        resume_offset == 0
        or not _valid_content_range(
            response.headers.get("Content-Range"),
            start=resume_offset,
            total=file.size,
        )
    ):
        response.close()
        _discard_partial(partial_file_path)
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            "Invalid Content-Range",
            discard_partial=True,
        )
        log.error(f'Invalid Content-Range downloading "{file.filepath}"')
        return None

    # A 200 for a ranged request means the server ignored Range: restart.
    if resume_offset > 0 and status == 200:
        log.debug("Server does not support Range requests, restarting download")
        if not _discard_partial(partial_file_path):
            response.close()
            return None
        return 0
    return resume_offset


def _validate_download_headers(
    response,
    file: File,
    source: P2PPeerSource | None,
    request_headers: dict[str, str],
) -> _DownloadPlan | None:
    """Extract and validate Content-Length, checksums and Content-Encoding.

    ``None`` means the caller must skip the file; the caller's ``finally`` owns
    the response close and the ``.hsync-part`` cleanup for those paths.
    """
    raw_content_length = response.headers.get("Content-Length")
    content_length: int | None = None
    if raw_content_length is not None:
        if not (
            isinstance(raw_content_length, str)
            and raw_content_length.isascii()
            and raw_content_length.isdigit()
        ):
            _peer_only_failure(
                source,
                PeerFailureKind.malformed,
                "Invalid Content-Length",
                discard_partial=True,
            )
            log.error(f'Invalid Content-Length downloading "{file.filepath}"')
            return None
        content_length = int(raw_content_length)

    expected_sha = file.sha256sum or ""
    if not is_sha256_hex(expected_sha):
        _peer_only_failure(
            source,
            PeerFailureKind.hash_mismatch,
            "Invalid listing checksum",
            discard_partial=True,
        )
        log.error(f'Invalid expected checksum downloading "{file.filepath}"')
        return None
    expected_sha = expected_sha.lower()

    server_sha256 = response.headers.get(HEADER_CHECKSUM_SHA256)
    if source is not None:
        if not is_sha256_hex(server_sha256):
            _peer_only_failure(
                source,
                PeerFailureKind.hash_mismatch,
                "Invalid source checksum",
                discard_partial=True,
            )
        source_sha256 = cast(str, server_sha256)
        # Uppercase is rejected explicitly: a seeder must advertise the same
        # canonical lowercase digest the listing carries.
        if source_sha256 != source_sha256.lower() or not hmac.compare_digest(
            source_sha256, expected_sha
        ):
            _peer_only_failure(
                source,
                PeerFailureKind.hash_mismatch,
                "Invalid source checksum",
                discard_partial=True,
            )

    content_encoding = response.headers.get("Content-Encoding", "").strip().lower()
    if content_encoding not in ("", "identity", CONTENT_ENCODING_ZSTD):
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            f"Unsupported Content-Encoding: {content_encoding}",
            discard_partial=True,
        )
        log.error(f'Unsupported Content-Encoding downloading "{file.filepath}"')
        return None
    is_compressed = content_encoding == CONTENT_ENCODING_ZSTD
    if is_compressed and (
        response.status_code == 206
        or (source is not None and request_headers.get("Accept-Encoding") != CONTENT_ENCODING_ZSTD)
    ):
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            "Compressed response was not negotiated",
            discard_partial=True,
        )
        log.error(f'Compressed range response downloading "{file.filepath}"')
        return None

    stored_length, ok = _stored_body_length(response, file, content_length, is_compressed, source)
    if not ok:
        return None

    # The response says which version it is about to send. When that version is
    # not the one the listing describes, streaming the body could only end in a
    # digest mismatch: report the deferral now instead of transferring it.
    if source is None and _serves_another_version(response, file):
        raise _version_changed_error(file)

    return _DownloadPlan(
        content_length=content_length,
        expected_sha=expected_sha,
        server_sha256=cast(str | None, server_sha256),
        is_compressed=is_compressed,
        stored_length=stored_length,
    )


def _stored_body_length(
    response,
    file: File,
    content_length: int | None,
    is_compressed: bool,
    source: P2PPeerSource | None,
) -> tuple[int | None, bool]:
    """Length of the stored body the response streams, and whether to proceed.

    An identity body is framed by ``Content-Length``; a zstd body carries none,
    so ``X-Uncompressed-Size`` (when the sender provides it) is its stored
    length. Both come from the response itself, which is what makes them
    authoritative; a malformed value ends the attempt, exactly like a malformed
    ``Content-Length``.
    """
    if not is_compressed:
        return content_length, True
    raw_length = response.headers.get(HEADER_UNCOMPRESSED_SIZE)
    if raw_length is None:
        return None, True
    if not (isinstance(raw_length, str) and raw_length.isascii() and raw_length.isdigit()):
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            "Invalid X-Uncompressed-Size",
            discard_partial=True,
        )
        log.error(f'Invalid X-Uncompressed-Size downloading "{file.filepath}"')
        return None, False
    return int(raw_length), True


def _incoming_write_cap(file: File, stored_length: int | None) -> int:
    """Bytes this attempt may write: the response framing, else the listing size.

    The response speaks for the version it is sending, so its own length wins
    over the listing's declared size; the listing stays the fallback for a
    response that frames nothing (e.g. a peer that omits
    ``X-Uncompressed-Size``). ``MAX_INBOUND_SIZE`` remains the policy ceiling
    for both, because a framing header is remote input and must never raise the
    bound it is meant to describe.

    Raises:
        PermanentDownloadError: The authoritative length exceeds the ceiling.
    """
    cap = stored_length if stored_length is not None else file.size
    max_inbound_size = CONFIG.get("MAX_INBOUND_SIZE", 0)
    if max_inbound_size and cap > max_inbound_size:
        raise PermanentDownloadError(
            f'"{file.filepath}" exceeds the maximum download size ({max_inbound_size} bytes)'
        )
    return cap


def _prepare_download_target(file: File) -> _DownloadTarget | None:
    """Resolve the destination, create its directory and snapshot it.

    ``None`` means the caller must skip the file (unsafe path). The existence
    and deletion-marker snapshot are taken before the body streams so the final
    move can refuse to commit over a name deleted or recreated meanwhile.
    """
    full_save_path = _local_dest_path(file)
    if full_save_path is None:
        # Already gated in download_file; stay defensive for direct callers.
        log.error(f'Refusing unsafe download path "{file.filepath}"')
        return None
    make_dirs_recorded(str(Path(full_save_path).parent))
    return _DownloadTarget(
        full_save_path=full_save_path,
        partial_file_path=transfer_sidecar(full_save_path, PARTIAL_DOWNLOAD_SUFFIX),
        dest_existed=Path(full_save_path).exists(),
        dest_marker=deletion_marker_snapshot(full_save_path),
    )


def _open_download_stream(
    file: File,
    target: _DownloadTarget,
    *,
    resume_offset: int,
    source: P2PPeerSource | None,
    source_resolver: P2PSourceResolver | None,
) -> _OpenedDownload | None:
    """Build the request, fetch the response and validate its status.

    ``None`` means the attempt is done: the path could not be normalized or
    ``_accept_download_response`` decided to skip the file (it already closed
    the response). Retryable channels are raised for the caller's retry policy.
    """
    normalized_path = _normalized_download_path(file)
    if normalized_path is None:
        return None
    own_cid = CONFIG.get("CID")
    uri, headers, params = _build_download_request(
        file, normalized_path, source, source_resolver, resume_offset, own_cid
    )

    request_started = monotonic()
    try:
        if source is None:
            response = get(
                uri,
                headers=headers,
                params=params,
                stream=True,
                verify=get_ssl_verify(),
                timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
            )
        else:
            response = get(
                uri,
                headers=headers,
                params=params,
                stream=True,
                timeout=(2.0, 30.0),
                verify=False,
                cert_fingerprint=source.cert_fingerprint,
            )
    except RequestException as exc:
        if source is not None:
            raise _PeerSourceFailure(_peer_transport_failure_kind(exc), str(exc)) from exc
        raise
    rtt_seconds = monotonic() - request_started

    log.debug(f"Request URI: {uri}")
    log.debug(f"Request Header: {safe_json_for_log(headers)}")
    log.debug(f"Response status: {response.status_code}")

    accepted_offset = _accept_download_response(
        response, file, source, resume_offset, target.partial_file_path
    )
    if accepted_offset is None:
        return None
    return _OpenedDownload(
        response=response,
        headers=headers,
        resume_offset=accepted_offset,
        rtt_seconds=rtt_seconds,
    )


def _write_download_body(
    response,
    partial_file_path: str,
    counter_holder: list[_CountingReader | None],
    written_holder: list[int],
    wire_bytes_holder: list[int],
    *,
    resume_offset: int,
    sha256,
    file: File,
    write_cap: int,
    source: P2PPeerSource | None,
    reporter: ProgressReporter,
    is_compressed: bool,
) -> bool:
    """Write the (optionally decoded) body to the ``.hsync-part``.

    ``written``/``wire_bytes``/``counter`` are reported through ``*_holder`` so the
    caller can read them even when a decode error unwinds this function. Returns
    ``False`` when the attempt must end early (the resume prefix no longer matches).
    """
    chunk_size = adaptive_chunk_size(file.size)
    write_mode = "ab" if resume_offset > 0 else "wb"
    written_holder[0] = resume_offset
    wire_bytes_holder[0] = 0
    if resume_offset > 0:
        prefix_size = 0
        with _open_partial_no_follow(partial_file_path, "rb") as prefix:
            while prefix_chunk := prefix.read(chunk_size):
                prefix_size += len(prefix_chunk)
                sha256.update(prefix_chunk)
        if prefix_size != resume_offset:
            _peer_only_failure(
                source,
                PeerFailureKind.malformed,
                "Partial prefix changed",
                discard_partial=True,
            )
            log.error(f'Partial prefix changed for "{file.filepath}"')
            return False
    with _open_partial_no_follow(partial_file_path, write_mode) as output:
        if is_compressed:
            response.raw.decode_content = False
            counter = _CountingReader(
                response.raw, bandwidth_limit=CONFIG.get("MAX_BANDWIDTH_DOWNLOAD")
            )
            counter_holder[0] = counter
            # Duck-typed ``IO[bytes]``: what it does not wrap is delegated to the stream.
            for chunk in decompress_stream(
                cast(IO[bytes], counter),
                max_output_size=write_cap,
                read_size=max(1, min(chunk_size, max(write_cap, 1))),
            ):
                output.write(chunk)
                sha256.update(chunk)
                written_holder[0] += len(chunk)
                reporter.update(written_holder[0])
        else:
            dl_bw_limit = CONFIG.get("MAX_BANDWIDTH_DOWNLOAD")
            for chunk in response.iter_content(chunk_size=chunk_size):
                if not chunk:
                    continue
                written_holder[0] += len(chunk)
                wire_bytes_holder[0] += len(chunk)
                reporter.update(written_holder[0])
                if written_holder[0] > write_cap:
                    _peer_only_failure(
                        source,
                        PeerFailureKind.malformed,
                        "Body exceeds listing size",
                        discard_partial=True,
                    )
                    # Distinct from the absolute-cap check above ("maximum download
                    # size"): here the body outgrew the length the response itself
                    # announced, i.e. the remote copy changed while transferring.
                    raise RemoteVersionChangedError(
                        f'"{file.filepath}" received more bytes than the size '
                        f"declared by the remote ({write_cap} bytes); "
                        "the remote copy changed while transferring"
                    )
                output.write(chunk)
                sha256.update(chunk)
                delay = get_throttle_delay(len(chunk), dl_bw_limit, "download")
                if delay > 0:
                    time_sleep(delay)
        output.flush()
        fsync(output.fileno())
    return True


def _verify_download_digests(
    file: File,
    *,
    written: int,
    wire_bytes: int,
    content_length: int | None,
    stored_length: int | None,
    sha256,
    server_sha256,
    expected_sha: str,
    resume_offset: int,
    source: P2PPeerSource | None,
) -> bool:
    """Validate wire length, decoded size and digests; False ends the attempt early."""
    if content_length is not None and wire_bytes != content_length:
        if wire_bytes < content_length:
            message = f"Incomplete wire body ({wire_bytes}/{content_length} bytes)"
            _peer_only_failure(source, PeerFailureKind.transport, message)
            raise RequestException(message)
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            "Content-Length mismatch",
            discard_partial=True,
        )
        log.error(f'Content-Length mismatch downloading "{file.filepath}"')
        return False
    if stored_length is not None and written != stored_length:
        # The response framed its own body, so contradicting that framing is a
        # malformed source — not a listing whose size drifted.
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            f"Complete body has wrong size ({written}/{stored_length} bytes)",
            discard_partial=True,
        )
        log.error(f'Body does not match the response framing downloading "{file.filepath}"')
        return False
    sha256sum = sha256.hexdigest()
    if hmac.compare_digest(sha256sum, expected_sha):
        # The digest proves this body *is* the version the listing names, so its
        # real length wins over a listing size that no longer described it (an
        # entry produced before the metadata snapshot was coherent). Reconcile it
        # so the commit, the progress total and the local record stay truthful.
        if written != file.size:
            log.debug(
                f'Reconciled the listing size of "{file.filepath}" ({file.size} -> {written} bytes)'
            )
            file.size = written
        return True
    # Not the listed version: classify by how its length compares with the
    # listing. A peer raises its source failure first, so the deferral below is
    # the canonical master's path.
    if written < file.size:
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            f"Complete body has wrong size ({written}/{file.size} bytes)",
            discard_partial=True,
        )
        log.error(f'Incomplete body downloading "{file.filepath}"')
        return False
    if written > file.size:
        _peer_only_failure(
            source,
            PeerFailureKind.malformed,
            "Body exceeds listing size",
            discard_partial=True,
        )
        # The remote copy outgrew its listing, i.e. it is still being written:
        # defer it instead of skipping the path for the whole cycle.
        raise RemoteVersionChangedError(
            f'"{file.filepath}" received more bytes than the listing declares '
            f"({file.size} bytes); the remote copy changed since it was listed"
        )
    if is_sha256_hex(server_sha256):
        normalized_server_sha = cast(str, server_sha256).lower()
        if not hmac.compare_digest(sha256sum, normalized_server_sha):
            _peer_only_failure(
                source,
                PeerFailureKind.hash_mismatch,
                "Source checksum mismatch",
                discard_partial=True,
            )
            if resume_offset:
                raise _RestartMasterDownload
            log.error(f'Server checksum mismatch downloading "{file.filepath}"')
            return False
    _peer_only_failure(
        source,
        PeerFailureKind.hash_mismatch,
        "Listing checksum mismatch",
        discard_partial=True,
    )
    if resume_offset:
        raise _RestartMasterDownload
    log.error(f'Invalid checksum downloading "{file.filepath}"')
    return False


def _wire_bytes(counter: _CountingReader | None, fallback: int) -> int:
    """The wire count from *counter* when the body was counted, else *fallback*."""
    return counter.bytes_read if counter is not None else fallback


def _discard_partial_if(cleanup: bool, partial_file_path: str | None) -> None:
    """Discard the ``.hsync-part`` when the attempt asked for cleanup and it exists."""
    if cleanup and partial_file_path and Path(partial_file_path).exists():
        _discard_partial(partial_file_path)
        log.debug(f"Cleaned up partial file: {partial_file_path}")


def _move_into_place(
    file: File, staging: str, full_save_path: str, *, dest_existed: bool, dest_marker
) -> bool:
    """Rename verified bytes onto the destination; ``False`` when it was deleted."""
    if destination_mutation_since(full_save_path, dest_existed, dest_marker):
        log.info(
            f'Not committing "{file.filepath}": the destination was deleted '
            "or renamed while downloading"
        )
        return False
    if local_copy_changed(file, full_save_path):
        raise DownloadNotCommittedError("the local file changed since it was compared")
    try:
        apply_remote_metadata(file, staging)
    except OSError as exc:
        log.error(f'Could not apply metadata to "{file.filepath}": {exc}')
    clear_read_only(full_save_path)
    replace_with_retry(staging, full_save_path)
    sync_directory(Path(full_save_path).parent)
    return True


def _try_early_copy(file: File, inventory_observer: InventoryObserver) -> bool:
    """Commit the copy made while the source was receiving the file (ADR-0071).

    ``False`` when there is none or it cannot be used: the file is then downloaded.
    """
    copies = early_downloads()
    if not copies.active:
        return False
    dest = _local_dest_path(file)
    if dest is None or copies.transfer_id(dest) is None:
        return False
    t0 = monotonic()
    marker = deletion_marker_snapshot(dest)
    staging = copies.take(file, dest)
    if staging is None:
        return False
    try:
        make_dirs_recorded(str(Path(dest).parent))
        if _move_into_place(file, staging, dest, dest_existed=False, dest_marker=marker):
            _finalize_download(file, dest, t0, inventory_observer=inventory_observer)
    except OSError as exc:
        if exc.errno == errno.EXDEV:
            return False  # another filesystem: the download stages next to the file
        log.error(f'Error saving file "{file.filepath}": {exc}')
        raise DownloadNotCommittedError(str(exc)) from exc
    finally:
        copies.release(staging)
    return True


def _validate_and_commit_download(
    file: File,
    *,
    full_save_path: str,
    partial_file_path: str,
    dest_existed: bool,
    dest_marker,
    written: int,
    wire_bytes: int,
    content_length: int | None,
    stored_length: int | None,
    sha256,
    server_sha256,
    expected_sha: str,
    resume_offset: int,
    t0: float,
    source: P2PPeerSource | None,
    source_resolver: P2PSourceResolver | None,
    rtt_seconds: float,
    body_seconds: float,
    inventory_observer: InventoryObserver,
) -> bool:
    """Validate the received body then commit it.

    Returns the caller's ``cleanup_partial``: ``True`` when the ``.hsync-part`` must be
    discarded, ``False`` once it was renamed onto the destination.
    """
    if not _verify_download_digests(
        file,
        written=written,
        wire_bytes=wire_bytes,
        content_length=content_length,
        stored_length=stored_length,
        sha256=sha256,
        server_sha256=server_sha256,
        expected_sha=expected_sha,
        resume_offset=resume_offset,
        source=source,
    ):
        raise DownloadNotCommittedError("the received body failed verification")
    if not _move_into_place(
        file, partial_file_path, full_save_path, dest_existed=dest_existed, dest_marker=dest_marker
    ):
        return True
    _finalize_download(
        file,
        full_save_path,
        t0,
        source=source,
        source_resolver=source_resolver,
        rtt_seconds=rtt_seconds,
        wire_bytes=wire_bytes,
        body_seconds=body_seconds,
        inventory_observer=inventory_observer,
    )
    return False


def _stream_download_body(
    file: File,
    target: _DownloadTarget,
    opened: _OpenedDownload,
    *,
    source: P2PPeerSource | None,
    source_resolver: P2PSourceResolver | None,
    t0: float,
    inventory_observer: InventoryObserver,
) -> None:
    """Stream the response body, verify digests and commit the destination.

    Owns the in-flight ``.hsync-part`` registration, the write/decode loop, the
    wire/size/checksum validation, the pre-commit destination re-check and
    the ``finally`` cleanup; the in-flight marker is released last.
    """
    response = opened.response
    headers = opened.headers
    resume_offset = opened.resume_offset
    rtt_seconds = opened.rtt_seconds
    full_save_path = target.full_save_path
    partial_file_path = target.partial_file_path
    dest_existed = target.dest_existed
    dest_marker = target.dest_marker

    cleanup_partial = True
    # Mark the artifact in flight for the whole body: the sync cycle's
    # leftover sweep must never delete a ``.hsync-part`` a live transfer is still
    # writing (that sweep runs in the resync task, outside this transfer).
    register_inflight_partial(partial_file_path)
    sha256 = hashlib.sha256()
    written_holder: list[int] = [resume_offset]
    wire_bytes_holder: list[int] = [0]
    counter_holder: list[_CountingReader | None] = [None]
    # Bound before the try: the zstd handler reads it, and header validation can
    # end the attempt before the body loop assigns it.
    content_length: int | None = None
    body_started = monotonic()
    try:
        plan = _validate_download_headers(response, file, source, headers)
        if plan is None:
            raise DownloadNotCommittedError("the response headers were refused")
        content_length = plan.content_length
        expected_sha = plan.expected_sha
        server_sha256 = plan.server_sha256
        is_compressed = plan.is_compressed

        body_started = monotonic()
        # A 206 body carries only the remaining slice, so the stored body is the
        # prefix already on disk plus what this response streams.
        stored_length = (
            plan.stored_length + resume_offset
            if plan.stored_length is not None and resume_offset > 0
            else plan.stored_length
        )
        write_cap = _incoming_write_cap(file, stored_length)
        # The serving master shows the bytes *this* node stored, not the wire bytes
        # it handed to its transport: forward the delivery progress up the session.
        reporter = ProgressReporter(
            full_save_path,
            write_cap,
            "download",
            echo=_download_delivery_echo(
                inventory_observer,
                file,
                full_save_path,
                write_cap,
                source,
                transfer_id=response.headers.get(P2P_TRANSFER_ID_HEADER, ""),
            ),
        )
        ok = _write_download_body(
            response,
            partial_file_path,
            counter_holder,
            written_holder,
            wire_bytes_holder,
            resume_offset=resume_offset,
            sha256=sha256,
            file=file,
            write_cap=write_cap,
            source=source,
            reporter=reporter,
            is_compressed=is_compressed,
        )
        if not ok:
            raise DownloadNotCommittedError("the partial file changed")
        wire_bytes_holder[0] = _wire_bytes(counter_holder[0], wire_bytes_holder[0])
        body_seconds = monotonic() - body_started

        cleanup_partial = _validate_and_commit_download(
            file,
            full_save_path=full_save_path,
            partial_file_path=partial_file_path,
            dest_existed=dest_existed,
            dest_marker=dest_marker,
            written=written_holder[0],
            wire_bytes=wire_bytes_holder[0],
            content_length=content_length,
            stored_length=stored_length,
            sha256=sha256,
            server_sha256=server_sha256,
            expected_sha=expected_sha,
            resume_offset=resume_offset,
            t0=t0,
            source=source,
            source_resolver=source_resolver,
            rtt_seconds=rtt_seconds,
            body_seconds=body_seconds,
            inventory_observer=inventory_observer,
        )
        return

    except _PeerSourceFailure:
        raise
    except _RestartMasterDownload:
        raise
    except (PermanentDownloadError, RemoteVersionChangedError):
        raise
    except (RequestException, StreamError) as exc:
        # ``StreamError`` is what reading ``response.raw`` raises (compressed
        # bodies): the same lost connection, so it keeps the partial and retries.
        cleanup_partial = False
        error = exc if isinstance(exc, RequestException) else RequestException(str(exc))
        if source is not None:
            raise _PeerSourceFailure(_peer_transport_failure_kind(error), str(exc)) from exc
        raise error from exc
    except PermissionError as exc:
        log.error(f'Permission denied saving "{file.filepath}": {exc}')
        raise DownloadNotCommittedError(str(exc)) from exc
    except zstd.ZstdError as exc:
        if counter_holder[0] is not None:
            wire_bytes_holder[0] = counter_holder[0].bytes_read
        wire_body_complete = content_length is not None and wire_bytes_holder[0] >= content_length
        if written_holder[0] < file.size and not wire_body_complete:
            cleanup_partial = False
            if source is not None:
                raise _PeerSourceFailure(PeerFailureKind.transport, str(exc)) from exc
            raise RequestException(str(exc)) from exc
        if source is not None:
            raise _PeerSourceFailure(
                PeerFailureKind.malformed,
                str(exc),
                discard_partial=True,
            ) from exc
        log.error(f'Decompression failed for "{file.filepath}": {exc}')
        raise DownloadNotCommittedError(str(exc)) from exc
    except OSError as exc:
        log.error(f'Error saving file "{file.filepath}": {exc}')
        raise DownloadNotCommittedError(str(exc)) from exc
    finally:
        response.close()
        _discard_partial_if(cleanup_partial, partial_file_path)
        # Released last: while the artifact is still ours the sweep skips it,
        # so it cannot delete the leftover in the window between the two
        # statements (and a successful transfer already renamed it away).
        unregister_inflight_partial(partial_file_path)


def _download_from_source_attempt(
    file: File,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    *,
    source: P2PPeerSource | None = None,
    source_resolver: P2PSourceResolver | None = None,
    allow_delta: bool = True,
    delta_only: bool = False,
    force_restart: bool = False,
) -> bool:
    """
    Perform a single download attempt with resume support.

    Streams the file to a partial file location (.hsync-part extension), verifies
    SHA-256 checksum, then moves it to the final destination. Preserves timestamps
    and permissions from the remote file.

    If a partial file exists from a previous interrupted download, resumes
    from where it left off using HTTP Range requests.

    Transient failures are raised (``RequestException`` for connection-level
    errors, ``ServerError`` for 5xx) so the caller's retry policy can react;
    permanent errors (4xx, checksum mismatch) are logged and raised as
    ``DownloadNotCommittedError``, which is never retried.

    Args:
        file: File object with remote metadata (filepath, sha256sum, etc.).

    Raises:
        RequestException: On a connection-level error (retryable).
        ServerError: On a server-side 5xx response (retryable).
    """
    t0 = monotonic()

    target = _prepare_download_target(file)
    if target is None:
        raise DownloadNotCommittedError("unsafe path")
    full_save_path = target.full_save_path
    partial_file_path = target.partial_file_path

    if _already_up_to_date(file, full_save_path, inventory_observer):
        return True

    if allow_delta and _try_delta_download(file, full_save_path, t0, inventory_observer):
        return True
    if delta_only:
        return False

    resume_offset = _resolve_resume_offset(file, partial_file_path, force_restart=force_restart)
    if resume_offset is None:
        raise DownloadNotCommittedError("the stale partial file could not be removed")

    if not _has_download_space(file, full_save_path, resume_offset):
        raise DownloadNotCommittedError("insufficient disk space")

    max_inbound_size = CONFIG.get("MAX_INBOUND_SIZE", 0)
    if max_inbound_size and file.size > max_inbound_size:
        raise PermanentDownloadError(
            f'"{file.filepath}" exceeds the maximum download size ({max_inbound_size} bytes)'
        )

    opened = _open_download_stream(
        file,
        target,
        resume_offset=resume_offset,
        source=source,
        source_resolver=source_resolver,
    )
    if opened is None:
        raise DownloadNotCommittedError("the remote refused the request")

    _stream_download_body(
        file,
        target,
        opened,
        source=source,
        source_resolver=source_resolver,
        t0=t0,
        inventory_observer=inventory_observer,
    )
    return True


def _download_file_attempt(
    file: File,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    *,
    candidates: P2PCandidateMap | None = None,
    source_resolver: P2PSourceResolver | None = None,
    refresh_peer_sources: bool = False,
) -> None:
    """Try delta, ranked exact-hash peers, then the canonical master."""
    with transfer_attempt() as transfer_id:
        try:
            _download_file_attempt_inner(
                file,
                inventory_observer,
                candidates=candidates,
                source_resolver=source_resolver,
                refresh_peer_sources=refresh_peer_sources,
            )
        except Exception as exc:
            # The caller publishes the terminal deferral/failure after the retry
            # wrapper returns; carry the attempt id on the exception so it still
            # closes the right row.
            exc.transfer_id = transfer_id  # type: ignore[attr-defined]
            raise


def _download_file_attempt_inner(
    file: File,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    *,
    candidates: P2PCandidateMap | None = None,
    source_resolver: P2PSourceResolver | None = None,
    refresh_peer_sources: bool = False,
) -> None:
    if _try_early_copy(file, inventory_observer):
        return
    if _download_from_source_attempt(
        file,
        inventory_observer,
        delta_only=True,
    ):
        return

    if source_resolver is not None:
        peer_sources = source_resolver.candidates_for(
            file,
            candidates,
            refresh=refresh_peer_sources,
        )
        source_limit = int(CONFIG.get("P2P_PEER_SOURCES_MAX", 3))
        remaining = [s for s in peer_sources[:source_limit] if source_resolver.authorize(s)]
        while remaining:
            # Admission control: never exceed the capacity a seeder advertised.
            # The best seeder with a free slot is taken (load spreads across
            # seeders); waiting (bounded) when all are full keeps the peer path in
            # use for a wide worker pool, and expiring it selects the master
            # without a refused attempt counted against any seeder.
            source = source_resolver.acquire_slot(remaining)
            if source is None:
                break
            remaining.remove(source)
            try:
                handled = _download_from_source_attempt(
                    file,
                    inventory_observer,
                    source=source,
                    source_resolver=source_resolver,
                    allow_delta=False,
                )
            except _PeerSourceFailure as exc:
                if exc.discard_partial:
                    dest = _local_dest_path(file)
                    if dest is None or not _discard_partial(
                        transfer_sidecar(dest, PARTIAL_DOWNLOAD_SUFFIX)
                    ):
                        return
                source_resolver.record_failure(source, exc.kind, retry_after_s=exc.retry_after_s)
                log.debug(f'Peer source {source.cid} failed for "{file.filepath}": {exc}')
                continue
            finally:
                source_resolver.release_slot(source)
            if handled:
                return

    try:
        _download_from_source_attempt(
            file,
            inventory_observer,
            allow_delta=False,
        )
    except _RestartMasterDownload:
        _download_from_source_attempt(
            file,
            inventory_observer,
            allow_delta=False,
            force_restart=True,
        )
