# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Constants, shared types and request helpers for the P2P HTTP server."""

from __future__ import annotations

import contextlib
import errno
import math
import os
import stat as stat_module
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from enum import StrEnum
from typing import IO, TYPE_CHECKING, Any, overload
from urllib.parse import parse_qs, urlparse

from hsync_common.constants import (
    CHUNK_SIZE_SMALL,
)
from hsync_common.fs_identity import OpenFileIdentity, open_file_identity
from hsync_common.models.tombstone import TOMBSTONE_MAX_ENTRIES
from hsync_common.path_validation import open_within, validate_remote_relpath
from hsync_common.protocol.p2p import P2P_FILES_SOURCES_SUFFIX, P2P_WS_EVENTS_PATH
from hsync_common.protocol.rest import (
    REST_BUCKETS_PREFIX,
    REST_DELTA_APPLY_SUFFIX,
    REST_DELTA_DATA_SUFFIX,
    REST_DELTA_SIGNATURES_SUFFIX,
    REST_DIRS_SUFFIX,
    REST_FILES_DOWNLOAD_SUFFIX,
    REST_FILES_PERMISSIONS_SUFFIX,
    REST_FILES_STREAM_READS_SUFFIX,
    REST_FILES_STREAMS_SUFFIX,
    REST_FILES_SUFFIX,
    REST_FILES_UPLOAD_STATUS_SUFFIX,
    REST_SYMLINKS_SUFFIX,
    REST_TOMBSTONES_SUFFIX,
)
from loguru import logger as log

from hsync_client.config.model import CONFIG
from hsync_client.utils.throttle import get_throttle_delay

if TYPE_CHECKING:
    from hsync_client.p2p.inventory import P2PInventoryStore
    from hsync_client.p2p.sources import P2PSourceService
    from hsync_client.p2p.ws.server import SlaveCidRegistry


# Request Handler
# =============================================================================

if TYPE_CHECKING:
    # At type-check time the mixins are treated as a BaseHTTPRequestHandler so
    # the transport surface (``wfile``/``rfile``/``send_response``/...) is known
    # to mypy; at runtime they are plain mixins so the concrete transport (the
    # aiohttp adapter) supplies its own surface.
    from http.server import BaseHTTPRequestHandler as _HTTPTransportBase

else:  # pragma: no cover - runtime shim, never instantiated on its own
    _HTTPTransportBase = object

_LISTING_WRITE_BUFFER_BYTES = 64 * 1024
P2P_SERVER_MAX_THREADS = 64
SEEDER_RETRY_AFTER_S = 0.25
P2P_HANDLER_IDLE_TIMEOUT_S = 300
P2P_REQUEST_MIN_RATE_BPS = 64.0
P2P_REQUEST_GRACE_S = 60.0
P2P_REQ_RATE_CAPACITY = 4000
P2P_REQ_RATE_REFILL = 36000
P2P_REQ_RATE_WINDOW_S = 60.0


def _env_number(name: str, default: float) -> float:
    """Read a strictly-positive, finite limiter knob (invalid ⇒ default).

    A value that does not parse, is not finite, or is not strictly positive
    would either silently disable the token bucket (``nan``/``inf`` fail every
    comparison, so ``allow`` returns True) or raise in the limiter constructor
    and abort startup, so it is rejected with a warning instead of propagated.
    """
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        value = float("nan")
    if not math.isfinite(value) or value <= 0:
        log.warning(f"Ignoring invalid {name}={raw!r}; using {default}")
        return default
    return value


P2P_MAX_INFLIGHT_PER_IP = 32
P2P_MIN_INFLIGHT_PER_IP = 4
P2P_TLS_HANDSHAKE_TIMEOUT_S = 15.0
P2P_SERVER_BACKLOG = 256
_P2P_UPLOAD_CHUNK_SIZE = CHUNK_SIZE_SMALL


def _throttle_upload(nbytes: int) -> None:
    """Apply the configured upload limit to bytes served to a peer."""
    _throttle(nbytes, CONFIG.get("MAX_BANDWIDTH_UPLOAD"), "upload")


def _throttle_download(nbytes: int) -> float:
    """Apply the download limit to bytes received from a peer; return the wait."""
    return _throttle(nbytes, CONFIG.get("MAX_BANDWIDTH_DOWNLOAD"), "download")


def _throttle(nbytes: int, limit: int | None, direction: str) -> float:
    if not limit:
        return 0.0
    delay = get_throttle_delay(nbytes, limit, direction)
    if delay > 0:
        time.sleep(delay)
    return delay


class P2PServerMode(StrEnum):
    """Route policy for the embedded P2P listener."""

    master = "master"
    seeder = "seeder"


def _same_open_file(before: os.stat_result, after: os.stat_result) -> bool:
    """Return whether an opened regular file retained identity and content metadata."""
    return open_file_identity(before) == open_file_identity(after)


class _ChecksumCache:
    """Bounded LRU of served-file checksums keyed by :func:`open_file_identity`.

    A download would otherwise re-hash the whole file before serving it, costing
    a full extra disk pass per request on top of the (optional) compressed-staging
    read. The cache keys a checksum on the same identity the engine already
    trusts for mid-serve consistency checks, so a served-unchanged file repeats
    its checksum for free and any observed content change evicts the stale entry.
    The trade-off is identical to the existing model: content rewritten without
    any stat field changing cannot be detected by the engine either.
    """

    def __init__(self, maxsize: int = 512) -> None:
        self._maxsize = maxsize
        self._lock = threading.Lock()
        self._entries: OrderedDict[OpenFileIdentity, str] = OrderedDict()

    def get(self, identity: OpenFileIdentity) -> str | None:
        with self._lock:
            checksum = self._entries.get(identity)
            if checksum is not None:
                self._entries.move_to_end(identity)
            return checksum

    def put(self, identity: OpenFileIdentity, checksum: str) -> None:
        with self._lock:
            self._entries[identity] = checksum
            self._entries.move_to_end(identity)
            while len(self._entries) > self._maxsize:
                self._entries.popitem(last=False)


_CHECKSUM_CACHE = _ChecksumCache()


@contextmanager
def _open_regular_beneath(bucket: str, relpath: str) -> Iterator[tuple[IO[bytes], os.stat_result]]:
    """Open one regular file beneath *bucket* without following any symlink.

    Uses :func:`hsync_common.path_validation.open_within`, which walks every
    intermediate path component with ``O_NOFOLLOW`` and, with
    ``resolve_final=False``, refuses a link at the endpoint itself: the seeder
    serves the bytes of an in-bucket regular file, never those of whatever a
    link points at (an escaping target would otherwise leak out-of-bucket
    content).
    """
    normalized = validate_remote_relpath(relpath)
    if not bucket or normalized is None:
        raise PermissionError("unsafe file path")

    try:
        file_fd = open_within(bucket, normalized, os.O_RDONLY, resolve_final=False)
    except PermissionError:
        raise
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise PermissionError("symlink components are not served") from exc
        raise

    try:
        opened = os.fstat(file_fd)
        if not stat_module.S_ISREG(opened.st_mode):
            raise PermissionError("not a regular file")
        stream = os.fdopen(file_fd, "rb")
    except Exception:
        # Single-owner cleanup: only reached before ``os.fdopen`` succeeded, so
        # ``file_fd`` is still open and ``stream`` does not own it yet.
        os.close(file_fd)
        raise
    try:
        yield stream, opened
    finally:
        stream.close()


class _ServingContext:
    """Immutable per-request view of what the listener is currently serving.

    ``P2PServer`` swaps this atomically on a role transition; the endpoint
    mixin reads ``mode``/``bucket``/``peer_read_slots``/``cid_guard``/
    ``source_service``/``inventory_store`` through it. ``mode is None`` means
    the listener is up but not serving (yielded master): every request is
    refused with 503 before any endpoint logic runs (ADR-0027).
    """

    __slots__ = (
        "bucket",
        "cid_guard",
        "inventory_store",
        "mode",
        "peer_read_slots",
        "progress_echo",
        "source_service",
    )

    def __init__(
        self,
        *,
        mode: P2PServerMode | None,
        bucket: str,
        peer_read_slots: threading.BoundedSemaphore | None,
        cid_guard: SlaveCidRegistry | None,
        source_service: P2PSourceService | None,
        inventory_store: P2PInventoryStore | None,
        progress_echo: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.mode = mode
        self.bucket = bucket
        self.peer_read_slots = peer_read_slots
        self.cid_guard = cid_guard
        self.source_service = source_service
        self.inventory_store = inventory_store
        self.progress_echo = progress_echo


class _EndpointHost(_HTTPTransportBase):
    """Host surface every endpoint mixin relies on, declared once.

    The implementations live on :class:`P2PEndpointMixin` (or the concrete
    transport for the chunk methods); the declarations exist only for the type
    checker, so they never shadow a real method in the runtime MRO.
    """

    server: _ServingContext  # type: ignore[assignment]

    if TYPE_CHECKING:

        def _is_seeder(self) -> bool: ...
        def _presence_client_ip(self) -> str: ...
        def _valid_origin(self, query: dict) -> str | None: ...
        def _mark_origin(self, query: dict, *paths: str) -> str | None: ...
        def _resolve_confined_path(
            self, rel_path: str, *, resolve_final: bool = True
        ) -> tuple[str, str] | None: ...
        def _claims_duplicate_cid(self, origin_cid: str | None) -> bool: ...
        def _reject_duplicate_cid(self, origin_cid: str | None) -> bool: ...
        def _require_bucket(self) -> str | None: ...
        def _reject_unread_body(self, status: int, message: str) -> None: ...
        def _send_json_response(
            self,
            status: int,
            data: Mapping[str, Any] | list[Any],
            *,
            extra_headers: Mapping[str, str] | None = None,
        ) -> None: ...
        def _send_error_response(
            self,
            status: int,
            message: str,
            *,
            extra_headers: Mapping[str, str] | None = None,
        ) -> None: ...
        def _send_error_response_safe(
            self, status: int, message: str, *, conflicted_copy: str = ""
        ) -> None: ...
        def _begin_chunked_json(self) -> None: ...
        def _write_chunk(self, data: bytes) -> None: ...
        def _end_chunked(self) -> None: ...


def _sync_and_close(raw_file: IO[bytes]) -> None:
    """Flush and fsync *raw_file* best-effort (durability before rename), then close it."""
    with contextlib.suppress(OSError):
        raw_file.flush()
        os.fsync(raw_file.fileno())
    raw_file.close()


DUPLICATE_CID_ERROR = "Duplicate device identity"

API_VERSION = "v1"
API_PREFIX = f"/api/{API_VERSION}"
ENDPOINT_HEALTH = f"{API_PREFIX}/health"
ENDPOINT_TIME = f"{API_PREFIX}/time"
ENDPOINT_PRESENCE = f"{API_PREFIX}/presence"
_PRESENCE_SESSION_TTL_S = 120.0
_presence_sessions: dict[str, tuple[str, str, float, str]] = {}
_presence_sessions_lock = threading.Lock()
ENDPOINT_BUCKETS_PREFIX = REST_BUCKETS_PREFIX
ENDPOINT_FILES_SUFFIX = REST_FILES_SUFFIX
ENDPOINT_FILES_DOWNLOAD_SUFFIX = REST_FILES_DOWNLOAD_SUFFIX
ENDPOINT_FILES_UPLOAD_STATUS_SUFFIX = REST_FILES_UPLOAD_STATUS_SUFFIX
ENDPOINT_FILES_PERMISSIONS_SUFFIX = REST_FILES_PERMISSIONS_SUFFIX
ENDPOINT_FILES_STREAMS_SUFFIX = REST_FILES_STREAMS_SUFFIX
ENDPOINT_FILES_STREAM_READS_SUFFIX = REST_FILES_STREAM_READS_SUFFIX
ENDPOINT_FILES_SOURCES_SUFFIX = P2P_FILES_SOURCES_SUFFIX
ENDPOINT_DIRS_SUFFIX = REST_DIRS_SUFFIX
ENDPOINT_TOMBSTONES_SUFFIX = REST_TOMBSTONES_SUFFIX
ENDPOINT_SYMLINKS_SUFFIX = REST_SYMLINKS_SUFFIX
ENDPOINT_DELTA_SIGNATURES_SUFFIX = REST_DELTA_SIGNATURES_SUFFIX
ENDPOINT_DELTA_APPLY_SUFFIX = REST_DELTA_APPLY_SUFFIX
ENDPOINT_DELTA_DATA_MARKER = REST_DELTA_DATA_SUFFIX


def _parse_request_query(request_path: str) -> dict[str, list[str]]:
    """Parse a request-line query preserving blank values.

    ``keep_blank_values=True`` keeps the Python master and the Android mirror
    (``parseQueryParamLists``) in agreement: ``k=`` yields ``k -> ""`` on both
    instead of silently disappearing. Handlers read a missing key through
    ``_first(query, key)``, so a blank is validated like any other value.
    """
    return parse_qs(urlparse(request_path).query, keep_blank_values=True)


@overload
def _first(query: dict[str, list[str]], key: str) -> str | None: ...
@overload
def _first(query: dict[str, list[str]], key: str, default: str) -> str: ...
def _first(query: dict[str, list[str]], key: str, default: str | None = None) -> str | None:
    """First value of a parsed query parameter, or *default* when absent.

    ``_parse_request_query`` returns ``parse_qs`` lists; handlers used to inline
    ``query.get(key, [default])[0]`` at every read site.
    """
    values = query.get(key)
    return values[0] if values else default


def _presence_bool(query: dict[str, list[str]], key: str) -> bool | None:
    """Parse an optional presence capability flag; absent/invalid means unknown."""
    value = _first(query, key)
    if value is None:
        return None
    normalized = value.strip().lower()
    if normalized in ("1", "true", "yes"):
        return True
    if normalized in ("0", "false", "no"):
        return False
    return None


HTTP_OK = 200
HTTP_CREATED = 201
HTTP_ACCEPTED = 202
HTTP_NO_CONTENT = 204
HTTP_PARTIAL_CONTENT = 206
HTTP_BAD_REQUEST = 400
HTTP_UNAUTHORIZED = 401
HTTP_FORBIDDEN = 403
HTTP_NOT_FOUND = 404
HTTP_METHOD_NOT_ALLOWED = 405
HTTP_CONFLICT = 409
HTTP_CONTENT_TOO_LARGE = 413
HTTP_RANGE_NOT_SATISFIABLE = 416
HTTP_TOO_MANY_REQUESTS = 429
HTTP_INTERNAL_ERROR = 500
HTTP_SERVICE_UNAVAILABLE = 503
HTTP_INSUFFICIENT_STORAGE = 507
MAX_TOMBSTONE_PAYLOAD_BYTES = TOMBSTONE_MAX_ENTRIES * 192


# Canonical realtime-events WebSocket endpoint (SSOT in
# ``hsync_common.protocol.p2p``), served by the unified listener on the same TLS
# port as the REST data plane.
WS_EVENTS_PATH = P2P_WS_EVENTS_PATH


_upload_path_locks_guard = threading.Lock()
_upload_path_locks: dict[str, threading.Lock] = {}


# =============================================================================
# P2P Server
# =============================================================================
