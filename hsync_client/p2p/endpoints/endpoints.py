# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Endpoint mixin composition and shared request dispatch."""

from __future__ import annotations

import hmac
import json
import os
import ssl
import tempfile
from collections.abc import Mapping
from http import HTTPStatus
from typing import IO, TYPE_CHECKING, Any
from urllib.parse import urlparse

from hsync_common.constants import (
    CONTENT_TYPE_JSON,
)
from hsync_common.hashing import (
    is_sha256_hex,
)
from hsync_common.ids import is_valid_cid
from hsync_common.path_validation import resolve_within
from hsync_common.protocol.peer_download import (
    P2P_SOURCES_MAX_BODY_BYTES,
    build_p2p_sources_response,
    validate_p2p_sources_request,
)
from hsync_common.text import compact_json_bytes
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.config.model import deletions_are_kept
from hsync_client.p2p.endpoints import core
from hsync_client.p2p.link import note_master_datapath_activity
from hsync_client.sync.temporary import (
    OPERATION_CREATE_DIR,
    OPERATION_DELETE,
    OPERATION_DELTA,
    OPERATION_DOWNLOAD,
    OPERATION_PERMISSIONS,
    OPERATION_RENAME,
    OPERATION_SOURCES,
    OPERATION_SYMLINK,
    OPERATION_TOMBSTONES_GET,
    OPERATION_TOMBSTONES_MERGE,
    OPERATION_UPLOAD,
    temporary_host_direction,
    temporary_operation_allowed,
)
from hsync_client.telemetry.progress import (
    ProgressWriter,
    progress_reporter,
    transfer_attempt,
)
from hsync_client.transfer.multipart import (
    _CappedBytesWriter,
    _StreamingMultipartParser,
)

if TYPE_CHECKING:
    from hsync_client.p2p.sources import P2PSourceService


# Request Handler
# =============================================================================

if TYPE_CHECKING:
    # At type-check time the mixin is treated as a BaseHTTPRequestHandler so the
    # transport surface (``wfile``/``rfile``/``send_response``/...) is known to
    # mypy; at runtime it is a plain mixin so the concrete transport (the aiohttp
    # adapter) supplies its own surface.
    from http.server import BaseHTTPRequestHandler as _HTTPTransportBase

else:  # pragma: no cover - runtime shim, never instantiated on its own
    _HTTPTransportBase = object
from hsync_client.p2p.endpoints.auxiliary import _AuxEndpointsMixin
from hsync_client.p2p.endpoints.core import (
    P2PServerMode,
    _first,
    _parse_request_query,
)
from hsync_client.p2p.endpoints.download import _DownloadEndpointsMixin
from hsync_client.p2p.endpoints.mutation import _MutationEndpointsMixin
from hsync_client.p2p.endpoints.upload import _UploadEndpointsMixin


class P2PEndpointMixin(
    _UploadEndpointsMixin, _DownloadEndpointsMixin, _MutationEndpointsMixin, _AuxEndpointsMixin
):
    """Transport-agnostic P2P endpoint logic composed from the endpoint mixins.

    The handlers live in :class:`_UploadEndpointsMixin`,
    :class:`_DownloadEndpointsMixin`, :class:`_MutationEndpointsMixin` and
    :class:`_AuxEndpointsMixin`; this class owns the request dispatchers, the
    shared response/auth/path gates and depends only on the low-level HTTP
    surface supplied by the concrete transport: ``headers``, ``rfile``/
    ``wfile``, ``send_response``/``send_header``/``end_headers``,
    ``client_address``, ``close_connection`` and the ``server`` context. This
    is what lets the data plane run unchanged on the unified aiohttp listener.
    """

    # HTTP/1.1 keep-alive: connections are reused across requests instead of
    # paying a TCP+TLS handshake per request (the dominant per-file cost for
    # many-small-files P2P syncs). Every response path MUST frame its body
    # with an accurate Content-Length (or close the connection) to stay
    # persistent-connection compliant — _send_json_response always sets it.
    # Idle connections are reaped by ``timeout`` below.
    protocol_version = "HTTP/1.1"

    # TCP_NODELAY on every accepted connection: with keep-alive the response
    # body is a second small write on a socket whose header segment is not
    # yet ACKed, so Nagle would park it behind the peer's delayed ACK — a
    # ~40 ms stall on EVERY small response (measured by
    # scripts/dev/benchmark_p2p_transfers.py: 24 req/s with Nagle vs hundreds
    # without). HTTP/1.0's close-per-request masked this because each request
    # started on a fresh socket with no unacknowledged data.
    disable_nagle_algorithm = True

    # Seconds of read-silence after which an idle keep-alive connection is
    # closed (see P2P_HANDLER_IDLE_TIMEOUT_S).
    timeout = core.P2P_HANDLER_IDLE_TIMEOUT_S

    def log_message(self, format: str, *args) -> None:
        """Override to use our logger instead of stderr."""
        log.debug(f"{self.address_string()} - {format % args}")

    def log_request(self, code: int | HTTPStatus | str = "-", size: int | str = "-") -> None:
        """Log one completed request line at DEBUG level.

        Mirrors ``BaseHTTPRequestHandler.log_request`` so every transport
        reports the request line (method, full path and query string) plus its
        status identically. A transport whose ``send_response`` cannot inherit
        the stdlib hook (the aiohttp bridge) calls this explicitly.
        """
        if isinstance(code, HTTPStatus):
            code = code.value
        self.log_message('"%s" %s %s', self.requestline, str(code), str(size))

    @staticmethod
    def _encode_json_response(data: dict | list) -> bytes:
        return compact_json_bytes(data)

    def _send_json_response(
        self,
        status: int,
        data: dict | list,
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None:
        """Send an exactly framed compact JSON response."""
        body = self._encode_json_response(data)
        self.send_response(status)
        self.send_header("Content-Type", CONTENT_TYPE_JSON)
        self.send_header("Content-Length", str(len(body)))
        for name, value in (extra_headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_error_response(
        self,
        status: int,
        message: str,
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None:
        """Send an error response."""
        self._send_json_response(status, {"error": message}, extra_headers=extra_headers)

    # -- Chunked streaming (for responses of unknown length) ----------------
    #
    # The listing endpoint cannot know its body size without materialising the
    # whole array, so it streams instead. These helpers frame the body as
    # ``Transfer-Encoding: chunked`` (valid for the HTTP/1.1 keep-alive the
    # transport is built around); the aiohttp transport overrides them because
    # its StreamResponse frames the body itself.

    def _begin_chunked_json(self) -> None:
        """Start a chunked ``application/json`` 200 response."""
        self.send_response(core.HTTP_OK)
        self.send_header("Content-Type", CONTENT_TYPE_JSON)
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

    def _write_chunk(self, data: bytes) -> None:
        """Write one chunk (hex length, CRLF, payload, CRLF)."""
        self.wfile.write(b"%x\r\n" % len(data) + data + b"\r\n")

    def _end_chunked(self) -> None:
        """Write the terminating zero-length chunk."""
        self.wfile.write(b"0\r\n\r\n")

    def _send_error_response_safe(self, status: int, message: str) -> None:
        """Send an error response, silently swallowing socket/SSL failures.

        Used when the peer may have already closed the connection (e.g. a
        client read timeout during a large upload); without this guard the
        write would raise ``SSLEOFError``/``BAD_LENGTH`` and pollute the log
        with a secondary cascading error.
        """

        try:
            self._send_error_response(status, message)
        except (ssl.SSLError, OSError, BrokenPipeError, ConnectionError) as e:
            log.debug(f"Suppressed error response on closed socket: {e}")

    def _require_bucket(self) -> str | None:
        """Return the configured local bucket, or send 404 and return None.

        Every bucket-scoped endpoint repeats the same "is a local bucket
        configured?" gate; this helper is its single definition.
        """
        local_bucket = core.CONFIG.get("LOCAL_BUCKET", "")
        if not local_bucket:
            self._send_error_response(core.HTTP_NOT_FOUND, "Bucket not configured")
            return None
        return local_bucket

    def _presence_client_ip(self) -> str:
        """Peer address this request came from, as the transport reports it.

        The presence roster, its session tokens and the duplicate-CID guard all
        key on this address, so the implementation must live on the composed
        class: the endpoint bases declare it as an abstract hook, and a concrete
        implementation on an earlier mixin would be shadowed by that hook in the
        MRO (``_UploadEndpointBase`` precedes ``_AuxEndpointsMixin``).
        """
        return (
            self.client_address[0]
            if isinstance(self.client_address, tuple)
            else str(self.client_address)
        )

    def _check_auth(self) -> bool:
        """Check authentication if P2P_KEY is configured."""
        p2p_key = core.CONFIG.get("P2P_KEY")
        if not p2p_key:
            # No authentication required
            self._touch_presence_session()
            return True

        # Check Authorization header. Use a constant-time comparison so the
        # validity of the bearer token cannot be inferred from response timing.
        auth_header = self.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
            if hmac.compare_digest(token, str(p2p_key)):
                self._touch_presence_session()
                return True

        if self.headers.get("Content-Length") or self.headers.get("Transfer-Encoding"):
            self._reject_unread_body(core.HTTP_UNAUTHORIZED, "Unauthorized")
        else:
            self._send_error_response(core.HTTP_UNAUTHORIZED, "Unauthorized")
        return False

    def _touch_presence_session(self) -> None:
        """Renew liveness for an admitted CID on an authenticated request."""
        from hsync_client.p2p.presence import get_active

        cid = self._valid_origin(_parse_request_query(self.path))
        if cid is None:
            return
        coordinator = get_active()
        if coordinator is None or coordinator.role != "master":
            return
        coordinator.touch_session(cid, client_ip=self._presence_client_ip())

    def _check_mutation_auth(self) -> bool:
        """Authorize a mutating endpoint under the explicit P2P write policy."""
        if core.CONFIG.get("P2P_KEY"):
            return self._check_auth()
        if core.CONFIG.get("P2P_ALLOW_UNAUTHENTICATED_WRITES", False):
            return True
        if self.headers.get("Content-Length") or self.headers.get("Transfer-Encoding"):
            self._reject_unread_body(
                core.HTTP_FORBIDDEN,
                "Unauthenticated P2P writes are disabled",
            )
        else:
            self._send_error_response(
                core.HTTP_FORBIDDEN, "Unauthenticated P2P writes are disabled"
            )
        return False

    def _is_seeder(self) -> bool:
        return self.server.mode is P2PServerMode.seeder

    def _send_method_not_allowed(self) -> None:
        # Unsupported seeder requests are never parsed or drained. Closing the
        # connection prevents an unread mutation body becoming a second request.
        self.close_connection = True
        body = compact_json_bytes({"error": "Method not allowed"})
        self.send_response(core.HTTP_METHOD_NOT_ALLOWED)
        self.send_header("Allow", "GET")
        self.send_header("Content-Type", CONTENT_TYPE_JSON)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _reject_temporary_bucket(self, path: str, *, body: bool = False) -> bool:
        """A temporary host serves only the bucket it was started for.

        The ordinary dispatcher ignores the bucket segment and serves the
        configured local bucket, so a peer could name any bucket and still reach
        the active share. Temporary sessions close that gap: the URL bucket must
        equal the serving bucket, checked before the operation is routed.
        """
        direction = temporary_host_direction()
        if direction is None:
            return False
        marker = "/api/v1/buckets/"
        if marker not in path:
            return False
        bucket = path.split(marker, 1)[1].split("/", 1)[0]
        expected = str(getattr(self, "_bucket", "") or core.CONFIG.get("REMOTE_BUCKET") or "")
        if not expected or bucket == expected:
            return False
        log.info(
            f"{ActionLabel.SECURITY} Refused a temporary-share request for bucket "
            f"{bucket!r} (serving {expected!r})"
        )
        message = "Bucket not found"
        if body and (self.headers.get("Content-Length") or self.headers.get("Transfer-Encoding")):
            self._reject_unread_body(core.HTTP_NOT_FOUND, message)
        else:
            self._send_error_response(core.HTTP_NOT_FOUND, message)
        return True

    def _temporary_route_known(self, path: str, method: str) -> bool:
        """Closed route vocabulary for a temporary host.

        A bucket-scoped path that is not one of the APIs below is refused before
        routing, so a future route cannot become reachable in a temporary share
        merely by being added to the dispatcher.
        """
        if temporary_host_direction() is None:
            return True
        if "/api/v1/buckets/" not in path:
            return True
        suffixes = {
            "GET": (
                core.ENDPOINT_DIRS_SUFFIX,
                core.ENDPOINT_FILES_SUFFIX,
                core.ENDPOINT_FILES_DOWNLOAD_SUFFIX,
                core.ENDPOINT_FILES_UPLOAD_STATUS_SUFFIX,
                core.ENDPOINT_TOMBSTONES_SUFFIX,
                core.ENDPOINT_DELTA_SIGNATURES_SUFFIX,
            ),
            "POST": (
                core.ENDPOINT_FILES_SUFFIX,
                core.ENDPOINT_DIRS_SUFFIX,
                core.ENDPOINT_SYMLINKS_SUFFIX,
                core.ENDPOINT_TOMBSTONES_SUFFIX,
                core.ENDPOINT_DELTA_SIGNATURES_SUFFIX,
                core.ENDPOINT_DELTA_APPLY_SUFFIX,
            ),
            "DELETE": (core.ENDPOINT_FILES_SUFFIX,),
            "PATCH": (core.ENDPOINT_FILES_SUFFIX, core.ENDPOINT_FILES_PERMISSIONS_SUFFIX),
        }
        if method == "GET" and core.ENDPOINT_DELTA_DATA_MARKER in path:
            return True
        return any(path.endswith(suffix) for suffix in suffixes.get(method, ()))

    def _reject_unknown_temporary_route(self, path: str, method: str) -> bool:
        if self._temporary_route_known(path, method):
            return False
        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")
        return True

    def _reject_temporary_operation(self, operation: str, *, body: bool = False) -> bool:
        """Refuse a peer operation the temporary host's direction forbids.

        The check runs after credentials, so an unauthenticated caller learns
        nothing about the policy. Unknown operations are denied by the shared
        vocabulary in :mod:`hsync_client.sync.temporary`.
        """
        direction = temporary_host_direction()
        if direction is None or temporary_operation_allowed(direction, operation):
            return False
        log.info(
            f"{ActionLabel.SECURITY} Refused {operation!r} on a temporary share "
            f"serving direction={direction}"
        )
        message = "Operation not allowed in this temporary share"
        if body and (self.headers.get("Content-Length") or self.headers.get("Transfer-Encoding")):
            self._reject_unread_body(core.HTTP_FORBIDDEN, message)
        else:
            self._send_error_response(core.HTTP_FORBIDDEN, message)
        return True

    def _begin_mutation(self) -> tuple[str, dict] | None:
        """Shared prologue of the mutating verbs.

        A read-only seeder or an unauthorized caller is answered here, so the
        caller returns on ``None``; otherwise returns the request path and its
        parsed query.
        """
        if self._is_seeder():
            self._send_method_not_allowed()
            return None
        if not self._check_mutation_auth():
            return None
        return urlparse(self.path).path, _parse_request_query(self.path)

    def do_GET(self) -> None:
        """Serve one request; a data-plane serve is one reported attempt."""
        with transfer_attempt():
            self._do_get()

    def _do_get(self) -> None:
        """Handle GET requests."""
        if not self._check_auth():
            return
        # An authorized peer request is a live link *for the serving role*: the
        # master reports "connected" from here on, even before that peer's
        # control WebSocket is up (see ``hsync_client/p2p/link.py``). A seeder
        # keeps its own link status (the one of its master session), so serving a
        # download from it must not claim one.
        if not self._is_seeder():
            note_master_datapath_activity()

        parsed = urlparse(self.path)
        path = parsed.path
        query = _parse_request_query(self.path)

        # Health and clock are role-independent: serving them before the seeder
        # split keeps one implementation instead of one per role.
        if path == core.ENDPOINT_HEALTH:
            self._handle_health()
            return
        if path == core.ENDPOINT_TIME:
            self._handle_time()
            return
        if path == core.ENDPOINT_PRESENCE:
            self._handle_presence(query)
            return

        if self._is_seeder():
            self._handle_seeder_get(path, query)
            return

        # Bucket-scoped REST routes, most specific suffix first. The prefix is
        # tested once: every one of them lives under /api/v1/buckets/{bucket}.
        if core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_bucket(path):
                return
            if self._reject_unknown_temporary_route(path, "GET"):
                return
            if self._dispatch_bucket_get(path, query):
                return

        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")

    def _handle_seeder_get(self, path: str, query: dict) -> None:
        """Serve a download to a peer from a read-only seeder, or refuse it."""
        download_path = f"{core.ENDPOINT_BUCKETS_PREFIX}/{self.server.bucket}{core.ENDPOINT_FILES_DOWNLOAD_SUFFIX}"
        if path != download_path:
            self._send_method_not_allowed()
            return
        required = {"filename", "sha256", "cid"}
        if set(query) != required or any(len(query[key]) != 1 for key in required):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid seeder query")
            return
        expected_sha = query["sha256"][0]
        requester_cid = query["cid"][0]
        if (
            not is_sha256_hex(expected_sha)
            or expected_sha != expected_sha.lower()
            or not is_valid_cid(requester_cid)
        ):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid seeder query")
            return
        slots = self.server.peer_read_slots
        if slots is None:
            raise RuntimeError("seeder server is missing its read-cap semaphore")
        if not slots.acquire(blocking=False):
            # Saturated, not broken: tell the requester how long to wait so it
            # defers this seeder instead of pricing the refusal as a failure.
            self._send_error_response(
                core.HTTP_SERVICE_UNAVAILABLE,
                "Seeder read cap reached",
                extra_headers={"Retry-After": str(core.SEEDER_RETRY_AFTER_S)},
            )
            return
        try:
            self._handle_download(query, expected_sha256=expected_sha)
        finally:
            slots.release()

    def _dispatch_bucket_get(self, path: str, query: dict) -> bool:
        """Route a bucket-scoped GET by suffix (most specific first); True if handled."""
        # List directory permissions: /api/v1/buckets/{bucket}/dirs
        if path.endswith(core.ENDPOINT_DIRS_SUFFIX):
            self._handle_list_dirs()
            return True
        # List files: /api/v1/buckets/{bucket}/files
        if path.endswith(core.ENDPOINT_FILES_SUFFIX):
            self._handle_list_files(query)
            return True
        # Download file: /api/v1/buckets/{bucket}/files/download
        if path.endswith(core.ENDPOINT_FILES_DOWNLOAD_SUFFIX):
            if self._reject_temporary_operation(OPERATION_DOWNLOAD):
                return True
            self._handle_download(query)
            return True
        # Upload status: /api/v1/buckets/{bucket}/files/upload-status
        if path.endswith(core.ENDPOINT_FILES_UPLOAD_STATUS_SUFFIX):
            self._handle_upload_status(query)
            return True
        # Delta signatures: /api/v1/buckets/{bucket}/files/delta/signatures
        if path.endswith(core.ENDPOINT_DELTA_SIGNATURES_SUFFIX):
            if self._reject_temporary_operation(OPERATION_DELTA):
                return True
            from hsync_client.p2p.delta import handle_delta_signatures_get

            handle_delta_signatures_get(self, query)
            return True
        # Delta literal payload: /api/v1/buckets/{bucket}/files/delta/data/{token}
        if core.ENDPOINT_DELTA_DATA_MARKER in path:
            if self._reject_temporary_operation(OPERATION_DELTA):
                return True
            from hsync_client.p2p.delta import handle_delta_data

            bucket = path.split(f"{core.ENDPOINT_BUCKETS_PREFIX}/", 1)[-1].split("/", 1)[0]
            token = path.rsplit(core.ENDPOINT_DELTA_DATA_MARKER, 1)[-1]
            handle_delta_data(self, bucket, token)
            return True
        # Tombstones: /api/v1/buckets/{bucket}/tombstones
        if path.endswith(core.ENDPOINT_TOMBSTONES_SUFFIX):
            if self._reject_temporary_operation(OPERATION_TOMBSTONES_GET):
                return True
            self._handle_tombstones()
            return True
        return False

    def do_POST(self) -> None:
        """Serve one request; a data-plane upload is one reported attempt."""
        with transfer_attempt():
            self._do_post()

    def _do_post(self) -> None:  # noqa: C901
        """Handle POST requests."""
        if self._is_seeder():
            self._send_method_not_allowed()
            return
        # Same evidence as GET: a peer posting to the serving port is using the
        # data plane, so the link is live whether or not its socket is up yet.
        note_master_datapath_activity()
        parsed = urlparse(self.path)
        path = parsed.path

        source_service = self.server.source_service
        if path.endswith(core.ENDPOINT_FILES_SOURCES_SUFFIX):
            if source_service is None:
                self._reject_unread_body(core.HTTP_NOT_FOUND, "Not found")
                return
            sources_path = f"{core.ENDPOINT_BUCKETS_PREFIX}/{source_service.bucket}{core.ENDPOINT_FILES_SOURCES_SUFFIX}"
            if path != sources_path:
                self._reject_unread_body(core.HTTP_NOT_FOUND, "Not found")
                return
            if not self._check_auth():
                return
            if self._reject_temporary_bucket(path, body=True):
                return
            if self._reject_temporary_operation(OPERATION_SOURCES, body=True):
                return
            self._handle_sources(source_service)
            return

        # Producing a delta from requester signatures is read-only: it exposes
        # no more content than GET /files/download and remains available in a
        # no-key download-only group.
        if (
            path.endswith(core.ENDPOINT_DELTA_SIGNATURES_SUFFIX)
            and core.ENDPOINT_BUCKETS_PREFIX in path
        ):
            if not self._check_auth():
                return
            if self._reject_temporary_bucket(path, body=True):
                return
            if self._reject_temporary_operation(OPERATION_DELTA, body=True):
                return
            from hsync_client.p2p.delta import handle_delta_signatures_post

            handle_delta_signatures_post(self)
            return

        if not self._check_mutation_auth():
            return

        # Tombstone gossip (slave -> master): /api/v1/buckets/{bucket}/tombstones
        if path.endswith(core.ENDPOINT_TOMBSTONES_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_TOMBSTONES_MERGE, body=True):
                return
            self._handle_tombstones_merge()
            return

        # Symlink creation (slave -> master): /api/v1/buckets/{bucket}/symlinks
        if path.endswith(core.ENDPOINT_SYMLINKS_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_SYMLINK, body=True):
                return
            self._handle_symlink(_parse_request_query(self.path))
            return

        # Delta apply (upload delta): /api/v1/buckets/{bucket}/files/delta/apply
        if path.endswith(core.ENDPOINT_DELTA_APPLY_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_DELTA, body=True):
                return
            self._handle_delta_apply()
            return

        # Create directory: /api/v1/buckets/{bucket}/dirs
        if path.endswith(core.ENDPOINT_DIRS_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_CREATE_DIR, body=True):
                return
            query = _parse_request_query(self.path)
            self._handle_create_dir(query)
            return

        # Upload file: /api/v1/buckets/{bucket}/files
        if path.endswith(core.ENDPOINT_FILES_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_UPLOAD, body=True):
                return
            self._handle_upload()
            return

        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")

    @staticmethod
    def _empty_sources_response(files: list[dict]) -> Any:
        """Build the all-empty garbage-collection response for *files*."""
        return build_p2p_sources_response(
            files=[
                {"path": file["path"], "sha256": file["sha256"], "sources": []} for file in files
            ]
        )

    def _handle_sources(self, source_service: P2PSourceService) -> None:
        """Validate and resolve one strict peer-source batch request."""
        content_type = self.headers.get("Content-Type", "")
        if content_type.split(";", 1)[0].strip().lower() != CONTENT_TYPE_JSON:
            self._reject_unread_body(core.HTTP_BAD_REQUEST, "Content-Type must be application/json")
            return
        if self.headers.get("Transfer-Encoding"):
            self._reject_unread_body(
                core.HTTP_BAD_REQUEST, "Chunked request bodies are unsupported"
            )
            return

        raw_length = self.headers.get("Content-Length")
        content_length = (
            int(raw_length)
            if raw_length is not None and raw_length.isascii() and raw_length.isdigit()
            else -1
        )
        if content_length > P2P_SOURCES_MAX_BODY_BYTES:
            self._reject_unread_body(core.HTTP_CONTENT_TOO_LARGE, "Request body too large")
            return
        if content_length <= 0:
            self._reject_unread_body(core.HTTP_BAD_REQUEST, "Invalid Content-Length")
            return

        body = self.rfile.read(content_length)
        if len(body) != content_length:
            self.close_connection = True
            self._send_error_response(core.HTTP_BAD_REQUEST, "Incomplete request body")
            return
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid JSON body")
            return

        request = validate_p2p_sources_request(payload)
        if request is None:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid sources request")
            return

        requester_cid = request["cid"]
        requester_address = self._presence_client_ip()
        guard = getattr(self.server, "cid_guard", None)
        if guard is not None and guard.request_conflict(requester_cid, requester_address):
            if guard.should_report(requester_cid, requester_address):
                log.error(
                    f"{ActionLabel.SECURITY} P2P sources request from "
                    f"{requester_address} claims CID {requester_cid} owned by another host"
                )
            self._send_error_response(core.HTTP_FORBIDDEN, "Requester CID is owned by another host")
            return

        try:
            response = source_service.resolve(
                requester_cid=requester_cid,
                requester_address=requester_address,
                files=request["files"],
            )
        except Exception:
            log.exception("P2P source lookup failed; returning an empty source list")
            try:
                response = self._empty_sources_response(request["files"])
            except ValueError:
                self._send_error_response(
                    core.HTTP_BAD_REQUEST, "Sources response would exceed limit"
                )
                return
        if len(self._encode_json_response(response)) > P2P_SOURCES_MAX_BODY_BYTES:
            response = self._empty_sources_response(request["files"])
            if len(self._encode_json_response(response)) > P2P_SOURCES_MAX_BODY_BYTES:
                self._send_error_response(
                    core.HTTP_CONTENT_TOO_LARGE, "Sources response would exceed limit"
                )
                return
        self._send_json_response(core.HTTP_OK, response)

    def _reject_unread_body(self, status: int, message: str) -> None:
        """Reject a request before reading its body and disable connection reuse."""
        self.close_connection = True
        self._send_error_response(status, message)

    def do_DELETE(self) -> None:
        """Handle DELETE requests for bidirectional sync."""
        request = self._begin_mutation()
        if request is None:
            return
        path, query = request

        if self._reject_temporary_bucket(path, body=True):
            return
        if self._reject_unknown_temporary_route(path, "DELETE"):
            return
        # Delete file: /api/v1/buckets/{bucket}/files?path=...
        if path.endswith(core.ENDPOINT_FILES_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_DELETE, body=True):
                return
            # A device that keeps deletions never removes its own files, so it
            # refuses a peer's delete too: the policy is about this device's
            # content, not about who asked. 409 is a definitive refusal — the
            # peer logs it and does not retry — which is right here, since a
            # `keep` device will never accept the delete.
            if deletions_are_kept(core.CONFIG):
                log.info(
                    f"{ActionLabel.REMOTE_DEL_KEPT} Refused peer DELETE (deletion policy: keep)"
                )
                self._send_error_response(core.HTTP_CONFLICT, "Deletions are kept on this device")
                return
            self._handle_delete(query)
            return

        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")

    def do_PATCH(self) -> None:
        """Handle PATCH requests for rename operations."""
        request = self._begin_mutation()
        if request is None:
            return
        path, query = request

        # Permission-only change: /api/v1/buckets/{bucket}/files/permissions
        if (
            path.endswith(core.ENDPOINT_FILES_PERMISSIONS_SUFFIX)
            and core.ENDPOINT_BUCKETS_PREFIX in path
        ):
            if self._reject_temporary_operation(OPERATION_PERMISSIONS, body=True):
                return
            self._handle_patch_permissions(query)
            return

        # Rename file/dir: /api/v1/buckets/{bucket}/files?src=...&dst=...
        if path.endswith(core.ENDPOINT_FILES_SUFFIX) and core.ENDPOINT_BUCKETS_PREFIX in path:
            if self._reject_temporary_operation(OPERATION_RENAME, body=True):
                return
            self._handle_rename(query)
            return

        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")

    def do_PUT(self) -> None:
        """Reject unsupported writes consistently in read-only seeder mode."""
        if self._is_seeder():
            self._send_method_not_allowed()
            return
        self._send_error_response(core.HTTP_NOT_FOUND, "Not found")

    def do_HEAD(self) -> None:
        """Reject unsupported HEAD requests with the seeder's route policy."""
        self._send_method_not_allowed()

    def _reject_duplicate_cid(self, origin_cid) -> bool:
        """Refuse a write claiming a duplicated device identity (409).

        A request whose ``cid`` is this master's own, or is bound to a
        *different* source address in the shared slave-CID registry, comes from
        a cloned ``HSYNC_DEVICE_DIR``: two live peers sharing a CID would
        corrupt the causal vector-clock and tombstone authorship. The check
        runs after ``_check_auth``, so unauthenticated callers cannot probe
        which CIDs are in use.

        Returns True (and sends the 409 response) on conflict.
        """
        guard = getattr(self.server, "cid_guard", None)
        if guard is None or not origin_cid or not is_valid_cid(origin_cid):
            return False
        client_ip = self._presence_client_ip()
        if not guard.request_conflict(origin_cid, client_ip):
            return False
        if guard.should_report(origin_cid, client_ip):
            log.error(
                f"{ActionLabel.SECURITY} Duplicate device identity: write from "
                f"{self.address_string()} claims CID {origin_cid} which is already in use "
                f"(this master or another host). Refusing the request."
            )
        self._send_error_response(core.HTTP_CONFLICT, "Duplicate device identity")
        return True

    def _valid_origin(self, query: dict) -> str | None:
        """Return the request's ``cid`` when it is a well-formed CID, else None."""
        origin_cid = _first(query, "cid")
        return origin_cid if isinstance(origin_cid, str) and is_valid_cid(origin_cid) else None

    def _mark_origin(self, query: dict, *paths: str) -> str | None:
        """Attribute *paths* to the requesting peer's CID for echo suppression.

        Returns the CID that was recorded, or ``None`` when the request carries
        no valid one. The mark is only *honoured* on authenticated requests
        (``mark_inbound_origin``'s ``authenticated`` gate): without ``P2P_KEY``
        any peer could otherwise spoof another peer's CID and silence its events.
        Shared by every mutation handler so the validity check and that gate
        cannot drift.
        """
        origin_cid = self._valid_origin(query)
        if origin_cid is None:
            return None
        from hsync_client.p2p.ws.events import mark_inbound_origin

        authenticated = bool(core.CONFIG.get("P2P_KEY"))
        for path in paths:
            mark_inbound_origin(path, origin_cid, authenticated=authenticated)
        return origin_cid

    def _resolve_confined_path(
        self, rel_path: str, *, resolve_final: bool = True
    ) -> tuple[str, str] | None:
        """Bucket-confine a peer-supplied relative path; ``(full_path, bucket)`` or None.

        Single definition of the require-bucket + ``resolve_within`` +
        invalid-path response shared by the mutation handlers. Sends the error
        response and returns ``None`` on failure. ``resolve_final=False`` keeps
        a final symlink as the LINK entry (delete/symlink); the default full
        resolve is used where the target content is meant (create-dir).
        """
        local_bucket = self._require_bucket()
        if not local_bucket:
            return None
        full_path = resolve_within(local_bucket, rel_path, resolve_final=resolve_final)
        if not full_path:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid path")
            return None
        return full_path, local_bucket

    def _handle_delta_apply(self) -> None:
        """Handle a delta apply request (upload delta, streaming multipart).

        The literal payload is streamed to a temp file (never buffered in
        RAM); the JSON instructions travel in the ``metadata`` form field and
        are applied by :func:`hsync_client.p2p.delta.handle_delta_apply`.
        """
        parsed = self._parse_multipart_request()
        if parsed is None:
            return
        content_length, boundary = parsed

        from hsync_common.constants import DELTA_MAX_LITERAL_SIZE

        from hsync_client.p2p.delta import (
            delta_metadata_dict,
            delta_metadata_payload_size,
            handle_delta_apply,
        )

        parser = _StreamingMultipartParser(self.rfile, content_length, boundary)

        literal_path: str | None = None
        raw_file: IO[bytes] | None = None

        def _file_open(form_fields, field_name, filename):
            nonlocal literal_path, raw_file
            # Park the literal payload in the system temp dir (outside the
            # bucket so it is never picked up by the sync engine), capped at
            # the protocol literal limit (decompression-bomb containment).

            fd, literal_path = tempfile.mkstemp(prefix="hsync-delta-lit-")
            raw = os.fdopen(fd, "wb")
            raw_file = raw
            # The form fields precede the file part, so the destination and the
            # literal's declared size are already known: report the incoming
            # payload against the exact scale the sender reports, so both rows
            # show the same percentage.
            rel = form_fields.get("path", "")
            payload_size = delta_metadata_payload_size(
                delta_metadata_dict(form_fields.get("metadata"))
            )
            if payload_size is None:
                # The literal's declared size is part of the contract and the
                # progress scale: refuse before any byte reaches the clock.
                raise ValueError("Invalid payload_size in delta metadata")
            dest_for_progress = (
                resolve_within(core.CONFIG.get("LOCAL_BUCKET", ""), rel) if rel else None
            )
            reporter = (
                progress_reporter(dest_for_progress, payload_size, "download")
                if dest_for_progress
                else None
            )
            counted = ProgressWriter(raw.write, reporter)
            capped = _CappedBytesWriter(counted.write, DELTA_MAX_LITERAL_SIZE)
            return capped.write

        try:
            form_fields, file_meta = parser.parse(_file_open)
            if raw_file is not None:
                try:
                    raw_file.flush()
                    os.fsync(raw_file.fileno())
                except OSError:
                    pass
                raw_file.close()
                raw_file = None

            if file_meta is None or literal_path is None:
                self._send_error_response(core.HTTP_BAD_REQUEST, "No literal payload uploaded")
                return

            # A delta upload is a write: refuse a duplicated device identity.
            cid = form_fields.get("cid", "")
            if self._reject_duplicate_cid(cid):
                return

            rel = form_fields.get("path", "")
            dest = resolve_within(core.CONFIG.get("LOCAL_BUCKET", ""), rel) if rel else None
            if dest and self._reject_inside_tree_delete(dest):
                return

            handle_delta_apply(self, form_fields, literal_path)
        except ValueError as e:
            self._discard_temp_artifact(literal_path, raw_file)
            self._send_error_response_safe(core.HTTP_BAD_REQUEST, f"Invalid delta apply: {e}")
        except Exception as e:
            log.error(f"Error handling delta apply: {e}")
            self._discard_temp_artifact(literal_path, raw_file)
            self._send_error_response_safe(core.HTTP_INTERNAL_ERROR, "Delta apply error")
        finally:
            self._discard_temp_artifact(literal_path, raw_file)
