# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Concrete aiohttp transport, listener socket and admission control."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import time
from concurrent.futures import TimeoutError as FutureTimeoutError
from typing import TYPE_CHECKING

from aiohttp import web
from hsync_common.constants import (
    CONTENT_TYPE_JSON,
    HEADER_CLIENT_ID,
)
from hsync_common.ids import is_valid_cid
from hsync_common.net import normalize_peer_ip
from loguru import logger as log

if TYPE_CHECKING:
    pass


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
from hsync_client.p2p.endpoints import core
from hsync_client.p2p.endpoints.core import (
    _ServingContext,
)
from hsync_client.p2p.endpoints.endpoints import P2PEndpointMixin


class _AiohttpTransport(P2PEndpointMixin):
    """aiohttp transport for the P2P data plane.

    Runs the endpoint mixin synchronously on a worker thread (the data plane is
    blocking: file IO, sha256, zstd) and bridges its ``BaseHTTPRequestHandler``
    surface to aiohttp: ``send_response``/``send_header``/``end_headers`` build
    and prepare a :class:`aiohttp.web.StreamResponse`; ``wfile.write`` streams
    the body; ``rfile.read`` pulls from the request body. Every bridge call
    blocks the worker thread while the event loop performs the async operation,
    so the endpoint bodies keep their exact per-request semantics.
    """

    def __init__(
        self, request: web.Request, loop: asyncio.AbstractEventLoop, context: _ServingContext
    ) -> None:
        self._request = request
        self._loop = loop
        self.server = context
        self.path = request.rel_url.raw_path_qs
        version = request.version
        self.requestline = f"{request.method} {self.path} HTTP/{version.major}.{version.minor}"
        self.headers = request.headers  # type: ignore[assignment]
        remote = normalize_peer_ip(request.remote or "")
        self.client_address = (remote, 0)
        self.close_connection = False
        self._status = 0
        self._out_headers: list[tuple[str, str]] = []
        self._response: web.StreamResponse | None = None
        self._prepared = False
        self._written = 0
        self._declared_length: int | None = None
        # Slowloris guard over the request body only: bytes read and when the
        # first one arrived, sampled by _check_progress() against
        # P2P_REQUEST_MIN_RATE_BPS. Response writes are deliberately excluded so
        # a compute-bound handler (hashing a large file before its first write)
        # is never mistaken for a trickle.
        self._moved = 0
        self._first_move_at: float | None = None

    # -- BaseHTTPRequestHandler surface ------------------------------------

    def address_string(self) -> str:
        return self.client_address[0]

    def send_response(self, code: int, message: str | None = None) -> None:
        self._status = int(code)
        # BaseHTTPRequestHandler.send_response() logs every response through
        # log_request(); the aiohttp bridge must call it explicitly so the
        # unified transport keeps the per-request DEBUG line (full path and
        # query string) the former ThreadingHTTPServer emitted.
        self.log_request(code)

    def send_header(self, keyword: str, value: str) -> None:
        self._out_headers.append((str(keyword), str(value)))
        if str(keyword).lower() == "content-length":
            with contextlib.suppress(ValueError):
                self._declared_length = int(value)

    def end_headers(self) -> None:
        response = web.StreamResponse(status=self._status or core.HTTP_OK)
        for name, value in self._out_headers:
            response.headers[name] = value
        if self.close_connection:
            response.force_close()
        self._loop_run(response.prepare(self._request))
        self._response = response
        self._prepared = True

    @property
    def wfile(self) -> _AiohttpTransport:  # type: ignore[override]
        return self

    def write(self, data: bytes) -> None:
        if self._response is None:
            raise RuntimeError("response body written before end_headers()")
        self._loop_run(self._response.write(bytes(data)))
        self._written += len(data)

    # aiohttp frames the streamed body itself (chunked when no Content-Length is
    # set), so only the status/headers are emitted here; the driver finalizes the
    # StreamResponse after the handler returns.

    def _begin_chunked_json(self) -> None:
        self.send_response(core.HTTP_OK)
        self.send_header("Content-Type", CONTENT_TYPE_JSON)
        self.end_headers()

    def _write_chunk(self, data: bytes) -> None:
        self.write(data)

    def _end_chunked(self) -> None:
        pass

    def flush(self) -> None:
        pass

    @property
    def rfile(self) -> _AiohttpTransport:  # type: ignore[override]
        return self

    def read(self, size: int = -1) -> bytes:
        """Read exactly *size* bytes (or until EOF), like ``rfile.read``.

        aiohttp's ``StreamReader.read(n)`` returns as soon as *some* data is
        buffered, while the endpoint mixin is written against
        ``BaseHTTPRequestHandler.rfile`` and relies on an exact read; looping
        keeps the framing semantics identical and avoids spurious "incomplete
        request body" failures on a segmented transfer.
        """
        if size is None or size < 0:
            chunk = self._loop_run(self._request.content.read())
            self._note_progress(len(chunk))
            return chunk
        chunks: list[bytes] = []
        remaining = size
        while remaining > 0:
            chunk = self._loop_run(self._request.content.read(remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
            self._note_progress(len(chunk))
        return b"".join(chunks)

    def _note_progress(self, count: int) -> None:
        """Account request-body bytes read and run the throughput floor.

        Only the read path calls this: a trickled request body is what pins a
        worker slot, while response writes must not be compared against the
        floor because a slow legitimate reader (or a long compute before the
        first write) is not a slowloris.
        """
        if count <= 0:
            return
        self._moved += count
        if self._first_move_at is None:
            self._first_move_at = time.monotonic()
        self._check_progress()

    def _check_progress(self) -> None:
        """Abort a request body whose sustained read throughput is below the floor.

        The per-I/O timeout resets on every byte, so without this a peer
        trickling the request body can pin a worker slot forever. Measured from
        the first body byte so a slow legitimate transfer at the CLI bandwidth
        floor passes while a trickle is killed; raises ``TimeoutError`` so the
        request ends exactly like an I/O timeout (slot released, connection
        closed).
        """
        if self._first_move_at is None:
            return
        elapsed = time.monotonic() - self._first_move_at
        if (
            elapsed > core.P2P_REQUEST_GRACE_S
            and self._moved / elapsed < core.P2P_REQUEST_MIN_RATE_BPS
        ):
            raise TimeoutError("P2P request throughput below the minimum")

    # -- Driver -------------------------------------------------------------

    def _loop_run(self, coro, timeout: float | None = None):
        """Run *coro* on the event loop from this worker thread and block.

        Bounded by ``P2P_HANDLER_IDLE_TIMEOUT_S`` (the shared per-request idle
        timeout) so a peer that stalls mid-body or stops reading a response
        cannot pin a worker slot forever (slowloris). On timeout the coroutine is
        cancelled and ``TimeoutError`` propagates, aborting the request and
        closing the connection.
        """
        future = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return future.result(
                timeout=float(core.P2P_HANDLER_IDLE_TIMEOUT_S if timeout is None else timeout)
            )
        except FutureTimeoutError:
            future.cancel()
            raise TimeoutError("P2P request I/O timed out") from None

    def dispatch(self) -> None:
        """Run the mixin dispatcher for this request's method (worker thread)."""
        handler = getattr(self, f"do_{self._request.method}", None)
        if handler is None:
            self._send_method_not_allowed()
            return
        handler()

    async def finalize(self) -> web.StreamResponse:
        """Complete the bridged response once the worker thread returned."""
        if not self._prepared:
            raise web.HTTPInternalServerError(text="P2P handler produced no response")
        response = self._response
        assert response is not None
        # Use the length the handler actually declared: a response that framed
        # itself with a length and wrote fewer bytes is a mid-stream truncation
        # (e.g. the file changed while serving) and must close, never be left
        # framed as if complete. A response without an explicit length is
        # aiohttp-framed and finalized normally.
        declared = self._declared_length
        try:
            if declared is not None and self._written != declared:
                response.force_close()
                return response
            await response.write_eof()
        except (ConnectionResetError, RuntimeError, TimeoutError):
            response.force_close()
        return response


def _admission_key(remote: str, request: web.Request) -> str:
    """Key the rate/in-flight bucket by peer, not by the relay's loopback address.

    A relayed peer reaches the master through its acceptor's loopback bridge, so
    every relayed slave shows up as ``127.0.0.1`` and would otherwise share one
    rate and in-flight bucket — one busy relayed peer could starve the others.
    Loopback requests are therefore keyed by the peer's claimed CID, taken from
    the ``cid`` query parameter or the ``X-Client-Id`` header (every P2P request
    carries the latter, so requests whose URL has no ``cid`` are covered too).
    Only the local relay acceptor can open a loopback connection, so this does
    not widen the flood guard beyond a legitimate relayed peer's own claims; a
    request without a valid CID falls back to the loopback address.
    """
    if remote in core._LOOPBACK_ADMISSION_HOSTS:
        cid = request.query.get("cid") or request.headers.get(HEADER_CLIENT_ID)
        if isinstance(cid, str) and is_valid_cid(cid):
            return f"relay:{cid}"
    return remote


def _per_ip_inflight_cap(active_ips: int) -> int:
    """Per-IP in-flight cap given ``active_ips`` distinct peers currently served.

    The pool is shared fairly: the cap shrinks toward an equal split of the
    dispatch pool as more peers are active, bounded by ``P2P_MAX_INFLIGHT_PER_IP``
    above (a lone peer may use it fully) and ``P2P_MIN_INFLIGHT_PER_IP`` below (no
    peer is starved).
    """
    fair_share = core.P2P_SERVER_MAX_THREADS // max(1, active_ips)
    return min(core.P2P_MAX_INFLIGHT_PER_IP, max(core.P2P_MIN_INFLIGHT_PER_IP, fair_share))


class _P2PSite(web.SockSite):
    """``SockSite`` that bounds the TLS handshake duration.

    ``web.SockSite`` does not expose ``ssl_handshake_timeout``, so a stalled
    handshake would hold a connection for the asyncio default (60 s); under a
    handshake flood that is a resource-exhaustion vector. This override
    recreates the server with an explicit bound. ``BaseSite.start`` is called
    directly (``super().start()`` would re-enter ``SockSite.start``).
    """

    async def start(self) -> None:
        await web.BaseSite.start(self)
        loop = asyncio.get_event_loop()
        server = self._runner.server
        assert server is not None
        if self._ssl_context is not None:
            self._server = await loop.create_server(
                server,
                sock=self._sock,
                backlog=self._backlog,
                ssl=self._ssl_context,
                ssl_handshake_timeout=core.P2P_TLS_HANDSHAKE_TIMEOUT_S,
            )
        else:
            self._server = await loop.create_server(server, sock=self._sock, backlog=self._backlog)


def _create_listener_socket(port: int) -> tuple[socket.socket, frozenset[int]]:
    """Bind the data-plane listener; dual-stack when the host supports it.

    A dual-stack ``::`` socket serves IPv4 and IPv6 on one port. A host with IPv6
    disabled (``EAFNOSUPPORT``/``EADDRNOTAVAIL``) or a platform that rejects
    ``dualstack_ipv6`` falls back to IPv4; the returned family set is exactly what
    the advertiser may publish.
    """
    try:
        return (
            socket.create_server(("::", port), family=socket.AF_INET6, dualstack_ipv6=True),
            frozenset({4, 6}),
        )
    except (ValueError, OSError) as exc:
        log.debug(f"Dual-stack listener unavailable ({exc}); binding IPv4 only")
        return socket.create_server(("0.0.0.0", port)), frozenset({4})
