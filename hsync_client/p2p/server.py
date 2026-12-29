# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""P2PServer lifecycle, serving context and role transitions."""

from __future__ import annotations

import asyncio
import contextlib
import json
import ssl
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

from aiohttp import WSCloseCode, web
from hsync_common.net import normalize_peer_ip
from hsync_common.protocol.p2p import P2P_ADMISSION_RETRY_AFTER_S
from hsync_common.protocol.peer_auth import (
    P2P_AUTH_CHALLENGE_PATH,
    P2P_AUTH_MAX_BODY_BYTES,
    P2P_AUTH_SESSION_PATH,
    build_session_response,
    parse_challenge_request,
    parse_session_request,
)
from hsync_common.ratelimit import TokenBucketLimiter
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.p2p.admission import admission_key, auth_backoff
from hsync_client.p2p.endpoints import core

if TYPE_CHECKING:
    from hsync_client.p2p.inventory import P2PInventoryStore
    from hsync_client.p2p.sources import P2PSourceService
    from hsync_client.p2p.ws.server import P2PWebSocketServer, SlaveCidRegistry

from hsync_client.p2p.endpoints.core import (
    P2PServerMode,
    _env_number,
    _ServingContext,
)
from hsync_client.p2p.endpoints.transport import (
    _AiohttpTransport,
    _create_listener_socket,
    _P2PSite,
    _per_ip_inflight_cap,
)
from hsync_client.p2p.peer_session import authority
from hsync_client.runtime.identity import device_fingerprint

_ADMISSION_RETRY_HEADERS = {"Retry-After": str(P2P_ADMISSION_RETRY_AFTER_S)}
# How long an authentication body may take to arrive.
AUTH_BODY_TIMEOUT_S = 10.0


def p2p_server_ssl_context() -> ssl.SSLContext:
    """The master's TLS context: TLS 1.3 only.

    Every peer is an HSYNC client (Python on OpenSSL, Android 13+), all of
    which speak TLS 1.3, so the listener offers nothing older: no CBC suites,
    no non-forward-secret key exchange, and no renegotiation to negotiate down.
    """
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


class P2PServer:
    """Unified HTTPS/WSS listener for the P2P serving role.

    One TLS listener serves the whole data plane: a single aiohttp application
    runs the endpoint mixin on a bounded worker pool. The serving role
    (``master``/``seeder``) is installed at runtime with :meth:`configure_role`
    and retired with :meth:`stop_serving`, without closing or rebinding the
    socket.
    """

    def __init__(
        self,
        port: int,
        use_https: bool = False,
        cert_file: str | None = None,
        key_file: str | None = None,
        cid_guard: SlaveCidRegistry | None = None,
        inventory_store: P2PInventoryStore | None = None,
        source_service: P2PSourceService | None = None,
        mode: P2PServerMode = P2PServerMode.master,
        bucket: str | None = None,
        peer_read_cap: int = 2,
        websocket_server: P2PWebSocketServer | None = None,
    ) -> None:
        """
        Initialize the P2P server.

        Args:
            port: Port to listen on (``0`` = OS-assigned; read it back from
                :attr:`port` after :meth:`start`).
            use_https: Whether to use HTTPS instead of HTTP.
            cert_file: Path to SSL certificate file (required if use_https=True).
            key_file: Path to SSL private key file (required if use_https=True).
                The persistent master key is stored unencrypted and protected by
                filesystem permissions (see ``load_or_create_master_cert``).
            cid_guard: Shared :class:`SlaveCidRegistry` used to refuse writes
                claiming a duplicated device identity. ``None`` (standalone /
                test usage) disables the check.
        """
        self._port = port
        self._actual_port = port
        self._bound_families: frozenset[int] = frozenset()
        self._use_https = use_https
        self._cert_file = cert_file
        self._key_file = key_file
        # Receiver-side progress echo: the master publishes the bytes it stored
        # for a peer's upload on that peer's WebSocket session, so the sender's
        # row shows the delivery instead of its own transport counter. Wired by
        # the serving role (``p2p_handler``); ``None`` leaves the sender with
        # its own counter.
        self._progress_echo: Callable[[str, dict[str, Any]], None] | None = None
        # Stable reference kept across role changes: the seeder installs
        # ``cid_guard=None`` in its context, but the shared registry must survive
        # so a later master role still enforces duplicate-identity checks.
        self._registry = cid_guard
        self._websocket_server = websocket_server
        # The serving context is swapped as a single object, so a request always
        # reads one coherent role (mode + its bucket/guard/service/semaphore).
        self._serving_context: _ServingContext | None = None
        self._install_role(
            mode,
            bucket=bucket or str(core.CONFIG.get("REMOTE_BUCKET", "")),
            cid_guard=cid_guard,
            source_service=source_service,
            inventory_store=inventory_store,
            peer_read_cap=peer_read_cap,
        )
        self._loop: asyncio.AbstractEventLoop | None = None
        self._runner: web.AppRunner | None = None
        self._executor: ThreadPoolExecutor | None = None
        # In-flight request bound (created on the listener loop); see _serve.
        self._dispatch_slots: asyncio.Semaphore | None = None
        # Per-IP fairness/flood guards. Both are touched only from the listener
        # event loop (_handle_http), so no lock is needed.
        self._ip_inflight: dict[str, int] = {}
        self._request_limiter = TokenBucketLimiter(
            capacity=max(
                1, int(_env_number("HSYNC_P2P_REQUEST_RATE_CAPACITY", core.P2P_REQ_RATE_CAPACITY))
            ),
            refill=_env_number("HSYNC_P2P_REQUEST_RATE_REFILL", core.P2P_REQ_RATE_REFILL),
            window=core.P2P_REQ_RATE_WINDOW_S,
            max_keys=core.P2P_MAX_INFLIGHT_PER_IP * 64,
        )
        self._rate_limited_total = 0
        self._stop_event: asyncio.Event | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._start_error: BaseException | None = None
        self._running = False

        # Validate HTTPS configuration
        if use_https and (not cert_file or not key_file):
            raise ValueError("cert_file and key_file are required when use_https=True")

    def set_progress_echo(self, echo: Callable[[str, dict[str, Any]], None] | None) -> None:
        """Install the receiver-side progress echo (``echo(cid, frame)``).

        The serving role wires it to the WebSocket control plane so the peer
        uploading a file learns the bytes this master stored, instead of relying
        on its own transport counter. The hook reaches the request handlers
        through the serving context (``_ServingContext.progress_echo``), which
        is what the endpoint mixin reads; ``None`` disables the echo.
        """
        self._progress_echo = echo
        if self._serving_context is not None:
            self._serving_context.progress_echo = echo

    @property
    def port(self) -> int:
        """The actual bound port (resolved from the OS when ``port=0``)."""
        return self._actual_port

    @property
    def bound_families(self) -> frozenset[int]:
        """Address families the listener bound (4, 6 or both); set by start()."""
        return self._bound_families

    @property
    def registry(self) -> SlaveCidRegistry | None:
        """The stable duplicate-identity registry, unchanged across roles."""
        return self._registry

    @property
    def inventory_store(self) -> P2PInventoryStore | None:
        """Role-owned inventory store shared with the WSS server."""
        return self._inventory_store

    @property
    def source_service(self) -> P2PSourceService | None:
        """Batch source resolver exposed by this master."""
        return self._source_service

    @property
    def mode(self) -> P2PServerMode | None:
        """The current serving role, or ``None`` when the listener is not serving.

        Derived from the serving context so a yielded master can never report a
        stale role (the context is the single source of truth, ADR-0027).
        """
        context = self._serving_context
        return context.mode if context is not None else None

    @property
    def websocket_server(self) -> P2PWebSocketServer | None:
        """The realtime control plane sharing this listener (``None`` if none)."""
        return self._websocket_server

    def configure_role(
        self,
        mode: P2PServerMode,
        *,
        bucket: str,
        cid_guard: SlaveCidRegistry | None,
        source_service: P2PSourceService | None,
        inventory_store: P2PInventoryStore | None,
        peer_read_cap: int,
    ) -> None:
        """Install a serving role and its context atomically.

        The listener is bound once for the process lifetime; a role change only
        swaps the serving context. The whole context (mode + fields) is built
        first and installed with a single assignment, so a concurrent request
        reads either the old role or the new one — never a torn mix (ADR-0027).
        The seeder rebuilds its own bounded read semaphore; the master has none.
        """
        self._install_role(
            mode,
            bucket=bucket,
            cid_guard=cid_guard,
            source_service=source_service,
            inventory_store=inventory_store,
            peer_read_cap=peer_read_cap,
        )
        # A role that serves events re-opens the control plane's push gate
        # (symmetric with stop_serving): the hub may have been left gated by an
        # earlier yield on this same reused listener.
        if mode is P2PServerMode.master:
            if self._websocket_server is not None:
                self._websocket_server.set_publishing(True)
            # A master uploads to nobody: sessions towards the previous one end.
            from hsync_client.transfer.early_transfer import early_transfers

            early_transfers().reset()
            from hsync_client.transfer.early_download import early_downloads

            early_downloads().reset()

    def _install_role(
        self,
        mode: P2PServerMode,
        *,
        bucket: str,
        cid_guard: SlaveCidRegistry | None,
        source_service: P2PSourceService | None,
        inventory_store: P2PInventoryStore | None,
        peer_read_cap: int,
    ) -> None:
        if peer_read_cap < 1:
            raise ValueError("peer_read_cap must be at least 1")
        self._source_service = source_service
        self._inventory_store = inventory_store
        self._peer_read_slots = (
            threading.BoundedSemaphore(peer_read_cap) if mode is P2PServerMode.seeder else None
        )
        self._serving_context = _ServingContext(
            mode=mode,
            bucket=bucket,
            peer_read_slots=self._peer_read_slots,
            cid_guard=cid_guard,
            source_service=source_service,
            inventory_store=inventory_store,
            progress_echo=self._progress_echo,
        )

    def stop_serving(self, close_code: int = WSCloseCode.OK) -> Future[None] | None:
        """Retire the serving role without touching the listening socket.

        The listener stays bound but stops serving: the control plane's publish
        gate closes **first** (no event slips out during the yield window), every
        new request is refused with 503, and **live WebSocket clients are
        closed** (ADR-0027). The swap is a single assignment of the serving
        context, so a request either sees the old role or gets refused, never a
        mix. Roles are installed with :meth:`configure_role`; this only retires
        one. Returns the client-close completion future so a caller can wait for
        the consumers to be gone before releasing shared state. ``close_code`` is
        the WebSocket close the clients receive.
        """
        authority.clear()
        close_future: Future[None] | None = None
        if self._websocket_server is not None:
            # Close the push gate before retiring the role: a broadcast already
            # queued by the watcher must not reach a live client.
            self._websocket_server.set_publishing(False)
        self._serving_context = None
        if self._websocket_server is not None:
            close_future = self._websocket_server.close_clients(close_code)
        return close_future

    def close_inventory(self) -> None:
        """Close SQLite after HTTP and WSS consumers have stopped."""
        store = self._inventory_store
        self._inventory_store = None
        if store is not None:
            store.close()

    def reset_delta_state(self) -> None:
        """Drop parked delta payloads/tokens (called on every role yield, ADR-0027).

        The listener is reused across roles, so the previous role's delta tokens
        and temporary payloads must not survive into the next one.
        """
        from hsync_client.p2p.delta import reset_delta_p2p_state

        reset_delta_p2p_state()

    def reset_stream_sessions(self) -> None:
        """End the early-transfer sessions of the retired role (ADR-0070)."""
        from hsync_client.p2p.endpoints.streams import reset_stream_sessions

        reset_stream_sessions()

    # -- Lifecycle ----------------------------------------------------------

    def start(self) -> None:
        """Bind the TLS listener and start serving in a background thread.

        Returns once the socket is bound: :attr:`port` is the real port. A bind
        failure propagates synchronously instead of leaving a half-started
        server (no silent degraded serving).
        """
        if self._running:
            log.warning("P2P server already running")
            return

        self._ready.clear()
        self._start_error = None
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        self._ready.wait()
        if self._start_error is not None:
            error = self._start_error
            self._thread.join(timeout=5)
            self._loop = None
            self._thread = None
            raise error

        self._running = True
        protocol = "HTTPS" if self._use_https else "HTTP"
        role = "seeder" if self.mode is P2PServerMode.seeder else "master server"
        log.info(f"P2P {role} started on port {self._actual_port} ({protocol})")

    def _run(self) -> None:
        """Event-loop thread entry point."""
        loop = self._loop
        assert loop is not None
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._serve())
        except BaseException as exc:  # bind/setup failure before readiness
            if not self._ready.is_set():
                self._start_error = exc
                self._ready.set()
        finally:
            # The listener thread owns its loop: close it here, after _serve has
            # drained the worker pool, and only then drop the reference.
            with contextlib.suppress(Exception):
                loop.close()
            if self._loop is loop:
                self._loop = None

    async def _serve(self) -> None:
        assert self._loop is not None
        # Bound the request body aiohttp itself will buffer: the endpoint layer
        # streams with its own caps, but a bounded client_max_size makes the
        # framework refuse an absurd declared body early (0 only when the
        # operator disabled MAX_INBOUND_SIZE).
        max_inbound = int(core.CONFIG.get("MAX_INBOUND_SIZE", 0) or 0)
        app = web.Application(client_max_size=max(0, max_inbound))
        # Always register the canonical realtime route: when no control plane is
        # attached (a read-only seeder) or the node is not serving, it answers
        # 503 rather than falling through to the REST router as a 404.
        app.router.add_get(core.WS_EVENTS_PATH, self._handle_websocket)
        # Authentication answers in every serving state: the election needs the
        # proof of a node that serves nothing yet.
        app.router.add_post(P2P_AUTH_CHALLENGE_PATH, self._handle_auth_challenge)
        app.router.add_post(P2P_AUTH_SESSION_PATH, self._handle_auth_session)
        app.router.add_route("*", "/{tail:.*}", self._handle_http)
        executor = ThreadPoolExecutor(
            max_workers=core.P2P_SERVER_MAX_THREADS, thread_name_prefix="p2p-http"
        )
        self._executor = executor
        # Bound in-flight requests, not just worker threads: aiohttp accepts
        # connections eagerly while the executor's queue is unbounded, so excess
        # requests wait here instead of growing memory and sockets without limit.
        self._dispatch_slots = asyncio.Semaphore(core.P2P_SERVER_MAX_THREADS)
        # Access logging stays off (the endpoint layer logs what matters) and the
        # idle keep-alive timeout is the shared handler reap window.
        self._runner = web.AppRunner(
            app, access_log=None, keepalive_timeout=float(core.P2P_HANDLER_IDLE_TIMEOUT_S)
        )
        try:
            await self._runner.setup()

            ssl_context: ssl.SSLContext | None = None
            if self._use_https:
                ssl_context = p2p_server_ssl_context()
                ssl_context.load_cert_chain(
                    self._cert_file,  # type: ignore[arg-type]
                    self._key_file,  # type: ignore[arg-type]
                )

            # The WebSocket control plane shares this listener's loop.
            if self._websocket_server is not None:
                self._websocket_server.set_loop(self._loop)

            # Bind first and read the port back: an OS-assigned (port 0) or a
            # configured port is resolved from the real socket, never guessed.
            sock, bound_families = _create_listener_socket(self._port)
            self._bound_families = bound_families
            self._actual_port = int(sock.getsockname()[1])
            if self._websocket_server is not None:
                self._websocket_server.set_port(self._actual_port)
            site = _P2PSite(
                self._runner, sock, ssl_context=ssl_context, backlog=core.P2P_SERVER_BACKLOG
            )
            await site.start()
        except BaseException:
            # Bind/setup failed before readiness: release the runner (which
            # closes the site socket) and the worker pool so start() raising
            # leaks nothing.
            with contextlib.suppress(Exception):
                await self._runner.cleanup()
            self._runner = None
            executor.shutdown(wait=False)
            if self._executor is executor:
                self._executor = None
            self._dispatch_slots = None
            raise

        self._stop_event = asyncio.Event()
        self._ready.set()
        await self._stop_event.wait()
        await self._runner.cleanup()
        self._runner = None
        # Drain in-flight workers WITHOUT parking the event loop: a worker
        # blocked in ``_loop_run`` needs this same loop to run its coroutine, so
        # a blocking ``shutdown(wait=True)`` here would stall it until its I/O
        # timeout. The reference is cleared only once the drain completed.
        await asyncio.to_thread(executor.shutdown, True)
        if self._executor is executor:
            self._executor = None
        self._dispatch_slots = None

    def stop(self) -> None:
        """Stop serving and close the listener."""
        if not self._running:
            return

        # Retire the serving role first: new requests are refused (503) and live
        # control-plane clients are closed, so nothing is served while the
        # listener is torn down.
        self.stop_serving()

        if self._loop is not None and self._stop_event is not None:
            self._loop.call_soon_threadsafe(self._stop_event.set)
        thread = self._thread
        if thread is not None:
            thread.join(timeout=10)

        # Reap any parked delta literal payloads tied to the listener lifetime
        # (idempotent; also covers a node that yielded before stopping).
        from hsync_client.p2p.delta import reset_delta_p2p_state

        reset_delta_p2p_state()

        self._running = False
        role = "seeder" if self.mode is P2PServerMode.seeder else "master server"
        log.info(f"P2P {role} stopped")

        if thread is not None and thread.is_alive():
            # The listener thread is still draining an in-flight worker and owns
            # its loop/runner/executor: let it finish its own teardown instead of
            # nulling the references it still needs.
            log.warning("P2P server thread is still draining; teardown left to the listener")
            return

        self._loop = None
        self._runner = None
        self._executor = None
        self._dispatch_slots = None
        self._stop_event = None
        self._thread = None

    # -- Request handling ---------------------------------------------------

    def _admit_auth_request(self, request: web.Request) -> tuple[str, str]:
        """``(group key, caller)`` of an authentication request, or refuse it."""
        key = core.CONFIG.get("P2P_KEY")
        if not key:
            raise web.HTTPNotFound(text="This node has no group key")
        caller = admission_key(normalize_peer_ip(request.remote or ""), request)
        wait = auth_backoff.retry_after(caller)
        if wait > 0 or not self._request_limiter.allow(caller):
            raise web.HTTPTooManyRequests(
                text="Too many authentication attempts",
                headers={"Retry-After": str(max(1, int(wait)))},
            )
        return str(key), caller

    @staticmethod
    async def _auth_body(request: web.Request) -> object:
        """The request body, bounded before it is parsed."""
        length = request.content_length
        if length is None or length > P2P_AUTH_MAX_BODY_BYTES:
            raise web.HTTPRequestEntityTooLarge(
                max_size=P2P_AUTH_MAX_BODY_BYTES, actual_size=length or 0
            )
        try:
            return json.loads(await asyncio.wait_for(request.read(), AUTH_BODY_TIMEOUT_S))
        except (TimeoutError, ValueError, RecursionError) as exc:
            raise web.HTTPBadRequest(text="Malformed authentication request") from exc

    async def _handle_auth_challenge(self, request: web.Request) -> web.Response:
        """Prove to the caller that this node holds the group key."""
        key, caller = self._admit_auth_request(request)
        parsed = parse_challenge_request(await self._auth_body(request))
        if parsed is None:
            auth_backoff.fail(caller)
            raise web.HTTPBadRequest(text="Malformed or incompatible authentication request")
        client_cid, client_nonce = parsed
        context = self._serving_context
        response = authority.challenge(
            key=key,
            client_cid=client_cid,
            client_nonce=client_nonce,
            server_cid=str(core.CONFIG.get("CID") or ""),
            bucket=str(
                core.CONFIG.get("REMOTE_BUCKET") or (context.bucket if context else "") or ""
            ),
            group=core.CONFIG.get("P2P_GROUP"),
            server_fp=device_fingerprint(),
        )
        if response is None:
            raise web.HTTPServiceUnavailable(text="P2P node is starting")
        return web.json_response(response)

    async def _handle_auth_session(self, request: web.Request) -> web.Response:
        """Issue a session credential to a caller that proves the group key."""
        key, caller = self._admit_auth_request(request)
        parsed = parse_session_request(await self._auth_body(request))
        if parsed is None:
            auth_backoff.fail(caller)
            raise web.HTTPBadRequest(text="Malformed or incompatible authentication request")
        client_cid, client_nonce, server_nonce, proof = parsed
        token = authority.redeem(
            key=key,
            client_cid=client_cid,
            client_nonce=client_nonce,
            server_nonce=server_nonce,
            proof=proof,
        )
        if token is None:
            auth_backoff.fail(caller)
            log.warning(
                f"{ActionLabel.SECURITY} Refused a P2P authentication from {caller} "
                f"(CID: {client_cid})"
            )
            raise web.HTTPUnauthorized(text="Authentication failed")
        auth_backoff.succeed(caller)
        return web.json_response(build_session_response(session_token=token))

    async def _handle_http(self, request: web.Request) -> web.StreamResponse:
        """Bridge one aiohttp request onto the endpoint mixin (worker thread)."""
        context = self._serving_context
        executor = self._executor
        slots = self._dispatch_slots
        if context is None or executor is None or slots is None:
            raise web.HTTPServiceUnavailable(text="P2P server is not serving")
        remote = normalize_peer_ip(request.remote or "")
        # Relayed peers share the loopback address; separate their buckets by CID
        # so one busy relayed peer cannot starve the others.
        bucket = admission_key(remote, request)
        # Admission control before a slot is even considered: a request flood
        # from one host is refused cheaply, and one host can hold at most
        # P2P_MAX_INFLIGHT_PER_IP of the dispatch slots (fairness).
        if not self._request_limiter.allow(bucket):
            self._rate_limited_total += 1
            if self._rate_limited_total == 1 or self._rate_limited_total % 100 == 0:
                log.warning(f"P2P request rate limited ({self._rate_limited_total}) for {bucket}")
            raise web.HTTPTooManyRequests(
                text="P2P request rate exceeded", headers=_ADMISSION_RETRY_HEADERS
            )
        inflight = self._ip_inflight.get(bucket, 0)
        # Fair-share the dispatch pool across active peers: as more distinct IPs
        # are active the per-peer cap shrinks toward an equal split, never below
        # the floor. A lone peer may still take P2P_MAX_INFLIGHT_PER_IP.
        per_ip_cap = _per_ip_inflight_cap(len(self._ip_inflight))
        if inflight >= per_ip_cap:
            raise web.HTTPServiceUnavailable(
                text="P2P peer request limit reached", headers=_ADMISSION_RETRY_HEADERS
            )
        self._ip_inflight[bucket] = inflight + 1
        try:
            loop = asyncio.get_running_loop()
            transport = _AiohttpTransport(request, loop, context)
            try:
                # Wait for a dispatch slot before enqueuing: the executor's queue is
                # unbounded, so this is what caps in-flight work under a peer flood.
                async with slots:
                    await loop.run_in_executor(executor, transport.dispatch)
            except (ConnectionError, TimeoutError) as exc:
                # Routine peer teardown (reset/broken pipe) or an I/O timeout is not
                # a handler crash: log it at debug and let finalize() end the request.
                log.debug(f"P2P request ended early ({request.method} {request.path}): {exc}")
            except Exception as exc:
                # The message carries the reason because the shared record
                # formatter renders only ``{message}``: a bare ``log.exception``
                # would drop the traceback and leave an unexplained 500.
                log.exception(f"P2P request handler crashed: {exc}")
            return await transport.finalize()
        finally:
            remaining = self._ip_inflight.get(bucket, 0) - 1
            if remaining > 0:
                self._ip_inflight[bucket] = remaining
            else:
                self._ip_inflight.pop(bucket, None)

    async def _handle_websocket(self, request: web.Request) -> web.WebSocketResponse:
        """Serve the canonical realtime-events channel on the unified listener.

        Only the ``master`` serving state exposes the control plane; a yielded
        master (or a seeder) refuses the upgrade so no peer can keep receiving
        events through a retired role (ADR-0027).
        """
        context = self._serving_context
        if (
            context is None
            or context.mode is not P2PServerMode.master
            or self._websocket_server is None
        ):
            raise web.HTTPServiceUnavailable(text="P2P realtime channel is not available")
        return await self._websocket_server.handle(request)
