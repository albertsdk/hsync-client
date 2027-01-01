# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Transport-agnostic tunnel core: one paired duplex stream as a LAN endpoint.

The p2p data plane (REST + WSS) speaks TCP to a tunnel, never to the transport
that carries it. This module is that contract:

* :class:`TunnelSession` — anything that can hand out a paired duplex stream
  (``open_stream``). The rendezvous relay implements it today
  (``hsync_client.p2p.transport.relay_transport``); the direct QUIC data plane implements
  the same interface, so the tunnel below does not know how its bytes travel.
* :class:`LoopbackTunnel` — the dialing side: it binds ``127.0.0.1`` once and
  multiplexes every accepted connection onto the tunnel's single stream with a
  private framing layer (:func:`encode_substream`) the transport never inspects.
* :func:`bridge_stream_to_local` — the serving side: it demultiplexes that
  framing onto the local listener (the master's HTTPS/WSS port), opening a local
  connection lazily on the first byte.

Multiplexing matters for more than efficiency: a per-connection dial spent the
transport's own budget (the node's per-IP ``relay_connect`` tokens) and paid a
round trip per connection, while one paired tunnel carries the whole sync cycle.

Consumers: ``hsync-client`` (``rdv_relay`` today, the direct data plane next),
tests.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import threading
from collections import Counter, OrderedDict
from collections.abc import Callable, Container
from typing import Any, Protocol

from hsync_common.protocol.relay_tunnel import (
    SUBSTREAM_CLOSE,
    SUBSTREAM_DATA,
    SUBSTREAM_HEADER,
    SUBSTREAM_MAX_PAYLOAD,
    SUBSTREAM_PING,
    decode_substream_header,
    encode_substream,
)
from hsync_common.streams import close_writer
from loguru import logger as log

from hsync_client.config.constants import RELAY_KEEPALIVE_INTERVAL

__all__ = [
    "MAX_LOCAL_STREAMS",
    "SUBSTREAM_CLOSE",
    "SUBSTREAM_DATA",
    "SUBSTREAM_HEADER",
    "SUBSTREAM_PING",
    "LoopbackDialer",
    "LoopbackTunnel",
    "TunnelSession",
    "bridge_stream_to_local",
    "close_writer",
    "encode_substream",
    "read_substream",
]

# The substream framing (``kind | stream id | length | payload``) is the shared
# contract of ``hsync_common.protocol.relay_tunnel``: every peer implementation
# frames identically, and the transport never inspects it.


class TunnelSession(Protocol):
    """One long-lived transport session that can open paired streams."""

    transport: str

    async def open_stream(self) -> tuple[Any, Any]:
        """Open one paired duplex stream (reader, writer)."""
        ...

    async def close(self) -> None:
        """Release every connection the session holds (best-effort)."""
        ...


async def read_substream(reader: Any) -> tuple[int, int, bytes] | None:
    """Read one multiplexed frame, or ``None`` on EOF/error/oversize."""
    try:
        header = await reader.readexactly(SUBSTREAM_HEADER.size)
    except (asyncio.IncompleteReadError, ConnectionError, OSError):
        return None
    decoded = decode_substream_header(header)
    if decoded is None:
        return None
    kind, stream_id, length = decoded
    payload = b""
    if length:
        try:
            payload = await reader.readexactly(length)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            return None
    return kind, stream_id, payload


class LoopbackTunnel:
    """Expose one paired tunnel stream as a loopback TCP endpoint.

    The endpoint is bound once (``bind``) and kept for the tunnel's life: the
    HTTP client and the WebSocket pool connections on its port, so re-binding
    after a dropped session would strand them on a dead port (the peer sees an
    SSL EOF). A session that dies is simply re-attached to the same listener.
    """

    def __init__(self) -> None:
        self._server: Any | None = None
        self._endpoint: tuple[str, int] | None = None
        self._reader: Any | None = None
        self._writer: Any | None = None
        self._streams: dict[int, Any] = {}
        self._next_stream_id = 0
        self._frame_lock: asyncio.Lock | None = None

    @property
    def endpoint(self) -> tuple[str, int] | None:
        """The loopback ``(host, port)`` this tunnel serves, or ``None``."""
        return self._endpoint

    async def bind(self) -> tuple[str, int]:
        """Bind the loopback endpoint the caller dials, once per tunnel."""
        server = await asyncio.start_server(self._handle(), "127.0.0.1", 0)
        self._server = server
        self._endpoint = ("127.0.0.1", int(server.sockets[0].getsockname()[1]))
        return self._endpoint

    async def close(self) -> None:
        """Stop serving the loopback endpoint (idempotent)."""
        server, self._server = self._server, None
        self._endpoint = None
        if server is not None:
            server.close()
            await server.wait_closed()

    async def attach(
        self,
        reader: Any,
        writer: Any,
        *,
        stop: asyncio.Event,
        bind_first: bool = True,
        on_bound: Callable[[tuple[str, int]], None] | None = None,
        extra_tasks: tuple[asyncio.Task[Any], ...] = (),
    ) -> bool:
        """Bridge one paired stream until it ends or *stop* is set.

        Returns ``True`` when the stream ended without a stop request, i.e. the
        tunnel's transport was lost and the caller must re-pair it. A connection
        that arrives while no stream is attached is closed at once: the caller's
        own retry recovers it, while holding the socket would park a request on
        a tunnel that is not there.
        """
        self._reader, self._writer = reader, writer
        self._streams = {}
        self._next_stream_id = 0
        self._frame_lock = asyncio.Lock()
        lost = False
        dispatch = asyncio.create_task(self._dispatch_frames(reader))
        keepalive = asyncio.create_task(self._keepalive())
        try:
            if bind_first and self._server is None:
                endpoint = await self.bind()
                if on_bound is not None:
                    on_bound(endpoint)
            stop_task = asyncio.create_task(stop.wait())
            watchers = [stop_task, dispatch, keepalive, *extra_tasks]
            try:
                await asyncio.wait(watchers, return_when=asyncio.FIRST_COMPLETED)
                lost = not stop.is_set()
            finally:
                for task in watchers:
                    task.cancel()
                await asyncio.gather(*watchers, return_exceptions=True)
        finally:
            # Close while the transport is still open: a stream writer that
            # outlives its connection tries to end the stream from its
            # deallocator (aioquic logs "Cannot send data on a finished stream").
            close_writer(self._writer)
            for tcp_writer in list(self._streams.values()):
                close_writer(tcp_writer)
            self._streams.clear()
            self._reader = None
            self._writer = None
            self._frame_lock = None
        return lost

    async def _dispatch_frames(self, reader: Any) -> None:
        """Deliver the peer's multiplexed frames to the matching loopback socket."""
        while True:
            frame = await read_substream(reader)
            if frame is None:
                return
            kind, stream_id, payload = frame
            if kind == SUBSTREAM_PING:
                continue
            tcp_writer = self._streams.get(stream_id)
            if tcp_writer is None:
                continue
            if kind == SUBSTREAM_CLOSE:
                self._streams.pop(stream_id, None)
                close_writer(tcp_writer)
                continue
            if kind != SUBSTREAM_DATA:
                # An unknown frame kind is a protocol error, never a payload: a
                # lenient reading would splice foreign bytes into the connection.
                continue
            try:
                tcp_writer.write(payload)
                await tcp_writer.drain()
            except (ConnectionError, OSError):
                self._streams.pop(stream_id, None)
                close_writer(tcp_writer)
                # Tell the peer this stream is done so it tears its loopback
                # connection down now, instead of one keepalive interval later.
                await self._send_frame(SUBSTREAM_CLOSE, stream_id)

    async def _send_frame(self, kind: int, stream_id: int, payload: bytes = b"") -> None:
        """Write one multiplexed frame, serialized against the other streams."""
        writer = self._writer
        lock = self._frame_lock
        if writer is None or lock is None:
            return
        async with lock:
            try:
                writer.write(encode_substream(kind, stream_id, payload))
                await writer.drain()
            except (ConnectionError, OSError):
                pass

    async def _keepalive(self) -> None:
        """Keep the paired stream active through the transport's idle reaping."""
        while True:
            await asyncio.sleep(RELAY_KEEPALIVE_INTERVAL)
            await self._send_frame(SUBSTREAM_PING, 0)

    def _handle(self) -> Any:
        """Loopback accept callback: multiplex the connection onto the stream."""

        async def _handle(tcp_reader: Any, tcp_writer: Any) -> None:
            if self._writer is None:
                close_writer(tcp_writer)
                return
            stream_id = self._next_stream_id
            self._next_stream_id += 1
            self._streams[stream_id] = tcp_writer
            try:
                while True:
                    chunk = await tcp_reader.read(SUBSTREAM_MAX_PAYLOAD)
                    if not chunk:
                        break
                    await self._send_frame(SUBSTREAM_DATA, stream_id, chunk)
            except (ConnectionError, OSError, asyncio.CancelledError):
                pass
            finally:
                self._streams.pop(stream_id, None)
                await self._send_frame(SUBSTREAM_CLOSE, stream_id)
                close_writer(tcp_writer)

        return _handle


async def _pump_frames(
    reader: Any,
    local_writers: dict[int, Any],
    closed_streams: Container[int],
    close_stream,
    start_pump,
) -> None:
    """Demultiplex tunneled substream frames onto local connections.

    A DATA frame opens the local connection lazily, on the first byte, and only
    for a stream that is still live (a closed id is never re-opened, which would
    splice a new TLS connection into the middle of the old one).
    """
    while True:
        frame = await read_substream(reader)
        if frame is None:
            return
        kind, stream_id, payload = frame
        if kind == SUBSTREAM_PING:
            continue
        if stream_id in closed_streams:
            continue
        if kind == SUBSTREAM_CLOSE:
            await close_stream(stream_id)
            continue
        if kind != SUBSTREAM_DATA:
            # Only DATA carries payload; an unknown kind is a protocol error.
            continue
        local_writer = local_writers.get(stream_id)
        if local_writer is None:
            local_writer = await start_pump(stream_id)
            if local_writer is None:
                continue
        try:
            local_writer.write(payload)
            await local_writer.drain()
        except (ConnectionError, OSError):
            await close_stream(stream_id)


async def _teardown_session(
    writer: Any, local_writers: dict[int, Any], pumps: set[asyncio.Task[Any]]
) -> None:
    """Close every local writer and cancel the pumps for one bridged stream."""
    for stream_id in list(local_writers):
        close_writer(local_writers.pop(stream_id))
    for task in list(pumps):
        task.cancel()
    if pumps:
        await asyncio.gather(*pumps, return_exceptions=True)
    close_writer(writer)


# The far end of a tunnel is not authenticated yet: it may not open local
# connections without bound, neither from one origin nor by multiplying origins.
MAX_LOCAL_STREAMS = 64
MAX_TUNNELLED_CONNECTIONS = 512
# Closed stream ids remembered to drop late frames. Those arrive within a round
# trip of the close, so only the recent ones matter.
_CLOSED_STREAMS_KEPT = 1024

# Source port of each bridged local connection -> the peer it carries. Every
# relayed or direct peer reaches the listener from loopback; this is what tells
# them apart before they authenticate. A direct peer is its network address; a
# relayed one, whose address only the node sees, is its paired session.
_tunnel_origins: dict[int, str] = {}
_tunnel_session_ids = itertools.count(1)
# Local connections held or being opened per peer. Each transport bridges on its
# own thread, hence the lock.
_open_connections: Counter[str] = Counter()
_open_connections_lock = threading.Lock()


def tunnel_origin(local_port: int) -> str | None:
    """The tunnelled peer behind the loopback connection from *local_port*."""
    return _tunnel_origins.get(local_port)


def _reserve_connection(peer: str) -> bool:
    """Take one of *peer*'s local connections; False past either limit."""
    with _open_connections_lock:
        if (
            _open_connections[peer] >= MAX_LOCAL_STREAMS
            or _open_connections.total() >= MAX_TUNNELLED_CONNECTIONS
        ):
            return False
        _open_connections[peer] += 1
        return True


def _release_connection(peer: str, port: int | None) -> None:
    """Give back a connection of *peer* before its socket (and *port*) is closed."""
    if port is not None:
        _tunnel_origins.pop(port, None)
    with _open_connections_lock:
        _open_connections[peer] -= 1
        if _open_connections[peer] <= 0:
            del _open_connections[peer]


async def bridge_stream_to_local(
    reader: Any, writer: Any, *, local_port: int, origin: str | None = None
) -> None:
    """Bridge one tunneled stream onto the local listener at *local_port*.

    The local connection is opened lazily on the first DATA frame for a stream
    id, so a stream that never carries bytes (a probing or already closed
    connection) never reaches the listener; a late frame for a finished stream is
    dropped instead of re-opening it.

    *origin* names the peer when the transport knows its address; otherwise the
    stream is a peer of its own. An origin past :data:`MAX_LOCAL_STREAMS` gets a
    CLOSE for every further stream.
    """
    frame_lock = asyncio.Lock()
    local_writers: dict[int, Any] = {}
    closed_streams: OrderedDict[int, None] = OrderedDict()
    pumps: set[asyncio.Task[Any]] = set()
    peer = origin or f"session-{next(_tunnel_session_ids)}"
    # Streams holding a local connection -> its source port, once connected.
    held: dict[int, int | None] = {}

    def _release(stream_id: int) -> None:
        if stream_id in held:
            _release_connection(peer, held.pop(stream_id))

    async def _close_stream(stream_id: int) -> None:
        """Drop one local connection and tell the peer it is finished."""
        _release(stream_id)
        close_writer(local_writers.pop(stream_id, None))
        if stream_id in closed_streams:
            return
        closed_streams[stream_id] = None
        if len(closed_streams) > _CLOSED_STREAMS_KEPT:
            closed_streams.popitem(last=False)
        async with frame_lock:
            with contextlib.suppress(ConnectionError, OSError):
                writer.write(encode_substream(SUBSTREAM_CLOSE, stream_id))
                await writer.drain()

    async def _local_to_session(stream_id: int, local_reader: Any) -> None:
        try:
            while True:
                chunk = await local_reader.read(SUBSTREAM_MAX_PAYLOAD)
                if not chunk:
                    break
                async with frame_lock:
                    writer.write(encode_substream(SUBSTREAM_DATA, stream_id, chunk))
                    await writer.drain()
        except (ConnectionError, OSError, asyncio.CancelledError):
            pass
        finally:
            with contextlib.suppress(ConnectionError, OSError, asyncio.CancelledError):
                await _close_stream(stream_id)

    async def _start_pump(stream_id: int) -> Any:
        if not _reserve_connection(peer):
            log.debug(f"Tunnel: refused a local connection past the limit of {peer}")
            await _close_stream(stream_id)
            return None
        held[stream_id] = None
        try:
            local_reader, local_writer = await asyncio.open_connection("127.0.0.1", local_port)
        except (ConnectionError, OSError):
            # The listener is not accepting: fail this stream now with a CLOSE
            # instead of stranding the peer's connection.
            await _close_stream(stream_id)
            return None
        source = local_writer.get_extra_info("sockname")
        if source:
            held[stream_id] = source[1]
            _tunnel_origins[source[1]] = peer
        local_writers[stream_id] = local_writer
        task = asyncio.create_task(_local_to_session(stream_id, local_reader))
        pumps.add(task)
        task.add_done_callback(pumps.discard)
        return local_writer

    try:
        await _pump_frames(reader, local_writers, closed_streams, _close_stream, _start_pump)
    finally:
        for stream_id in list(held):
            _release(stream_id)
        await _teardown_session(writer, local_writers, pumps)


class LoopbackDialer:
    """Shared accessors and open/wait flow for the loopback tunnel dialers.

    :class:`~hsync_client.p2p.transport.relay.RelayDialer` and
    :class:`~hsync_client.p2p.transport.direct.DirectTunnel` expose the same contract to
    the data plane: one loopback ``(host, port)`` bound once, a session that can
    drop and repair underneath it, and a waiter that never replaces the tunnel
    between two sessions. Subclasses own the transport-specific lifecycle
    (``_thread_main``, ``close``, ``alive``, ``session_up``).
    """

    _tunnel: LoopbackTunnel
    _target_cid: str
    _thread: threading.Thread | None
    _ready: threading.Event
    _session_up: threading.Event
    # Implemented by the transport-specific subclass.
    _thread_main: Callable[[], None]
    close: Callable[[], None]

    @property
    def endpoint(self) -> tuple[str, int] | None:
        """The loopback ``(host, port)`` this tunnel serves, or ``None``."""
        return self._tunnel.endpoint

    @property
    def target_cid(self) -> str:
        """The peer this tunnel reaches."""
        return self._target_cid

    def wait_session(self, timeout: float) -> tuple[str, int] | None:
        """Wait up to *timeout* for a live session; ``None`` when there is none.

        The tunnel repairs itself in the background and keeps its port, so a
        caller that finds it between two sessions waits instead of replacing it:
        a new tunnel would bind a new loopback port and strand every connection
        the HTTP client and the WebSocket already hold on the old one.
        """
        if not self._session_up.wait(timeout):
            return None
        return self._tunnel.endpoint

    def _open_and_wait(
        self, *, timeout: float, thread_name: str, timeout_log: str
    ) -> tuple[str, int] | None:
        """Start the loop thread and wait for readiness; close on timeout."""
        self._thread = threading.Thread(target=self._thread_main, name=thread_name, daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout):
            log.debug(timeout_log)
            self.close()
            return None
        return self._tunnel.endpoint
