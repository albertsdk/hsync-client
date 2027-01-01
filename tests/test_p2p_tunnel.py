# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The transport-agnostic tunnel core: framing, loopback listener, local bridge.

These tests drive the contract every transport shares — one paired duplex stream
in, a loopback TCP endpoint out (and the mirror image on the serving side) — with
in-memory stream halves and a real loopback socket, so the relay and the direct
data plane are held to the same behaviour.
"""

from __future__ import annotations

import asyncio
import socket

import pytest

from hsync_client.p2p.transport.tunnel import (
    MAX_LOCAL_STREAMS,
    SUBSTREAM_CLOSE,
    SUBSTREAM_DATA,
    SUBSTREAM_HEADER,
    SUBSTREAM_PING,
    LoopbackTunnel,
    bridge_stream_to_local,
    encode_substream,
    read_substream,
)


class _StubWriter:
    """Stream writer stand-in: records what the tunnel sends."""

    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.closed = False

    def write(self, data: bytes) -> None:
        self.chunks.append(bytes(data))

    async def drain(self) -> None:
        return None

    def is_closing(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True


class _QueueReader:
    """Stream reader stand-in: ``readexactly`` over a pushed-byte buffer."""

    def __init__(self) -> None:
        self._buffer = b""
        self._queue: asyncio.Queue[bytes] = asyncio.Queue()

    def push(self, data: bytes) -> None:
        self._queue.put_nowait(data)

    async def readexactly(self, count: int) -> bytes:
        while len(self._buffer) < count:
            chunk = await self._queue.get()
            if not chunk:
                raise asyncio.IncompleteReadError(self._buffer, count)
            self._buffer += chunk
        head, self._buffer = self._buffer[:count], self._buffer[count:]
        return head


async def _wait_until(predicate, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def test_the_substream_framing_round_trips():
    reader = _QueueReader()
    reader.push(encode_substream(SUBSTREAM_DATA, 7, b"payload"))

    assert asyncio.run(read_substream(reader)) == (SUBSTREAM_DATA, 7, b"payload")


def test_a_ping_frame_is_never_forwarded_to_the_local_connection():
    """The keepalive exists for the transport; the peer's TCP must never see it."""

    async def scenario() -> None:
        tunnel = LoopbackTunnel()
        writer = _StubWriter()
        await tunnel.bind()
        stop = asyncio.Event()
        attach = asyncio.create_task(
            tunnel.attach(_QueueReader(), writer, stop=stop, bind_first=False)
        )
        try:
            await asyncio.sleep(0.05)
            assert writer.chunks == [], "a ping is keepalive only, never forwarded"
        finally:
            stop.set()
            await asyncio.wait_for(attach, timeout=5.0)
            await tunnel.close()

    asyncio.run(scenario())


def test_a_loopback_connection_is_multiplexed_on_the_paired_stream():
    """Every accepted TCP connection rides the tunnel's single stream, framed.

    The transport pairs one session for the tunnel's whole life; each loopback
    connection is framed with its own stream id, so the HTTP client's several
    connections (and the WebSocket) cost no extra pairing round trip.
    """

    async def scenario() -> None:
        tunnel = LoopbackTunnel()
        endpoint = await tunnel.bind()
        writer = _StubWriter()
        inbound = _QueueReader()
        stop = asyncio.Event()
        attach = asyncio.create_task(tunnel.attach(inbound, writer, stop=stop, bind_first=False))
        try:
            reader, client = await asyncio.open_connection(*endpoint)
            client.write(b"client-hello")
            await client.drain()
            await _wait_until(lambda: bool(writer.chunks))

            kind, stream_id, length = SUBSTREAM_HEADER.unpack(writer.chunks[0][:9])
            assert (kind, stream_id, length) == (SUBSTREAM_DATA, 0, len(b"client-hello"))
            assert writer.chunks[0][9:] == b"client-hello"

            inbound.push(encode_substream(SUBSTREAM_DATA, stream_id, b"reply"))
            assert await asyncio.wait_for(reader.readexactly(5), timeout=5.0) == b"reply"

            client.close()
            await client.wait_closed()
            await _wait_until(
                lambda: any(
                    SUBSTREAM_HEADER.unpack(chunk[:9])[0] == SUBSTREAM_CLOSE
                    for chunk in writer.chunks
                )
            )
        finally:
            stop.set()
            await asyncio.wait_for(attach, timeout=5.0)
            await tunnel.close()

    asyncio.run(scenario())


def test_the_local_connection_is_opened_lazily_on_the_first_byte():
    """A stream that never carries data must not reach the local listener."""

    async def scenario() -> None:
        accepted: list[object] = []

        async def _local(reader, writer) -> None:
            accepted.append(writer)
            await reader.read(-1)

        local = await asyncio.start_server(_local, "127.0.0.1", 0)
        port = local.sockets[0].getsockname()[1]
        reader = _QueueReader()
        writer = _StubWriter()
        bridge = asyncio.create_task(bridge_stream_to_local(reader, writer, local_port=port))
        try:
            reader.push(encode_substream(SUBSTREAM_PING, 1))
            reader.push(encode_substream(SUBSTREAM_CLOSE, 2))
            await asyncio.sleep(0.1)
            assert accepted == [], "a ping/close for an unopened stream dials nothing"

            reader.push(encode_substream(SUBSTREAM_DATA, 1, b"x"))
            await _wait_until(lambda: bool(accepted))
        finally:
            reader.push(b"")  # EOF ends the bridge
            await asyncio.wait_for(bridge, timeout=5.0)
            for connection in accepted:
                connection.close()
            local.close()
            await local.wait_closed()

    asyncio.run(scenario())


def _closed(writer: _StubWriter) -> set[int]:
    headers = [SUBSTREAM_HEADER.unpack(chunk[:9]) for chunk in writer.chunks]
    return {stream_id for kind, stream_id, _size in headers if kind == SUBSTREAM_CLOSE}


@pytest.mark.parametrize("bridges", [1, 2])
def test_an_unauthenticated_peer_opens_a_bounded_number_of_connections(bridges):
    """The cap holds for the peer, however many streams it opens."""

    async def scenario() -> None:
        accepted: list[asyncio.StreamWriter] = []

        async def _local(reader, writer) -> None:
            accepted.append(writer)
            await reader.read(-1)

        local = await asyncio.start_server(_local, "127.0.0.1", 0)
        port = local.sockets[0].getsockname()[1]
        readers = [_QueueReader() for _ in range(bridges)]
        writers = [_StubWriter() for _ in range(bridges)]
        tasks = [
            asyncio.create_task(
                bridge_stream_to_local(reader, writer, local_port=port, origin="peer")
            )
            for reader, writer in zip(readers, writers, strict=True)
        ]
        offered = MAX_LOCAL_STREAMS + 10
        try:
            for stream_id in range(offered):
                frame = encode_substream(SUBSTREAM_DATA, stream_id, b"x")
                readers[stream_id % bridges].push(frame)
            await _wait_until(lambda: sum(len(_closed(w)) for w in writers) == 10)
            await _wait_until(lambda: len(accepted) == MAX_LOCAL_STREAMS)

            # A finished connection gives its slot back.
            accepted[0].close()
            await _wait_until(lambda: sum(len(_closed(w)) for w in writers) == 11)
            readers[0].push(encode_substream(SUBSTREAM_DATA, offered, b"x"))
            await _wait_until(lambda: len(accepted) == MAX_LOCAL_STREAMS + 1)
        finally:
            for reader in readers:
                reader.push(b"")
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=5.0)
            for connection in accepted:
                connection.close()
            local.close()
            await local.wait_closed()

    asyncio.run(scenario())


def test_a_refused_local_listener_is_closed_back_to_the_peer():
    """If the local listener is gone, the peer learns at once (no parked stream)."""
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    dead_port = probe.getsockname()[1]
    probe.close()

    reader = _QueueReader()
    writer = _StubWriter()
    reader.push(encode_substream(SUBSTREAM_DATA, 3, b"x"))
    reader.push(b"")

    asyncio.run(asyncio.wait_for(bridge_stream_to_local(reader, writer, local_port=dead_port), 5.0))

    assert (SUBSTREAM_CLOSE, 3, 0) in [SUBSTREAM_HEADER.unpack(c[:9]) for c in writer.chunks]
