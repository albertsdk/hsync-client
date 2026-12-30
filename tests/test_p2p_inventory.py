# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Focused state-machine and publisher tests for P2P peer inventory."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiohttp import WSMsgType
from hsync_common.models.file import File
from hsync_common.protocol.handshake import build_p2p_auth, build_p2p_hello
from hsync_common.protocol.peer_download import (
    build_p2p_inventory_ack,
    build_p2p_inventory_frame,
)
from loguru import logger

from hsync_client.p2p.inventory import P2PInventoryStore
from hsync_client.p2p.inventory_publisher import P2PInventoryPublisher
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.ws.server import P2PWebSocketServer
from tests.peer_session import session_headers

CID_A = "A" * 21
DIGEST_A = "a" * 64
DIGEST_B = "b" * 64


def _session(url: str) -> dict[str, str]:
    """The session of the device the realtime URL *url* names."""
    return session_headers(url.rsplit("/", 1)[1])


def _query(path: str, digest: str) -> list[dict[str, str]]:
    return [{"path": path, "sha256": digest}]


def _has_session(store: P2PInventoryStore, cid: str) -> bool:
    """Whether *cid* owns an admitted, non-rejected publisher session."""
    with store._lock:
        row = store._conn.execute(
            "SELECT 1 FROM inventory_sessions WHERE cid = ? AND disabled = 0", (cid,)
        ).fetchone()
    return row is not None


def _row_counts(store: P2PInventoryStore) -> tuple[int, ...]:
    """The ``(sessions, staged, committed)`` row counts."""
    with store._lock:
        return tuple(
            store._conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("inventory_sessions", "inventory_staging", "inventory_holders")
        )


async def _wait_for_frames(websocket: AckingWebSocket, count: int) -> None:
    async with asyncio.timeout(2):
        while len(websocket.frames) < count:
            await asyncio.sleep(0)


class AckingWebSocket:
    """Single-reader test transport that returns ACKs through ``handle_ack``."""

    def __init__(self, publisher: P2PInventoryPublisher) -> None:
        self.publisher = publisher
        self.frames: list[dict] = []
        self.closed = False

    async def send(self, message: str) -> None:
        frame = json.loads(message)
        self.frames.append(frame)
        self.publisher.handle_ack(
            build_p2p_inventory_ack(
                gen=frame["gen"],
                seq=frame["seq"],
                status="ok",
            )
        )

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed = True


class SilentWebSocket:
    """Transport that never ACKs: reproduces a backlogged master receiver."""

    def __init__(self) -> None:
        self.frames: list[dict] = []
        self.closed = False
        self.closed_code: int | None = None

    async def send(self, message: str) -> None:
        self.frames.append(json.loads(message))

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed = True
        self.closed_code = code


def test_legacy_volatile_schema_is_recreated(tmp_path: Path) -> None:
    database = tmp_path / "inventory.sqlite3"
    connection = sqlite3.connect(database)
    connection.execute("CREATE TABLE inventory_sessions (cid TEXT PRIMARY KEY)")
    connection.execute("PRAGMA user_version = 0")
    connection.commit()
    connection.close()

    store = P2PInventoryStore(database, "bucket")
    token = store.begin_session(CID_A, serve_slots=2)
    snapshot = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, token, snapshot)["status"] == "ok"
    store.close()


def test_holders_for_batches_the_identity_lookup(tmp_path: Path) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    token = store.begin_session(CID_A, serve_slots=1)
    entries = [
        {"path": f"dir/f{index}.bin", "sha256": f"{index:064x}", "size": index}
        for index in range(500)
    ]
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=entries,
    )
    assert store.apply_frame(CID_A, token, frame)["status"] == "ok"

    queries: list[str] = []
    store._conn.set_trace_callback(queries.append)
    try:
        result = store.holders_for(
            [{"path": entry["path"], "sha256": entry["sha256"]} for entry in entries]
        )
    finally:
        store._conn.set_trace_callback(None)

    reads = [
        sql
        for sql in queries
        if sql.lstrip().upper().startswith("SELECT") and "FROM inventory_holders" in sql
    ]
    assert len(reads) <= 3
    assert len(result) == 500
    assert all(len(result[(entry["path"], entry["sha256"])]) == 1 for entry in entries)
    store.close()


def test_store_commits_snapshot_atomically_and_applies_idempotent_delta(tmp_path: Path) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    token = store.begin_session(CID_A, serve_slots=2)

    first = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=True,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, token, first)["status"] == "ok"
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)] == ()

    terminal = build_p2p_inventory_frame(
        gen=1,
        seq=1,
        mode="snapshot",
        more=False,
        entries=[{"path": "two.txt", "sha256": DIGEST_B, "size": 2}],
    )
    assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"
    assert [
        h.cid for h in store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)]
    ] == [CID_A]

    delta = build_p2p_inventory_frame(
        gen=1,
        seq=2,
        mode="delta",
        more=False,
        entries=[
            {"path": "one.txt", "sha256": DIGEST_B, "size": 3},
            {"path": "two.txt", "deleted": True},
        ],
    )
    assert store.apply_frame(CID_A, token, delta)["status"] == "ok"
    assert store.apply_frame(CID_A, token, delta)["status"] == "ok"
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)] == ()
    holders = store.holders_for(_query("one.txt", DIGEST_B))[("one.txt", DIGEST_B)]
    assert [(h.cid, h.size) for h in holders] == [(CID_A, 3)]

    gap = build_p2p_inventory_frame(
        gen=1,
        seq=4,
        mode="delta",
        more=False,
        entries=[{"path": "three.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, token, gap)["status"] == "resync"
    assert store.holders_for(_query("one.txt", DIGEST_B))[("one.txt", DIGEST_B)]
    store.close()


def test_duplicate_terminal_snapshot_requires_identical_payload(tmp_path: Path) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    token = store.begin_session(CID_A, serve_slots=2)
    terminal = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"
    assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"

    altered = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "other.txt", "sha256": DIGEST_B, "size": 2}],
    )
    assert store.apply_frame(CID_A, token, altered)["status"] == "resync"
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)]
    store.close()


def test_a_failing_change_hook_is_reported_and_never_breaks_a_frame(
    tmp_path: Path,
) -> None:
    """A broken serving hook is visible once, and the frame still commits.

    The hook runs on the frame path, so it may never propagate — that would
    reject an inventory frame the peer published correctly. Hiding it entirely is
    the other extreme: the serving role silently stops re-classifying.
    """
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    token = store.begin_session(CID_A, serve_slots=2)
    terminal = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    reported: list[str] = []
    repeated: list[str] = []
    error_sink = logger.add(
        lambda message: reported.append(str(message)), level="ERROR", format="{message}"
    )
    debug_sink = logger.add(
        lambda message: repeated.append(str(message)), level="DEBUG", format="{message}"
    )

    def _broken() -> None:
        raise RuntimeError("hook exploded")

    try:
        store.set_change_callback(_broken)
        # The identical terminal frame applies twice: one episode, one report.
        assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"
        assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"
        # Arming the hook again opens a new episode.
        store.set_change_callback(_broken)
        assert store.apply_frame(CID_A, token, terminal)["status"] == "ok"
    finally:
        store.set_change_callback(None)
        logger.remove(error_sink)
        logger.remove(debug_sink)
        store.close()

    assert len([line for line in reported if "Inventory change callback failed" in line]) == 2
    assert len([line for line in repeated if "failed again" in line]) == 1


def test_store_quota_counts_only_net_delta_rows_and_rejection_preserves_commit(
    tmp_path: Path,
) -> None:
    store = P2PInventoryStore(
        tmp_path / "inventory.sqlite3",
        "bucket",
        per_cid_quota=1,
        global_quota=1,
    )
    store.activate()
    token = store.begin_session(CID_A, serve_slots=2)
    snapshot = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, token, snapshot)["status"] == "ok"

    replacement = build_p2p_inventory_frame(
        gen=1,
        seq=1,
        mode="delta",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_B, "size": 2}],
    )
    assert store.apply_frame(CID_A, token, replacement)["status"] == "ok"

    overflow = build_p2p_inventory_frame(
        gen=1,
        seq=2,
        mode="delta",
        more=False,
        entries=[{"path": "two.txt", "sha256": DIGEST_A, "size": 1}],
    )
    rejected = store.apply_frame(CID_A, token, overflow)
    assert rejected["status"] == "rejected"
    assert rejected["reason"] == "quota"
    assert store.holders_for(_query("one.txt", DIGEST_B))[("one.txt", DIGEST_B)] == ()
    assert _has_session(store, CID_A) is False
    assert _row_counts(store) == (1, 0, 1)
    assert store.apply_frame(CID_A, token, replacement)["reason"] == "session_disabled"
    store.close()


def test_old_owner_disconnect_cannot_purge_reconnected_session(tmp_path: Path) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    old_token = store.begin_session(CID_A, serve_slots=2, token="old-owner")
    snapshot = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, old_token, snapshot)["status"] == "ok"

    new_token = store.begin_session(CID_A, serve_slots=2, token="new-owner")
    assert store.end_session(CID_A, old_token) is False
    assert _has_session(store, CID_A)
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)]
    assert store.apply_frame(CID_A, old_token, snapshot)["reason"] == "old_owner"
    assert store.end_session(CID_A, new_token) is True
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)] == ()
    store.close()


@pytest.mark.asyncio
async def test_ack_timeout_retries_without_closing_channel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unacknowledged frame must not tear down the WSS channel.

    Under a burst the master's receiver can be backlogged for tens of seconds;
    the channel carries the event flow on the same connection, so it is kept open
    and a fresh snapshot is retried after a backoff, leaving the master with this
    peer's inventory rather than none.
    """
    import hsync_client.p2p.inventory_publisher as publisher_module

    monkeypatch.setattr(publisher_module, "P2P_INVENTORY_ACK_RETRY_MIN_S", 0.05)
    monkeypatch.setattr(publisher_module, "P2P_INVENTORY_ACK_RETRY_MAX_S", 0.05)
    (tmp_path / "file.txt").write_text("content")
    publisher = P2PInventoryPublisher(tmp_path, ack_timeout_s=0.05)
    websocket = SilentWebSocket()
    publisher.start(websocket)

    # Terminal snapshot, its resend, then a fresh snapshot after the first
    # backoff: the publisher keeps trying instead of giving up.
    with contextlib.suppress(asyncio.TimeoutError):
        async with asyncio.timeout(1):
            while len(websocket.frames) < 4:
                await asyncio.sleep(0)

    assert websocket.closed is False, "an ACK timeout must not close the WSS channel"
    assert len(websocket.frames) >= 4
    await publisher.stop()


@pytest.mark.asyncio
async def test_publisher_uses_contiguous_sequences_across_multi_frame_delta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import hsync_client.p2p.inventory_publisher as publisher_module

    monkeypatch.setattr(publisher_module, "P2P_INVENTORY_MAX_ENTRIES", 2)
    publisher = P2PInventoryPublisher(tmp_path)
    publisher.replace_snapshot([])
    websocket = AckingWebSocket(publisher)
    publisher.start(websocket)
    await _wait_for_frames(websocket, 1)

    for index in range(3):
        path = tmp_path / f"file-{index}.txt"
        path.write_text(str(index))
        file = File.get(str(path))
        assert file is not None
        publisher.upsert(file)

    await _wait_for_frames(websocket, 3)
    delta_frames = [frame for frame in websocket.frames if frame["mode"] == "delta"]
    assert [frame["seq"] for frame in delta_frames] == [1, 2]
    assert [len(frame["entries"]) for frame in delta_frames] == [2, 1]
    await publisher.stop()


@pytest.mark.asyncio
async def test_publisher_directory_rename_uses_component_prefix(tmp_path: Path) -> None:
    src = tmp_path / "docs"
    src.mkdir()
    file_path = src / "readme.txt"
    file_path.write_text("content")
    file = File.get(str(file_path))
    assert file is not None

    publisher = P2PInventoryPublisher(tmp_path)
    publisher.replace_snapshot([file])
    websocket = AckingWebSocket(publisher)
    publisher.start(websocket)
    await _wait_for_frames(websocket, 1)

    dst = tmp_path / "archive"
    src.rename(dst)
    publisher.rename_prefix(str(src), str(dst))
    await _wait_for_frames(websocket, 2)
    entries = websocket.frames[-1]["entries"]
    assert {entry["path"] for entry in entries} == {
        "docs/readme.txt",
        "archive/readme.txt",
    }
    assert all("\\" not in entry["path"] for entry in entries)
    await publisher.stop()


@pytest.mark.asyncio
async def test_master_wss_routes_inventory_to_store_and_returns_ack(tmp_path: Path) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    ws_server = P2PWebSocketServer(port=0, inventory_store=store)
    server = P2PServer(port=0, use_https=False, websocket_server=ws_server)
    server.start()
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )

    import aiohttp

    try:
        with patch("hsync_client.p2p.ws.runtime.CONFIG", {"P2P_KEY": None}):
            async with aiohttp.ClientSession() as session:
                url = f"http://127.0.0.1:{server.port}/api/v1/buckets/bucket/events/{CID_A}"
                async with session.ws_connect(url, headers=_session(url)) as ws:
                    greeting = json.loads((await ws.receive()).data)
                    assert greeting["type"] == "hello"
                    await ws.send_str(
                        json.dumps(
                            build_p2p_hello(
                                capabilities=["index", "publishes_index", "peer_download"],
                                cid=CID_A,
                                label="slave-device",
                                serve_slots=2,
                            )
                        )
                    )
                    await ws.send_str(json.dumps(frame))
                    ack = json.loads((await asyncio.wait_for(ws.receive(), timeout=10)).data)
                    assert ack == {"type": "inventory_ack", "gen": 1, "seq": 0, "status": "ok"}
                    assert _has_session(store, CID_A)
            for _ in range(60):
                if not _has_session(store, CID_A):
                    break
                await asyncio.sleep(0.05)
            assert not _has_session(store, CID_A)
    finally:
        server.stop()
        store.close()


@pytest.mark.asyncio
async def test_master_wss_rejects_inventory_when_slave_does_not_publish(tmp_path: Path) -> None:
    """A slave advertising only ``index`` (the protocol) but not ``publishes_index``
    (the participation statement) gets no inventory session: the master rejects its
    frames with ``unsupported`` and stores nothing (ADR-0052)."""
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    ws_server = P2PWebSocketServer(port=0, inventory_store=store)
    server = P2PServer(port=0, use_https=False, websocket_server=ws_server)
    server.start()
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )

    import aiohttp

    try:
        with patch("hsync_client.p2p.ws.runtime.CONFIG", {"P2P_KEY": None}):
            async with aiohttp.ClientSession() as session:
                url = f"http://127.0.0.1:{server.port}/api/v1/buckets/bucket/events/{CID_A}"
                async with session.ws_connect(url, headers=_session(url)) as ws:
                    greeting = json.loads((await ws.receive()).data)
                    assert greeting["type"] == "hello"
                    await ws.send_str(
                        json.dumps(
                            build_p2p_hello(
                                capabilities=["index", "peer_download"],
                                cid=CID_A,
                                label="slave-device",
                                serve_slots=2,
                            )
                        )
                    )
                    await ws.send_str(json.dumps(frame))
                    ack = json.loads((await asyncio.wait_for(ws.receive(), timeout=10)).data)
                    assert ack["type"] == "inventory_ack"
                    assert ack["status"] == "rejected"
                    assert ack["reason"] == "unsupported"
                    assert not _has_session(store, CID_A)
    finally:
        server.stop()
        store.close()


@pytest.mark.asyncio
async def test_master_wss_auth_path_rejects_inventory_when_slave_does_not_publish(
    tmp_path: Path,
) -> None:
    """The authenticated admission path gates on ``publishes_index`` too.

    A slave that authenticates but advertises only ``index`` gets no inventory
    session and its frames are rejected with ``unsupported`` (ADR-0052). This
    guards the second ``_admit_slave`` call site, which the hello-path regression
    does not reach.
    """
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    ws_server = P2PWebSocketServer(port=0, inventory_store=store)
    server = P2PServer(port=0, use_https=False, websocket_server=ws_server)
    server.start()
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )

    import aiohttp

    try:
        with patch("hsync_client.p2p.ws.runtime.CONFIG", {"P2P_KEY": "secret"}):
            async with aiohttp.ClientSession() as session:
                url = f"http://127.0.0.1:{server.port}/api/v1/buckets/bucket/events/{CID_A}"
                async with session.ws_connect(url, headers=_session(url)) as ws:
                    greeting = json.loads((await ws.receive()).data)
                    assert greeting["type"] == "auth_required"
                    await ws.send_str(
                        json.dumps(
                            build_p2p_auth(
                                cid=CID_A,
                                label="slave-device",
                                capabilities=["index", "peer_download"],
                            )
                        )
                    )
                    auth_ok = json.loads((await ws.receive()).data)
                    assert auth_ok["type"] == "auth"
                    assert auth_ok["status"] == "ok"
                    await ws.send_str(json.dumps(frame))
                    ack = json.loads((await asyncio.wait_for(ws.receive(), timeout=10)).data)
                    assert ack["type"] == "inventory_ack"
                    assert ack["status"] == "rejected"
                    assert ack["reason"] == "unsupported"
                    assert not _has_session(store, CID_A)
    finally:
        server.stop()
        store.close()


@pytest.mark.asyncio
async def test_hello_failure_releases_the_reserved_inventory_session(tmp_path: Path) -> None:
    """Regression: an error after a successful hello admission must release the
    reserved inventory session, passing its token to ``_release_failed_admission``
    (the extracted helper used to pass ``None``)."""
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    server = P2PWebSocketServer(port=0, inventory_store=store)

    released: list[object] = []

    async def _fake_release(client_cid, websocket, token):
        released.append(token)

    hello = json.dumps(
        build_p2p_hello(
            capabilities=["index", "publishes_index", "peer_download"],
            cid=CID_A,
            label="slave-device",
            serve_slots=2,
        )
    )
    try:
        with (
            patch.object(server, "_recv_text", AsyncMock(return_value=hello)),
            patch.object(server, "_admit_slave", AsyncMock(return_value=(True, "TOKEN-1", None))),
            patch.object(server, "_release_failed_admission", _fake_release),
            # The only statement between a successful admission and the return is a
            # log line: failing it exercises the helper's error path.
            patch("hsync_client.p2p.ws.server.log.info", side_effect=RuntimeError("boom")),
        ):
            admitted, _cid, _token, _rejection = await server._hello_websocket(
                AsyncMock(), "127.0.0.1", set()
            )
    finally:
        store.close()

    assert admitted is False
    assert released == ["TOKEN-1"]


@pytest.mark.asyncio
async def test_wss_reconnect_installs_new_inventory_owner_before_closing_old(
    tmp_path: Path,
) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    server = P2PWebSocketServer(port=9999, inventory_store=store)
    old_websocket = AsyncMock()
    new_websocket = AsyncMock()
    address = ("192.168.1.20", 5000)

    admitted, old_token, _ = await server._admit_slave(
        CID_A,
        address,
        old_websocket,
        label="slave-device",
        authenticated=True,
        publishes_index=True,
        serve_slots=2,
    )
    assert admitted and old_token is not None
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "one.txt", "sha256": DIGEST_A, "size": 1}],
    )
    assert store.apply_frame(CID_A, old_token, frame)["status"] == "ok"

    admitted, new_token, _ = await server._admit_slave(
        CID_A,
        address,
        new_websocket,
        label="slave-device",
        authenticated=True,
        publishes_index=True,
        serve_slots=2,
    )
    assert admitted and new_token is not None and new_token != old_token
    old_websocket.close.assert_awaited_once()
    assert store.end_session(CID_A, old_token) is False
    assert store.holders_for(_query("one.txt", DIGEST_A))[("one.txt", DIGEST_A)]
    assert store.end_session(CID_A, new_token) is True
    store.close()


@pytest.mark.asyncio
async def test_master_wss_configures_bounded_message_size() -> None:
    from hsync_client.config.constants import WS_MAX_MESSAGE_BYTES

    server = P2PWebSocketServer(port=9999)
    fake_ws = MagicMock()
    fake_ws.prepare = AsyncMock()
    fake_ws.send_str = AsyncMock()
    fake_ws.close = AsyncMock()
    fake_ws.receive = AsyncMock(return_value=SimpleNamespace(type=WSMsgType.CLOSE, data=None))

    async def _empty_iter():
        if False:  # pragma: no cover - never yields
            yield None

    fake_ws.__aiter__ = _empty_iter

    request = SimpleNamespace(remote="192.168.1.20")
    with patch("hsync_client.p2p.ws.server.web.WebSocketResponse", return_value=fake_ws) as factory:
        await server.handle(request)

    assert factory.call_args.kwargs["max_msg_size"] == WS_MAX_MESSAGE_BYTES


class TestReportReceived:
    """A download's delivery progress is forwarded to the serving master."""

    @pytest.mark.asyncio
    async def test_it_sends_a_file_progress_frame(self, tmp_path: Path) -> None:
        publisher = P2PInventoryPublisher(tmp_path)
        websocket = SilentWebSocket()
        publisher._loop = asyncio.get_running_loop()
        publisher._websocket = websocket

        publisher.report_received("sub/f.bin", 40, 100)
        async with asyncio.timeout(1):
            while not websocket.frames:
                await asyncio.sleep(0)

        assert websocket.frames == [
            {"type": "file_progress", "file": "sub/f.bin", "transferred": 40, "total": 100}
        ]

    @pytest.mark.asyncio
    async def test_an_out_of_range_sample_sends_nothing(self, tmp_path: Path) -> None:
        publisher = P2PInventoryPublisher(tmp_path)
        websocket = SilentWebSocket()
        publisher._loop = asyncio.get_running_loop()
        publisher._websocket = websocket

        publisher.report_received("sub/f.bin", 500, 100)  # over the declared total
        await asyncio.sleep(0.01)

        assert websocket.frames == []

    def test_a_detached_publisher_drops_the_sample(self, tmp_path: Path) -> None:
        publisher = P2PInventoryPublisher(tmp_path)

        # No session loop: a best-effort hint is simply dropped.
        publisher.report_received("sub/f.bin", 40, 100)

        assert publisher._progress_pending == {}
        assert publisher._progress_inflight == set()

    @pytest.mark.asyncio
    async def test_a_failing_send_is_swallowed(self, tmp_path: Path) -> None:
        class _BoomWebSocket(SilentWebSocket):
            async def send(self, message: str) -> None:
                raise ConnectionError("transport gone")

        publisher = P2PInventoryPublisher(tmp_path)
        publisher._loop = asyncio.get_running_loop()
        publisher._websocket = _BoomWebSocket()

        with patch("hsync_client.p2p.inventory_publisher.log") as mock_log:
            publisher.report_received("sub/f.bin", 40, 100)
            await asyncio.sleep(0.01)  # a delivery hint must never surface an error

        mock_log.debug.assert_called()
        assert "not delivered" in mock_log.debug.call_args.args[0]
        assert publisher._progress_pending == {}
        assert publisher._progress_inflight == set()
