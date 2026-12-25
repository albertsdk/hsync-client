# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Early-transfer sessions served by the p2p master (ADR-0070)."""

from __future__ import annotations

import hashlib
import http.client
import json
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import urlsplit

import pytest
import requests
import zstandard as zstd
from hsync_common.deletions import begin_tree_delete, end_tree_delete
from hsync_common.protocol.handshake import Capability
from hsync_common.protocol.peer_auth import peer_bearer
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE
from hsync_common.stream_store import is_stream_staging

from hsync_client.p2p.endpoints.streams import (
    MAX_SESSIONS_PER_DEVICE,
    reset_stream_sessions,
    set_frame_sink,
    stream_reads,
    stream_sessions,
)
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.runtime import capabilities
from hsync_client.runtime.identity import load_or_create_device_identity
from hsync_client.sync import paths as sync_paths
from hsync_client.sync.maintenance import _cleanup_partial_files

from .early_transfer_helpers import wait_until
from .p2p_helpers import _P2P_KEY

CID = "TestClientX1234567890"
BLOCK = STREAM_BLOCK_SIZE


class Peer:
    """A minimal sender talking to the master over HTTP."""

    def __init__(self, port: int) -> None:
        self.base = f"http://localhost:{port}/api/v1/buckets/test/files/streams"
        fingerprint = load_or_create_device_identity().cert_info.fingerprint
        self.headers = {"Authorization": peer_bearer(_P2P_KEY, fingerprint)}
        self.cid = CID

    def call(self, method: str, suffix: str = "", **kw: Any) -> requests.Response:
        params = {"cid": self.cid} | kw.pop("params", {})
        return requests.request(
            method, self.base + suffix, params=params, headers=self.headers, timeout=10, **kw
        )

    def open(self, path: str = "clips/film.mkv") -> str:
        response = self.call("POST", json={"path": path})
        assert response.status_code == 201, response.text
        return response.json()["stream_id"]

    def write(self, stream: str, offset: int, data: bytes, **params: Any) -> requests.Response:
        params = {"offset": offset, "size": len(data)} | params
        return self.call("PUT", f"/{stream}/blocks", params=params, data=data)

    def commit(
        self, stream: str, data: bytes, path: str = "clips/film.mkv", **extra: Any
    ) -> requests.Response:
        body = {
            "path": path,
            "size": len(data),
            "sha256sum": hashlib.sha256(data).hexdigest(),
            "vclock": json.dumps({CID: 1}),
        }
        return self.call("POST", f"/{stream}/commit", json=body | extra)


@pytest.fixture
def config(tmp_path: Path) -> Iterator[dict[str, Any]]:
    values = {"LOCAL_BUCKET": str(tmp_path / "bucket"), "P2P_KEY": _P2P_KEY}
    (tmp_path / "bucket").mkdir()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", values):
        yield values
        reset_stream_sessions()


@pytest.fixture
def root(config: dict[str, Any]) -> Path:
    return Path(config["LOCAL_BUCKET"])


@pytest.fixture
def peer(config: dict[str, Any]) -> Iterator[Peer]:
    port = get_free_port()
    server = P2PServer(port=port)
    server.start()
    yield Peer(port)
    server.stop()


def _staging(root: Path) -> list[Path]:
    return [entry for entry in root.iterdir() if is_stream_staging(entry.name)]


def test_the_file_appears_only_with_the_commit(peer: Peer, root: Path):
    data = b"a" * BLOCK + b"tail"
    stream = peer.open()
    assert peer.write(stream, 0, data[:BLOCK]).json() == {"received": BLOCK}
    assert not (root / "clips").exists()
    frame = zstd.ZstdCompressor().compress(b"tail")
    assert peer.write(stream, BLOCK, frame, size=4, compressed="true").status_code == 200

    response = peer.commit(stream, data)

    assert response.status_code == 201, response.text
    assert response.json()["version"]["vclock"][CID] == 1
    assert (root / "clips/film.mkv").read_bytes() == data
    assert _staging(root) == []


def test_the_leftover_sweep_keeps_a_live_session(peer: Peer, root: Path, monkeypatch):
    monkeypatch.setitem(sync_paths.CONFIG, "LOCAL_BUCKET", str(root))
    stream = peer.open()
    peer.write(stream, 0, b"data")
    _cleanup_partial_files()
    assert peer.commit(stream, b"data").status_code == 201


@pytest.mark.parametrize("extra", [{"sha256sum": "0" * 64}, {"size": 99}])
def test_wrong_content_leaves_nothing(peer: Peer, root: Path, extra: dict[str, Any]):
    stream = peer.open()
    peer.write(stream, 0, b"data")
    assert peer.commit(stream, b"data", **extra).status_code == 400
    assert list(root.iterdir()) == []
    assert peer.commit(stream, b"data").status_code == 404


def test_a_failed_publish_keeps_the_directories_of_others(peer: Peer, root: Path, monkeypatch):
    def refuse(*_args: Any) -> None:
        raise OSError("disk error")

    monkeypatch.setattr("hsync_client.p2p.endpoints.streams.replace_with_retry", refuse)
    (root / "clips").mkdir()
    stream = peer.open("clips/new/film.mkv")
    peer.write(stream, 0, b"data")
    assert peer.commit(stream, b"data", path="clips/new/film.mkv").status_code >= 500
    assert [str(p.relative_to(root)) for p in root.rglob("*")] == ["clips"]


def test_an_existing_destination_is_never_replaced(peer: Peer, root: Path):
    stream = peer.open("film.mkv")
    peer.write(stream, 0, b"data")
    (root / "film.mkv").write_bytes(b"other")
    assert peer.commit(stream, b"data", path="film.mkv").status_code == 409
    assert [entry.name for entry in root.iterdir()] == ["film.mkv"]
    assert (root / "film.mkv").read_bytes() == b"other"
    assert peer.call("POST", json={"path": "film.mkv"}).status_code == 409


def test_a_tree_being_deleted_is_closed(peer: Peer, root: Path):
    stream = peer.open()
    begin_tree_delete(str(root / "clips"))
    try:
        assert peer.commit(stream, b"").status_code == 409
        assert peer.call("POST", json={"path": "clips/b.mkv"}).status_code == 409
    finally:
        end_tree_delete(str(root / "clips"))
    assert list(root.iterdir()) == []


@pytest.mark.parametrize("path", ["../evil", "/etc/evil", "x.part"])
def test_unsafe_paths_are_refused(peer: Peer, root: Path, path: str):
    assert peer.call("POST", json={"path": path}).status_code in {400, 403}
    assert list(root.iterdir()) == []


def test_limits(peer: Peer, root: Path, config: dict[str, Any]):
    streams = [peer.open(f"{n}.mkv") for n in range(MAX_SESSIONS_PER_DEVICE)]
    refused = peer.call("POST", json={"path": "last.mkv"})
    assert refused.status_code == 429
    assert int(refused.headers["Retry-After"]) > 0
    assert peer.write(streams[0], BLOCK, b"gap").status_code == 400
    assert peer.write(streams[0], 0, b"long", size=2).status_code == 400
    config["MAX_INBOUND_SIZE"] = 3
    assert peer.write(streams[0], 0, b"data").status_code == 413
    config |= {"MIN_FREE_DISK_SPACE": 1 << 60, "MAX_INBOUND_SIZE": 0}
    assert peer.write(streams[0], 0, b"data").status_code == 507
    assert peer.call("GET", f"/{streams[0]}").json() == {"received": 0}


def test_a_session_is_bound_to_its_device(peer: Peer, root: Path):
    stream = peer.open()
    peer.cid = "TestClientY1234567890"
    assert peer.write(stream, 0, b"data").status_code == 404
    assert peer.call("DELETE", f"/{stream}").status_code == 404
    peer.headers = {}
    assert peer.call("GET", f"/{stream}").status_code == 401
    assert len(stream_sessions()) == 1


def test_discard_and_role_change_remove_the_staging(peer: Peer, root: Path):
    assert peer.call("DELETE", f"/{peer.open()}").status_code == 200
    stream = peer.open()
    reset_stream_sessions()
    assert list(root.iterdir()) == []
    assert peer.call("GET", f"/{stream}").status_code == 404


def test_sessions_need_a_key(peer: Peer, root: Path, config: dict[str, Any]):
    config |= {"P2P_KEY": None, "P2P_ALLOW_UNAUTHENTICATED_WRITES": True}
    assert peer.call("POST", json={"path": "a.mkv"}).status_code == 403


def test_a_temporary_share_has_no_sessions(peer: Peer, root: Path):
    with patch(
        "hsync_client.p2p.endpoints.streams.temporary_host_direction", return_value="bidirectional"
    ):
        assert peer.call("POST", json={"path": "a.mkv"}).status_code == 404


@pytest.mark.parametrize("key", [_P2P_KEY, None])
def test_the_capability_needs_a_key(monkeypatch, key: str | None):
    monkeypatch.setitem(capabilities.CONFIG, "P2P_KEY", key)
    assert (Capability.early_transfer in capabilities.local_capabilities()) is bool(key)


def test_one_terminal_event_per_session(peer: Peer, root: Path, monkeypatch):
    events: list[tuple[str, Any]] = []
    monkeypatch.setattr(
        "hsync_client.telemetry.progress.emit_event",
        lambda name, **data: events.append((str(name), data["transfer_id"])),
    )
    committed = peer.open("a.mkv")
    peer.write(committed, 0, b"data")
    assert peer.commit(committed, b"data", path="a.mkv").status_code == 201
    dropped = peer.open("b.mkv")
    peer.write(dropped, 0, b"data")
    peer.call("DELETE", f"/{dropped}")
    assert [name.rsplit(".", 1)[-1] for name, _ in events] == ["transfer", "transfer_failed"]
    assert len({transfer for _, transfer in events}) == 2


READER = "TestReaderX1234567890"
# More than the buffers between the socket and the file hold back.
MARGIN = 1024 * 1024


class TestSharedUploads:
    """Slaves read an ordinary upload while the master receives it (ADR-0071)."""

    @pytest.fixture(autouse=True)
    def frames(self, monkeypatch) -> Iterator[list[dict[str, Any]]]:
        monkeypatch.setattr("hsync_common.stream_reads.UPLOAD_MIN_SIZE", BLOCK)
        sent: list[dict[str, Any]] = []
        set_frame_sink(lambda frame, _origin: sent.append(frame), lambda cid: cid != READER)
        yield sent
        set_frame_sink(None)

    @staticmethod
    def _begin(peer: Peer, data: bytes, **changes: Any) -> tuple[http.client.HTTPConnection, bytes]:
        """Send the form fields of an upload; return the connection and its ending."""
        fields = {
            "cid": CID,
            "path": "clips",
            "size": len(data),
            "sha256sum": hashlib.sha256(data).hexdigest(),
            "vclock": json.dumps({CID: 1}),
            "offset": 0,
        } | changes
        part = '--xx\r\nContent-Disposition: form-data; name="{}"'
        head = "".join(f"{part.format(k)}\r\n\r\n{v}\r\n" for k, v in fields.items())
        head += f'{part.format("file")}; filename="film.mkv"\r\n\r\n'
        tail = b"\r\n--xx--\r\n"
        url = urlsplit(peer.base)
        connection = http.client.HTTPConnection(url.hostname or "", url.port, timeout=10)
        connection.putrequest("POST", url.path.removesuffix("/streams"))
        length = len(head) + len(data) - int(fields["offset"]) + len(tail)
        for name, value in peer.headers.items():
            connection.putheader(name, value)
        connection.putheader("Content-Type", "multipart/form-data; boundary=xx")
        connection.putheader("Content-Length", str(length))
        connection.endheaders()
        connection.send(head.encode())
        return connection, tail

    @staticmethod
    def _read(peer: Peer, read_id: str, what: str, **params: Any) -> requests.Response:
        url = f"{peer.base.removesuffix('/streams')}/stream-reads/{read_id}/{what}"
        params = {"cid": READER} | params
        return requests.get(url, params=params, headers=peer.headers, timeout=10)

    def _blocks(self, peer: Peer, read_id: str, offset: int) -> bytes:
        """The blocks at *offset*, once the master has them."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if data := self._read(peer, read_id, "blocks", offset=offset).content:
                return data
            time.sleep(0.02)
        raise AssertionError("the blocks never became readable")

    def test_the_blocks_are_readable_before_the_upload_ends(self, peer, root, frames):
        data = b"a" * BLOCK + b"b" * BLOCK + b"tail"
        connection, tail = self._begin(peer, data)
        connection.send(data[: BLOCK + MARGIN])
        assert wait_until(lambda: frames)
        opened = frames[0]
        assert (opened["path"], opened["size"]) == ("clips/film.mkv", len(data))
        read_id = opened["read_id"]
        assert self._blocks(peer, read_id, 0) == data[:BLOCK]
        assert self._read(peer, read_id, "manifest").status_code == 409
        assert not (root / "clips/film.mkv").exists()

        connection.send(data[BLOCK + MARGIN :] + tail)
        assert connection.getresponse().status == 201
        assert frames[-1]["outcome"] == "committed"
        manifest = self._read(peer, read_id, "manifest").json()
        assert manifest["sha256sum"] == hashlib.sha256(data).hexdigest()
        assert len(manifest["blocks"]) == 3

    def test_a_resumed_upload_keeps_its_readers(self, peer, root, frames):
        data = b"a" * BLOCK + b"b" * BLOCK
        connection, _ = self._begin(peer, data)
        connection.send(data[: BLOCK + MARGIN])
        assert wait_until(lambda: frames)
        self._blocks(peer, frames[0]["read_id"], 0)
        connection.close()
        part = root / "clips/film.mkv.part"
        assert wait_until(lambda: stream_reads().open_frames(str(root), READER) == [])
        offset = part.stat().st_size

        connection, tail = self._begin(peer, data, offset=offset)
        connection.send(data[offset:] + tail)
        assert connection.getresponse().status == 201
        assert len({frame["read_id"] for frame in frames}) == 1
        assert frames[-1]["outcome"] == "committed"
        assert (root / "clips/film.mkv").read_bytes() == data

    def test_a_refused_upload_ends_the_copies(self, peer, frames):
        connection, tail = self._begin(peer, b"a" * BLOCK, sha256sum="0" * 64)
        connection.send(b"a" * BLOCK + tail)
        assert connection.getresponse().status == 400
        assert wait_until(lambda: frames[-1].get("outcome") == "discarded")

    @pytest.mark.parametrize("why", ["existing", "small", "only the sender reads", "no key"])
    def test_an_upload_nobody_gains_from_is_not_shared(self, peer, root, config, frames, why):
        changes = {}
        data = b"a" * BLOCK
        if why == "existing":
            (root / "clips").mkdir()
            (root / "clips/film.mkv").write_bytes(b"old")
        elif why == "small":
            data = b"a" * 100
        elif why == "only the sender reads":
            changes["cid"] = READER
        else:
            config["P2P_KEY"] = ""
        connection, tail = self._begin(peer, data, **changes)
        connection.send(data + tail)
        connection.getresponse()
        assert frames == []
