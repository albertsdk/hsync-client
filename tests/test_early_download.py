# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Early copies of a transfer session, read from a live p2p master (ADR-0071)."""

from __future__ import annotations

import errno
import hashlib
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.file import File
from hsync_common.protocol.peer_auth import peer_bearer
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE as BLOCK
from hsync_common.stream_store import is_stream_staging

from hsync_client.config.model import CONFIG
from hsync_client.p2p.endpoints import core
from hsync_client.p2p.endpoints.streams import (
    MAX_CONCURRENT_READS,
    reset_stream_sessions,
    set_frame_sink,
    stream_reads,
)
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.runtime import capabilities
from hsync_client.runtime.errors import DownloadPostponedError
from hsync_client.runtime.identity import load_or_create_device_identity
from hsync_client.sync import paths as sync_paths
from hsync_client.sync.maintenance import _cleanup_partial_files
from hsync_client.transfer import download, early_download
from hsync_client.transfer.download import download_file
from hsync_client.transfer.early_download import EarlyDownloads, early_downloads

from .p2p_helpers import _P2P_KEY
from .test_p2p_server_streams import Peer

READER = "TestReaderX1234567890"
NAME = "clips/film.mkv"


def _wait(condition: Callable[[], Any], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.02)


def _content(blocks: int, tail: bytes = b"tail") -> bytes:
    return b"".join(bytes([number + 1]) * BLOCK for number in range(blocks)) + tail


class Setup:
    """The master's bucket, the reader's bucket and what crosses between them."""

    def __init__(self, base: Path, sender: Peer) -> None:
        self.local = base / "local"
        self.master = base / "master"
        self.sender = sender
        self.ordinary: list[str] = []
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.frames: list[dict[str, Any]] = []
        self.deliver = True
        self.local.mkdir()
        self.master.mkdir()

    def sink(self, frame: dict[str, Any], origin_cid: str) -> None:
        assert origin_cid == self.sender.cid
        self.frames.append(frame)
        if self.deliver:
            assert early_downloads().handle_frame(frame)

    @property
    def copy(self) -> early_download._Copy:
        (copy,) = early_downloads()._copies.values()
        return copy

    def held(self, blocks: int) -> None:
        _wait(lambda: early_downloads()._copies and len(self.copy.held) == blocks)

    def send(self, data: bytes, blocks: int, name: str = NAME) -> str:
        """Open a session, send whole blocks and wait until the reader has them."""
        stream = self.sender.open(name)
        for start in range(0, blocks * BLOCK, 2 * BLOCK):
            part = data[start : min(start + 2 * BLOCK, blocks * BLOCK)]
            assert self.sender.write(stream, start, part).status_code == 200
        if self.deliver:
            self.held(blocks)
        return stream

    def finish(self, stream: str, data: bytes, blocks: int, name: str = NAME) -> File:
        """Send the rest, commit, and return the file as the event lists it."""
        assert self.sender.write(stream, blocks * BLOCK, data[blocks * BLOCK :]).ok
        return self.commit(stream, data, name)

    def commit(self, stream: str, data: bytes, name: str = NAME) -> File:
        response = self.sender.commit(stream, data, name)
        assert response.status_code == 201, response.text
        return self.listed(data, name)

    def listed(self, data: bytes, name: str = NAME) -> File:
        return File(
            filepath=name,
            size=len(data),
            mtime=int(time.time()),
            sha256sum=hashlib.sha256(data).hexdigest(),
            permissions="644",
        )

    def ranges(self) -> list[str]:
        return [headers["Range"] for _, headers in self.requests if "Range" in headers]

    def assert_downloaded(self, data: bytes, *, early: bool, name: str = NAME) -> None:
        assert (self.local / name).read_bytes() == data
        _wait(lambda: not self.staging())
        assert not early_downloads()._copies
        assert bool(self.ordinary) is not early

    def staging(self) -> list[Path]:
        return [entry for entry in self.local.iterdir() if is_stream_staging(entry.name)]


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Setup]:
    port = get_free_port()
    server = P2PServer(port=port)
    state = Setup(tmp_path, Peer(port))
    fingerprint = load_or_create_device_identity().cert_info.fingerprint
    values = {
        "API": {"buckets": f"http://localhost:{port}/api/v1/buckets"},
        "REMOTE_BUCKET": "test",
        "LOCAL_BUCKET": str(state.local),
        "CID": READER,
        "P2P_MODE": True,
        "P2P_KEY": _P2P_KEY,
        "REQUEST_HEADERS": {"Authorization": peer_bearer(_P2P_KEY, fingerprint)},
        "SYNC_DIRECTION": "bidirectional",
        "EARLY_TRANSFER_ENABLED": True,
        "TRANSFER_RETRY_ATTEMPTS": 1,
        "MAX_BANDWIDTH_DOWNLOAD": None,
        "MAX_INBOUND_SIZE": 0,
        "MIN_FREE_DISK_SPACE": 0,
        "COMPRESSION_ENABLED": False,
    }
    for key, value in values.items():
        monkeypatch.setitem(CONFIG, key, value)
    monkeypatch.setattr(early_download, "RETRY_DELAY_S", 0.05)
    monkeypatch.setattr(early_download, "_manager", EarlyDownloads())
    monkeypatch.setattr("hsync_common.stream_reads.PROGRESS_INTERVAL_S", 0.0)
    get = early_download.http.http_get
    monkeypatch.setattr(
        early_download.http,
        "http_get",
        lambda url, **kw: (
            state.requests.append((url, dict(kw.get("headers") or {}))) or get(url, **kw)
        ),
    )
    ordinary = download._download_from_source_attempt
    monkeypatch.setattr(
        download,
        "_download_from_source_attempt",
        lambda file, *args, **kw: state.ordinary.append(file.name) or ordinary(file, *args, **kw),
    )
    server.start()
    set_frame_sink(state.sink)
    with patch(
        "hsync_client.p2p.endpoints.core.CONFIG",
        {"LOCAL_BUCKET": str(state.master), "P2P_KEY": _P2P_KEY},
    ):
        yield state
        early_downloads().reset()
        reset_stream_sessions()
    set_frame_sink(None)
    server.stop()


def test_the_copy_becomes_the_file(setup: Setup):
    data = _content(4)
    stream = setup.send(data, 4)
    assert not (setup.local / "clips").exists()
    file = setup.finish(stream, data, 4)
    assert download_file(file)
    setup.assert_downloaded(data, early=True)
    # Only the tail was left to fetch.
    assert setup.ranges() == [f"bytes={4 * BLOCK}-{len(data) - 1}"]


def test_a_copy_on_another_filesystem_becomes_a_download(setup: Setup, monkeypatch):
    def refuse(*_args, **_kwargs):
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    copies = MagicMock(active=True)
    released = copies.release
    monkeypatch.setattr(download, "early_downloads", lambda: copies)
    monkeypatch.setattr(download, "_move_into_place", refuse)
    file = File(filepath="film.mkv", sha256sum="0" * 64, size=1)
    assert download._try_early_copy(file, NOOP_INVENTORY_OBSERVER) is False
    released.assert_called_once()


def test_a_corrected_block_is_fetched_again(setup: Setup):
    data = _content(4)
    stream = setup.send(data, 4)
    final = b"header" + data[6:]
    setup.sender.write(stream, 0, final[:BLOCK])
    file = setup.finish(stream, final, 4)
    assert download_file(file)
    setup.assert_downloaded(final, early=True)
    assert setup.ranges()[0] == f"bytes=0-{BLOCK - 1}"


def test_a_slow_reader_fetches_what_it_missed(setup: Setup):
    data = _content(4)
    stream = setup.send(data, 2)
    setup.deliver = False
    file = setup.finish(stream, data, 2)
    assert download_file(file)  # the closing frame was lost as well
    setup.assert_downloaded(data, early=True)
    assert setup.ranges() == [f"bytes={2 * BLOCK}-{len(data) - 1}"]


def test_a_late_device_joins_an_open_session(setup: Setup):
    data = _content(3)
    setup.deliver = False
    stream = setup.send(data, 3)
    (frame,) = stream_reads().open_frames(str(setup.master), READER)
    setup.deliver = True
    early_downloads().handle_frame(frame)
    setup.held(3)
    early_downloads().handle_frame(frame)  # announced again after a reconnection
    assert download_file(setup.finish(stream, data, 3))
    setup.assert_downloaded(data, early=True)


def test_the_sender_is_not_told_about_its_own_session(setup: Setup):
    setup.send(_content(2), 2)
    assert stream_reads().open_frames(str(setup.master), setup.sender.cid) == []


def test_an_open_session_postpones_the_download(setup: Setup):
    data = _content(2)
    stream = setup.send(data, 2)
    with pytest.raises(DownloadPostponedError):
        download_file(setup.listed(data))
    assert download_file(setup.finish(stream, data, 2))
    setup.assert_downloaded(data, early=True)


def test_a_mostly_rewritten_file_is_downloaded(setup: Setup):
    data = _content(3)
    stream = setup.send(data, 3)
    final = b"\xaa" * (3 * BLOCK) + b"tail"
    setup.sender.write(stream, 0, final[: 3 * BLOCK])
    file = setup.finish(stream, final, 3)
    assert download_file(file)
    setup.assert_downloaded(final, early=False)


def test_an_expired_manifest_means_an_ordinary_download(setup: Setup):
    data = _content(2)
    stream = setup.send(data, 2)
    file = setup.finish(stream, data, 2)
    stream_reads().reset()
    assert download_file(file)
    setup.assert_downloaded(data, early=False)


def test_a_newer_listed_version_is_downloaded(setup: Setup):
    data = _content(2)
    stream = setup.send(data, 2)
    setup.finish(stream, data, 2)
    newer = b"another version"
    (setup.master / NAME).write_bytes(newer)
    assert download_file(setup.listed(newer))
    setup.assert_downloaded(newer, early=False)


def test_a_discarded_session_leaves_nothing(setup: Setup):
    stream = setup.send(_content(2), 2)
    assert setup.staging()
    assert setup.sender.call("DELETE", f"/{stream}").ok
    _wait(lambda: not setup.staging())
    assert not early_downloads()._copies


def test_a_silent_source_ends_the_copy(setup: Setup, monkeypatch):
    setup.send(_content(2), 2)
    monkeypatch.setattr(early_download, "STREAM_LEASE_S", 0.1)
    setup.copy.wake.set()
    _wait(lambda: not setup.staging())


def test_a_new_master_does_not_complete_the_old_copy(setup: Setup, monkeypatch):
    data = _content(2)
    stream = setup.send(data, 2)
    file = setup.finish(stream, data, 2)
    setup.copy.url = "http://localhost:1/api/v1/buckets/test/files/stream-reads/x"
    assert download_file(file)
    setup.assert_downloaded(data, early=False)


def test_a_role_change_deletes_the_copies(setup: Setup):
    setup.send(_content(2), 2)
    early_downloads().reset()
    _wait(lambda: not setup.staging())


def test_a_local_file_with_the_same_name_is_kept(setup: Setup):
    data = _content(2)
    stream = setup.send(data, 1)
    (setup.local / "clips").mkdir()
    (setup.local / NAME).write_bytes(b"mine")
    setup.sender.write(stream, BLOCK, data[BLOCK : 2 * BLOCK])
    _wait(lambda: not setup.staging())
    assert (setup.local / NAME).read_bytes() == b"mine"


def test_a_full_disk_ends_the_copy(setup: Setup, monkeypatch):
    data = _content(3)
    stream = setup.send(data, 1)
    monkeypatch.setitem(CONFIG, "MIN_FREE_DISK_SPACE", 1 << 62)
    setup.sender.write(stream, BLOCK, data[BLOCK : 3 * BLOCK])
    _wait(lambda: not setup.staging())
    monkeypatch.setitem(CONFIG, "MIN_FREE_DISK_SPACE", 0)
    assert download_file(setup.finish(stream, data, 3))
    setup.assert_downloaded(data, early=False)


def test_a_file_over_the_size_limit_is_not_copied(setup: Setup, monkeypatch):
    monkeypatch.setitem(CONFIG, "MAX_INBOUND_SIZE", BLOCK // 2)
    setup.deliver = False
    setup.send(_content(2), 2)
    early_downloads().handle_frame(setup.frames[-1] | setup.frames[0] | {"available": 2 * BLOCK})
    _wait(lambda: not early_downloads()._copies)
    assert setup.staging() == []


def test_a_known_size_gives_a_percentage_and_an_early_limit(setup: Setup, monkeypatch):
    setup.deliver = False
    setup.send(_content(2), 2)
    size = 2 * BLOCK + 4
    frame = setup.frames[0] | {"available": 2 * BLOCK, "size": size, "sha256sum": "ab" * 32}
    totals = []
    reporter = early_download.ProgressReporter
    monkeypatch.setattr(
        early_download,
        "ProgressReporter",
        lambda dest, total, *args, **kw: totals.append(total) or reporter(dest, total, *args, **kw),
    )
    early_downloads().handle_frame(frame)
    _wait(lambda: bool(totals))
    assert totals[0] == size
    early_downloads().reset()

    # The first block would fit, the file does not.
    monkeypatch.setitem(CONFIG, "MAX_INBOUND_SIZE", size - 1)
    requests = len(setup.requests)
    early_downloads().handle_frame(frame | {"read_id": "f" * 32})
    _wait(lambda: not early_downloads()._copies)
    assert len(setup.requests) == requests


def test_the_leftover_sweep_keeps_a_live_copy(setup: Setup, monkeypatch):
    monkeypatch.setitem(sync_paths.CONFIG, "LOCAL_BUCKET", str(setup.local))
    data = _content(2)
    stream = setup.send(data, 2)
    _cleanup_partial_files()
    assert download_file(setup.finish(stream, data, 2))
    setup.assert_downloaded(data, early=True)


@pytest.mark.parametrize(
    "config",
    [
        {"EARLY_TRANSFER_ENABLED": False},
        {"SYNC_DIRECTION": "upload-only"},
        {"P2P_KEY": None},
    ],
)
def test_a_device_that_does_not_read_early(setup: Setup, monkeypatch, config: dict[str, Any]):
    for key, value in config.items():
        monkeypatch.setitem(CONFIG, key, value)
    assert not early_download.reads_early()
    names = {c.value for c in capabilities.local_capabilities()}
    assert "early_download" not in names
    stream = setup.sender.open(NAME)
    setup.sender.write(stream, 0, _content(1, b""))
    assert not early_downloads()._copies


class TestMasterEndpoints:
    """What the p2p master answers to a reader."""

    @staticmethod
    def _get(setup: Setup, suffix: str, **params: Any):
        base = setup.sender.base
        setup.sender.base = base.replace("/streams", "/stream-reads")
        try:
            return setup.sender.call("GET", suffix, params=params)
        finally:
            setup.sender.base = base

    @pytest.fixture
    def read_id(self, setup: Setup) -> str:
        setup.deliver = False
        self.data = _content(2)
        self.stream = setup.send(self.data, 2)
        return setup.frames[0]["read_id"]

    def test_blocks(self, setup: Setup, read_id: str):
        answer = self._get(setup, f"/{read_id}/blocks", offset=BLOCK)
        assert (answer.status_code, answer.content) == (200, self.data[BLOCK : 2 * BLOCK])
        assert self._get(setup, f"/{read_id}/blocks", offset=2 * BLOCK).status_code == 204
        for offset in (1, -BLOCK, "x", ""):
            assert self._get(setup, f"/{read_id}/blocks", offset=offset).status_code == 400
        assert self._get(setup, "/unknown/blocks", offset=0).status_code == 404

    def test_the_manifest_exists_only_after_the_commit(self, setup: Setup, read_id: str):
        assert self._get(setup, f"/{read_id}/manifest").status_code == 409
        setup.finish(self.stream, self.data, 2)
        manifest = self._get(setup, f"/{read_id}/manifest").json()
        assert manifest["path"] == NAME
        assert manifest["sha256sum"] == hashlib.sha256(self.data).hexdigest()
        assert len(manifest["blocks"]) == 3

    def test_the_read_id_gives_no_write_access(self, setup: Setup, read_id: str):
        assert read_id != self.stream
        assert self.stream not in str(setup.frames)
        assert setup.sender.write(read_id, 0, b"x").status_code == 404
        assert setup.sender.commit(read_id, b"x").status_code == 404
        assert setup.sender.call("DELETE", f"/{read_id}").status_code == 404

    def test_too_many_readers(self, setup: Setup, read_id: str):
        for _ in range(MAX_CONCURRENT_READS):
            stream_reads().acquire_slot()
        try:
            answer = self._get(setup, f"/{read_id}/blocks", offset=0)
        finally:
            for _ in range(MAX_CONCURRENT_READS):
                stream_reads().release_slot()
        assert answer.status_code == 503
        assert answer.headers["Retry-After"]
        assert self._get(setup, f"/{read_id}/blocks", offset=0).status_code == 200

    def test_a_group_without_key_is_refused(self, setup: Setup, read_id: str):
        core.CONFIG["P2P_KEY"] = None
        assert self._get(setup, f"/{read_id}/blocks", offset=0).status_code in (401, 403)

    def test_a_refused_credential(self, setup: Setup, read_id: str):
        setup.sender.headers = {"Authorization": "Bearer wrong"}
        assert self._get(setup, f"/{read_id}/blocks", offset=0).status_code in (401, 403)


def test_a_repair_counts_as_one_sent_file(setup: Setup, monkeypatch):
    sent: list[int] = []
    monkeypatch.setattr(
        "hsync_client.p2p.endpoints.download.emit_completed_transfer",
        lambda op, path, size, **kw: sent.append(size),
    )
    data = _content(5)
    stream = setup.send(data, 5)
    final = bytearray(data)
    final[0] = final[2 * BLOCK] = 0xEE
    for index in (0, 2):
        setup.sender.write(stream, index * BLOCK, bytes(final[index * BLOCK : (index + 1) * BLOCK]))
    assert download_file(setup.finish(stream, bytes(final), 5))
    assert len(setup.ranges()) == 3
    assert sent == [len(data)]
