# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Files that grow on the p2p master and are read before they are closed (ADR-0071)."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE as BLOCK
from hsync_common.stream_reads import StreamReads
from watchdog.events import (
    DirMovedEvent,
    FileClosedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from hsync_client.config.model import CONFIG
from hsync_client.p2p.ws.handlers import P2PMasterFileEventHandler
from hsync_client.state import sync_state
from hsync_client.transfer import early_transfer
from hsync_client.transfer.early_transfer import EarlyTransfers, early_transfers

MASTER = "TestMasterX1234567890"


def _wait(condition: Callable[[], Any], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.02)


class Setup:
    """The serving master's bucket and everything it tells its devices, in order."""

    def __init__(self, bucket: Path) -> None:
        self.bucket = bucket
        self.sent: list[dict[str, Any]] = []
        self.reads = StreamReads(
            lambda bucket, frame, origin: self.sent.append(frame), max_concurrent=1
        )
        ws = SimpleNamespace(broadcast_sync=self.sent.append, _notify_local_change=lambda: None)
        self.handler = P2PMasterFileEventHandler(ws)

    def names(self) -> list[str]:
        return [str(m.get("type") or m.get("name")) for m in self.sent]

    def of(self, name: str) -> list[dict[str, Any]]:
        return [m for m in self.sent if name in (m.get("type"), m.get("name"))]

    def start(self, name: str = "film.mkv", blocks: int = 4):
        """Grow a file until all its finished blocks are readable."""
        path = self.bucket / name
        path.parent.mkdir(parents=True, exist_ok=True)
        stream = open(path, "wb")
        for number in range(blocks):
            stream.write(bytes([number + 1]) * BLOCK)
            stream.flush()
            self.handler.on_modified(FileModifiedEvent(str(path)))
            if not number:
                _wait(lambda: any(c.size >= 0 for c in early_transfers()._candidates.values()))
        _wait(lambda: self.available() == (blocks - 1) * BLOCK)
        return path, stream

    def available(self) -> int:
        reads = list(self.reads._reads.values())
        return reads[0].available if reads else -1

    @property
    def read_id(self) -> str:
        return self.of("stream_open")[0]["read_id"]


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Setup]:
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    values = {
        "LOCAL_BUCKET": str(bucket),
        "REMOTE_BUCKET": "test",
        "CID": MASTER,
        "P2P_MODE": True,
        "P2P_KEY": "k" * 64,
        "SYNC_DIRECTION": "bidirectional",
        "EARLY_TRANSFER_ENABLED": True,
        "EARLY_TRANSFER_MIN_SIZE": 2 * BLOCK,
        "SERVER_EARLY_TRANSFER_ENABLED": False,
        "STABILITY_DELAY": 0.3,
    }
    for key, value in values.items():
        monkeypatch.setitem(CONFIG, key, value)
    monkeypatch.setattr(early_transfer, "POLL_INTERVAL_S", 0.05)
    monkeypatch.setattr(early_transfer, "_manager", EarlyTransfers())
    state = Setup(bucket)
    early_transfers().serve_local(state.reads)
    yield state
    early_transfers().serve_local(None)


def test_a_growing_file_is_readable_and_then_published(setup: Setup):
    path, stream = setup.start()
    assert (
        setup.reads.read_blocks(setup.read_id, bucket=str(setup.bucket), offset=0)
        == (path.read_bytes()[: 3 * BLOCK])
    )
    assert not setup.of("modified")
    stream.write(b"tail")
    stream.close()
    setup.handler.on_closed(FileClosedEvent(str(path)))
    _wait(lambda: setup.of("modified"))
    assert setup.names()[-2:] == ["stream_closed", "modified"]
    (closed,) = setup.of("stream_closed")
    assert closed["outcome"] == "committed"
    manifest = setup.reads.manifest(setup.read_id, bucket=str(setup.bucket))
    assert manifest.path == "film.mkv"
    assert manifest.sha256sum == setup.of("modified")[0]["src"]["sha256sum"]
    assert len(manifest.blocks) == 5
    assert not early_transfers()._sessions


def test_a_rename_is_announced_with_the_session(setup: Setup):
    path, stream = setup.start("a.mkv")
    target = path.rename(setup.bucket / "b.mkv")
    setup.handler.on_moved(FileMovedEvent(str(path), str(target)))
    _wait(lambda: len(setup.of("stream_open")) == 2)
    assert {frame["read_id"] for frame in setup.of("stream_open")} == {setup.read_id}
    assert setup.of("stream_open")[1]["path"] == "b.mkv"
    stream.close()
    setup.handler.on_closed(FileClosedEvent(str(target)))
    _wait(lambda: setup.of("stream_closed"))
    assert setup.of("stream_closed")[0]["path"] == "b.mkv"


def test_a_directory_rename_is_followed(setup: Setup):
    path, stream = setup.start("one/film.mkv")
    (setup.bucket / "one").rename(setup.bucket / "two")
    setup.handler.on_moved(DirMovedEvent(str(path.parent), str(setup.bucket / "two")))
    _wait(lambda: len(setup.of("stream_open")) == 2)
    assert setup.of("stream_open")[1]["path"] == "two/film.mkv"
    stream.close()


def test_a_delete_discards_the_session(setup: Setup):
    path, stream = setup.start()
    stream.close()
    path.unlink()
    setup.handler.on_deleted(FileDeletedEvent(str(path)))
    _wait(lambda: setup.of("stream_closed") and setup.of("deleted"))
    assert setup.of("stream_closed")[0]["outcome"] == "discarded"


def test_a_truncated_file_discards_the_session(setup: Setup):
    path, stream = setup.start()
    stream.truncate(0)
    _wait(lambda: setup.of("stream_closed"))
    assert setup.of("stream_closed")[0]["outcome"] == "discarded"
    stream.close()
    setup.handler.on_closed(FileClosedEvent(str(path)))
    _wait(lambda: setup.of("modified"))


def test_the_end_of_the_role_ends_the_sessions(setup: Setup):
    _path, stream = setup.start()
    early_transfers().serve_local(None)
    _wait(lambda: setup.of("stream_closed"))
    stream.close()


class TestWithoutCloseEvents:
    """macOS, Windows and the polling watcher report writes only."""

    @pytest.fixture(autouse=True)
    def _writes_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("hsync_client.sync.file_event_handler.SUPPORTS_ON_CLOSED", False)

    def test_a_growing_file_is_shared_and_published_once_stable(self, setup: Setup):
        path, stream = setup.start()
        assert not setup.of("modified")
        stream.write(b"tail")
        stream.close()
        setup.handler.on_modified(FileModifiedEvent(str(path)))
        _wait(lambda: setup.of("modified"))
        assert setup.of("stream_closed")[0]["outcome"] == "committed"
        assert len(setup.of("modified")) == 1

    def test_a_small_file_is_published_once_stable(self, setup: Setup):
        path = setup.bucket / "note.txt"
        path.write_bytes(b"half")
        setup.handler.on_modified(FileModifiedEvent(str(path)))
        assert not setup.of("modified")
        path.write_bytes(b"half and the rest")
        setup.handler.on_modified(FileModifiedEvent(str(path)))
        _wait(lambda: setup.of("modified"))
        assert setup.of("modified")[0]["src"]["size"] == path.stat().st_size
        assert not setup.of("stream_open")

    def test_a_waiting_file_is_published_under_its_new_name(self, setup: Setup):
        path = setup.bucket / "a.txt"
        path.write_bytes(b"text")
        setup.handler.on_modified(FileModifiedEvent(str(path)))
        target = path.rename(setup.bucket / "b.txt")
        early_transfers().moved(
            str(path), str(target), is_directory=False, resume=setup.handler._resume_early
        )
        _wait(lambda: setup.of("modified"))
        assert setup.of("modified")[0]["src"]["filepath"].endswith("b.txt")

    def test_a_known_file_is_announced_at_once(self, setup: Setup):
        path = setup.bucket / "note.txt"
        path.write_bytes(b"new version")
        sync_state.record_base(str(path), "0" * 64)
        setup.handler.on_modified(FileModifiedEvent(str(path)))
        assert setup.of("modified")
