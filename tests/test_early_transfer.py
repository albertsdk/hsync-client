# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The early-transfer sender against a live p2p master (ADR-0070)."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from hsync_common.models.file import File
from hsync_common.protocol.peer_auth import peer_bearer
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE as BLOCK
from hsync_common.stream_store import is_stream_staging
from watchdog.events import FileClosedEvent, FileMovedEvent

from hsync_client.config.model import CONFIG
from hsync_client.p2p.endpoints.streams import reset_stream_sessions, stream_sessions
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.runtime.identity import load_or_create_device_identity
from hsync_client.state import sync_state
from hsync_client.transfer import early_transfer, upload
from hsync_client.transfer.early_transfer import EarlyTransfers, early_transfers
from hsync_client.transfer.upload import upload_file

from .p2p_helpers import _P2P_KEY

CID = "TestClientX1234567890"


def _wait(condition: Callable[[], Any], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.02)


class Writer:
    """An application writing one file of distinct blocks."""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self.stream = open(path, "wb")

    def append(self, blocks: int, fill: int = 1) -> None:
        for number in range(blocks):
            self.stream.write(bytes([fill + number]) * BLOCK)
        self.stream.flush()
        early_transfers().observe(str(self.path))

    def close(self, tail: bytes = b"tail") -> None:
        self.stream.write(tail)
        self.stream.close()


class Setup:
    """The sender's bucket, the master's bucket and the requests in between."""

    def __init__(self, base: Path) -> None:
        self.local = base / "local"
        self.master = base / "master"
        self.uploads: list[str] = []
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.local.mkdir()
        self.master.mkdir()

    def start(self, name: str = "film.mkv", blocks: int = 4) -> Writer:
        """Grow a file until all its finished blocks are on the master."""
        writer = Writer(self.local / name)
        writer.append(1)
        manager = early_transfers()
        _wait(lambda: any(c.size >= 0 for c in manager._candidates.values()))
        writer.append(blocks - 1, fill=2)
        self.streamed(writer.path, blocks - 1)
        return writer

    def streamed(self, path: Path, blocks: int) -> None:
        def sent() -> bool:
            session = early_transfers()._sessions.get(str(path))
            return session is not None and len(session.digests) == blocks

        _wait(sent)

    def published(self) -> bool:
        return any(name == "transfer" and data["op"] == "upload" for name, data in self.events)

    def finish(self, path: Path) -> bool:
        file = File.get(str(path))
        assert file is not None
        return upload_file(file, from_closed=True)

    def assert_replicated(self, path: Path, *, early: bool) -> None:
        copy = self.master / path.relative_to(self.local)
        assert copy.read_bytes() == path.read_bytes()
        assert not any(is_stream_staging(p.name) for p in self.master.iterdir())
        assert bool(self.uploads) is not early
        assert sync_state.get_base_hash(str(path))


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Setup]:
    state = Setup(tmp_path)
    port = get_free_port()
    server = P2PServer(port=port)
    fingerprint = load_or_create_device_identity().cert_info.fingerprint
    values = {
        "API": {"buckets": f"http://localhost:{port}/api/v1/buckets"},
        "REMOTE_BUCKET": "test",
        "LOCAL_BUCKET": str(state.local),
        "CID": CID,
        "P2P_MODE": True,
        "P2P_KEY": _P2P_KEY,
        "REQUEST_HEADERS": {"Authorization": peer_bearer(_P2P_KEY, fingerprint)},
        "SYNC_DIRECTION": "bidirectional",
        "EARLY_TRANSFER_ENABLED": True,
        "EARLY_TRANSFER_MIN_SIZE": 2 * BLOCK,
        "SERVER_EARLY_TRANSFER_ENABLED": True,
        "STABILITY_DELAY": 0.3,
        "TRANSFER_RETRY_ATTEMPTS": 1,
        "MAX_BANDWIDTH_UPLOAD": None,
        "COMPRESSION_ENABLED": False,
    }
    for key, value in values.items():
        monkeypatch.setitem(CONFIG, key, value)
    monkeypatch.setattr(early_transfer, "POLL_INTERVAL_S", 0.05)
    monkeypatch.setattr(early_transfer, "RETRY_DELAY_S", 0.05)
    monkeypatch.setattr(early_transfer, "_manager", EarlyTransfers())
    standard = upload._upload_standard
    monkeypatch.setattr(
        upload,
        "_upload_standard",
        lambda file, *args: state.uploads.append(file.filepath) or standard(file, *args),
    )
    monkeypatch.setattr(
        "hsync_client.telemetry.progress.emit_event",
        lambda name, **data: state.events.append((str(name).rsplit(".", 1)[-1], data)),
    )
    master = {"LOCAL_BUCKET": str(state.master), "P2P_KEY": _P2P_KEY}
    server.start()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", master):
        yield state
        early_transfers().reset()
        reset_stream_sessions()
    server.stop()


def test_an_appended_file_is_published_when_it_closes(setup: Setup):
    writer = setup.start("clips/film.mkv")
    assert not (setup.master / "clips").exists()
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=True)
    uploads = [data for name, data in setup.events if name == "transfer" and data["op"] == "upload"]
    assert len(uploads) == 1


def test_a_patched_header_resends_only_its_block(setup: Setup, monkeypatch):
    writer = setup.start(blocks=5)
    offsets: list[int] = []
    send = EarlyTransfers._send
    monkeypatch.setattr(
        EarlyTransfers,
        "_send",
        staticmethod(lambda s, offset, data: offsets.append(offset) or send(s, offset, data)),
    )
    writer.stream.seek(0)
    writer.stream.write(b"index")
    writer.stream.seek(0, os.SEEK_END)
    writer.close()
    assert setup.finish(writer.path)
    assert offsets == [0, 4 * BLOCK]
    setup.assert_replicated(writer.path, early=True)


def test_a_rewritten_file_uses_the_ordinary_upload(setup: Setup):
    writer = setup.start()
    writer.stream.seek(0)
    writer.append(4, fill=100)
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=False)
    assert len({d["transfer_id"] for n, d in setup.events if d.get("op") == "upload"}) == 1


def test_a_truncated_file_uses_the_ordinary_upload(setup: Setup):
    writer = setup.start()
    writer.stream.truncate(BLOCK)
    writer.stream.seek(0, os.SEEK_END)
    _wait(lambda: not early_transfers().owns(str(writer.path)))
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=False)


def test_a_destination_written_meanwhile_is_left_to_the_ordinary_upload(setup: Setup):
    writer = setup.start()
    (setup.master / "film.mkv").write_bytes(b"someone else's")
    writer.close()
    # The commit is refused; what happens to the other version is decided by the
    # arbitration of the upload (``test_p2p_server_anti_aliasing``).
    file = File.get(str(writer.path))
    assert file is not None
    early = early_transfers()
    session = early.complete(file)
    assert session is not None
    assert early.commit(session, file, ("{}", "", 0)) is None
    assert (setup.master / "film.mkv").read_bytes() == b"someone else's"
    assert setup.finish(writer.path)
    assert setup.uploads


@pytest.mark.parametrize("stop", ["expired", "unreachable"])
def test_a_lost_session_falls_back(setup: Setup, monkeypatch, stop: str):
    writer = setup.start()
    writer.close()
    if stop == "expired":
        reset_stream_sessions()
    else:
        monkeypatch.setattr(early_transfer, "_streams_url", lambda: "http://localhost:1/x")
    assert setup.finish(writer.path)
    assert (setup.master / "film.mkv").read_bytes() == writer.path.read_bytes()
    assert setup.uploads


def test_a_receiver_restart_reopens_the_session(setup: Setup):
    writer = setup.start()
    reset_stream_sessions()
    writer.append(1, fill=50)
    setup.streamed(writer.path, 4)
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=True)


def test_a_lost_commit_answer_finds_the_file(setup: Setup, monkeypatch):
    writer = setup.start()
    writer.close()
    commit = EarlyTransfers.commit
    monkeypatch.setattr(EarlyTransfers, "commit", lambda *args: commit(*args) and None)
    assert setup.finish(writer.path)
    assert (setup.master / "film.mkv").read_bytes() == writer.path.read_bytes()
    assert setup.uploads == []


def test_a_full_disk_on_the_receiver_falls_back(setup: Setup):
    writer = setup.start()
    with patch.dict("hsync_client.p2p.endpoints.core.CONFIG", MIN_FREE_DISK_SPACE=1 << 62):
        writer.append(2, fill=20)
        _wait(lambda: not early_transfers()._sessions)
    _wait(lambda: not any(is_stream_staging(p.name) for p in setup.master.iterdir()))
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=False)


def test_a_pause_renews_the_lease(setup: Setup):
    writer = setup.start()
    early_transfers()._sessions[str(writer.path)].lease_s = 0.3
    session = next(iter(stream_sessions()._sessions.values()))
    before = session.deadline
    _wait(lambda: session.deadline > before)
    writer.close()
    assert setup.finish(writer.path)
    setup.assert_replicated(writer.path, early=True)


def test_a_periodic_sync_leaves_the_file_to_its_session(setup: Setup):
    """The session finishes by itself once the file is stable: no close is needed."""
    writer = setup.start()
    os.utime(writer.path)
    file = File.get(str(writer.path))
    assert file is not None
    assert upload_file(file)
    assert setup.uploads == []
    assert not (setup.master / "film.mkv").exists()
    writer.close()
    _wait(setup.published)
    setup.assert_replicated(writer.path, early=True)


def test_a_delete_discards_the_session(setup: Setup):
    writer = setup.start("new/film.mkv")
    writer.close()
    writer.path.unlink()
    early_transfers().deleted(str(writer.path.parent), is_directory=True)
    _wait(lambda: len(stream_sessions()) == 0)
    assert list(setup.master.iterdir()) == []
    failed = [d for n, d in setup.events if n == "transfer_failed" and d["op"] == "upload"]
    assert len(failed) == 1


def test_a_rename_keeps_the_session(setup: Setup):
    writer = setup.start("a.mkv")
    writer.close()
    target = writer.path.rename(setup.local / "b.mkv")
    resumed: list[bool] = []
    assert early_transfers().moved(
        str(writer.path), str(target), is_directory=False, resume=lambda _path: resumed.append
    )
    _wait(lambda: resumed == [True])
    assert setup.finish(target)
    setup.assert_replicated(target, early=True)
    assert not (setup.master / "a.mkv").exists()


def test_a_directory_rename_repeats_the_upload_at_the_new_path(setup: Setup):
    writer = setup.start("old/film.mkv")
    repeated: list[str] = []
    assert early_transfers().defer(str(writer.path), lambda _stable: repeated.append("old"))
    writer.path.parent.rename(setup.local / "new")
    time.sleep(0.5)  # the watcher reports it later
    assert repeated == []
    early_transfers().moved(
        str(setup.local / "old"),
        str(setup.local / "new"),
        is_directory=True,
        resume=lambda path: lambda _stable: repeated.append(path),
    )
    writer.close()
    _wait(lambda: repeated)
    assert repeated == [str(setup.local / "new/film.mkv")]


def test_a_rename_ends_the_session_of_the_file_it_replaces(setup: Setup):
    first, second = setup.start("a.mkv"), setup.start("b.mkv")
    first.close()
    second.close()
    first.path.rename(second.path)
    assert early_transfers().moved(
        str(first.path),
        str(second.path),
        is_directory=False,
        resume=lambda _path: lambda _stable: None,
    )
    _wait(lambda: len(stream_sessions()) == 1)
    assert setup.finish(second.path)
    setup.assert_replicated(second.path, early=True)


def test_a_link_in_place_of_the_file_is_not_followed(setup: Setup, tmp_path: Path):
    writer = setup.start()
    secret = tmp_path / "secret"
    secret.write_bytes(b"s" * 8 * BLOCK)
    writer.close()
    writer.path.unlink()
    writer.path.symlink_to(secret)
    _wait(lambda: not early_transfers().owns(str(writer.path)))
    _wait(lambda: len(stream_sessions()) == 0)
    assert list(setup.master.iterdir()) == []


def test_a_rename_to_an_ignored_name_discards_the_session(setup: Setup):
    writer = setup.start("a.mkv")
    writer.close()
    assert not early_transfers().moved(
        str(writer.path),
        str(setup.local / "a.mkv.part"),
        is_directory=False,
        resume=lambda _path: lambda _stable: None,
    )
    _wait(lambda: len(stream_sessions()) == 0)


@pytest.mark.parametrize(
    ("name", "config"),
    [
        ("data.sqlite", {}),
        ("film.mkv", {"SERVER_EARLY_TRANSFER_ENABLED": False}),
        ("film.mkv", {"EARLY_TRANSFER_MIN_SIZE": 100 * BLOCK}),
        ("film.mkv", {"EARLY_TRANSFER_ENABLED": False}),
        ("film.mkv", {"SYNC_DIRECTION": "download-only"}),
        ("film.mkv", {"P2P_KEY": None}),
    ],
)
def test_files_that_do_not_qualify(setup: Setup, monkeypatch, name: str, config: dict[str, Any]):
    for key, value in config.items():
        monkeypatch.setitem(CONFIG, key, value)
    writer = Writer(setup.local / name)
    writer.append(1)
    time.sleep(0.2)
    writer.append(3)
    time.sleep(0.3)
    assert not early_transfers().owns(str(writer.path))
    assert len(stream_sessions()) == 0
    writer.close()


def test_a_known_file_waits_for_the_close(setup: Setup):
    writer = Writer(setup.local / "film.mkv")
    sync_state.record_base(str(writer.path), "0" * 64)
    writer.append(1)
    time.sleep(0.2)
    writer.append(3)
    _wait(lambda: str(writer.path) in early_transfers()._declined)
    writer.close()


def test_a_file_that_changes_during_the_completion_is_retried(setup: Setup, monkeypatch):
    writer = setup.start()
    writer.close()
    correct = EarlyTransfers._correct

    def racing(self: EarlyTransfers, session: Any, file: File) -> None:
        send = self._send

        def write_then_send(*args: Any) -> float:
            with open(writer.path, "ab") as stream:
                stream.write(b"more")
            return send(*args)

        monkeypatch.setattr(self, "_send", write_then_send, raising=False)
        correct(self, session, file)

    monkeypatch.setattr(EarlyTransfers, "_correct", racing)
    later: list[File] = []
    monkeypatch.setattr(upload, "_reschedule_upload", lambda file, *args: later.append(file))
    assert setup.finish(writer.path)
    assert len(later) == 1
    assert not (setup.master / "film.mkv").exists()


class TestSlaveWatcher:
    """The watcher events of a file whose session is open."""

    @pytest.fixture
    def handler(self, setup: Setup, monkeypatch: pytest.MonkeyPatch) -> P2PSlaveFileEventHandler:
        handler = P2PSlaveFileEventHandler("localhost", 1)
        monkeypatch.setattr(
            handler, "_start_operation", lambda **kw: pytest.fail("nothing to tell the master")
        )
        return handler

    def test_the_close_reads_the_file_once(self, setup: Setup, handler, monkeypatch):
        monkeypatch.setattr("hsync_client.p2p.ws.handlers.SUPPORTS_ON_CLOSED", True)
        writer = setup.start()
        writer.close()
        reads: list[str] = []
        read = File.get_with_blocks
        monkeypatch.setattr(
            File, "get_with_blocks", lambda path, size: reads.append(path) or read(path, size)
        )
        handler.on_closed(FileClosedEvent(str(writer.path)))
        _wait(setup.published)
        assert reads == [str(writer.path)]
        setup.assert_replicated(writer.path, early=True)

    def test_a_creation_timer_waits_for_the_session(self, setup: Setup, handler):
        writer = setup.start()
        handler._handle_file_upload(str(writer.path))
        assert early_transfers().owns(str(writer.path))
        writer.close()
        _wait(setup.published)
        setup.assert_replicated(writer.path, early=True)

    def test_a_rename_is_not_sent(self, setup: Setup, handler):
        writer = setup.start("a.mkv")
        writer.close()
        target = writer.path.rename(setup.local / "b.mkv")
        handler.on_moved(FileMovedEvent(str(writer.path), str(target)))
        _wait(setup.published)
        setup.assert_replicated(target, early=True)

    def test_a_failed_session_runs_the_deferred_upload(self, setup: Setup, handler):
        writer = setup.start()
        handler._handle_file_upload(str(writer.path))
        writer.stream.truncate(BLOCK)
        writer.stream.close()
        _wait(setup.published)
        setup.assert_replicated(writer.path, early=False)
