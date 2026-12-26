# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""What a device applied for a peer is never sent back, however late it is seen."""

import hashlib
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from watchdog.events import (
    DirDeletedEvent,
    DirMovedEvent,
    FileDeletedEvent,
    FileMovedEvent,
)

from hsync_client.config.model import CONFIG
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.remote.websocket import REMOTE_DISPATCH_CTX, RemoteFileEventHandler
from hsync_client.state import sync_state
from hsync_client.sync import inbound_echo
from hsync_client.sync.event_dispatch import EventDispatchContext, apply_inbound_event
from hsync_client.sync.inbound_echo import InboundEchoes

PEER = "o" * 21
SELF = "m" * 21


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def bucket(tmp_path):
    folder = tmp_path / "bucket"
    folder.mkdir()
    CONFIG.update(
        {
            "LOCAL_BUCKET": str(folder),
            "REMOTE_BUCKET": "t",
            "CID": SELF,
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
            "FILTER_PATH": None,
        }
    )
    return folder


@pytest.fixture
def remote(bucket):
    """A server-mode watcher that lists the events and the uploads it sends."""
    handler = RemoteFileEventHandler(MagicMock(), MagicMock())
    handler.sent = []
    handler.uploaded = []
    handler._broadcast_event = lambda event, **_kw: handler.sent.append(event.to_dict())
    handler._on_file_ready = lambda file, path, *_a, **_kw: handler.uploaded.append(path)
    return handler


def _track(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    sync_state.merge_and_record(str(path), _sha(data), {PEER: 1})
    return path


async def _apply(handler, event: dict) -> None:
    from dataclasses import replace

    ctx: EventDispatchContext = replace(REMOTE_DISPATCH_CTX, echoes=handler.echoes)
    await apply_inbound_event({"cid": PEER, **event}, ctx)


async def test_a_late_rename_echo_is_not_sent_back(bucket, remote):
    src = _track(bucket / "log", b"1")
    dst = bucket / "log.1"
    await _apply(
        remote, {"name": "renamed", "src": {"filepath": "log"}, "dst": {"filepath": "log.1"}}
    )
    src.write_bytes(b"2")

    remote.on_moved(FileMovedEvent(str(src), str(dst)))

    assert dst.read_bytes() == b"1"
    assert (remote.sent, remote.uploaded) == ([], [])


async def test_a_late_delete_echo_is_not_sent_back_but_the_next_deletion_is(bucket, remote):
    target = _track(bucket / "a", b"1")
    await _apply(remote, {"name": "deleted", "src": {"filepath": "a"}})
    assert not target.exists()

    remote.on_deleted(FileDeletedEvent(str(target)))
    remote._deletes.flush_now()
    assert remote.sent == []

    remote.on_deleted(FileDeletedEvent(str(target)))
    remote._deletes.flush_now()
    assert [event["name"] for event in remote.sent] == ["deleted"]


async def test_the_echoes_of_a_folder_cover_its_files(bucket, remote):
    _track(bucket / "d" / "a", b"1")
    _track(bucket / "e" / "a", b"1")
    await _apply(remote, {"name": "deleted", "src": {"path": "d"}})
    await _apply(remote, {"name": "renamed", "src": {"path": "e"}, "dst": {"path": "f"}})

    remote.on_deleted(FileDeletedEvent(str(bucket / "d" / "a")))
    remote.on_deleted(DirDeletedEvent(str(bucket / "d")))
    remote.on_moved(DirMovedEvent(str(bucket / "e"), str(bucket / "f")))
    remote.on_moved(FileMovedEvent(str(bucket / "e" / "a"), str(bucket / "f" / "a")))
    remote._deletes.flush_now()

    assert (remote.sent, remote.uploaded) == ([], [])


def test_a_local_deletion_names_the_version_it_removed(bucket, remote):
    target = _track(bucket / "a", b"1")
    target.unlink()

    remote.on_deleted(FileDeletedEvent(str(target)))
    remote._deletes.flush_now()

    (event,) = remote.sent
    assert event["src"]["sha256sum"] == _sha(b"1")
    assert event["src"]["version"]["vclock"] == {PEER: 1}


def test_a_move_over_a_shared_file_is_a_deletion_and_an_upload(bucket, remote):
    src = _track(bucket / "log", b"new")
    dst = _track(bucket / "log.1", b"old")
    src.replace(dst)

    remote.on_moved(FileMovedEvent(str(src), str(dst)))
    remote._deletes.flush_now()

    assert [(event["name"], event["src"]["filepath"]) for event in remote.sent] == [
        ("deleted", "log")
    ]
    assert remote.uploaded == [str(dst)]


def test_a_plain_rename_is_sent_as_a_rename(bucket, remote):
    src = _track(bucket / "a", b"1")
    src.rename(bucket / "b")

    remote.on_moved(FileMovedEvent(str(src), str(bucket / "b")))

    assert [event["name"] for event in remote.sent] == ["renamed"]
    assert remote.uploaded == []


def test_the_files_of_a_renamed_folder_are_sent_as_renames(bucket, remote):
    _track(bucket / "d" / "a", b"1")
    (bucket / "d").rename(bucket / "e")

    remote.on_moved(DirMovedEvent(str(bucket / "d"), str(bucket / "e")))
    remote.on_moved(FileMovedEvent(str(bucket / "d" / "a"), str(bucket / "e" / "a")))

    assert [event["name"] for event in remote.sent] == ["renamed", "renamed"]
    assert remote.uploaded == []


def test_a_slave_move_over_a_shared_file_is_a_deletion_and_an_upload(bucket):
    slave = P2PSlaveFileEventHandler("host", 9753)
    src = _track(bucket / "log", b"new")
    dst = _track(bucket / "log.1", b"old")
    src.replace(dst)

    with (
        patch.object(slave, "_rename_on_master") as rename,
        patch.object(slave, "_delete_on_master") as delete,
        patch.object(slave, "_start_upload") as upload,
    ):
        slave.on_moved(FileMovedEvent(str(src), str(dst)))
        slave._deletes.flush_now()
        slave.wait_pending(5)

    rename.assert_not_called()
    delete.assert_called_once_with(str(src), False)
    assert upload.call_args.args[0].filepath == str(dst)


def test_a_slave_consumes_an_echo_seen_while_receiving(bucket):
    """The mark hides the event; the record must not hide the next deletion."""
    slave = P2PSlaveFileEventHandler("host", 9753)
    path = str(bucket / "a")
    slave.echoes.record_delete(path, is_directory=False)
    slave.mark_receiving(path)

    slave.on_deleted(FileDeletedEvent(path))

    assert not slave.echoes.is_delete_echo(path)


def test_a_file_echo_expires():
    echoes = InboundEchoes()
    with patch.object(inbound_echo, "time", return_value=1000.0):
        echoes.record_delete("/b/a", is_directory=False)
    with patch.object(inbound_echo, "time", return_value=1061.0):
        assert not echoes.is_delete_echo("/b/a")


def test_a_shared_name_prefix_is_not_an_echo():
    echoes = InboundEchoes()
    echoes.record_delete("/b/dir", is_directory=True)
    echoes.record_rename("/b/x", "/b/y", is_directory=True)

    assert not echoes.is_delete_echo("/b/dir-2")
    assert not echoes.is_rename_echo("/b/x-1", "/b/y-1")
    assert echoes.is_delete_echo("/b/dir/a")
    assert echoes.is_rename_echo("/b/x/a", "/b/y/a")
