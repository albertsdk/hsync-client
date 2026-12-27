# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""``--subdir`` scopes what a device sends, lists and deletes.

The inbound live events are covered by ``test_event_dispatch_subdir_filter.py``.
"""

import json
from http.client import HTTPConnection
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.tombstone import tombstone_key
from watchdog.events import (
    DirMovedEvent,
    FileClosedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileMovedEvent,
    FileSystemEvent,
    FileSystemEventHandler,
)

from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.ws.handlers import P2PMasterFileEventHandler, P2PSlaveFileEventHandler
from hsync_client.remote.websocket import RemoteFileEventHandler
from hsync_client.runtime.errors import BucketMissingError
from hsync_client.state import sync_state
from hsync_client.sync.deletions import plan_offline_deletions
from hsync_client.sync.file_event_handler import SubdirScopedEventHandler
from hsync_client.sync.listings import DiskSnapshot, _retain_merge_bases, get_files_remote
from tests.sync_owner import patch_sync


class _Recorder(SubdirScopedEventHandler):
    def __init__(self) -> None:
        self.seen: list[tuple[str, str, str]] = []

    def on_any_event(self, event: FileSystemEvent) -> None:
        self.seen.append((event.event_type, str(event.src_path), str(event.dest_path)))


def _dispatch(root: Path, event: FileSystemEvent, subdir: str | None = "docs"):
    handler = _Recorder()
    config = {"LOCAL_BUCKET": str(root), "FILTER_PATH": subdir}
    with (
        patch("hsync_client.sync.file_event_handler.CONFIG", config),
        patch("hsync_client.sync.paths.CONFIG", config),
    ):
        handler.dispatch(event)
    return handler.seen


class TestLocalEvents:
    @pytest.mark.parametrize("cls", [FileCreatedEvent, FileClosedEvent, FileDeletedEvent])
    def test_only_the_scope_reaches_the_handler(self, tmp_path, cls):
        inside = str(tmp_path / "docs" / "a.txt")
        assert _dispatch(tmp_path, cls(inside)) == [(cls.event_type, inside, "")]
        assert _dispatch(tmp_path, cls(str(tmp_path / "docs2" / "a.txt"))) == []
        assert _dispatch(tmp_path, cls(str(tmp_path / "a.txt"))) == []

    @pytest.mark.parametrize("cls", [FileMovedEvent, DirMovedEvent])
    def test_a_move_across_the_boundary_keeps_the_half_in_scope(self, tmp_path, cls):
        inside, other = str(tmp_path / "docs" / "a"), str(tmp_path / "docs" / "b")
        outside, elsewhere = str(tmp_path / "x"), str(tmp_path / "y")

        assert _dispatch(tmp_path, cls(inside, other)) == [("moved", inside, other)]
        assert _dispatch(tmp_path, cls(inside, outside)) == [("moved", inside, "")]
        assert _dispatch(tmp_path, cls(outside, inside)) == [("moved", "", inside)]
        assert _dispatch(tmp_path, cls(outside, elsewhere)) == []

    def test_without_subdir_every_event_passes(self, tmp_path):
        event = FileCreatedEvent(str(tmp_path / "a.txt"))
        assert len(_dispatch(tmp_path, event, subdir=None)) == 1

    def test_the_senders_are_scoped_and_the_hub_is_not(self):
        """The p2p master serves the whole folder to every device of the group."""
        assert issubclass(RemoteFileEventHandler, SubdirScopedEventHandler)
        assert issubclass(P2PSlaveFileEventHandler, SubdirScopedEventHandler)
        assert P2PMasterFileEventHandler.dispatch is FileSystemEventHandler.dispatch


def _response(status: int, body: object = None) -> MagicMock:
    response = MagicMock(status_code=status)
    response.json.return_value = body
    return response


class TestRemoteListing:
    def _list(self, tmp_path, *responses):
        config = {
            "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
            "LOCAL_BUCKET": str(tmp_path),
            "REMOTE_BUCKET": "testbucket",
            "FILTER_PATH": "docs",
            "REQUEST_HEADERS": {},
        }
        with (
            patch_sync("CONFIG", config),
            patch_sync("remote_get", side_effect=responses) as get,
        ):
            return get_files_remote(), get

    def test_a_subdir_the_server_lacks_is_empty(self, tmp_path):
        files, get = self._list(tmp_path, _response(404), _response(200, []))

        assert files == []
        assert get.call_args.args[0].endswith("/testbucket/dirs")

    def test_a_missing_bucket_is_still_reported(self, tmp_path):
        with pytest.raises(BucketMissingError):
            self._list(tmp_path, _response(404), _response(404))

    def test_a_peer_that_filters_loosely_cannot_widen_the_scope(self, tmp_path):
        listing = [{"filepath": p, "mtime": 1} for p in ("docs/a", "docs2/b", "link")]

        files, _get = self._list(tmp_path, _response(200, listing))

        assert [entry["filepath"] for entry in files] == ["docs/a"]

    def test_the_p2p_master_lists_only_the_subdir(self, tmp_path):
        from hsync_client.config.model import CONFIG
        from hsync_client.p2p.server import P2PServer

        for rel in ("docs/a.txt", "docs2/b.txt"):
            (tmp_path / rel).parent.mkdir()
            (tmp_path / rel).write_bytes(b"x")
        (tmp_path / "link").symlink_to("docs/a.txt")
        port = get_free_port()
        with patch.dict(
            CONFIG,
            {"LOCAL_BUCKET": str(tmp_path), "REMOTE_BUCKET": "test", "P2P_KEY": None},
        ):
            server = P2PServer(port=port)
            server.start()
            try:
                conn = HTTPConnection("localhost", port, timeout=5)
                conn.request("GET", "/api/v1/buckets/test/files?path=docs")
                body = json.loads(conn.getresponse().read())
                conn.close()
            finally:
                server.stop()

        assert [entry["filepath"] for entry in body] == ["docs/a.txt"]


@pytest.mark.parametrize(("subdir", "calls"), [("docs", 0), (None, 1)])
def test_a_scoped_cycle_keeps_the_history_a_full_run_needs(tmp_path, subdir, calls):
    """Forgetting an out-of-scope deletion would download the file back later."""
    config = {"LOCAL_BUCKET": str(tmp_path), "FILTER_PATH": subdir}
    with patch_sync("CONFIG", config), patch.object(sync_state, "retain") as retain:
        _retain_merge_bases([], DiskSnapshot([], []))
    assert retain.call_count == calls


def test_offline_deletions_stay_in_scope(tmp_path):
    """A path outside the scope is not this run's to delete; a link has no hash."""
    config = {"LOCAL_BUCKET": str(tmp_path), "CID": "A" * 21, "FILTER_PATH": "docs"}
    bases = [(tombstone_key(rel), "a" * 64, {"A" * 21: 1}) for rel in ("docs/a", "docs/l", "x")]
    remote = [{"filepath": "docs/a", "sha256sum": "a" * 64}, {"filepath": "docs/l"}]
    with (
        patch_sync("CONFIG", config),
        patch.object(sync_state, "iter_merge_bases", side_effect=lambda: iter(bases)),
    ):
        scoped = plan_offline_deletions(remote)
        serving = plan_offline_deletions()

    assert [key for key, *_ in scoped.entries] == [
        tombstone_key("docs/a"),
        tombstone_key("docs/l"),
    ]
    assert len(serving.entries) == 3
