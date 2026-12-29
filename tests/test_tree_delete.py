# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A directory deletion removes what the sender listed, and only that."""

import asyncio

import pytest
from hsync_common.constants import WS_MAX_MESSAGE_BYTES
from hsync_common.ignore import IgnoreMatcher, set_active_matcher
from hsync_common.models.file import File

from hsync_client.sync.event_dispatch import EventDispatchContext, apply_inbound_event
from hsync_client.sync.tree_delete import split_oversize

from .sync_owner import patch_sync
from .tree_files import listed


@pytest.fixture
def bucket(tmp_path):
    root = tmp_path / "bucket"
    (root / "d" / "sub").mkdir(parents=True)
    (root / ".hsyncignore").write_text("*.env\n")
    set_active_matcher(IgnoreMatcher(str(root)))
    yield root
    set_active_matcher(None)


def _apply(bucket, src: dict) -> None:
    with patch_sync("CONFIG", {"LOCAL_BUCKET": str(bucket)}):
        asyncio.run(apply_inbound_event({"name": "deleted", "src": src}, EventDispatchContext()))


def test_unlisted_and_ignored_files_stay_with_their_parents(bucket):
    (bucket / "d" / "seen.txt").write_text("seen")
    (bucket / "d" / ".DS_Store").write_text("x")
    files = listed(bucket, "d")
    (bucket / "d" / "sub" / "new.txt").write_text("never seen by the sender")
    (bucket / "d" / "local.env").write_text("ignored here")

    _apply(bucket, {"path": "d", "files": files})

    left = sorted(p.relative_to(bucket).as_posix() for p in (bucket / "d").rglob("*"))
    assert left == ["d/.DS_Store", "d/local.env", "d/sub", "d/sub/new.txt"]


def test_a_newer_file_than_the_listed_one_stays(bucket):
    (bucket / "d" / "a.txt").write_text("old")
    files = listed(bucket, "d")
    (bucket / "d" / "a.txt").write_text("newer")

    _apply(bucket, {"path": "d", "files": files})

    assert (bucket / "d" / "a.txt").read_text() == "newer"


@pytest.mark.parametrize(
    "src",
    [{"path": "d"}, {"path": "d", "files": "all"}, {"path": "d", "files": [{"filepath": "x"}]}],
    ids=["missing", "not-a-list", "outside-the-directory"],
)
def test_a_deletion_without_a_valid_list_is_refused(bucket, src):
    (bucket / "d" / "a.txt").write_text("x")

    _apply(bucket, src)

    assert (bucket / "d" / "a.txt").exists()


def test_a_list_too_large_for_one_message_sends_the_first_files_alone():
    entries = []
    for index in range(20_000):
        entry = File(f"d/{index:06d}-{'n' * 80}")
        entry.sha256sum = "0" * 64
        entries.append(entry)

    sent_first, rest = split_oversize(entries)

    assert sent_first and rest
    assert sent_first + rest == entries
    assert len(rest) * 180 < WS_MAX_MESSAGE_BYTES


def test_the_watcher_lists_the_folded_files(tmp_path):
    from unittest.mock import patch

    from hsync_client.sync.file_event_handler import BaseFileEventHandler

    sent = []

    class Handler(BaseFileEventHandler):
        def _broadcast_event(self, event, src_abs_path=None, dst_abs_path=None):
            sent.append(event.to_dict())

    config = {"LOCAL_BUCKET": str(tmp_path), "REMOTE_BUCKET": "test", "CID": "c" * 21}
    version = ("a" * 64, None)
    with (
        patch_sync("CONFIG", config),
        patch.object(BaseFileEventHandler, "_on_deleted"),
        patch("hsync_client.sync.tree_delete.last_known_version", return_value=version),
    ):
        handler = Handler()
        handler._deletes.add(str(tmp_path / "d" / "a.txt"), False)
        handler._deletes.add(str(tmp_path / "d"), True)
        handler._deletes.flush_now()

    assert [e["src"] for e in sent] == [
        {
            "path": "d",
            "permissions": None,
            "recursive": True,
            "files": [{"filepath": "d/a.txt", "sha256sum": "a" * 64}],
        }
    ]
