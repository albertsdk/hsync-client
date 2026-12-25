# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso


"""A deleted link is not brought back by a device that still holds it."""

import os
import threading
from pathlib import Path

import pytest
from hsync_common.models.symlink import Symlink
from hsync_common.models.sync_action import SyncActionName
from hsync_common.models.tombstone import tombstone_key

from hsync_client.config.model import CONFIG
from hsync_client.sync.cycle import _replicate_symlinks
from hsync_client.sync.delete_coalescer import DeleteCoalescer, flush_pending_deletes
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.transfer.symlink import delete_symlink_local


@pytest.fixture
def bucket(tmp_path: Path, monkeypatch) -> Path:
    monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
    monkeypatch.setitem(CONFIG, "SYNC_DIRECTION", "bidirectional")
    (tmp_path / "target.txt").write_text("content")
    return tmp_path


def _link(bucket: Path) -> dict:
    os.symlink("target.txt", bucket / "link.txt")
    return Symlink.get(str(bucket / "link.txt")).to_dict()


def _marker(ts: int) -> dict[str, dict]:
    entry = {"sha256": None, "version_id": "v", "origin_cid": None, "ts": ts, "vclock": {"a": 2}}
    return {tombstone_key("link.txt"): entry}


def _plan(remote: list[dict], local: list[dict], tombstones: dict) -> list:
    return get_sync_actions(remote, local, p2p_mode=True, tombstones=tombstones)


@pytest.mark.parametrize(
    ("after_creation", "expected"),
    [
        (None, SyncActionName.upload_symlink),
        (-10, SyncActionName.upload_symlink),
        (0, SyncActionName.delete),
        (10, SyncActionName.delete),
    ],
)
def test_a_link_only_this_device_has(bucket, after_creation, expected):
    entry = _link(bucket)
    markers = {} if after_creation is None else _marker(entry["ctime"] + after_creation)
    (action,) = _plan([], [entry], markers)
    assert action.name is expected


def test_a_link_moved_back_with_its_directory_stays(bucket):
    # Given a link much older than its deletion, in a directory moved just now
    (bucket / "dir").mkdir()
    os.symlink("target.txt", bucket / "dir/link.txt")
    entry = Symlink.get(str(bucket / "dir/link.txt")).to_dict()
    marker = _marker(entry["ctime"] - 10)[tombstone_key("link.txt")]
    entry["ctime"] -= 100
    # When only this device has it / Then it is replicated again
    (action,) = _plan([], [entry], {tombstone_key("dir/link.txt"): marker})
    assert action.name is SyncActionName.upload_symlink


@pytest.mark.parametrize("after_creation", [None, -10, 10])
def test_a_link_only_the_peer_has_is_received(bucket, after_creation):
    entry = _link(bucket) | {"filepath": "link.txt"}
    (bucket / "link.txt").unlink()
    markers = {} if after_creation is None else _marker(entry["ctime"] + after_creation)
    (action,) = _plan([entry], [], markers)
    assert action.name is SyncActionName.download_symlink


@pytest.mark.parametrize("policy", ["propagate", "keep"])
def test_the_link_is_removed_and_its_target_is_not(bucket, monkeypatch, policy):
    monkeypatch.setattr(
        "hsync_client.sync.cycle.deletions_are_kept", lambda _config: policy == "keep"
    )
    link = Symlink.from_dict(_link(bucket), str(bucket))
    from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER

    _replicate_symlinks([], [], [link], NOOP_INVENTORY_OBSERVER)
    assert (bucket / "link.txt").is_symlink() is (policy == "keep")
    assert (bucket / "target.txt").read_text() == "content"


def test_a_link_replaced_since_the_listing_stays(bucket):
    link = Symlink.from_dict(_link(bucket), str(bucket))
    (bucket / "link.txt").unlink()
    os.symlink("other.txt", bucket / "link.txt")
    delete_symlink_local(link)
    assert os.readlink(bucket / "link.txt") == "other.txt"


def test_pending_deletes_are_processed_on_request():
    # Given a delete that waits for its coalescing window
    flushed: list[list[tuple[str, bool]]] = []
    coalescer = DeleteCoalescer(lambda: flushed.append(coalescer.drain()), window=60)
    coalescer.add("/bucket/link.txt", False)
    # When the markers are about to be served / Then it is processed at once, and once
    flush_pending_deletes()
    flush_pending_deletes()
    assert flushed == [[("/bucket/link.txt", False)]]


def test_a_flush_in_progress_is_waited_for():
    started, release, recorded = threading.Event(), threading.Event(), []

    def flush() -> None:
        coalescer.drain()
        started.set()
        release.wait(5)
        recorded.append(True)

    coalescer = DeleteCoalescer(flush, window=0)
    coalescer.add("/bucket/link.txt", False)
    assert started.wait(5)
    threading.Timer(0.1, release.set).start()
    flush_pending_deletes()
    assert recorded == [True]
