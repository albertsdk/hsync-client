# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The version of a renamed file follows it, and the vacated path starts over."""

import hashlib
from pathlib import Path
from unittest.mock import patch

import pytest
from hsync_common.models.version import VClockOrder, compare_vclocks, confirmed_hash

from hsync_client.state import sync_state, tombstones
from hsync_client.state.lineage import (
    confirm_rename,
    last_known_version,
    record_deletions,
    record_dir_rename,
    record_rename,
)

PEER = "o" * 21
SELF = "m" * 21


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def bucket(tmp_path):
    with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path), "CID": SELF}):
        yield tmp_path


def _track(path: Path, data: bytes, clock: int = 1) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    sync_state.merge_and_record(str(path), _sha(data), {PEER: clock})
    return path


def _entry(relpath: str):
    return sync_state.get_sync_state_store().get(relpath)


@pytest.mark.parametrize("confirmed", [True, False])
def test_a_rename_carries_the_version_and_marks_the_old_path(bucket, confirmed):
    src = _track(bucket / "a", b"v1")
    src.rename(bucket / "b")

    assert record_rename(str(src), str(bucket / "b"), confirmed=confirmed)

    assert _entry("a") is None
    assert tombstones.marker_vclock("a") == {PEER: 1, SELF: 1}
    assert _entry("b")["vclock"] == {PEER: 1}
    assert _entry("b")["base_hash"] == _sha(b"v1")
    # Until the other side moved its copy, what it holds at the new path is unknown.
    assert confirmed_hash(_entry("b")) == (_sha(b"v1") if confirmed else None)


@pytest.mark.parametrize(
    "order", [(True, False), (False, True)], ids=["peer-first", "watcher-first"]
)
def test_two_reports_of_one_rename_agree(bucket, order):
    """The P2P master sees a peer's rename in its endpoint and in its watcher."""
    src = _track(bucket / "a", b"v1")
    src.rename(bucket / "b")

    for confirmed in order:
        assert record_rename(str(src), str(bucket / "b"), confirmed=confirmed)

    assert _entry("b")["vclock"] == {PEER: 1}
    assert confirmed_hash(_entry("b")) == _sha(b"v1")
    assert _entry("a") is None


def test_a_move_over_a_shared_file_is_refused_and_records_nothing(bucket):
    src = _track(bucket / "log", b"new")
    dst = _track(bucket / "log.1", b"old")
    src.replace(dst)

    assert not record_rename(str(src), str(dst), confirmed=False)

    assert _entry("log")["base_hash"] == _sha(b"new")
    assert _entry("log.1")["base_hash"] == _sha(b"old")
    assert tombstones.get_payload() == {}


def test_a_late_report_leaves_the_file_recreated_at_the_old_path_alone(bucket):
    src = _track(bucket / "log", b"first")
    src.rename(bucket / "log.1")
    _track(src, b"second", clock=2)

    assert record_rename(str(src), str(bucket / "log.1"), confirmed=False)

    assert _entry("log")["base_hash"] == _sha(b"second")
    assert tombstones.marker_vclock("log") is None


def test_a_rename_onto_a_deleted_name_supersedes_its_marker(bucket):
    old = _track(bucket / "b", b"old", clock=7)
    old.unlink()
    record_deletions([str(old)])
    src = _track(bucket / "a", b"v1")
    src.rename(old)

    record_rename(str(src), str(old), confirmed=False)

    assert _entry("b")["vclock"] == {PEER: 7, SELF: 2}
    assert tombstones.marker_vclock("b") is None


@pytest.mark.parametrize("folder", [False, True], ids=["file", "folder"])
@pytest.mark.parametrize("confirmed", [True, False])
def test_a_rename_undone_beats_the_marker_of_an_offline_device(bucket, confirmed, folder):
    """A device that saw only the first rename must not prove the file deleted."""
    here, there = ("d", "e") if folder else ("a", "b")
    old = bucket / (f"{here}/f" if folder else here)
    record = record_dir_rename if folder else record_rename
    _track(old, b"v1")
    rel = str(old.relative_to(bucket))
    for src, dst in ((here, there), (there, here)):
        (bucket / src).rename(bucket / dst)
        record(str(bucket / src), str(bucket / dst), confirmed=confirmed)

    offline_marker = {PEER: 1, "z" * 21: 1}
    vclock = _entry(rel)["vclock"]
    assert compare_vclocks(offline_marker, vclock) is VClockOrder.concurrent
    assert confirmed_hash(_entry(rel)) == (_sha(b"v1") if confirmed else None)
    assert tombstones.marker_vclock(rel) is None


def test_a_confirmed_rename_takes_the_clock_of_the_same_content_only(bucket):
    for name in ("a", "b"):
        _track(bucket / name, name.encode())
        (bucket / name).rename(bucket / f"{name}2")
        record_rename(str(bucket / name), str(bucket / f"{name}2"), confirmed=False)

    confirm_rename(str(bucket / "a2"), (_sha(b"a"), {"h" * 21: 3}))
    confirm_rename(str(bucket / "b2"), (_sha(b"other"), {"h" * 21: 3}))

    assert _entry("a2")["vclock"] == {PEER: 1, "h" * 21: 3}
    assert confirmed_hash(_entry("a2")) == _sha(b"a")
    assert _entry("b2")["vclock"] == {PEER: 1}
    assert confirmed_hash(_entry("b2")) is None


def test_a_folder_rename_carries_every_file(bucket):
    _track(bucket / "d" / "a", b"1")
    _track(bucket / "d" / "sub" / "b", b"2")
    (bucket / "d").rename(bucket / "e")

    record_dir_rename(str(bucket / "d"), str(bucket / "e"), confirmed=False)

    assert _entry("e/a")["base_hash"] == _sha(b"1")
    assert _entry("e/sub/b")["base_hash"] == _sha(b"2")
    assert _entry("d/a") is None
    assert tombstones.marker_vclock("d/sub/b") == {PEER: 1, SELF: 1}


def test_a_deletion_is_still_named_after_its_record_is_gone(bucket):
    target = _track(bucket / "a", b"v1")
    digest, version = last_known_version(str(target))
    assert (digest, version["vclock"]) == (_sha(b"v1"), {PEER: 1})

    target.unlink()
    record_deletions([str(target)])

    digest, version = last_known_version(str(target))
    assert (digest, version["vclock"]) == (_sha(b"v1"), {PEER: 1, SELF: 1})
    assert last_known_version(str(bucket / "unknown")) == (None, None)


def test_tracked_only_skips_an_unknown_path(bucket):
    record_deletions([str(bucket / "unknown")], tracked_only=True)

    assert tombstones.get_payload() == {}
