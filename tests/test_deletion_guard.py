# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The mass-deletion limits apply to every batch, in both directions."""

from unittest.mock import patch

import pytest
from hsync_common.models.tombstone import tombstone_key

from hsync_client.state import sync_state
from hsync_client.sync import deletion_guard
from hsync_client.sync.deletion_live import live_batch_held_for
from hsync_client.sync.deletions import (
    _guard_incoming,
    mint_missing_base_deletions,
    without_held_copies,
)

from .sync_owner import patch_sync


@pytest.fixture
def config(tmp_path):
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    values = {
        "LOCAL_BUCKET": str(bucket),
        "CID": "c" * 21,
        "MASS_DELETE_GUARD": True,
        "MASS_DELETE_THRESHOLD": 5,
        "MASS_DELETE_PERCENT": 50,
    }
    with patch("hsync_client.state.backend.CONFIG", values), patch_sync("CONFIG", values):
        yield values


def _track(config, count: int) -> list:
    """Create *count* synced files."""
    files = []
    for index in range(count):
        path = f"{config['LOCAL_BUCKET']}/f{index}.txt"
        with open(path, "w") as handle:
            handle.write(f"content {index}")
        sync_state.record_base(path, _sha(path))
        files.append(path)
    return files


def _sha(path: str) -> str:
    from hsync_common.hashing import compute_sha256

    return compute_sha256(path)


def _remove(paths: list) -> None:
    import os

    for path in paths:
        os.unlink(path)


def test_offline_deletions_over_the_threshold_are_held(config):
    files = _track(config, 20)
    _remove(files[:6])

    _disk, minted, verdict = mint_missing_base_deletions()

    assert (minted, verdict) == (False, "held")
    assert len(deletion_guard.held("remote")) == 6


def test_a_held_file_is_not_downloaded_back_unless_it_changed(config):
    files = _track(config, 20)
    old = _sha(files[0])
    _remove(files[:6])
    mint_missing_base_deletions()

    listing = [
        {"filepath": "f0.txt", "sha256sum": old},
        {"filepath": "f1.txt", "sha256sum": "f" * 64},
    ]

    assert [e["filepath"] for e in without_held_copies(listing)] == ["f1.txt"]


def test_the_confirmation_sends_the_held_deletions(config):
    files = _track(config, 20)
    _remove(files[:6])
    mint_missing_base_deletions()
    deletion_guard.allow_deletion_once()

    _disk, minted, verdict = mint_missing_base_deletions()

    assert (minted, verdict) == (True, None)
    assert deletion_guard.held("remote") == {}


def test_moved_files_are_not_counted(config):
    import os

    files = _track(config, 20)
    for index, path in enumerate(files[:6]):
        os.rename(path, f"{config['LOCAL_BUCKET']}/moved{index}.txt")

    assert mint_missing_base_deletions()[2] is None


def test_edited_files_are_not_counted(config):
    for path in _track(config, 6):
        with open(path, "a") as handle:
            handle.write("edited")

    assert mint_missing_base_deletions()[2] is None


def test_one_of_two_files_is_not_a_percentage_wipe(config):
    _remove(_track(config, 2)[:1])

    assert mint_missing_base_deletions()[2] is None


def test_watcher_batches_accumulate_and_stay_held(config):
    files = _track(config, 20)
    _remove(files[:7])

    assert not live_batch_held_for([(p, False) for p in files[:3]], config)
    assert live_batch_held_for([(p, False) for p in files[3:6]], config)
    assert live_batch_held_for([(files[6], False)], config)


def test_tombstoned_incoming_deletions_count(config):
    from hsync_common.models.file import File

    deletes = [File(path) for path in _track(config, 6)]

    applied, unconfirmed, held = _guard_incoming(deletes, [], 40, 34)

    assert (applied, unconfirmed, held) == ([], [], True)
    assert set(deletion_guard.held("local")) == {tombstone_key(f"f{i}.txt") for i in range(6)}


def _inbound_delete(path: str) -> None:
    import asyncio

    from hsync_client.sync.event_dispatch import EventDispatchContext, _apply_delete

    name = path.rsplit("/", 1)[1]
    asyncio.run(_apply_delete({"filepath": name, "sha256sum": _sha(path)}, EventDispatchContext()))


def test_a_burst_of_single_incoming_deletions_is_held(config):
    import os

    files = _track(config, 20)

    for path in files[:7]:
        _inbound_delete(path)

    assert [os.path.exists(path) for path in files[:7]] == [False] * 4 + [True] * 3
    assert set(deletion_guard.held("local")) == {tombstone_key(f"f{i}.txt") for i in (4, 5, 6)}


def test_an_incoming_deletion_of_an_absent_file_is_not_counted(config):
    import asyncio

    from hsync_client.sync.event_dispatch import EventDispatchContext, _apply_delete

    _track(config, 20)
    for index in range(50, 60):
        asyncio.run(_apply_delete({"filepath": f"f{index}.txt"}, EventDispatchContext()))

    assert deletion_guard.held("local") == {}


def test_a_file_reported_twice_counts_once(config):
    entries = {f"k{index}": "" for index in range(3)}

    assert not deletion_guard.live_batch_held(config, "local", entries, 100)
    assert not deletion_guard.live_batch_held(config, "local", entries, 100)


def test_a_burst_is_judged_against_the_folder_it_started_from(config):
    config["MASS_DELETE_THRESHOLD"] = 0

    for index in range(40):
        entry = {f"k{index}": ""}
        assert not deletion_guard.live_batch_held(config, "local", entry, 100 - index)
