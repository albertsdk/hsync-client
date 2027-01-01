# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A folder that lost its root or marker never lets a cycle delete anything.

Two safety layers (ADR-0015, ADR-0025) meet here:

* a tracked folder without ``.hsyncfolder`` is *unavailable*: no cycle, no
  re-anchoring, no merge-base loss;
* the mass-deletion guard's outgoing side stops a cycle in which too many of the
  folder's files vanished, or the folder is empty, instead of sending those
  deletions to the other devices.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from hsync_common.constants import HSYNCFOLDER_FILENAME
from hsync_common.models.file import File
from hsync_common.models.tombstone import tombstone_key
from hsync_common.protocol.events import UiEventName

from hsync_client.state import sync_state, tombstones
from hsync_client.state.backend import reset_bucket_folder_cache, resolve_bucket_folder
from hsync_client.sync.cycle import sync
from tests.sync_owner import patch_sync

_CID = "PeerL1234567890ABCDEF"


def _cfg(bucket: Path, **extra: Any) -> dict[str, Any]:
    return {"LOCAL_BUCKET": str(bucket), "CID": _CID, **extra}


def _track(bucket: Path, name: str, cfg: dict[str, Any]) -> None:
    """Record the merge base of a file the user then removes."""
    path = bucket / name
    path.write_bytes(b"content")
    info = File.get(str(path))
    assert info is not None
    with patch("hsync_client.state.backend.CONFIG", cfg):
        sync_state.record_base(str(path), info.sha256sum or "ab" * 32)
    path.unlink()


def _cleanup() -> None:
    for module in (sync_state, tombstones):
        module._registry.clear()
    sync_state.flush()
    reset_bucket_folder_cache()


@pytest.fixture(autouse=True)
def _isolated_state():
    """No store, cache entry or marker decision crosses a test boundary."""
    _cleanup()
    yield
    _cleanup()


def _run_sync(cfg: dict[str, Any], *, events: list[tuple[str, dict]]) -> tuple[Any, MagicMock]:
    """Run one cycle with the network, warning channel and edges stubbed out."""
    record = MagicMock()

    async def _run() -> Any:
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
            patch_sync("get_files_remote", return_value=[]),
            patch_sync("get_tombstones_remote", return_value={}),
            patch_sync("push_tombstones_remote"),
            patch_sync("get_dirs_remote", return_value=None),
            patch_sync("emit_folder_size"),
            patch_sync("_cycle_preflight"),
            patch_sync("_cleanup_partial_files"),
            patch_sync("ensure_hsynckeep_files"),
            patch_sync("emit_warning"),
            patch_sync("emit_warning_cleared"),
            patch_sync(
                "emit_event",
                side_effect=lambda name, **kw: events.append((name, kw)),
            ),
            patch("hsync_client.state.tombstones.record_deletions_by_key", record),
            patch("hsync_client.state.tombstones.flush"),
        ):
            return await sync()

    return asyncio.run(_run()), record


class TestUnavailableFolder:
    def test_a_missing_root_aborts_without_creating_it(self, tmp_path):
        bucket = tmp_path / "drive"
        events: list[tuple[str, dict]] = []
        _cleanup()

        result, _record = _run_sync(_cfg(bucket), events=events)

        assert result.folder_unavailable is True
        assert result.completed is False
        assert not bucket.exists(), "a missing root must never be re-created"
        assert UiEventName.sync_failed in [name for name, _ in events]
        _cleanup()

    def test_a_tracked_folder_losing_its_marker_aborts_and_is_not_reanchored(self, tmp_path):
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket)
        _track(bucket, "a.txt", cfg)

        events: list[tuple[str, dict]] = []
        # Resolve once first: the process memoizes that resolution, so the cycle
        # must re-read the marker on disk instead of trusting the cache.
        with patch("hsync_client.state.backend.CONFIG", cfg):
            assert resolve_bucket_folder(str(bucket)) is not None
        (bucket / HSYNCFOLDER_FILENAME).unlink()

        result, record = _run_sync(cfg, events=events)

        assert result.folder_unavailable is True
        assert result.completed is False
        assert not (bucket / HSYNCFOLDER_FILENAME).exists(), "no re-anchoring into an empty mount"
        record.assert_not_called()
        with patch("hsync_client.state.backend.CONFIG", cfg):
            assert list(sync_state.iter_merge_bases()), "merge bases survive"
        _cleanup()


class TestOutgoingDeletionGuard:
    def test_an_emptied_folder_aborts_before_anything_changes(self, tmp_path):
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket)
        _track(bucket, "a.txt", cfg)

        events: list[tuple[str, dict]] = []
        result, record = _run_sync(cfg, events=events)

        assert result.guard_tripped is True
        # The cycle still closes (readiness, completion event) but changes nothing.
        assert result.completed is True
        assert result.applied == 0
        assert result.folder_unavailable is False
        record.assert_not_called()
        paused = [payload for name, payload in events if name == UiEventName.sync_paused]
        assert paused and paused[0]["side"] == "remote"
        (complete,) = [payload for name, payload in events if name == UiEventName.sync_complete]
        assert complete["guard_tripped"] is True
        with patch("hsync_client.state.backend.CONFIG", cfg):
            assert list(sync_state.iter_merge_bases()), (
                "the bases stay, so the next cycle re-evaluates"
            )
        _cleanup()

    def test_a_partial_offline_removal_still_converges(self, tmp_path):
        """A partial removal under the limits is the user's own."""
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket, MASS_DELETE_THRESHOLD=2)
        _track(bucket, "a.txt", cfg)
        (bucket / "keep.txt").write_bytes(b"keep")
        info = File.get(str(bucket / "keep.txt"))
        assert info is not None
        with patch("hsync_client.state.backend.CONFIG", cfg):
            sync_state.record_base(str(bucket / "keep.txt"), info.sha256sum or "ab" * 32)

        events: list[tuple[str, dict]] = []
        result, record = _run_sync(cfg, events=events)

        assert result.guard_tripped is False
        record.assert_called_once()
        assert [name for name, _ in events if name == UiEventName.sync_paused] == []
        _cleanup()

    def test_a_partial_offline_removal_at_the_limit_is_held(self, tmp_path):
        """The limits judge the removals this device would send."""
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket, MASS_DELETE_THRESHOLD=1)
        _track(bucket, "a.txt", cfg)
        (bucket / "keep.txt").write_bytes(b"keep")
        info = File.get(str(bucket / "keep.txt"))
        assert info is not None
        with patch("hsync_client.state.backend.CONFIG", cfg):
            sync_state.record_base(str(bucket / "keep.txt"), info.sha256sum or "ab" * 32)

        events: list[tuple[str, dict]] = []
        result, record = _run_sync(cfg, events=events)

        assert result.guard_tripped is True
        record.assert_not_called()
        assert [data["side"] for name, data in events if name == UiEventName.sync_paused] == [
            "remote"
        ]
        _cleanup()

    def test_a_disabled_guard_mints_the_markers(self, tmp_path):
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket, MASS_DELETE_GUARD=False)
        _track(bucket, "a.txt", cfg)

        events: list[tuple[str, dict]] = []
        result, record = _run_sync(cfg, events=events)

        assert result.guard_tripped is False
        record.assert_called_once()
        assert [name for name, _ in events if name == UiEventName.sync_paused] == []
        _cleanup()

    def test_keep_never_mints_even_when_the_folder_is_empty(self, tmp_path):
        bucket = tmp_path / "drive"
        bucket.mkdir()
        cfg = _cfg(bucket, DELETION_POLICY="keep")
        _track(bucket, "a.txt", cfg)

        events: list[tuple[str, dict]] = []
        result, record = _run_sync(cfg, events=events)

        assert result.guard_tripped is False
        record.assert_not_called()
        assert [name for name, _ in events if name == UiEventName.sync_paused] == []
        _cleanup()


def test_the_fixture_tracks_the_key_the_scan_reports(tmp_path):
    """Sanity: the tracked key is the one the scan would delete."""
    bucket = tmp_path / "drive"
    bucket.mkdir()
    cfg = _cfg(bucket)
    _track(bucket, "a.txt", cfg)
    with patch("hsync_client.state.backend.CONFIG", cfg):
        keys = {key for key, _hash, _clock in sync_state.iter_merge_bases()}
    assert keys == {tombstone_key("a.txt")}
    _cleanup()
