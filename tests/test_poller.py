# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the adaptive poller (ActivityTracker + AdaptivePoller)."""

import os
import time

from watchdog.events import FileSystemEventHandler

from hsync_client.sync.poller import ActivityTracker, AdaptivePoller


class _Recorder(FileSystemEventHandler):
    def __init__(self):
        self.events: list[tuple[str, str, bool]] = []

    def on_any_event(self, event):
        self.events.append((event.event_type, event.src_path, event.is_directory))


def _poller(root, recorder, *, scope_allows=lambda path: True, **kw):
    # max_interval=0 makes every directory due on each poll_once call.
    return AdaptivePoller(
        str(root), recorder, scope_allows=scope_allows, min_interval=0.0, max_interval=0.0, **kw
    )


class TestActivityTracker:
    def test_bump_raises_score(self):
        tracker = ActivityTracker(half_life_s=1000.0, weight=10)
        assert tracker.score("/a", now=0.0) == 0
        tracker.bump("/a", now=0.0)
        assert tracker.score("/a", now=0.0) == 10

    def test_decays_by_halving(self):
        tracker = ActivityTracker(half_life_s=10.0, weight=32)
        tracker.bump("/a", now=0.0)
        assert tracker.score("/a", now=0.0) == 32
        assert tracker.score("/a", now=10.0) == 16
        assert tracker.score("/a", now=20.0) == 8

    def test_expires_after_ttl(self):
        tracker = ActivityTracker(half_life_s=10.0, weight=1, ttl_s=5.0)
        tracker.bump("/a", now=0.0)
        assert tracker.score("/a", now=100.0) == 0

    def test_bounded_by_max_entries(self):
        tracker = ActivityTracker(half_life_s=1000.0, weight=1, max_entries=2)
        for i in range(10):
            tracker.bump(f"/{i}", now=0.0)
        assert len(tracker._entries) <= 2


class TestAdaptivePollerDetection:
    def test_created_file_is_dispatched(self, tmp_path):
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder)
        poller.seed()
        (tmp_path / "new.txt").write_text("x")
        poller.poll_once()
        assert ("created", str(tmp_path / "new.txt"), False) in recorder.events

    def test_modified_file_is_dispatched(self, tmp_path):
        target = tmp_path / "f.txt"
        target.write_text("a")
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder)
        poller.seed()
        target.write_text("a-longer")
        poller.poll_once()
        assert ("modified", str(target), False) in recorder.events

    def test_deleted_file_is_dispatched(self, tmp_path):
        target = tmp_path / "f.txt"
        target.write_text("a")
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder)
        poller.seed()
        target.unlink()
        poller.poll_once()
        assert ("deleted", str(target), False) in recorder.events

    def test_new_directory_and_contents_are_tracked(self, tmp_path):
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder)
        poller.seed()
        sub = tmp_path / "sub"
        sub.mkdir()
        poller.poll_once()  # sees the new dir and registers it
        (sub / "inside.txt").write_text("x")  # a later change inside it
        poller.poll_once()
        assert ("created", str(sub), True) in recorder.events
        assert ("created", str(sub / "inside.txt"), False) in recorder.events

    def test_deleted_directory_is_unregistered(self, tmp_path):
        sub = tmp_path / "sub"
        sub.mkdir()
        (sub / "x.txt").write_text("x")
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder)
        poller.seed()
        (sub / "x.txt").unlink()
        sub.rmdir()
        poller.poll_once()
        assert str(sub) not in poller._snapshots

    def test_excluded_directory_is_not_scanned(self, tmp_path):
        (tmp_path / "ignored").mkdir()
        (tmp_path / "kept").mkdir()
        recorder = _Recorder()
        poller = _poller(
            tmp_path, recorder, scope_allows=lambda path: os.path.basename(path) != "ignored"
        )
        poller.seed()
        assert str(tmp_path / "ignored") not in poller._snapshots
        assert str(tmp_path / "kept") in poller._snapshots

    def test_note_change_shortens_interval(self):
        recorder = _Recorder()
        poller = AdaptivePoller(
            "/nonexistent",
            recorder,
            scope_allows=lambda path: True,
            min_interval=2.0,
            max_interval=300.0,
        )
        cold = poller._interval(0)
        poller.note_change("/some/dir")
        poller.note_change("/some/dir")
        hot = poller._interval(poller._tracker.score("/some/dir"))
        assert cold == 300.0
        assert hot < cold

    def test_budget_limits_polls_per_tick(self, tmp_path):
        for i in range(5):
            (tmp_path / f"d{i}").mkdir()
        recorder = _Recorder()
        poller = _poller(tmp_path, recorder, budget=2)
        poller.seed()
        future = time.monotonic() + 10_000.0
        poller.poll_once(now=future)
        # Only `budget` directories were re-polled this tick.
        polled = sum(1 for d in poller._last_poll.values() if d == future)
        assert polled <= 2


class TestPollBudget:
    def test_scales_with_storage_type(self):
        from hsync_client.config.constants import POLL_MAX_DIRS_PER_TICK
        from hsync_client.net.autotune import StorageType
        from hsync_client.sync.poller import poll_budget_for_storage

        assert poll_budget_for_storage(StorageType.HDD) < poll_budget_for_storage(StorageType.SSD)
        assert poll_budget_for_storage(StorageType.SSD) < poll_budget_for_storage(StorageType.NVME)
        # Accepts the raw string value too; unknown → default.
        assert poll_budget_for_storage("ssd") == poll_budget_for_storage(StorageType.SSD)
        assert poll_budget_for_storage("unknown") == POLL_MAX_DIRS_PER_TICK
