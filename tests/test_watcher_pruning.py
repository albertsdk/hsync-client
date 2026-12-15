# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for watcher directory pruning: an excluded directory costs no watch.

The watcher must not spend an inotify watch (nor a poll scan) on a directory the
ignore rules exclude, because its events are dropped downstream anyway.
"""

import os
import sys
import time

import pytest
from watchdog.events import FileSystemEventHandler

from hsync_client.sync.watcher import _filtered_scandir, _watch_scope_allows

_HAS_INOTIFY = sys.platform.startswith("linux")


@pytest.fixture
def ignoring_matcher(tmp_path):
    """Activate a matcher that ignores ``ignored/`` for the test's duration."""
    from hsync_common.ignore import IgnoreMatcher, get_active_matcher, set_active_matcher

    (tmp_path / ".hsyncignore").write_text("ignored/\n")
    previous = get_active_matcher()
    set_active_matcher(IgnoreMatcher(str(tmp_path)))
    try:
        yield
    finally:
        set_active_matcher(previous)


def test_excluded_dir_is_not_allowed(ignoring_matcher, tmp_path):
    assert not _watch_scope_allows(str(tmp_path / "ignored"))
    assert _watch_scope_allows(str(tmp_path / "kept"))


def test_scope_allows_everything_without_a_matcher(tmp_path):
    assert _watch_scope_allows(str(tmp_path / "any"))


def test_slash_qualified_pattern_is_not_pruned(tmp_path):
    """A slash-qualified directory pattern is not applied to a directory by the
    sync scan (`iter_bucket_entries` prunes by basename), so the watcher must not
    drop that directory's watch either — the watched set tracks the synced set."""
    from hsync_common.ignore import IgnoreMatcher, get_active_matcher, set_active_matcher

    (tmp_path / ".hsyncignore").write_text("sub/bin/\n")
    (tmp_path / "sub" / "bin").mkdir(parents=True)
    previous = get_active_matcher()
    set_active_matcher(IgnoreMatcher(str(tmp_path)))
    try:
        assert _watch_scope_allows(str(tmp_path / "sub" / "bin"))
    finally:
        set_active_matcher(previous)


def test_filtered_scandir_omits_excluded_dirs(ignoring_matcher, tmp_path):
    (tmp_path / "ignored").mkdir()
    (tmp_path / "kept").mkdir()
    (tmp_path / "file.txt").write_text("x")

    names = {entry.name for entry in _filtered_scandir(str(tmp_path))}
    assert "ignored" not in names
    assert {"kept", "file.txt"} <= names


class _NoopHandler(FileSystemEventHandler):
    pass


def _watched_paths(manager) -> set[str]:
    """Collect the paths the manager's inotify emitter currently watches."""
    paths: set[str] = set()
    observer = manager._observer
    if observer is None:
        return paths
    for emitter in list(getattr(observer, "_emitters", ())):
        group = getattr(emitter, "_inotify", None)
        if group is None:
            continue
        for raw in list(getattr(group, "_active_callbacks_by_path", {})):
            paths.add(os.fsdecode(raw))
    return paths


@pytest.mark.skipif(not _HAS_INOTIFY, reason="inotify-only behaviour")
def test_excluded_dir_gets_no_inotify_watch(ignoring_matcher, tmp_path):
    from hsync_client.sync.watcher import WatcherManager

    (tmp_path / "kept").mkdir()
    (tmp_path / "ignored").mkdir()
    (tmp_path / "ignored" / "deep").mkdir()

    manager = WatcherManager(str(tmp_path))
    manager.start(_NoopHandler())
    kept = str(tmp_path / "kept")
    try:
        deadline = time.monotonic() + 5.0
        seen_ignored: list[str] = []
        while time.monotonic() < deadline:
            watched = _watched_paths(manager)
            seen_ignored += [p for p in watched if "ignored" in p]
            if kept in watched:
                break
            time.sleep(0.05)
        assert kept in _watched_paths(manager), "the included directory must be watched"
        assert not seen_ignored, f"excluded directories were watched: {seen_ignored}"
    finally:
        manager.stop()
