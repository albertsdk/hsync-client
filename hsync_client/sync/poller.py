# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
# Contributors: 2026 Stefan Hirshi

"""Bounded adaptive poller for mounts whose native watcher is incomplete.

On a filesystem whose native watcher sees only this host's writes (network/FUSE
mounts, ``FsProfile.realtime_complete`` False) a periodic full resync is the
only recovery for remote changes. This module supplements the watcher with a
bounded poller that spends its per-tick directory budget where changes actually
happen: a per-directory exponentially-decayed activity score ranks the frontier,
hot directories are polled often and cold ones back off up to the resync
interval. It emits the same watchdog events into the existing handler, so the
two-stage dedup and the content-identity cache are reused unchanged.

Consumers: ``hsync_client.sync.watcher.WatcherManager`` (creates it for an incomplete
source; the handler feeds activity via ``note_change``).
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable

from loguru import logger as log
from watchdog.events import (
    DirCreatedEvent,
    DirDeletedEvent,
    DirModifiedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileSystemEvent,
)

from hsync_client.config.constants import (
    ACTIVITY_EVENT_WEIGHT,
    ACTIVITY_HALF_LIFE_S,
    ACTIVITY_MAX_ENTRIES,
    ACTIVITY_TTL_S,
    POLL_BUDGET_HDD,
    POLL_BUDGET_NVME,
    POLL_BUDGET_SSD,
    POLL_MAX_DIRS_PER_TICK,
    POLL_MIN_INTERVAL_S,
    POLL_TICK_INTERVAL_S,
    RESYNC_DEFAULT,
)

__all__ = ["ActivityTracker", "AdaptivePoller", "poll_budget_for_storage"]

_Snapshot = dict[str, tuple[int, int, bool]]  # name -> (mtime_ns, size, is_dir)

_STORAGE_BUDGETS = {
    "hdd": POLL_BUDGET_HDD,
    "ssd": POLL_BUDGET_SSD,
    "nvme": POLL_BUDGET_NVME,
}


def poll_budget_for_storage(storage_type: object) -> int:
    """Return the per-tick directory budget for a storage class.

    ``storage_type`` is an ``autotune.StorageType`` (or its string value); a
    rotational disk takes fewer directories per tick than an SSD/NVMe, and an
    unknown class uses the default.
    """
    name = getattr(storage_type, "value", str(storage_type))
    return _STORAGE_BUDGETS.get(str(name), POLL_MAX_DIRS_PER_TICK)


class ActivityTracker:
    """Per-directory change activity with exponential decay.

    Each entry stores ``(score, last_ts)``; the live score is ``score`` shifted
    right by the number of whole half-lives since ``last_ts`` (lazy decay, so a
    quiet directory costs nothing). A change adds ``weight``. The map is bounded
    by ``max_entries`` and by ``ttl_s``.
    """

    def __init__(
        self,
        *,
        half_life_s: float = ACTIVITY_HALF_LIFE_S,
        weight: int = ACTIVITY_EVENT_WEIGHT,
        ttl_s: float = ACTIVITY_TTL_S,
        max_entries: int = ACTIVITY_MAX_ENTRIES,
    ) -> None:
        self._half_life = half_life_s
        self._weight = weight
        self._ttl = ttl_s
        self._max = max_entries
        self._lock = threading.Lock()
        self._entries: dict[str, tuple[int, float]] = {}

    @staticmethod
    def _decayed(score: int, last_ts: float, now: float, half_life: float) -> tuple[int, float]:
        if score <= 0 or half_life <= 0:
            return 0, last_ts
        halvings = int((now - last_ts) / half_life)
        if halvings <= 0:
            return score, last_ts
        return score >> halvings, last_ts + halvings * half_life

    def score(self, path: str, now: float | None = None) -> int:
        """Return the current decayed score for *path* (0 when unknown/expired)."""
        now = time.monotonic() if now is None else now
        with self._lock:
            entry = self._entries.get(path)
            if entry is None:
                return 0
            score, last_ts = self._decayed(entry[0], entry[1], now, self._half_life)
            if score <= 0 or now - last_ts > self._ttl:
                self._entries.pop(path, None)
                return 0
            self._entries[path] = (score, last_ts)
            return score

    def bump(self, path: str, now: float | None = None) -> None:
        """Record a change under *path* (raises its activity)."""
        now = time.monotonic() if now is None else now
        with self._lock:
            entry = self._entries.get(path)
            base = self._decayed(entry[0], entry[1], now, self._half_life)[0] if entry else 0
            self._entries[path] = (base + self._weight, now)
            self._evict(now)

    def _evict(self, now: float) -> None:
        if len(self._entries) <= self._max:
            return
        for path in [
            p
            for p, (s, ts) in self._entries.items()
            if now - ts > self._ttl or self._decayed(s, ts, now, self._half_life)[0] <= 0
        ]:
            self._entries.pop(path, None)
        while len(self._entries) > self._max:
            lowest = min(
                self._entries,
                key=lambda p: self._decayed(*self._entries[p], now, self._half_life)[0],
            )
            self._entries.pop(lowest, None)


class AdaptivePoller:
    """Polls a directory tree on a scored, bounded schedule.

    The frontier is every directory under *root* that ``scope_allows`` accepts
    (the ignore-aware watch scope). Each tick polls the most-overdue, highest
    scored directories up to ``budget``, diffs their ``os.scandir`` snapshot and
    dispatches the resulting watchdog events to *handler*.
    """

    def __init__(
        self,
        root: str,
        handler: object,
        *,
        scope_allows: Callable[[str], bool],
        tracker: ActivityTracker | None = None,
        tick_interval: float = POLL_TICK_INTERVAL_S,
        min_interval: float = POLL_MIN_INTERVAL_S,
        max_interval: float = float(RESYNC_DEFAULT),
        budget: int = POLL_MAX_DIRS_PER_TICK,
    ) -> None:
        self._root = root
        self._handler = handler
        self._scope_allows = scope_allows
        self._tracker = tracker if tracker is not None else ActivityTracker()
        self._tick_interval = tick_interval
        self._min_interval = min_interval
        self._max_interval = max_interval
        self._budget = budget
        self._lock = threading.Lock()
        self._snapshots: dict[str, _Snapshot] = {}
        self._last_poll: dict[str, float] = {}
        self._timer: threading.Timer | None = None
        self._stopped = False

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Seed the baseline snapshot and schedule the first tick."""
        self.seed()
        self._schedule(self._tick_interval)

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            timer = self._timer
            self._timer = None
        if timer is not None:
            timer.cancel()

    def note_change(self, path: str) -> None:
        """Record activity for *path* (fed by the event handler)."""
        self._tracker.bump(path)

    def seed(self) -> None:
        """Populate the baseline snapshots without emitting events."""
        now = time.monotonic()
        for dirpath, dirnames, _files in os.walk(self._root):
            dirnames[:] = [d for d in dirnames if self._scope_allows(os.path.join(dirpath, d))]
            try:
                snapshot = self._snapshot(dirpath)
            except OSError:
                continue
            with self._lock:
                self._snapshots[dirpath] = snapshot
                self._last_poll[dirpath] = now

    # -- scheduling ----------------------------------------------------------

    def _interval(self, score: int) -> float:
        """Polling interval for a directory of the given activity score."""
        if score <= 0:
            return self._max_interval
        interval = self._max_interval / (1.0 + score / ACTIVITY_EVENT_WEIGHT)
        return max(self._min_interval, min(self._max_interval, interval))

    def _schedule(self, delay: float) -> None:
        with self._lock:
            if self._stopped:
                return
            self._timer = threading.Timer(delay, self._tick)
            self._timer.daemon = True
            self._timer.start()

    def _tick(self) -> None:
        try:
            self.poll_once()
        except Exception as exc:  # polls must never kill the loop
            log.debug(f"adaptive poller tick failed: {exc}")
        finally:
            self._schedule(self._tick_interval)

    def poll_once(self, now: float | None = None) -> None:
        """Poll up to ``budget`` of the most-overdue, highest-scored directories."""
        now = time.monotonic() if now is None else now
        with self._lock:
            if self._stopped:
                return
            directories = list(self._snapshots)
        due = [
            d
            for d in directories
            if now - self._last_poll.get(d, 0.0) >= self._interval(self._tracker.score(d, now))
        ]
        due.sort(key=lambda d: self._tracker.score(d, now), reverse=True)
        for directory in due[: self._budget]:
            self._poll_dir(directory, now)

    # -- scanning ------------------------------------------------------------

    @staticmethod
    def _snapshot(dirpath: str) -> _Snapshot:
        snapshot: _Snapshot = {}
        with os.scandir(dirpath) as it:
            for entry in it:
                try:
                    stat = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                snapshot[entry.name] = (stat.st_mtime_ns, stat.st_size, entry.is_dir())
        return snapshot

    def _poll_dir(self, dirpath: str, now: float) -> None:
        try:
            new = self._snapshot(dirpath)
        except OSError:
            # The directory vanished: its parent's diff reports the deletion.
            return
        with self._lock:
            old = self._snapshots.get(dirpath, {})
            self._snapshots[dirpath] = new
            self._last_poll[dirpath] = now
        changed = False
        for name, stat in new.items():
            if name not in old:
                changed = True
                child = os.path.join(dirpath, name)
                self._emit(child, stat[2], created=True)
                if stat[2]:
                    self._register_dir(child, now)
            elif old[name] != stat:
                changed = True
                self._emit(os.path.join(dirpath, name), stat[2], created=False)
        for name, stat in old.items():
            if name not in new:
                changed = True
                child = os.path.join(dirpath, name)
                self._emit(child, stat[2], deleted=True)
                if stat[2]:
                    self._unregister_dir(child)
        if changed:
            self._tracker.bump(dirpath, now)

    def _register_dir(self, path: str, now: float) -> None:
        try:
            snapshot = self._snapshot(path)
        except OSError:
            return
        with self._lock:
            self._snapshots[path] = snapshot
            self._last_poll[path] = now

    def _unregister_dir(self, path: str) -> None:
        prefix = path + os.sep
        with self._lock:
            for known in [p for p in self._snapshots if p == path or p.startswith(prefix)]:
                self._snapshots.pop(known, None)
                self._last_poll.pop(known, None)

    # -- event emission ------------------------------------------------------

    def _emit(
        self, path: str, is_dir: bool, *, created: bool = False, deleted: bool = False
    ) -> None:
        try:
            event: FileSystemEvent
            if deleted:
                event = (DirDeletedEvent if is_dir else FileDeletedEvent)(path)
            elif created:
                event = (DirCreatedEvent if is_dir else FileCreatedEvent)(path)
            else:
                event = (DirModifiedEvent if is_dir else FileModifiedEvent)(path)
            self._handler.dispatch(event)  # type: ignore[attr-defined]
        except Exception as exc:  # a dispatch failure must not stop the poller
            log.debug(f"adaptive poller dispatch failed for '{path}': {exc}")
