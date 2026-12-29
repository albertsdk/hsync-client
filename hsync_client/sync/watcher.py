# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""File-watcher lifecycle with graceful degradation between inotify and polling.

The client watches the local bucket with watchdog. On Linux the default backend
is inotify, which is subject to two per-user kernel limits
(``fs.inotify.max_user_instances``, ``fs.inotify.max_user_watches``) plus the
generic file-descriptor limit (``RLIMIT_NOFILE``). This module centralises the
watcher lifecycle so that:

* a limit hit at startup downgrades the watcher to a :class:`PollingObserver`
  (which needs no inotify resources) instead of aborting realtime sync;
* a limit hit while running (adding a watch for a newly created directory) is
  detected inline, the single watch is skipped (periodic RESYNC reconciles it),
  and the downgrade to polling is performed at a safe point by a supervisor
  thread — the watchdog event-dispatch thread is never mutated mid-flight;
* while degraded, the supervisor periodically probes whether inotify is
  available again and restores it transparently;
* a backend swap is adopted only while the manager is still running: an
  observer built while ``stop()`` lands mid-build is torn down instead, so no
  live watcher can outlive ``stop()``.

The manager records every scheduled ``(handler, path, recursive)`` triple so a
backend swap (downgrade or upgrade) can replay the full watch set onto a fresh
observer without introspecting watchdog internals.
"""

from __future__ import annotations

import contextlib
import errno
import os
import sys
import threading
from collections.abc import Iterator
from enum import StrEnum
from typing import Any

from hsync_common.fs_profile import FsProfile, profile_for
from hsync_common.ignore import should_skip
from loguru import logger as log
from watchdog.events import (
    DirAttribEvent,
    DirCreatedEvent,
    DirDeletedEvent,
    DirModifiedEvent,
    DirMovedEvent,
    FileAttribEvent,
    FileClosedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from hsync_client.sync.known_files import TracksKnownFiles
from hsync_client.telemetry.events import (
    WarningReason,
    WarningSource,
    emit_warning,
    emit_warning_cleared,
)

# ``watchdog.observers.Observer`` is the platform-native observer: InotifyObserver
# on Linux, WindowsApiObserver / FSEventsObserver / KqueueObserver elsewhere.
# Only the Linux inotify observer accepts ``generate_full_events``.
_HAS_INOTIFY = sys.platform == "linux"

# Per-watch event filter for the inotify backend: every class maps to the
# kernel mask bits its handler consumes, EXCEPT FileOpenedEvent and
# FileClosedNoWriteEvent (deliberately omitted). A pure read — the P2P
# master's own HTTP downloads above all — opens and closes bucket files
# without writing, and the default mask would parse, queue and dispatch tens
# of thousands of those no-op events per burst, flooding the watcher thread
# and stalling the real events behind them (measured: ~7x more events parsed,
# ~6x slower dispatch with downloads running). FileClosedEvent (IN_CLOSE_WRITE)
# stays: it is the file-ready signal after a save. The polling backend is
# unaffected (no filter passed).
#
# FileAttribEvent/DirAttribEvent matter since watchdog 7: a chmod or a touch
# (IN_ATTRIB) is reported as a dedicated ``attrib`` event, not as
# FileModifiedEvent. ``queue_event`` drops any event that matches no filter
# class, so omitting them silently discards every chmod/touch before the
# handler sees it. IN_ATTRIB stays in the *kernel mask* because the
# DirModifiedEvent/FileModifiedEvent entries already request it in watchdog's
# ``get_event_mask_from_filter``; the Attrib entries only widen the
# queue-side filter. The handler routes ``on_attrib`` to ``on_modified``.
_INOTIFY_EVENT_FILTER: tuple[type[Any], ...] = (
    DirAttribEvent,
    DirCreatedEvent,
    DirDeletedEvent,
    DirModifiedEvent,
    DirMovedEvent,
    FileAttribEvent,
    FileClosedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
)

from hsync_client.config.constants import (
    WATCHER_DOWNGRADE_DELAY_S,
    WATCHER_UPGRADE_BACKOFF_FACTOR,
    WATCHER_UPGRADE_PROBE_INITIAL_S,
    WATCHER_UPGRADE_PROBE_MAX_S,
    ActionLabel,
)
from hsync_client.runtime.errors import WatcherStartError
from hsync_client.utils.resources import warn_if_inotify_watch_limit_low, warn_if_open_fds_high


class WatcherLimit(StrEnum):
    """The resource limit a watchdog ``OSError`` was classified as."""

    INOTIFY_INSTANCES = "inotify_instances"
    INOTIFY_WATCHES = "inotify_watches"
    FD_EXHAUSTION = "fd_exhaustion"


# The cost of the polling fallback, appended to every degradation message so the
# log line and the structured warning cannot drift.
_POLLING_COST = "(higher CPU usage, up to ~1 s event latency)."

# The structured cause behind each classified limit: the log line keeps the
# platform hint, while this is what a front-end localizes for the user.
_WATCHER_REASON: dict[WatcherLimit, WarningReason] = {
    WatcherLimit.INOTIFY_INSTANCES: WarningReason.inotify_instances,
    WatcherLimit.INOTIFY_WATCHES: WarningReason.inotify_watches_exceeded,
    WatcherLimit.FD_EXHAUSTION: WarningReason.fd_exhaustion,
}


_WATCHER_LIMIT_HINTS: dict[WatcherLimit, str] = {
    WatcherLimit.INOTIFY_INSTANCES: (
        "inotify instance limit reached (fs.inotify.max_user_instances): too many "
        "watchers are running on this machine. Raise the limit (e.g. "
        "`sudo sysctl fs.inotify.max_user_instances=512`) or stop other "
        "watcher-heavy applications."
    ),
    WatcherLimit.INOTIFY_WATCHES: (
        "inotify watch limit reached (fs.inotify.max_user_watches): the watched "
        "tree needs one inotify watch per sub-directory and the per-user limit "
        "is exhausted. Raise the limit (e.g. "
        "`sudo sysctl fs.inotify.max_user_watches=1048576`)."
    ),
    WatcherLimit.FD_EXHAUSTION: (
        "file-descriptor limit reached (RLIMIT_NOFILE / fs.file-max): the process "
        "has too many open file descriptors. Raise the limit (e.g. `ulimit -n 4096`) "
        "or reduce concurrent connections/transfers."
    ),
}


def watcher_oserror_class(exc: BaseException) -> WatcherLimit | None:
    """Classify a watchdog ``OSError`` into a :class:`WatcherLimit`, or ``None``.

    watchdog's inotify backend rewrites the two inotify-limit failures as
    ``OSError(errno.EMFILE, "inotify instance limit reached")`` and
    ``OSError(errno.ENOSPC, "inotify watch limit reached")``; a generic
    descriptor exhaustion surfaces as a plain ``EMFILE``/``ENFILE`` without the
    ``inotify`` marker. Anything else is ``None`` so the caller keeps its
    generic handling.
    """

    if not isinstance(exc, OSError):
        return None
    detail = str(exc).lower()
    if exc.errno == errno.EMFILE and "inotify" in detail:
        return WatcherLimit.INOTIFY_INSTANCES
    if exc.errno == errno.ENOSPC and "inotify" in detail:
        return WatcherLimit.INOTIFY_WATCHES
    if exc.errno in (errno.EMFILE, errno.ENFILE):
        return WatcherLimit.FD_EXHAUSTION
    return None


def _watch_scope_allows(path: str) -> bool:
    """Return whether *path* should be watched/scanned (ignore rules decide).

    The ignore decision is the sync scan's own (the matcher resolves *path*
    against the bucket root), so the watched set tracks the synced set.
    """
    return not should_skip(path, is_dir=True)


def _filtered_scandir(directory: str | None = None) -> Iterator[os.DirEntry]:
    """``os.scandir`` for the polling backend that omits excluded directories."""
    for entry in os.scandir(directory):
        if entry.is_dir(follow_symlinks=False) and not _watch_scope_allows(entry.path):
            continue
        yield entry


def _pruning_emitter_class() -> type:
    """Build the inotify emitter class that prunes excluded directories.

    watchdog's inotify emitter installs one watch per sub-directory while it
    walks the tree; swapping its emitter for one whose watch group skips
    excluded subtrees keeps a big ignored directory from consuming inotify
    watches at add time. An in-tree rename into an ignored path can retain the
    moved watches until the next backend swap (extra watches only, never a
    missed synced path). Private watchdog API (``InotifyWatchGroup._add_all_callbacks``):
    pinned version + contract tests. Built lazily, Linux only.
    """
    from watchdog.observers.inotify import InotifyFullEmitter, InotifyWatchGroup

    class _PruningWatchGroup(InotifyWatchGroup):
        def _add_all_callbacks(self, path: bytes) -> None:
            # Every add path routes through here: startup (_activate), the
            # queue-overflow rebuild (on_queue_overflow) and new/moved-in
            # directories (on_event). The watched root is always kept.
            if path != self.path and not _watch_scope_allows(os.fsdecode(path)):
                return
            is_dir = os.path.isdir(path)
            self._add_callback(path)
            if is_dir and self.is_recursive:
                for root, dirnames, _ in os.walk(path, followlinks=self.follow_symlink):
                    dirnames[:] = [
                        name
                        for name in dirnames
                        if _watch_scope_allows(os.fsdecode(os.path.join(root, name)))
                    ]
                    for dirname in dirnames:
                        full_path = os.path.join(root, dirname)
                        if not self.follow_symlink and os.path.islink(full_path):
                            continue
                        self._add_callback(full_path)

    class _PruningInotifyEmitter(InotifyFullEmitter):
        def on_thread_start(self) -> None:
            path = os.fsencode(self.watch.path)
            event_mask = self.get_event_mask_from_filter()
            self._inotify = _PruningWatchGroup(
                self._inotify_fd,
                path,
                is_recursive=self.watch.is_recursive,
                event_mask=event_mask,
                follow_symlink=self.watch.follow_symlink,
            )

    return _PruningInotifyEmitter


class WatcherManager:
    """Owns the active watchdog observer and its backend (inotify vs polling)."""

    def __init__(self, watch_path: str, *, recursive: bool = True) -> None:
        self._watch_path = watch_path
        self._recursive = recursive
        self._lock = threading.RLock()
        # Ordered (handler, path, recursive) registrations; the replay source for
        # every backend swap. Snapshot under _lock when a swap reads it.
        self._registrations: list[tuple[Any, str, bool]] = []
        self._observer: Any | None = None
        self._backend: str = "inotify"  # "inotify" | "polling"
        self._pending_downgrade = False
        self._probe_interval = WATCHER_UPGRADE_PROBE_INITIAL_S
        self._supervisor: threading.Timer | None = None
        self._stopped = False
        # Adaptive poller, created only on a mount whose native watcher cannot
        # observe every change (see ``_log_event_source``).
        self._poller: Any | None = None
        # Limit class behind the pending downgrade, so the polling fallback can
        # report its real cause (the startup path knows its own) instead of a
        # generic one.
        self._last_limit: WatcherLimit | None = None

    # -- public API ----------------------------------------------------------

    @property
    def backend(self) -> str:
        """Active backend label: ``"inotify"`` or ``"polling"``.

        Read by the event handler to adapt propagation: the polling fallback
        has no close-write event, so file content must be propagated from
        ``on_created``/``on_modified`` there instead of ``on_closed``.
        """
        with self._lock:
            return self._backend

    def note_change(self, path: str) -> None:
        """Record activity for *path* (fed by the event handler to the poller)."""
        poller = self._poller
        if poller is not None:
            poller.note_change(path)

    def start(self, handler: Any) -> None:
        """Register the root watch and start the best available backend."""
        with self._lock:
            self._registrations.append((handler, self._watch_path, self._recursive))
        # Before the observer starts: later arrivals reach it as events.
        if isinstance(handler, TracksKnownFiles):
            handler.known.seed(self._watch_path)

        warn_if_open_fds_high()
        profile = self._log_event_source()
        if profile is not None and not profile.realtime_complete:
            from hsync_client.net.autotune import detect_storage_type
            from hsync_client.sync.poller import AdaptivePoller, poll_budget_for_storage

            poll_budget = poll_budget_for_storage(detect_storage_type(self._watch_path))
            self._poller = AdaptivePoller(
                self._watch_path, handler, scope_allows=_watch_scope_allows, budget=poll_budget
            )
            self._poller.start()
        budget = warn_if_inotify_watch_limit_low(self._watch_path)
        if budget is not None and budget.exhausted:
            # The tree alone needs more watches than this user may hold, so the
            # inotify start is guaranteed to fail: it would partial-watch the
            # tree and then degrade, leaving shadow watches behind. Go straight
            # to polling (the check above already reported cause and remedy);
            # the supervisor still probes inotify, which succeeds once the
            # limit is raised.
            try:
                observer = self._build_and_start("polling")
            except OSError as poll_exc:
                log.error(
                    f"{ActionLabel.WATCHER_ERROR} cannot start the file watcher for "
                    f"'{self._watch_path}': "
                    f"{_WATCHER_LIMIT_HINTS[WatcherLimit.INOTIFY_WATCHES]}"
                )
                raise WatcherStartError(
                    _WATCHER_LIMIT_HINTS[WatcherLimit.INOTIFY_WATCHES],
                    original=poll_exc,
                ) from poll_exc
            with self._lock:
                self._observer = observer
                self._backend = "polling"
            self._schedule_supervisor(self._probe_interval)
            return

        try:
            observer = self._build_and_start("inotify")
            with self._lock:
                self._observer = observer
                self._backend = "inotify"
            # The observer starts inside _build_and_start, so a
            # schedule_directory() arrival before the assignment only gets
            # recorded: it is replayed on the next backend swap and periodic
            # RESYNC reconciles the gap.
            return
        except OSError as exc:
            kind = watcher_oserror_class(exc)
            if kind is None:
                raise
            original = exc

        # Downgrade to polling: it needs no inotify resources and also works
        # under descriptor pressure (scandir opens/closes directory FDs
        # transiently instead of holding them).
        try:
            observer = self._build_and_start("polling")
            with self._lock:
                self._observer = observer
                self._backend = "polling"
        except OSError as poll_exc:
            log.error(
                f"{ActionLabel.WATCHER_ERROR} cannot start the file watcher for "
                f"'{self._watch_path}': {_WATCHER_LIMIT_HINTS[kind]}"
            )
            raise WatcherStartError(_WATCHER_LIMIT_HINTS[kind], original=original) from poll_exc

        self._log_degraded(kind)
        self._schedule_supervisor(self._probe_interval)

    def schedule_directory(self, handler: Any, path: str) -> None:
        """Watch a newly created directory, degrading gracefully on a limit.

        On an inotify limit the new directory's realtime watch is skipped (its
        contents are reconciled by periodic RESYNC) and a full downgrade to
        polling is scheduled at a safe point. A non-watcher ``OSError``
        propagates unchanged.
        """
        with self._lock:
            self._registrations.append((handler, path, True))
            observer = self._observer
            backend = self._backend
        if observer is None:
            # No observer adopted yet (startup window): the registration stays
            # recorded and is replayed on the next backend swap.
            return
        # NOTE: this call can race a concurrent supervisor swap (the old
        # observer is replaced, then stopped): a schedule landing on the
        # dying observer leaves a shadow watch whose events are lost — the
        # registration recorded above is replayed on the next swap and
        # periodic RESYNC reconciles any gap.
        try:
            event_filter = _INOTIFY_EVENT_FILTER if backend == "inotify" else None
            observer.schedule(handler, path, recursive=True, event_filter=event_filter)
        except OSError as exc:
            kind = watcher_oserror_class(exc)
            if kind is None:
                raise
            label = (
                ActionLabel.FD_EXHAUSTED
                if kind is WatcherLimit.FD_EXHAUSTION
                else ActionLabel.WATCHER_FALLBACK
            )
            log.warning(
                f"{label} cannot watch new directory '{path}' in realtime: "
                f"{_WATCHER_LIMIT_HINTS[kind]} Periodic resync (RESYNC) will "
                f"reconcile it. Switching the whole watcher to polling."
            )
            self._request_downgrade(kind)

    def stop(self) -> None:
        """Stop the observer and the supervisor (idempotent)."""
        with self._lock:
            self._stopped = True
            supervisor = self._supervisor
            self._supervisor = None
            observer = self._observer
            self._observer = None
            poller = self._poller
            self._poller = None
        if supervisor is not None:
            supervisor.cancel()
        if poller is not None:
            poller.stop()
        if observer is not None:
            self._safe_stop(observer)

    @staticmethod
    def _safe_stop(observer: Any) -> None:
        """Stop and join *observer*, swallowing teardown errors (idempotent)."""
        with contextlib.suppress(Exception):
            observer.stop()
            observer.join(timeout=2.0)

    # -- observer building ---------------------------------------------------

    def _build_and_start(self, backend: str) -> Any:
        observer = self._new_observer(backend)
        with self._lock:
            registrations = list(self._registrations)
        event_filter = _INOTIFY_EVENT_FILTER if backend == "inotify" else None
        for handler, path, recursive in registrations:
            observer.schedule(handler, path, recursive=recursive, event_filter=event_filter)
        observer.start()
        return observer

    @staticmethod
    def _new_observer(backend: str) -> Any:
        if backend == "inotify":
            from watchdog.observers import Observer

            if not _HAS_INOTIFY:
                # Off Linux ``Observer`` is the platform-native watcher
                # (WindowsApiObserver, FSEventsObserver or kqueue), whose
                # ``__init__`` has no ``generate_full_events`` parameter:
                # passing it raises TypeError and aborts the watcher start
                # (the OSError fallback in ``start`` does not catch TypeError).
                return Observer()

            # generate_full_events: report moves whose other end lies outside
            # the watched tree as move events with an empty source/destination
            # instead of collapsing them into create/delete events. The handler
            # relies on this to distinguish a file moved into the synced tree
            # from outside (atomic publishers, drag & drop, mv — must be
            # propagated; a plain IN_CREATE must not, because on inotify it
            # fires while the file is still being written) and a file moved
            # out of it (must be propagated as a delete).
            # watchdog's ObserverType Protocol (watchdog/observers/__init__.py)
            # predates generate_full_events, so the kwarg is invisible to mypy;
            # the runtime inotify Observer accepts it (see InotifyObserver).
            #
            # The per-watch event filter (see ``_INOTIFY_EVENT_FILTER``, passed
            # at ``schedule`` time) trims IN_OPEN/IN_CLOSE_NOWRITE from the
            # kernel mask: those read-side events are never sync-relevant but
            # would otherwise flood the watcher thread during bursts (every
            # download the master serves opens and closes a bucket file).
            observer = Observer(generate_full_events=True)  # type: ignore[call-arg]
            # Excluded directories must not consume inotify watches: swap in the
            # pruning emitter (the emitter is what walks the tree).
            observer._emitter_class = _pruning_emitter_class()
            return observer
        from watchdog.observers.polling import PollingObserverVFS

        # A filtered scandir drops excluded directories from every poll scan.
        return PollingObserverVFS(os.stat, _filtered_scandir)

    # -- supervisor ----------------------------------------------------------

    def _request_downgrade(self, kind: WatcherLimit) -> None:
        with self._lock:
            self._pending_downgrade = True
            self._last_limit = kind
        self._schedule_supervisor(WATCHER_DOWNGRADE_DELAY_S)

    def _schedule_supervisor(self, delay: float) -> None:
        with self._lock:
            if self._stopped:
                return
            if self._supervisor is not None:
                self._supervisor.cancel()
            self._supervisor = threading.Timer(delay, self._supervise)
            self._supervisor.daemon = True
            self._supervisor.start()

    def _supervise(self) -> None:
        """One supervisor tick: perform a pending downgrade, else probe upgrade."""
        downgraded = False
        try:
            if self._backend == "inotify" and self._pending_downgrade:
                self._downgrade()
                downgraded = True
            if not downgraded and self._backend == "polling":
                self._try_upgrade()
        finally:
            with self._lock:
                active = (self._backend == "polling") or self._pending_downgrade
                stopped = self._stopped
            if active and not stopped:
                self._schedule_supervisor(self._probe_interval)

    def _grow_probe_interval(self) -> None:
        """Grow the probe/retry cadence, capped at the maximum interval.

        Supervisor-thread only: applied to both failed upgrade probes and
        failed downgrade retries so a permanently exhausted machine never
        logs or retries at a fixed rate.
        """
        self._probe_interval = min(
            self._probe_interval * WATCHER_UPGRADE_BACKOFF_FACTOR,
            WATCHER_UPGRADE_PROBE_MAX_S,
        )

    def _downgrade(self) -> None:
        """Swap the running inotify observer for a polling one (safe point)."""
        old = self._observer
        try:
            fallback = self._build_and_start("polling")
        except OSError as exc:
            # Polling could not start either (e.g. true descriptor exhaustion):
            # keep the running inotify observer and retry via the supervisor
            # at the next (grown) cadence.
            log.error(
                f"{ActionLabel.WATCHER_ERROR} could not start the polling fallback "
                f"for '{self._watch_path}': {exc}"
            )
            self._grow_probe_interval()
            return
        with self._lock:
            if self._stopped:
                # stop() completed while the fallback was being built (the
                # build walks the whole tree and takes real time): tear the
                # fresh observer down instead of resurrecting a watcher
                # nobody owns anymore.
                self._safe_stop(fallback)
                return
            self._observer = fallback
            self._backend = "polling"
            self._pending_downgrade = False
            self._probe_interval = WATCHER_UPGRADE_PROBE_INITIAL_S
            cause = self._last_limit
            self._last_limit = None
        if old is not None:
            self._safe_stop(old)
        log.warning(
            f"{ActionLabel.WATCHER_FALLBACK} file watcher switched to PollingObserver "
            f"for '{self._watch_path}' {_POLLING_COST}"
        )
        emit_warning(
            f"File watcher degraded to polling for '{self._watch_path}' {_POLLING_COST}",
            source=WarningSource.watcher,
            reason=(
                _WATCHER_REASON[cause] if cause is not None else WarningReason.polling_fallback
            ),
            path=self._watch_path,
        )

    def _try_upgrade(self) -> None:
        """Probe whether inotify is available again and, if so, restore it."""
        old = self._observer
        try:
            candidate = self._build_and_start("inotify")
        except OSError as exc:
            log.debug(f"inotify upgrade probe failed (limits still exhausted): {exc}")
            self._grow_probe_interval()
            return
        with self._lock:
            if self._stopped:
                # stop() completed while the candidate was being built: never
                # adopt a live observer after a stop.
                self._safe_stop(candidate)
                return
            self._observer = candidate
            self._backend = "inotify"
            # A downgrade request that landed while polling is stale: the
            # fresh inotify build proves the limits have headroom again.
            self._pending_downgrade = False
            self._probe_interval = WATCHER_UPGRADE_PROBE_INITIAL_S
        if old is not None:
            self._safe_stop(old)
        log.warning(
            f"{ActionLabel.WATCHER_RESTORE} file watcher restored to inotify for "
            f"'{self._watch_path}'."
        )
        # The degraded-watcher warning no longer holds: retract it so a front-end
        # never reports a condition that is gone.
        emit_warning_cleared("watcher")

    # -- logging -------------------------------------------------------------

    def _log_event_source(self) -> FsProfile | None:
        """Log the watched filesystem; return its profile (``None`` on failure).

        Network/FUSE mounts (``realtime_complete`` False) report only this host's
        writes, so the caller starts the adaptive poller to cover remote changes.
        """
        try:
            profile = profile_for(os.stat(self._watch_path), self._watch_path)
        except OSError as exc:
            log.debug(f"watcher: filesystem profile probe failed for '{self._watch_path}': {exc}")
            return None
        if not profile.realtime_complete:
            log.info(
                f"file watcher on '{self._watch_path}': {profile.kind.value} filesystem "
                f"({profile.fstype or 'unknown'}) reports only this host's changes; "
                "remote changes are reconciled by the adaptive poller."
            )
        return profile

    def _log_degraded(self, kind: WatcherLimit) -> None:
        label = (
            ActionLabel.FD_EXHAUSTED
            if kind is WatcherLimit.FD_EXHAUSTION
            else ActionLabel.WATCHER_FALLBACK
        )
        log.warning(
            f"{label} {_WATCHER_LIMIT_HINTS[kind]} Switching to PollingObserver for "
            f"'{self._watch_path}' {_POLLING_COST}"
        )
        # The structured counterpart of the log line: a front-end turns it into
        # a banner/notification, deduplicated per (source, message).
        emit_warning(
            f"File watcher degraded to polling for '{self._watch_path}' {_POLLING_COST}",
            source=WarningSource.watcher,
            reason=_WATCHER_REASON[kind],
            path=self._watch_path,
        )
