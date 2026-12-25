# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Coalescing buffer for local ``deleted`` watcher events.

inotify emits one delete event per child BEFORE the directory event
(bottom-up), so a ``rm -rf`` on a tree with thousands of entries produced
thousands of WS messages. Deletes are buffered for ``DELETE_COALESCE_WINDOW``
and then flushed together; descendants of a deleted directory are folded into
its single recursive event. Shared by the master/remote handler
(``BaseFileEventHandler``) and the P2P slave handler.
"""

from __future__ import annotations

import threading
import weakref
from collections.abc import Callable

from loguru import logger as log

from hsync_client.utils.paths import path_present

DELETE_COALESCE_WINDOW = 0.2

DeleteEntry = tuple[str, bool]

_coalescers: weakref.WeakSet[DeleteCoalescer] = weakref.WeakSet()


def flush_pending_deletes() -> None:
    """Process the deletes still in their coalescing window now.

    A deleted path is already missing from this node's listing while its marker
    is recorded only by the flush: a peer that compares in between would take its
    own copy for a new file and bring the path back.

    Consumer: the p2p master, before it serves its deletion markers.
    """
    for coalescer in list(_coalescers):
        coalescer.flush_now()


class DeleteCoalescer:
    """Thread-safe buffer of ``(path, is_directory)`` deletes with a flush timer."""

    def __init__(self, flush: Callable[[], None], window: float = DELETE_COALESCE_WINDOW) -> None:
        self._run_flush = flush
        # Held while a flush runs, so flush_now() returns after one in progress.
        self._flushing = threading.RLock()
        self._window = window
        self._lock = threading.Lock()
        self._pending: list[DeleteEntry] = []
        # O(1) duplicate detection (same tuples as _pending).
        self._seen: set[DeleteEntry] = set()
        # O(1) ancestor lookup: normalized (rstrip("/")) buffered directory paths.
        self._dir_paths: set[str] = set()
        self._timer: threading.Timer | None = None
        _coalescers.add(self)

    def _flush(self) -> None:
        with self._flushing:
            self._run_flush()

    def flush_now(self) -> None:
        """Flush the buffered deletes without waiting for the timer."""
        with self._flushing:
            with self._lock:
                pending = bool(self._pending)
            if pending:
                self._run_flush()

    def add(self, path: str, is_dir: bool) -> bool:
        """Buffer a delete and arm the flush timer; False for a duplicate.

        An identical buffered pair is a duplicate: a directory with its own
        watch fires both IN_DELETE (parent's watch) and IN_DELETE_SELF (its own
        watch) on the same path.
        """
        entry = (path, is_dir)
        with self._lock:
            added = entry not in self._seen
            if added:
                self._pending.append(entry)
                self._seen.add(entry)
                if is_dir:
                    self._dir_paths.add(path.rstrip("/"))
            else:
                log.debug(f'Duplicate delete skipped: "{path}"')
            if self._timer is None:
                self._timer = threading.Timer(self._window, self._flush)
                self._timer.daemon = True
                self._timer.start()
        return added

    def drain(self) -> list[DeleteEntry]:
        """Atomically take the buffered entries and reset the buffer and timer."""
        with self._lock:
            pending = self._pending
            self._pending = []
            self._seen = set()
            self._dir_paths = set()
            self._timer = None
        return pending

    def touches(self, path: str) -> bool:
        """True when *path* equals/descends from a buffered dir delete, or when a
        buffered delete (directory or file) lies below *path*.

        Used to drop the per-child directory MODIFY noise of a recursive delete.
        """
        norm = path.rstrip("/")
        with self._lock:
            dir_paths = self._dir_paths
            pending_paths = [p.rstrip("/") for p, _ in self._seen] + list(dir_paths)
        # Walk ancestors bottom-up: /a/b/c/d -> /a/b/c -> /a/b -> /a
        while True:
            if norm in dir_paths:
                return True
            idx = norm.rfind("/")
            if idx <= 0:
                break
            norm = norm[:idx]
        # A recursive delete removes the children first, so a directory losing
        # its files has no pending entry of its own yet: the file half matters.
        prefix = path.rstrip("/") + "/"
        return any(p.startswith(prefix) for p in pending_paths)


def split_stale_deletes(pending: list[DeleteEntry]) -> tuple[list[DeleteEntry], list[DeleteEntry]]:
    """Split *pending* deletes into still-valid entries and stale ones.

    Deletes are buffered for ``DELETE_COALESCE_WINDOW`` before being
    propagated, so a path deleted and re-created inside that window still has
    its delete queued when the fresh file already exists on disk. Propagating
    it would wipe the re-created file on every peer — and, through the peer's
    delete echo, on the source itself — so the stale entry is dropped: the
    re-creation already propagated on its own event.

    A path counts as present when it exists as a file/dir or as a (possibly
    dangling) symlink entry: see ``hsync_client.utils.path_present``.

    Returns ``(valid, stale)``; callers that recorded a causal tombstone when
    buffering the delete must clear it for the *stale* entries, otherwise the
    marker outlives the deletion its premise refers to.
    """
    valid: list[DeleteEntry] = []
    stale: list[DeleteEntry] = []
    for entry in pending:
        if path_present(entry[0]):
            log.debug(f'Stale delete dropped, path exists again: "{entry[0]}"')
            stale.append(entry)
        else:
            valid.append(entry)
    return valid, stale


def covered_by_deleted_ancestor_fn(pending: list[DeleteEntry]) -> Callable[[str], bool]:
    """Return a predicate: is a path strictly below a directory deleted in *pending*?

    Ancestor prefixes are precomputed once so a huge delete burst (thousands of
    descendants) folds in O(n) instead of O(n·m) string scans.
    """
    dir_prefixes = [p.rstrip("/") + "/" for p, is_dir in pending if is_dir]

    def covered(path: str) -> bool:
        prefix = path.rstrip("/") + "/"
        return any(prefix.startswith(d) and d != prefix for d in dir_prefixes)

    return covered
