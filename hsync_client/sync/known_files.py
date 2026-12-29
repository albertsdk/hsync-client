# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""The files a watcher has seen, so a vanished directory can still list them.

A directory moved out of the synced folder (a desktop trash does that) produces
one event for the directory and none for its content. The deletion event lists
files (ADR-0003), and the state store is keyed by hashed paths, so the names
come from what the watcher itself has seen.
"""

from __future__ import annotations

import os
import threading
from functools import cached_property
from pathlib import Path

from hsync_common.models.file import is_hidden_file
from watchdog.events import (
    EVENT_TYPE_CLOSED,
    EVENT_TYPE_CREATED,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    FileSystemEvent,
    FileSystemEventHandler,
)

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.utils.paths import path_present

_WRITTEN = (EVENT_TYPE_CREATED, EVENT_TYPE_MODIFIED, EVENT_TYPE_CLOSED)


def _walk(directory: str) -> set[str]:
    """Files and links under *directory*, never following a link."""
    found: set[str] = set()
    for root, dirs, files in os.walk(directory):
        found.update(os.path.join(root, name) for name in files)
        found.update(
            os.path.join(root, name) for name in dirs if os.path.islink(os.path.join(root, name))
        )
    return found


class KnownFiles:
    """Absolute paths of the files seen under the watched folder."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._paths: set[str] = set()

    def seed(self, directory: str) -> None:
        """Add everything already under *directory*."""
        found = _walk(directory)
        with self._lock:
            self._paths |= found

    def _under(self, directory: str) -> list[str]:
        prefix = directory.rstrip(os.sep) + os.sep
        with self._lock:
            return [path for path in self._paths if path.startswith(prefix)]

    def observe(self, event: FileSystemEvent) -> None:
        """Follow one watcher event; deletions are consumed by :meth:`expand`.

        A move without a destination left the folder: it is a deletion too.
        """
        src = os.fsdecode(event.src_path or "")
        dest = os.fsdecode(getattr(event, "dest_path", "") or "")
        if event.event_type == EVENT_TYPE_MOVED and dest:
            moved = self._under(src) if event.is_directory and src else [src]
            self.discard(moved)
            if not event.is_directory:
                self._add(dest)
            elif src:
                with self._lock:
                    self._paths |= {dest + path[len(src) :] for path in moved}
            else:
                self.seed(dest)
        elif event.event_type in _WRITTEN and src:
            if not event.is_directory:
                self._add(src)
            elif event.event_type == EVENT_TYPE_CREATED:
                self.seed(src)

    def _add(self, path: str) -> None:
        with self._lock:
            self._paths.add(path)

    def discard(self, paths: list[str]) -> None:
        with self._lock:
            self._paths.difference_update(paths)

    def expand(self, pending: list[tuple[str, bool]]) -> list[tuple[str, bool]]:
        """Return *pending* with the vanished files of every deleted directory."""
        listed = {path for path, _is_directory in pending}
        extra: list[tuple[str, bool]] = []
        for directory, is_directory in pending:
            if not is_directory:
                continue
            for path in sorted(self._under(directory)):
                if (
                    path not in listed
                    and Path(path).name != HSYNCKEEP_FILENAME
                    and not is_hidden_file(path)
                    and not path_present(path)
                ):
                    listed.add(path)
                    extra.append((path, False))
        return extra + pending


class TracksKnownFiles(FileSystemEventHandler):
    """A watcher handler that remembers the files it has seen."""

    @cached_property
    def known(self) -> KnownFiles:
        return KnownFiles()

    def dispatch(self, event: FileSystemEvent) -> None:
        self.known.observe(event)
        super().dispatch(event)
