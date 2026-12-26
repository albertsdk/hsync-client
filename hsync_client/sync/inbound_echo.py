# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Recognise the watcher events caused by a mutation applied for a peer.

Applying an inbound rename or deletion makes this device's own watcher report it
as a local change. Sent back, the report describes a state the peers may already
have left: a late one moves a new file over the previous one, or deletes a file
re-created in the meantime.

Consumers: ``hsync_client/remote/websocket.py::RemoteFileEventHandler`` and
``hsync_client/p2p/ws/handlers.py::P2PSlaveFileEventHandler``. The P2P master
broadcasts these events on purpose, with the originator's CID.
"""

import threading
from time import time

# A directory produces one event per descendant, so its record matches until it
# expires. The window stays short: a real change under the same path is ignored
# meanwhile.
TREE_ECHO_TTL_S = 10.0
# A single file produces exactly one event, which consumes the record: the window
# can cover a watcher that falls far behind.
FILE_ECHO_TTL_S = 60.0


class TtlMap[K]:
    """Lock-guarded map with prune-on-write TTL."""

    def __init__(self, ttl: float) -> None:
        self._ttl = ttl
        self._lock = threading.Lock()
        self._items: dict[K, float] = {}

    def record(self, key: K) -> None:
        now = time()
        with self._lock:
            self._items[key] = now
            cutoff = now - self._ttl
            expired = [k for k, ts in self._items.items() if ts < cutoff]
            for k in expired:
                del self._items[k]

    def consume(self, key: K) -> bool:
        """Remove *key*; True when it was still live."""
        now = time()
        with self._lock:
            ts = self._items.pop(key, None)
        return ts is not None and now - ts <= self._ttl

    def live_keys(self) -> list[K]:
        now = time()
        with self._lock:
            for k in [k for k, ts in self._items.items() if now - ts > self._ttl]:
                del self._items[k]
            return list(self._items)


def rename_descendant_match(src: str, dst: str, r_src: str, r_dst: str) -> bool:
    """True when ``(src, dst)`` is ``(r_src, r_dst)`` or a same-suffix descendant."""
    if not dst.startswith(r_dst):
        return False
    suffix = dst.removeprefix(r_dst)
    return (not suffix or suffix.startswith("/")) and src == r_src + suffix


class InboundEchoes:
    """The renames and deletions one connection applied for its peers."""

    def __init__(self) -> None:
        self._tree_renames: TtlMap[tuple[str, str]] = TtlMap(TREE_ECHO_TTL_S)
        self._tree_deletes: TtlMap[str] = TtlMap(TREE_ECHO_TTL_S)
        self._file_renames: TtlMap[tuple[str, str]] = TtlMap(FILE_ECHO_TTL_S)
        self._file_deletes: TtlMap[str] = TtlMap(FILE_ECHO_TTL_S)

    def record_rename(self, src: str, dst: str, is_directory: bool) -> None:
        """Record a rename about to be applied for a peer."""
        (self._tree_renames if is_directory else self._file_renames).record((src, dst))

    def record_delete(self, path: str, is_directory: bool) -> None:
        """Record the removal of an existing entry, about to be applied for a peer."""
        (self._tree_deletes if is_directory else self._file_deletes).record(path)

    def is_rename_echo(self, src: str, dst: str) -> bool:
        """Whether this rename event is an echo; a single-file record is consumed.

        A descendant matches only with the same suffix on both sides, so a real
        rename that shares a path prefix (``ABC-keep -> ABC-1-keep``) does not.
        """
        return self._file_renames.consume((src, dst)) or any(
            rename_descendant_match(src, dst, r_src, r_dst)
            for r_src, r_dst in self._tree_renames.live_keys()
        )

    def is_delete_echo(self, path: str) -> bool:
        """Whether this deletion event is an echo; a single-file record is consumed."""
        return self._file_deletes.consume(path) or self.is_in_deleted_tree(path)

    def is_in_deleted_tree(self, path: str) -> bool:
        """Whether *path* is, or was under, a directory just removed for a peer."""
        return any(
            path == root or path.startswith(f"{root}/") for root in self._tree_deletes.live_keys()
        )
