# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Per-peer tombstone management for HSYNC Client (P2P mode).

Every peer keeps its own persistent :class:`TombstoneStore`, backed by the
installation ``state DB`` and keyed by the ``.hsyncfolder`` UUID
(ADR-0025). Because the P2P master is elected and can change over time,
knowledge of deletions must not live only on the current master: each peer
records the deletions it observes, merges the master's markers on every sync
(gossip), and serves the accumulated union if it later becomes master. This
way a deletion is never lost across a mastership change and an offline peer
does not resurrect a file on its next reconciliation.

Writes are serialized with a re-entrant lock because the sync engine records
deletions from the parallel transfer thread pool; persistence is decoupled from
mutation so a full sync flushes once instead of per file.
"""

import threading
from collections.abc import Iterable

from hsync_common.models.store_registry import PerKeyStores
from hsync_common.models.tombstone import (
    MarkerSnapshot,
    TombstoneEntry,
    TombstoneStore,
    clear_deletion_marker,
    destination_mutated,
    marker_snapshot,
    record_deletion_marker,
    relpath_in_bucket,
)

from hsync_client.config import get_tombstone_ttl_days
from hsync_client.state_backend import bucket_dir, resolve_bucket_folder

# Per-folder store cache, keyed by the folder UUID.
_registry: PerKeyStores[TombstoneStore] = PerKeyStores()

# Tests clear the module cache directly; keep the historical name as an alias.
_stores = _registry

# Re-entrant: the public helpers mutate the store while holding it.
_lock = threading.RLock()


def _persist(store: TombstoneStore) -> None:
    """Prune expired markers and persist *store* to disk."""
    store.prune()
    store.save()


def _build_store(folder_id: str, db_path: str) -> TombstoneStore:
    store = TombstoneStore(
        db_path=db_path,
        folder_id=folder_id,
        ttl_days=get_tombstone_ttl_days(),
        canonical_path=bucket_dir(),
    )
    store.load()
    store.prune()
    return store


def get_tombstone_store() -> TombstoneStore:
    """Return the cached store for the local bucket, loading/pruning on first use."""
    resolved = resolve_bucket_folder(bucket_dir())
    if resolved is None:
        return TombstoneStore(ttl_days=get_tombstone_ttl_days())
    folder_id, db_path = resolved
    return _registry.get_or_create(folder_id, lambda: _build_store(folder_id, db_path))


def record_deletion(
    abs_path: str,
    sha256sum: str | None = None,
    origin_cid: str | None = None,
    prev_vclock: dict[str, int] | None = None,
    timestamp: int | float | None = None,
) -> None:
    """Record a causal deletion marker for an absolute path and persist it.

    The marker inherits the stored version clock for the path (``prev_vclock``)
    and is ticked by ``origin_cid``, so delete-vs-recreate and delete-vs-delete
    resolve causally (ADR-0003) — the deletion timestamp is informational only.
    """
    local_bucket = bucket_dir()
    relpath = relpath_in_bucket(abs_path, local_bucket)
    if not relpath:
        return
    with _lock:
        record_deletion_marker(
            get_tombstone_store(),
            relpath,
            sha256sum=sha256sum,
            origin_cid=origin_cid,
            prev_vclock=prev_vclock,
            timestamp=timestamp,
        )


def record_deletion_by_key(
    key: str,
    sha256sum: str | None = None,
    origin_cid: str | None = None,
    prev_vclock: dict[str, int] | None = None,
    timestamp: int | float | None = None,
    *,
    persist: bool = True,
) -> None:
    """Record a causal deletion marker for an already-hashed path key.

    Used by the sync engine when the only available identity is the merge-base
    key (the store is keyed by ``tombstone_key`` and the raw path is not
    recoverable from it). ``origin_cid``/``prev_vclock`` follow
    :func:`record_deletion`; when only the key is known the clock is ticked by
    the local cid so the marker still carries fresh causal provenance.

    ``persist`` defaults to ``True`` (record and flush immediately). The
    offline-deletion mint loop sets ``persist=False`` and calls :func:`flush`
    once after the loop, so a bulk mint pays a single SQLite write instead of
    one per marker.
    """
    if not key:
        return
    with _lock:
        store = get_tombstone_store()
        store.record_by_key(
            key,
            sha256sum=sha256sum,
            origin_cid=origin_cid,
            prev_vclock=prev_vclock,
            timestamp=timestamp,
        )
        if persist:
            _persist(store)


def record_deletions_by_key(
    items: Iterable[tuple[str, str | None, str | None, dict[str, int] | None, int | float | None]],
    *,
    persist: bool = True,
) -> int:
    """Record many deletion markers by key with one store resolution and one flush.

    ``items`` yields ``(key, sha256sum, origin_cid, prev_vclock, timestamp)`` in
    the :func:`record_deletion_by_key` argument order. The store is resolved once
    (not per marker) and the installation clock floor is raised a single time for
    the whole batch (``TombstoneStore.record_many_by_key``), so the
    offline-deletion mint loop pays one store resolution and one counter write
    instead of one per marker. Returns the number of markers recorded.
    """
    resolved = [item for item in items if item[0]]
    if not resolved:
        return 0
    with _lock:
        store = get_tombstone_store()
        store.record_many_by_key(resolved)
        if persist:
            _persist(store)
    return len(resolved)


def flush() -> None:
    """Persist the local bucket's tombstone store (one SQLite transaction).

    Realtime deletions still persist immediately via :func:`record_deletion`;
    this is the once-per-cycle flush used by the offline-deletion mint loop
    (each minted marker recorded with ``persist=False``), mirroring
    :func:`hsync_client.sync_state.flush`.
    """
    with _lock:
        _persist(get_tombstone_store())


def clear_deletion(abs_path: str) -> None:
    """Drop the deletion marker for a re-created path and persist the store."""
    local_bucket = bucket_dir()
    relpath = relpath_in_bucket(abs_path, local_bucket)
    if not relpath:
        return
    with _lock:
        clear_deletion_marker(get_tombstone_store(), relpath)


def marker_vclock(relpath: str) -> dict[str, int] | None:
    """Return the deletion marker's clock for a bucket-relative path, or ``None``.

    Takes the *relative* path (the store's own key space) so callers that already
    hold one — ``sync_state`` minting a version — do not re-resolve an absolute
    path. Used to seed a re-created file's clock past the marker it superseded.
    """
    with _lock:
        entry = get_tombstone_store().get(relpath)
    if not entry:
        return None
    vclock = entry.get("vclock")
    return dict(vclock) if vclock else None


def merge_payload(payload: dict[str, TombstoneEntry] | None) -> int:
    """Merge a remote (master) payload causally; persist and return change count."""
    with _lock:
        store = get_tombstone_store()
        changed = store.merge(payload)
        if changed:
            _persist(store)
        return changed


def get_payload() -> dict[str, TombstoneEntry]:
    """Return the JSON-serializable tombstone payload for serving/pushing."""
    with _lock:
        return get_tombstone_store().to_payload()


def deletion_marker_snapshot(
    abs_path: str,
) -> MarkerSnapshot | None:
    """Opaque snapshot of the deletion marker for *abs_path* (None when absent).

    Delegates the snapshot shape and semantics to the shared
    ``hsync_common.models.tombstone.marker_snapshot``; only the local store
    lookup (under the module lock) is client-specific.
    """
    relpath = relpath_in_bucket(abs_path, bucket_dir())

    def _lookup(rel: str):
        with _lock:
            return get_tombstone_store().get(rel)

    return marker_snapshot(relpath, _lookup)


def destination_mutation_since(
    abs_path: str,
    existed_at_start: bool,
    marker_snapshot: MarkerSnapshot | None,
) -> bool:
    """True when *abs_path* was removed or replaced since the snapshot was taken.

    Delegates to ``hsync_common.models.tombstone.destination_mutated`` so the
    client and server guards share one definition.
    """
    return destination_mutated(
        abs_path,
        existed_at_start,
        marker_snapshot,
        lambda path: deletion_marker_snapshot(path),
    )
