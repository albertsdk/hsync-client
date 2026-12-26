# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Sync status for the device that serves the share (p2p master).

The master holds the reference copy, so ``get_files_remote()`` (which queries
the configured server URL) says nothing about the other devices: the only
meaningful question is which local content the connected devices already hold.
That answer is mirrored in ``P2PInventoryStore``, where every device publishes
its snapshot.

Cost model (measured): a local scan whose SHA-256 values
come from the shared content cache (a repeat pass is stat-only) plus **one**
bulk read of the published inventories (``P2PInventoryStore.compare_share``:
the union, the per-identity holder count and the per-device tallies in a single
pass), then in-memory lookups. ``P2PInventoryStore.holders_for`` is deliberately
not used here — it runs a JOIN per identity (~185 us/file, ~18 s per 100 000
files) while the bulk read costs ~0.1 s at the same scale.

A pass runs on every change and, as a safety net, every
``CLASSIFY_INTERVAL_S`` while a device published its inventory: the role
classifies only on change, so a lost event would otherwise freeze the reported
verdict. The safety-net pass pays the same cost, in its stat-only variant once
the content cache is warm.

The report is **per device**: the union answers "does any device hold this?",
which hides which device is behind as soon as two are connected, so the pass
emits one ``device_status`` row per live device and stamps every ``file_status``
with its coverage (``holders`` out of ``devices``). A send-only device never
fetches, so it has no backlog and counts only for the files it holds.

Consumers: ``hsync_client.p2p.handler`` (serving role) emits the events this
module produces; ``hsync-desktop`` renders them (file table + sync summary).
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from hsync_common.models.sentinel import is_sentinel_file

from hsync_client.config.constants import RESYNC_DEFAULT
from hsync_client.config.model import CONFIG
from hsync_client.p2p.inventory import ShareComparison
from hsync_client.state.sync_state import synced_at_for_relpath
from hsync_client.sync.empty_dirs import direction_verdict, empty_dir_states
from hsync_client.sync.folder_size import _bucket_key, emit_folder_size
from hsync_client.sync.listings import get_files_local
from hsync_client.telemetry.events import UiEventName, emit_event

__all__ = ["NO_DEVICE_MESSAGE", "MasterSyncStatus", "classify", "local_identities"]

# Same wording the one-shot p2p path uses, so a front-end can show one string
# for "nothing to synchronise against".
NO_DEVICE_MESSAGE = "No other device was found on the network"

# Inventory frames arrive per change; a burst must coalesce into one pass.
MIN_INTERVAL_S = 1.0
# How long the local identity list is reused. The pass also runs on connect and
# on every inventory change, so the TTL only caps repeated full walks.
LOCAL_CACHE_TTL_S = 5.0
# Safety net: while at least one device published an inventory, the pass
# re-runs on this cadence with no change event. A watcher event or an inventory
# frame lost on the way leaves a serving role with a stale verdict for good,
# because it classifies only on change; the slave's reconcile has its own safety
# net (`hsync_client.config.constants.RESYNC_DEFAULT`), so the two roles share one bound.
# The pass is read-only and, with the hash cache warm, a stat-only walk, which is
# why the interval does not follow ``HSYNC_RESYNC`` (a transfer-cost knob).
CLASSIFY_INTERVAL_S = float(RESYNC_DEFAULT)

# (state, absolute path, size, live devices holding it) as published through the
# ``file_status`` event; ``holders`` is -1 when no per-device view is available.
FileState = tuple[str, str, int, int]

# ``((bucket-relative path, sha256), absolute path, size)`` for a comparable file.
LocalIdentity = tuple[tuple[str, str], str, int]


def local_identities(local_files: Iterable[dict], bucket_dir: str) -> list[LocalIdentity]:
    """Comparable local entries: ``((path, sha256), absolute path, size)``.

    Symlinks and the empty-directory sentinel are skipped: they carry no content
    to compare. Single source for the local side of both the union verdict and
    the per-device tally.
    """
    entries: list[LocalIdentity] = []
    for entry in local_files:
        path = str(entry.get("filepath") or "")
        if not path or entry.get("type") == "symlink":
            continue
        key = _bucket_key(path, bucket_dir)
        if not key or is_sentinel_file(key):
            continue
        identity = (key, str(entry.get("sha256sum") or ""))
        entries.append((identity, path, max(int(entry.get("size", 0) or 0), 0)))
    return entries


def classify(
    held: Mapping[tuple[str, str], int],
    local_files: Iterable[dict],
    bucket_dir: str,
    holders: Mapping[tuple[str, str], int] | None = None,
    direction: str = "bidirectional",
) -> tuple[list[FileState], list[dict]]:
    """Classify the local share against the identities devices published.

    ``held`` maps ``(bucket-relative path, sha256)`` to the size, as returned by
    ``P2PInventoryStore.compare_share``; ``holders`` counts the live devices
    holding each identity, so every row carries its coverage. Returns the
    per-file states plus a listing-shaped view of the held set (for
    ``emit_folder_size``).

    A local file a device already holds is ``synced``; one nobody holds is
    ``to_upload`` (the content still has to reach the devices). A path only the
    devices hold is ``to_download``. These verdicts describe the union: how many
    devices hold the identity is the row's ``holders``.

    ``direction`` is this device's own ``SYNC_DIRECTION``: the verdict the device
    will not act on becomes diagnostic — a peer-only item under ``upload-only`` is
    ``to_download_blocked``, a local-only item under ``download-only`` is
    ``to_upload_blocked`` — so a front-end never shows a direction the device will
    not apply as pending work.
    """
    return _classify_entries(
        held, local_identities(local_files, bucket_dir), bucket_dir, holders, direction
    )


def _classify_entries(
    held: Mapping[tuple[str, str], int],
    local: Iterable[LocalIdentity],
    bucket_dir: str,
    holders: Mapping[tuple[str, str], int] | None,
    direction: str = "bidirectional",
) -> tuple[list[FileState], list[dict]]:
    """Classify pre-derived local entries (see :func:`local_identities`)."""
    states: list[FileState] = []
    local_paths: set[str] = set()
    for identity, path, size in local:
        local_paths.add(identity[0])
        coverage = -1 if holders is None else holders.get(identity, 0)
        state = "synced" if identity in held else "to_upload"
        states.append((direction_verdict(state, direction), path, size, coverage))

    remote_like: list[dict] = []
    remote_only: dict[str, tuple[tuple[str, str], int]] = {}
    for identity, size in held.items():
        if is_sentinel_file(identity[0]):
            continue
        remote_like.append({"filepath": identity[0], "size": size})
        if identity[0] not in local_paths:
            remote_only.setdefault(identity[0], (identity, size))
    for path, (identity, size) in remote_only.items():
        coverage = -1 if holders is None else holders.get(identity, 0)
        states.append(
            (
                direction_verdict("to_download", direction),
                os.path.join(bucket_dir, path),
                size,
                coverage,
            )
        )
    return states, remote_like


def _concerned_devices(
    comparison: ShareComparison,
    local: Iterable[LocalIdentity],
    bucket_dir: str,
    published: int,
    send_only: set[str],
) -> Callable[[str], int]:
    """How many devices each row concerns: a send-only one only if it holds the file.

    Counting it among the devices that lack the file would leave the row short of
    full coverage for good, because it never fetches anything.
    """
    ignoring = sum(view.cid in send_only for view in comparison.devices)
    if not ignoring:
        return lambda _path: published
    identities: dict[str, tuple[str, str]] = {path: identity for identity, path, _size in local}
    for identity in comparison.held:
        identities.setdefault(os.path.join(bucket_dir, identity[0]), identity)
    holding = comparison.send_only_holders
    return lambda path: published - ignoring + holding.get(identities.get(path, ("", "")), 0)


class MasterSyncStatus:
    """Runs the master classification off the serving path.

    ``store_provider`` returns the live inventory store (``None`` until the
    serving role has one). ``request`` coalesces bursts: one pass per
    ``min_interval_s``, executed by a worker thread, so neither the WebSocket
    handler nor the stdin reader blocks on a large share. The worker also runs a
    safety-net pass every ``interval_s`` while a device published its inventory
    (see ``CLASSIFY_INTERVAL_S``): the role classifies only on change, so a lost
    event would otherwise leave the front-end on a stale verdict for good.
    """

    def __init__(
        self,
        store_provider: Callable[[], Any],
        log: Any,
        *,
        local_provider: Callable[[], list[dict]] = get_files_local,
        connected_provider: Callable[[], int] | None = None,
        min_interval_s: float = MIN_INTERVAL_S,
        local_cache_ttl_s: float = LOCAL_CACHE_TTL_S,
        interval_s: float = CLASSIFY_INTERVAL_S,
        clock: Callable[[], float] = time.monotonic,
        expected_publishers_provider: Callable[[], set[str]] | None = None,
        presence_context_provider: Callable[[], tuple[str, int]] | None = None,
        device_backlog_callback: Callable[[str, int, int, int], None] | None = None,
        device_backlog_reset_callback: Callable[[], None] | None = None,
        send_only_provider: Callable[[], set[str]] | None = None,
    ) -> None:
        self._store_provider = store_provider
        self._log = log
        self._local_provider = local_provider
        self._connected_provider = connected_provider or (lambda: 0)
        self._min_interval_s = min_interval_s
        self._local_cache_ttl_s = local_cache_ttl_s
        self._interval_s = interval_s
        self._clock = clock
        self._expected_publishers_provider = expected_publishers_provider
        self._presence_context_provider = presence_context_provider
        self._device_backlog_callback = device_backlog_callback
        self._device_backlog_reset_callback = device_backlog_reset_callback
        self._send_only_provider = send_only_provider or set
        self._active_comparison_id: str | None = None
        self._pending = threading.Event()
        self._stopped = threading.Event()
        self._run_lock = threading.Lock()
        self._start_lock = threading.Lock()
        self._worker: threading.Thread | None = None
        self._last_run = float("-inf")
        self._local_files: list[dict] | None = None
        self._local_at = float("-inf")
        # Guards the cached listing and its generation: ``invalidate_local``
        # runs on the watchdog thread while a pass computes the listing.
        self._local_lock = threading.Lock()
        self._local_gen = 0

    # ── triggers ─────────────────────────────────────────────────────────

    def request(self) -> None:
        """Schedule a classification (coalesced, never blocks the caller).

        A pass never emits ``comparison_start``/``comparison_end`` with
        ``producer="preview"``, not even when the front-end asked for it: that
        pair is the *preview cycle* a front-end
        requests and confirms, and a serving device answering it would consume the
        confirmation of the window's own preview (which would then show a summary
        with the classification's counters and never send the ``SYNC`` that ends
        its dry run). The pass reports itself through the serving-side pair
        instead (see ``run_now``).
        """
        if self._stopped.is_set():
            return
        self._pending.set()
        with self._start_lock:
            worker = self._worker
            if worker is None or not worker.is_alive():
                worker = threading.Thread(
                    target=self._loop, name="hsync-master-status", daemon=True
                )
                self._worker = worker
                worker.start()

    def invalidate_local(self) -> None:
        """Drop the cached local listing (the share changed on disk).

        Bumps the listing generation as well: the scan runs on the worker
        thread, so a change reported *while* it walks the share would otherwise
        be overwritten by the listing the in-flight scan is about to cache —
        one computed before the change landed — and no later change would
        correct the verdict it produced.
        """
        with self._local_lock:
            self._local_gen += 1
            self._local_files = None
            self._local_at = float("-inf")

    def stop(self, timeout: float = 5.0) -> bool:
        """Request termination and wait for the worker to leave ``run_now``.

        Returns ``True`` only when the worker is gone, so no later pass can emit
        a ``status_pass_*`` burst; ``False`` when it is still alive after
        *timeout* and the reference is kept for a later check. A role transition
        must wait for the status burst to end before starting requester work so
        the retired engine cannot emit a late comparison after the new one has
        started; the rows themselves are attributed by their ``comparison_id``.

        Idempotent: a second call re-checks the same worker and can still report
        ``True`` once it exits.
        """
        self._stopped.set()
        self._pending.set()
        worker = self._worker
        if worker is not None and worker.is_alive():
            worker.join(timeout=timeout)
        if worker is not None and worker.is_alive():
            return False
        self._worker = None
        return True

    # ── pass ─────────────────────────────────────────────────────────────

    def _loop(self) -> None:
        # ``interval_s <= 0`` waits for a request only: the safety net is opt-out
        # (a front-end-driven role, or a caller that owns the cadence).
        timeout = self._interval_s if self._interval_s > 0 else None
        while not self._stopped.is_set():
            # Wake on a request, or on the safety-net interval so the verdicts
            # are re-verified even when no change event arrives.
            requested = self._pending.wait(timeout=timeout)
            if self._stopped.is_set():
                return
            # A request that landed between the wait and this clear still counts.
            requested = requested or self._pending.is_set()
            self._pending.clear()
            delay = self._min_interval_s - (self._clock() - self._last_run)
            if delay > 0 and self._stopped.wait(timeout=delay):
                return
            # Coalesce everything that arrived while waiting.
            self._pending.clear()
            try:
                # A safety-net wake with nobody to compare against has no
                # verdict to refresh: the device joining wakes the role through
                # its inventory change callback anyway.
                if requested or self._has_published_device():
                    self.run_now()
            except Exception:  # a status pass must never kill the role
                self._log.exception("master status classification failed")

    def _has_published_device(self) -> bool:
        """Whether any device published an inventory to compare against."""
        store = self._store_provider()
        return store is not None and bool(store.published_session_cids())

    def run_now(self) -> None:
        """Classify the local share against the devices and emit one bounded burst.

        Each pass carries an engine-local ``comparison_id`` and the serving
        stint/generation, so a front-end can attribute or discard every row. A
        pass never confirms a pending preview.

        A retirement request that arrives before the pass starts wins: no burst
        may open once :meth:`stop` has been observed, so a role transition never
        sees a pass it did not wait for.
        """
        if self._stopped.is_set():
            return
        with self._run_lock:
            if self._stopped.is_set():
                return
            self._last_run = self._clock()
            comparison_id = uuid.uuid4().hex
            self._active_comparison_id = comparison_id
            authority_instance, generation = (
                self._presence_context_provider()
                if self._presence_context_provider is not None
                else ("", 0)
            )
            expected: int | None = None
            published: int | None = None
            missing: list[str] = []
            outcome = "failed"
            emit_event(
                UiEventName.comparison_start,
                comparison_id=comparison_id,
                producer="serving",
                group_generation=generation,
                authority_instance=authority_instance,
            )
            try:
                expected, published, missing, outcome = self._classify()
            except Exception:
                self._log.exception("master status classification failed")
            finally:
                if self._presence_context_provider is not None:
                    after = self._presence_context_provider()
                    if (after != (authority_instance, generation)) and outcome == "complete":
                        # The roster scope changed while the pass was walking the
                        # share: the verdict is stale. Do not certify it; schedule
                        # one coalesced pass for the new scope.
                        outcome = "cancelled"
                        missing = []
                        self._pending.set()
                emit_event(
                    UiEventName.comparison_end,
                    comparison_id=comparison_id,
                    producer="serving",
                    group_generation=generation,
                    authority_instance=authority_instance,
                    outcome=outcome,
                    expected=expected,
                    published=published,
                    missing_cids=missing,
                )
                self._active_comparison_id = None
                if outcome != "complete" and self._device_backlog_reset_callback is not None:
                    self._device_backlog_reset_callback()

    def _classify(self) -> tuple[int | None, int | None, list[str], str]:
        store = self._store_provider()
        if store is None:
            return 0, 0, [], "no_comparable_devices"
        connected = self._connected_provider()
        if self._expected_publishers_provider is not None:
            expected_ids = set(self._expected_publishers_provider())
        else:
            expected_ids = set(store.live_session_cids())
        if not expected_ids and not connected:
            return 0, 0, [], "no_comparable_devices"
        published_ids = set(store.published_session_cids())
        expected = len(expected_ids)
        published = len(published_ids & expected_ids) if expected_ids else len(published_ids)
        missing = sorted(expected_ids - published_ids)
        send_only = self._send_only_provider()
        if expected and missing:
            for cid in missing:
                emit_event(
                    UiEventName.device_status,
                    comparison_id=self._active_comparison_id,
                    peer_cid=cid,
                    receives=cid not in send_only,
                    inventory_state="pending",
                    connection="connected",
                )
            return expected, published, missing, "awaiting_inventory"
        if not expected:
            return 0, 0, [], "no_comparable_devices"
        local_files = self._local_listing()
        bucket_dir = str(CONFIG.get("LOCAL_BUCKET") or "")
        local = local_identities(local_files, bucket_dir)
        comparison = store.compare_share(
            (identity for identity, _path, _size in local), send_only=send_only
        )
        direction = str(CONFIG.get("SYNC_DIRECTION", "bidirectional"))
        states, remote_like = _classify_entries(
            comparison.held,
            local,
            bucket_dir,
            comparison.holders,
            direction,
        )
        emit_folder_size(local_files, remote_like)
        for view in comparison.devices:
            # The per-device backlog follows this device's own direction: under
            # upload-only it never pulls, under download-only it never pushes, so
            # the side it will not apply is reported as settled rather than as
            # work a front-end would show as pending.
            pending_here = view.pending_here if direction != "upload-only" else 0
            receives = view.cid not in send_only
            pending_there = view.pending_there if receives and direction != "download-only" else 0
            emit_event(
                UiEventName.device_status,
                comparison_id=self._active_comparison_id,
                peer_cid=view.cid,
                held=view.held,
                pending_here=pending_here,
                pending_there=pending_there,
                receives=receives,
                inventory_state="published",
                connection="connected",
            )
            if self._device_backlog_callback is not None:
                self._device_backlog_callback(view.cid, pending_here, pending_there, view.held)
        concerned = _concerned_devices(comparison, local, bucket_dir, published, send_only)
        for state, path, size, holders in states:
            emit_event(
                UiEventName.file_status,
                comparison_id=self._active_comparison_id,
                state=state,
                file=path,
                size=size,
                holders=holders,
                devices=concerned(path),
                synced_at=synced_at_for_relpath(path),
            )
        # The empty directories: their sentinel never becomes a file row, so
        # their own state is reported under the directory path. The rule skips
        # every directory that holds content on either side, so a marker a peer
        # left behind in a populated directory produces no verdict.
        for state, directory in empty_dir_states(
            comparison.held, local_files, bucket_dir, direction
        ):
            emit_event(
                UiEventName.dir_status,
                comparison_id=self._active_comparison_id,
                path=directory,
                state=state,
            )
        return expected, published, [], "complete"

    def _local_listing(self) -> list[dict]:
        now = self._clock()
        with self._local_lock:
            cached = self._local_files
            cached_at = self._local_at
            generation = self._local_gen
        if cached is not None and now - cached_at < self._local_cache_ttl_s:
            return cached
        files = self._local_provider()
        with self._local_lock:
            # A change reported while the provider walked the share may be
            # missing from *files*: caching it would freeze that gap until the
            # TTL expires, and the pass the change itself requested would reuse
            # it. Leave the cache empty so that pass rescans.
            if self._local_gen == generation:
                self._local_files = files
                self._local_at = self._clock()
        return files
