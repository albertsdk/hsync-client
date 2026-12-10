"""Authoritative P2P group presence coordinator.

The serving node owns the roster: discovery hints, WebSocket sessions and
authenticated data-plane activity feed this object; it emits the versioned
``group_presence`` UI event and the wire frame the master broadcasts. A slave
applies the master's snapshot and overlays only its own local activity.

Consumers: ``hsync_client.p2p_handler`` (wiring and broadcast),
``hsync_client.p2p_master_channel`` (serving classification context),
``hsync-desktop`` (device summary/list) and the P2P presence protocol.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

from hsync_common.models.presence import (
    ActivityState,
    Backlog,
    ConnectionState,
    DevicePresence,
    GroupPresence,
    InventoryState,
    build_device,
)

from hsync_client.events import UiEventName, emit_event

__all__ = ["GroupPresenceCoordinator", "clear_active", "get_active", "set_active"]

# Offline devices stay in the roster for this long, so a transient socket drop
# does not silently shrink the denominator the user is looking at.
OFFLINE_RETENTION_S = 120.0
# Progress-only changes are coalesced; membership/state changes are immediate.
PROGRESS_EMIT_INTERVAL_S = 1.0


class GroupPresenceCoordinator:
    """Live roster for one serving stint, or a replica of the selected master."""

    def __init__(self, *, self_cid: str, role: str = "member", log: Any | None = None) -> None:
        self._self_cid = self_cid
        self._role = role
        self._log = log
        self._lock = threading.RLock()
        self._authority_cid = self_cid
        self._authority_instance = uuid.uuid4().hex
        self._generation = 1
        self._revision = 0
        self._devices: dict[str, DevicePresence] = {}
        self._offline_since: dict[str, float] = {}
        # Concurrent data-plane transfers per peer, so a coarse ``transferring``
        # state survives overlapping/parallel requests and clears on the last one.
        self._transfer_counts: dict[str, int] = {}
        self._last_transfer_emit: dict[str, float] = {}
        self._change_callback: Callable[[], None] | None = None
        self._last_progress_emit = 0.0
        self._closed = False
        self._add_or_update(
            build_device(
                self_cid,
                role=role,
                connection=ConnectionState.CONNECTED,
                activity=ActivityState.IDLE,
                inventory=InventoryState.NOT_APPLICABLE,
                last_seen=time.time(),
            )
        )

    # ── wiring ───────────────────────────────────────────────────────────

    def set_change_callback(self, callback: Callable[[], None] | None) -> None:
        """Called after a snapshot change; the serving role broadcasts there."""
        self._change_callback = callback

    @property
    def authority_instance(self) -> str:
        return self._authority_instance

    @property
    def role(self) -> str:
        return self._role

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def self_cid(self) -> str:
        return self._self_cid

    def expected_publishers(self) -> set[str]:
        """Connected peers expected to publish an inventory (excluding self)."""
        with self._lock:
            return {
                device.cid
                for device in self._devices.values()
                if device.cid != self._self_cid
                and device.connection is ConnectionState.CONNECTED
                and device.inventory in (InventoryState.PENDING, InventoryState.PUBLISHED)
            }

    # ── transitions ──────────────────────────────────────────────────────

    def note_discovered(self, cid: str, *, label: str | None = None) -> None:
        with self._lock:
            device = self._devices.get(cid)
            if device is None:
                self._add_or_update(
                    build_device(
                        cid,
                        label=label,
                        connection=ConnectionState.DISCOVERED,
                        inventory=InventoryState.UNKNOWN,
                        last_seen=time.time(),
                    )
                )
            elif device.connection is ConnectionState.OFFLINE:
                self._update(cid, connection=ConnectionState.DISCOVERED, last_seen=time.time())

    def note_session(
        self, cid: str, connected: bool, *, publishes_index: bool, label: str | None = None
    ) -> None:
        """Record a WebSocket/data-plane admission or its close."""
        if not cid or cid == "unknown":
            return
        with self._lock:
            if connected:
                self._offline_since.pop(cid, None)
                inventory = (
                    InventoryState.PENDING if publishes_index else InventoryState.NOT_APPLICABLE
                )
                existing = self._devices.get(cid)
                if existing is None:
                    self._add_or_update(
                        build_device(
                            cid,
                            label=label,
                            connection=ConnectionState.CONNECTED,
                            activity=self._activity_on_join(cid),
                            inventory=inventory,
                            last_seen=time.time(),
                        )
                    )
                else:
                    self._update(
                        cid,
                        connection=ConnectionState.CONNECTED,
                        inventory=(
                            existing.inventory
                            if existing.inventory is InventoryState.PUBLISHED
                            else inventory
                        ),
                        last_seen=time.time(),
                    )
                self._emit(force=True)
            else:
                self._update(cid, connection=ConnectionState.OFFLINE, activity=ActivityState.IDLE)
                self._offline_since[cid] = time.monotonic()
                self._emit(force=True)

    def note_data_activity(self, cid: str) -> None:
        """Credit an authenticated HTTPS request as live data-plane presence."""
        if not cid or cid == "unknown":
            return
        with self._lock:
            existing = self._devices.get(cid)
            if existing is None:
                # A data-plane request proves the peer is live, but not whether
                # it publishes an inventory. Keep it out of the expected-publisher
                # set until the WSS admission carries that capability.
                self._add_or_update(
                    build_device(
                        cid,
                        connection=ConnectionState.CONNECTED,
                        activity=self._activity_on_join(cid),
                        inventory=InventoryState.UNKNOWN,
                        last_seen=time.time(),
                    )
                )
                self._emit(force=True)
                return
            self._offline_since.pop(cid, None)
            if existing.connection is not ConnectionState.CONNECTED:
                self._update(cid, connection=ConnectionState.CONNECTED)
            self._update(cid, last_seen=time.time())
            self._emit()

    def note_inventory(self, cid: str, *, published: bool) -> None:
        with self._lock:
            if cid not in self._devices:
                self.note_session(cid, True, publishes_index=True)
            self._update(
                cid,
                inventory=InventoryState.PUBLISHED if published else InventoryState.PENDING,
            )
            self._emit(force=True)

    def note_backlog(self, cid: str, backlog: Backlog | None) -> None:
        with self._lock:
            if cid in self._devices:
                self._update(cid, backlog=backlog)
                self._emit()

    def clear_backlog(self) -> None:
        """Drop every device's backlog when a pass cannot produce a current verdict.

        ``up_to_date`` must reflect a *current* completed comparison; when the
        latest pass is awaiting a pending publisher (or cannot compare), the last
        known backlog is stale and must not keep asserting "up to date".
        """
        with self._lock:
            changed = any(device.backlog is not None for device in self._devices.values())
            if not changed:
                return
            for cid in self._devices:
                self._update(cid, backlog=None)
            self._emit()

    def begin_transfer(self, cid: str) -> None:
        """Mark a peer as ``transferring`` for the life of one data-plane serve.

        The master serves a peer's download; from its own view that peer is
        moving bytes even when it never opens the control WebSocket. Counting
        concurrent serves keeps the state accurate under parallel/ranged work and
        avoids a per-file progress channel in the snapshot. The first serve in a
        burst is emitted immediately so the state is observable; later starts
        within the coalescing window ride the existing emit instead of forcing a
        fresh broadcast per file.
        """
        if not cid or cid == "unknown":
            return
        with self._lock:
            count = self._transfer_counts.get(cid, 0) + 1
            self._transfer_counts[cid] = count
            if count == 1 and cid in self._devices:
                self._update(cid, activity=ActivityState.TRANSFERRING)
                now = time.monotonic()
                if now - self._last_transfer_emit.get(cid, 0.0) >= PROGRESS_EMIT_INTERVAL_S:
                    self._last_transfer_emit[cid] = now
                    self._emit(force=True)
                else:
                    self._emit()

    def end_transfer(self, cid: str) -> None:
        """Clear one in-flight serve; ``idle`` only when the last one ends.

        The idle transition is emitted immediately rather than coalesced: a
        suppressed terminal emit would leave the roster asserting *transferring*
        until some unrelated change happened to fire. Repeated starts inside the
        coalescing window are throttled in :meth:`begin_transfer` instead, which
        is where the per-file broadcast volume actually comes from.
        """
        if not cid or cid == "unknown":
            return
        with self._lock:
            count = self._transfer_counts.get(cid, 0)
            if count <= 0:
                return
            count -= 1
            if count > 0:
                self._transfer_counts[cid] = count
                return
            self._transfer_counts.pop(cid, None)
            device = self._devices.get(cid)
            if device is not None and device.connection is ConnectionState.CONNECTED:
                self._update(cid, activity=ActivityState.IDLE)
                self._emit(force=True)

    def prune(self, *, now: float | None = None) -> None:
        """Drop devices that have been offline longer than the retention window."""
        current = time.monotonic() if now is None else now
        with self._lock:
            expired = [
                cid
                for cid, since in self._offline_since.items()
                if current - since >= OFFLINE_RETENTION_S
            ]
            for cid in expired:
                self._offline_since.pop(cid, None)
                self._transfer_counts.pop(cid, None)
                self._last_transfer_emit.pop(cid, None)
                if cid != self._self_cid:
                    self._devices.pop(cid, None)
                    self._revision += 1
                    self._generation += 1
            if expired:
                self._emit(force=True)

    def close(self) -> None:
        self._closed = True

    # ── snapshot / events ────────────────────────────────────────────────

    def snapshot(self) -> GroupPresence:
        with self._lock:
            devices = tuple(sorted(self._devices.values(), key=lambda device: device.cid))
            return GroupPresence(
                authority_cid=self._authority_cid,
                authority_instance=self._authority_instance,
                generation=self._generation,
                revision=self._revision,
                devices=devices,
                updated_at=time.time(),
            )

    def apply_snapshot(self, payload: object) -> None:
        """Apply the selected master's authoritative snapshot (slave replica)."""
        snapshot = GroupPresence.from_payload(payload)
        with self._lock:
            if snapshot.authority_instance != self._authority_instance:
                self._authority_cid = snapshot.authority_cid
                self._authority_instance = snapshot.authority_instance
                self._generation = snapshot.generation
                self._revision = snapshot.revision
            elif (snapshot.generation, snapshot.revision) < (self._generation, self._revision):
                return
            else:
                self._generation = snapshot.generation
                self._revision = snapshot.revision
            self._devices = {device.cid: device for device in snapshot.devices}
            self._offline_since.clear()
        self._emit(force=True, preset=snapshot)

    def emit_local(self, *, force: bool = False) -> None:
        self._emit(force=force)

    def _emit(self, *, force: bool = False, preset: GroupPresence | None = None) -> None:
        if self._closed:
            return
        now = time.monotonic()
        if not force and now - self._last_progress_emit < PROGRESS_EMIT_INTERVAL_S:
            return
        self._last_progress_emit = now
        snapshot = preset if preset is not None else self.snapshot()
        emit_event(
            UiEventName.group_presence,
            presence=snapshot.to_payload(),
            self_cid=self._self_cid,
        )
        if self._change_callback is not None:
            try:
                self._change_callback()
            except Exception:
                if self._log is not None:
                    self._log.debug("presence change callback failed", exc_info=True)

    # ── internals ────────────────────────────────────────────────────────

    def _activity_on_join(self, cid: str) -> ActivityState:
        """A device first seen mid-serve is already transferring.

        The data plane may reach a peer before the roster has a row for it, so a
        fresh device joins with the activity its in-flight serves imply instead
        of ``unknown``.
        """
        return (
            ActivityState.TRANSFERRING
            if self._transfer_counts.get(cid, 0) > 0
            else ActivityState.UNKNOWN
        )

    def _add_or_update(self, device: DevicePresence) -> None:
        existed = device.cid in self._devices
        self._devices[device.cid] = device
        self._revision += 1
        if not existed:
            self._generation += 1

    def _update(self, cid: str, **changes: object) -> None:
        device = self._devices.get(cid)
        if device is None:
            return
        updated = DevicePresence(
            cid=device.cid,
            label=str(changes.get("label", device.label)),
            role=str(changes.get("role", device.role)),
            connection=changes.get("connection", device.connection),  # type: ignore[arg-type]
            activity=changes.get("activity", device.activity),  # type: ignore[arg-type]
            inventory=changes.get("inventory", device.inventory),  # type: ignore[arg-type]
            last_seen=changes.get("last_seen", device.last_seen),  # type: ignore[arg-type]
            backlog=changes.get("backlog", device.backlog),  # type: ignore[arg-type]
        )
        if updated != device:
            self._devices[cid] = updated
            self._revision += 1


_active: GroupPresenceCoordinator | None = None
_active_lock = threading.Lock()


def set_active(coordinator: GroupPresenceCoordinator | None) -> None:
    """Install the coordinator for the current p2p role (process-wide singleton)."""
    global _active
    with _active_lock:
        _active = coordinator


def get_active() -> GroupPresenceCoordinator | None:
    """Return the coordinator for the current p2p role, if any."""
    with _active_lock:
        return _active


def clear_active(coordinator: GroupPresenceCoordinator | None = None) -> None:
    """Clear the active coordinator when it is still the one being retired."""
    global _active
    with _active_lock:
        if coordinator is None or _active is coordinator:
            _active = None
