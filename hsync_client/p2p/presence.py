"""Authoritative P2P group presence coordinator.

The serving node owns the roster: discovery hints, WebSocket sessions and
authenticated data-plane activity feed this object; it emits the versioned
``group_presence`` UI event and the wire frame the master broadcasts. A slave
applies the master's snapshot and overlays only its own local activity.

Consumers: ``hsync_client.p2p.handler`` (wiring and broadcast),
``hsync_client.p2p.master_channel`` (serving classification context),
``hsync-desktop`` (device summary/list) and the P2P presence protocol.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import replace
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

from hsync_client.runtime.known_devices import known_device_name, remember_device, remember_devices
from hsync_client.telemetry.events import UiEventName, emit_event

__all__ = ["GroupPresenceCoordinator", "clear_active", "get_active", "set_active"]

# Offline devices stay in the roster for this long, so a transient socket drop
# does not silently shrink the denominator the user is looking at.
OFFLINE_RETENTION_S = 120.0
# A peer that only uses the HTTPS data plane has no WebSocket close event. Its
# admission lease is renewed by each bootstrap poll and expires without traffic,
# so a crashed newcomer cannot stay "connected" forever.
HTTPS_LEASE_S = 30.0
# Discovery hints that never become an admitted peer are dropped after this
# window; the roster is bounded so a hostile or stale discovery set cannot grow
# the presence frame without limit.
DISCOVERED_RETENTION_S = 120.0
MAX_DEVICES = 256
# Progress-only changes are coalesced; membership/state changes are immediate.
PROGRESS_EMIT_INTERVAL_S = 1.0


class GroupPresenceCoordinator:
    """Live roster for one serving stint, or a replica of the selected master."""

    def __init__(
        self,
        *,
        self_cid: str,
        self_name: str | None = None,
        role: str = "member",
        log: Any | None = None,
    ) -> None:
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
        # WebSocket admissions and HTTPS bootstrap leases are independent
        # liveness paths: a device is online while at least one is live.
        self._ws_connected: set[str] = set()
        self._lease_until: dict[str, float] = {}
        self._lease_ip: dict[str, str] = {}
        self._commit_epoch_seen: int | None = None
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
                label=self_name,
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

    def note_discovered(self, cid: str) -> None:
        with self._lock:
            device = self._devices.get(cid)
            if device is None:
                if not self._can_add_device():
                    if self._log is not None:
                        self._log.warning("Group roster is full; ignoring discovered peer")
                    return
                self._add_or_update(
                    build_device(
                        cid,
                        label=known_device_name(cid),
                        connection=ConnectionState.DISCOVERED,
                        inventory=InventoryState.UNKNOWN,
                        last_seen=time.time(),
                    )
                )
            elif device.connection is ConnectionState.OFFLINE:
                self._offline_since.pop(cid, None)
                self._update(cid, connection=ConnectionState.DISCOVERED, last_seen=time.time())
            elif device.connection is ConnectionState.DISCOVERED:
                # Refresh the retention window on every announcement without
                # bumping the revision or broadcasting for each mDNS heartbeat.
                self._devices[cid] = replace(device, last_seen=time.time())
                return
            else:
                return
            self._emit(force=True)

    def note_session(self, cid: str, connected: bool, *, publishes_index: bool) -> None:
        """Record a WebSocket admission or its close.

        An HTTPS bootstrap lease can keep the device online across a WebSocket
        close; the close only marks it offline when no lease is live.
        """
        if not cid or cid == "unknown":
            return
        with self._lock:
            if connected:
                self._ws_connected.add(cid)
                self._offline_since.pop(cid, None)
                inventory = (
                    InventoryState.PENDING if publishes_index else InventoryState.NOT_APPLICABLE
                )
                existing = self._devices.get(cid)
                if existing is None:
                    if not self._can_add_device():
                        if self._log is not None:
                            self._log.warning("Group roster is full; refusing a new session")
                        return
                    self._add_or_update(
                        build_device(
                            cid,
                            label=known_device_name(cid),
                            connection=ConnectionState.CONNECTED,
                            activity=self._activity_on_join(cid),
                            inventory=inventory,
                            last_seen=time.time(),
                        )
                    )
                else:
                    was_connected = existing.connection is ConnectionState.CONNECTED
                    changes: dict[str, object] = {
                        "connection": ConnectionState.CONNECTED,
                        "inventory": (
                            existing.inventory
                            if was_connected and existing.inventory is InventoryState.PUBLISHED
                            else inventory
                        ),
                        "last_seen": time.time(),
                        "label": known_device_name(cid) or existing.label,
                    }
                    if not was_connected:
                        # A new admitted session cannot reuse the previous one's
                        # committed inventory or backlog.
                        changes["activity"] = self._activity_on_join(cid)
                        changes["backlog"] = None
                        self._offline_since.pop(cid, None)
                    self._update(cid, **changes)
                self._emit(force=True)
            else:
                self._ws_connected.discard(cid)
                if (
                    time.monotonic() < self._lease_until.get(cid, 0.0)
                    or self._transfer_counts.get(cid, 0) > 0
                ):
                    return
                self._update(cid, connection=ConnectionState.OFFLINE, activity=ActivityState.IDLE)
                self._offline_since[cid] = time.monotonic()
                self._emit(force=True)

    def note_data_activity(
        self,
        cid: str,
        *,
        lease_s: float = HTTPS_LEASE_S,
        publishes_index: bool | None = None,
        client_ip: str | None = None,
        label: str | None = None,
    ) -> bool:
        """Record an admitted HTTPS bootstrap request and renew its lease.

        This is called only after the presence endpoint has accepted the request
        (valid protocol, valid or freshly issued session token); arbitrary
        authenticated data-plane requests must not invent roster membership.
        ``publishes_index`` is the declared inventory capability, so a newcomer
        is expected (``pending``) and blocks a certified comparison during its
        first sync. ``None`` means "unknown capability", which keeps the device
        connected but out of the expected-publisher set. ``label`` is the name
        the device declared; it is remembered only once the request is accepted.
        """
        if not cid or cid in ("unknown", self._self_cid):
            return False
        now = time.monotonic()
        with self._lock:
            existing = self._devices.get(cid)
            if existing is None and not self._can_add_device():
                return False
            bound_ip = self._lease_ip.get(cid)
            if (
                existing is not None
                and existing.connection is ConnectionState.CONNECTED
                and cid in self._ws_connected
                and bound_ip
                and client_ip
                and bound_ip != client_ip
            ):
                # A live WebSocket device cannot be re-admitted over HTTPS from
                # another address; the WSS registry owns that collision.
                return False
            remember_device(cid, label)
            self._lease_until[cid] = now + max(lease_s, 0.0)
            if client_ip:
                self._lease_ip[cid] = client_ip
            if existing is None:
                inventory = InventoryState.UNKNOWN
                if publishes_index is True:
                    inventory = InventoryState.PENDING
                elif publishes_index is False:
                    inventory = InventoryState.NOT_APPLICABLE
                self._add_or_update(
                    build_device(
                        cid,
                        label=known_device_name(cid),
                        connection=ConnectionState.CONNECTED,
                        activity=self._activity_on_join(cid),
                        inventory=inventory,
                        last_seen=time.time(),
                    )
                )
                self._emit(force=True)
                return True
            self._offline_since.pop(cid, None)
            was_connected = existing.connection is ConnectionState.CONNECTED
            changes: dict[str, object] = {
                "last_seen": time.time(),
                "label": known_device_name(cid) or existing.label,
            }
            if not was_connected:
                # A bootstrap re-admission starts a new session: the previous
                # inventory/backlog/activity belong to a session that ended.
                changes["connection"] = ConnectionState.CONNECTED
                changes["activity"] = self._activity_on_join(cid)
                changes["backlog"] = None
                if publishes_index is True:
                    changes["inventory"] = InventoryState.PENDING
                elif publishes_index is False:
                    changes["inventory"] = InventoryState.NOT_APPLICABLE
                else:
                    changes["inventory"] = InventoryState.UNKNOWN
            # A claim from an already-connected device never rewrites the
            # capability: the WSS admission owns it. This prevents a member from
            # flipping a pending publisher to not_applicable.
            self._update(cid, **changes)
            self._emit()
            return True

    def note_inventory_batch(
        self,
        live_cids: Iterable[str],
        published_cids: Iterable[str],
        *,
        commit_epoch: int | None = None,
    ) -> None:
        """Mirror one store-change notification into the roster efficiently.

        A commit epoch changes when a peer commits new inventory content, so the
        generation advances once per real commit instead of once per accepted
        frame and per already-published peer.
        """
        live = {cid for cid in live_cids if cid}
        published = {cid for cid in published_cids if cid}
        changed = False
        with self._lock:
            for cid in live:
                if cid not in self._devices:
                    self.note_session(cid, True, publishes_index=True)
                target = InventoryState.PUBLISHED if cid in published else InventoryState.PENDING
                before = self._devices.get(cid)
                self._update(cid, inventory=target)
                changed = changed or self._devices.get(cid) != before
            if commit_epoch is not None and commit_epoch != self._commit_epoch_seen:
                self._commit_epoch_seen = commit_epoch
                self._generation += 1
                changed = True
            if changed:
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
                if cid not in self._ws_connected and time.monotonic() >= self._lease_until.get(
                    cid, 0.0
                ):
                    # The transfer was the last proof of life: now it is done.
                    self._update(
                        cid, connection=ConnectionState.OFFLINE, activity=ActivityState.IDLE
                    )
                    self._offline_since[cid] = time.monotonic()
                self._emit(force=True)

    def touch_session(
        self,
        cid: str,
        *,
        lease_s: float = HTTPS_LEASE_S,
        client_ip: str | None = None,
    ) -> bool:
        """Renew liveness for an already admitted peer without changing scope.

        Used by authenticated data-plane requests and by a transfer start; it
        never adds a device or rewrites its inventory/capability.
        """
        if not cid or cid in ("unknown", self._self_cid):
            return False
        with self._lock:
            device = self._devices.get(cid)
            if device is None or device.connection is not ConnectionState.CONNECTED:
                return False
            self._lease_until[cid] = time.monotonic() + max(lease_s, 0.0)
            if client_ip:
                self._lease_ip[cid] = client_ip
            return True

    def prune(self, *, now: float | None = None) -> None:
        """Expire leases, mark silent peers offline and drop stale/member rows.

        The serving loop calls this on every re-entry, so a peer that stops
        polling or disconnects reaches ``offline`` and then leaves the roster
        after the retention window even when nothing else changes.
        """
        current = time.monotonic() if now is None else now
        changed = False
        with self._lock:
            for cid, until in list(self._lease_until.items()):
                if until > current:
                    continue
                self._lease_until.pop(cid, None)
                self._lease_ip.pop(cid, None)
                if (
                    cid in self._ws_connected
                    or cid == self._self_cid
                    or self._transfer_counts.get(cid, 0) > 0
                ):
                    continue
                device = self._devices.get(cid)
                if device is not None and device.connection is ConnectionState.CONNECTED:
                    self._update(
                        cid, connection=ConnectionState.OFFLINE, activity=ActivityState.IDLE
                    )
                    self._offline_since[cid] = current
                    changed = True

            stale_discovered = [
                cid
                for cid, device in self._devices.items()
                if cid != self._self_cid
                and cid not in self._ws_connected
                and cid not in self._lease_until
                and device.connection is ConnectionState.DISCOVERED
                and device.last_seen is not None
                and time.time() - device.last_seen >= DISCOVERED_RETENTION_S
            ]
            expired_offline = [
                cid
                for cid, since in self._offline_since.items()
                if current - since >= OFFLINE_RETENTION_S
            ]
            for cid in stale_discovered + expired_offline:
                self._forget(cid)
                changed = True

            while len(self._devices) > MAX_DEVICES:
                victim = self._eviction_candidate()
                if victim is None:
                    break
                self._forget(victim)
                changed = True
            if changed:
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

    def apply_snapshot(
        self,
        payload: object,
        *,
        expected_authority_cid: str | None = None,
        accept_stint: bool = True,
    ) -> bool:
        """Apply the selected master's authoritative snapshot (slave replica).

        ``expected_authority_cid`` pins the snapshot to the endpoint this replica
        was admitted to. ``accept_stint`` is true only for the first snapshot of
        a fresh connection/admission: a later frame cannot switch the serving
        stint merely by naming a different ``authority_instance``. Returns
        whether the snapshot was applied.
        """
        snapshot = GroupPresence.from_payload(payload)
        with self._lock:
            if (
                expected_authority_cid is not None
                and snapshot.authority_cid != expected_authority_cid
            ):
                return False
            if snapshot.authority_instance == self._authority_instance:
                if snapshot.authority_cid != self._authority_cid:
                    return False
                if (snapshot.generation, snapshot.revision) < (self._generation, self._revision):
                    return False
                self._generation = snapshot.generation
                self._revision = snapshot.revision
            else:
                if not accept_stint:
                    return False
                self._authority_cid = snapshot.authority_cid
                self._authority_instance = snapshot.authority_instance
                self._generation = snapshot.generation
                self._revision = snapshot.revision
                self._ws_connected.clear()
                self._lease_until.clear()
                self._lease_ip.clear()
                self._offline_since.clear()
                self._transfer_counts.clear()
                self._last_transfer_emit.clear()
            self._devices = {device.cid: device for device in snapshot.devices}
        remember_devices(
            {
                device.cid: device.label
                for device in snapshot.devices
                if device.cid != self._self_cid
            }
        )
        self._emit(force=True, preset=snapshot)
        return True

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

    def _forget(self, cid: str) -> None:
        """Remove every per-device trace and invalidate the scope when needed."""
        device = self._devices.pop(cid, None)
        self._offline_since.pop(cid, None)
        self._lease_until.pop(cid, None)
        self._lease_ip.pop(cid, None)
        self._ws_connected.discard(cid)
        self._transfer_counts.pop(cid, None)
        self._last_transfer_emit.pop(cid, None)
        self._revision += 1
        if device is not None and self._scope_key(device) != (False, InventoryState.UNKNOWN):
            self._generation += 1

    def _eviction_candidate(self) -> str | None:
        """Pick the least useful non-connected, non-self row for the roster cap.

        Connected devices are admitted publishers: evicting one would silently
        remove it from the expected set and could certify a false "in sync".
        """
        candidates = [
            device
            for cid, device in self._devices.items()
            if cid != self._self_cid and device.connection is not ConnectionState.CONNECTED
        ]
        if not candidates:
            return None
        candidates.sort(
            key=lambda device: (
                device.connection is ConnectionState.DISCOVERED,
                device.last_seen or 0.0,
            )
        )
        return candidates[0].cid

    def _can_add_device(self) -> bool:
        """Whether a new row can be admitted without evicting a publisher."""
        return len(self._devices) < MAX_DEVICES or self._eviction_candidate() is not None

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

    @staticmethod
    def _scope_key(device: DevicePresence) -> tuple[bool, InventoryState]:
        """Inputs whose change invalidates a comparison already in flight.

        Discovery-only and offline peers never enter the expected set, so their
        appearance/expiry must not cancel a serving pass.
        """
        connected = device.connection is ConnectionState.CONNECTED
        return connected, device.inventory if connected else InventoryState.UNKNOWN

    def _add_or_update(self, device: DevicePresence) -> None:
        existed = device.cid in self._devices
        self._devices[device.cid] = device
        self._revision += 1
        if not existed:
            if self._scope_key(device) != (False, InventoryState.UNKNOWN):
                self._generation += 1
            while len(self._devices) > MAX_DEVICES:
                victim = self._eviction_candidate()
                if victim is None:
                    break
                self._forget(victim)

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
            if self._scope_key(updated) != self._scope_key(device):
                self._generation += 1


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
