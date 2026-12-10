"""Client group-presence coordinator transitions."""

from __future__ import annotations

from hsync_common.models.presence import (
    ActivityState,
    Backlog,
    ConnectionState,
    InventoryState,
)

from hsync_client.group_presence import GroupPresenceCoordinator


def test_master_roster_attributes_data_plane_and_inventory_states():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")

    coordinator.note_data_activity("C")
    snapshot = coordinator.snapshot()
    c = next(device for device in snapshot.devices if device.cid == "C")
    assert c.connection is ConnectionState.CONNECTED
    assert c.inventory is InventoryState.UNKNOWN
    assert coordinator.expected_publishers() == set()

    coordinator.note_session("C", True, publishes_index=True)
    assert coordinator.expected_publishers() == {"C"}
    coordinator.note_inventory("C", published=True)
    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.inventory is InventoryState.PUBLISHED

    coordinator.begin_transfer("C")
    assert coordinator.snapshot().syncing_count == 1

    coordinator.note_session("C", False, publishes_index=True)
    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.connection is ConnectionState.OFFLINE


def test_apply_snapshot_replaces_the_replica_and_ignores_stale_revisions():
    master = GroupPresenceCoordinator(self_cid="A", role="master")
    master.note_session("C", True, publishes_index=True)
    slave = GroupPresenceCoordinator(self_cid="C", role="member")

    slave.apply_snapshot(master.snapshot().to_payload())
    assert slave.snapshot().authority_cid == "A"
    assert {device.cid for device in slave.snapshot().devices} == {"A", "C"}

    stale = master.snapshot().to_payload()
    stale["revision"] = 0
    slave.apply_snapshot(stale)
    assert {device.cid for device in slave.snapshot().devices} == {"A", "C"}


def _device(coordinator: GroupPresenceCoordinator, cid: str):
    return next(device for device in coordinator.snapshot().devices if device.cid == cid)


def test_concurrent_serves_keep_a_peer_transferring_until_the_last_ends():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("C", True, publishes_index=True)

    coordinator.begin_transfer("C")
    coordinator.begin_transfer("C")
    assert _device(coordinator, "C").activity is ActivityState.TRANSFERRING

    coordinator.end_transfer("C")
    assert _device(coordinator, "C").activity is ActivityState.TRANSFERRING

    coordinator.end_transfer("C")
    assert _device(coordinator, "C").activity is ActivityState.IDLE
    # An extra end is a no-op, not a way to force an idle while another serves.
    coordinator.end_transfer("C")
    assert _device(coordinator, "C").activity is ActivityState.IDLE


def test_zero_backlog_makes_a_published_device_up_to_date():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("C", True, publishes_index=True)
    coordinator.note_inventory("C", published=True)
    coordinator.note_backlog("C", Backlog(pending_here=0, pending_there=0, held=7))

    assert coordinator.snapshot().up_to_date_count == 1

    coordinator.note_backlog("C", Backlog(pending_here=2, pending_there=0, held=7))
    assert coordinator.snapshot().up_to_date_count == 0


def test_clear_backlog_drops_a_stale_up_to_date_verdict():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("C", True, publishes_index=True)
    coordinator.note_inventory("C", published=True)
    coordinator.note_backlog("C", Backlog(pending_here=0, pending_there=0, held=4))
    assert coordinator.snapshot().up_to_date_count == 1

    coordinator.clear_backlog()

    assert _device(coordinator, "C").backlog is None
    assert coordinator.snapshot().up_to_date_count == 0
