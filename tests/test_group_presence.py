"""Client group-presence coordinator transitions."""

from __future__ import annotations

import time

from hsync_common.models.presence import (
    ActivityState,
    Backlog,
    ConnectionState,
    InventoryState,
)

from hsync_client.p2p.presence import HTTPS_LEASE_S, GroupPresenceCoordinator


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
    coordinator.note_inventory_batch(["C"], ["C"])
    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.inventory is InventoryState.PUBLISHED

    coordinator.begin_transfer("C")
    assert _device(coordinator, "C").activity is ActivityState.TRANSFERRING

    coordinator.note_session("C", False, publishes_index=True)
    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    # The HTTPS bootstrap lease still keeps C online after its socket closes.
    assert c.connection is ConnectionState.CONNECTED
    coordinator.end_transfer("C")
    coordinator.prune(now=time.monotonic() + HTTPS_LEASE_S + 1.0)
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


def _up_to_date_count(coordinator: GroupPresenceCoordinator) -> int:
    """Connected devices whose published inventory leaves nothing pending."""
    return sum(
        device.connection is ConnectionState.CONNECTED
        and device.inventory is InventoryState.PUBLISHED
        and device.backlog is not None
        and device.backlog.pending_here == 0
        and device.backlog.pending_there == 0
        for device in coordinator.snapshot().devices
    )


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
    coordinator.note_inventory_batch(["C"], ["C"])
    coordinator.note_backlog("C", Backlog(pending_here=0, pending_there=0, held=7))

    assert _up_to_date_count(coordinator) == 1

    coordinator.note_backlog("C", Backlog(pending_here=2, pending_there=0, held=7))
    assert _up_to_date_count(coordinator) == 0


def test_clear_backlog_drops_a_stale_up_to_date_verdict():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("C", True, publishes_index=True)
    coordinator.note_inventory_batch(["C"], ["C"])
    coordinator.note_backlog("C", Backlog(pending_here=0, pending_there=0, held=4))
    assert _up_to_date_count(coordinator) == 1

    coordinator.clear_backlog()

    assert _device(coordinator, "C").backlog is None
    assert _up_to_date_count(coordinator) == 0


def test_bootstrap_admission_marks_a_publisher_pending_and_expected():
    """The HTTPS phase carries the inventory capability, so it blocks a pass."""
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")

    coordinator.note_data_activity("C", publishes_index=True)

    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.connection is ConnectionState.CONNECTED
    assert c.inventory is InventoryState.PENDING
    assert coordinator.expected_publishers() == {"C"}


def test_an_https_only_peer_expires_and_is_retained_then_dropped():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    now = time.monotonic()

    coordinator.note_data_activity("C", lease_s=5.0)
    coordinator.prune(now=now + 6.0)
    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.connection is ConnectionState.OFFLINE

    coordinator.prune(now=now + 6.0 + 121.0)
    assert all(device.cid != "C" for device in coordinator.snapshot().devices)


def test_a_snapshot_cannot_switch_stint_without_a_fresh_admission():
    coordinator = GroupPresenceCoordinator(self_cid="C", role="member")
    first = _presence_payload("A", "stint-1", 3, 1)
    second = _presence_payload("A", "stint-2", 0, 0)

    assert coordinator.apply_snapshot(first, expected_authority_cid="A", accept_stint=True)
    assert not coordinator.apply_snapshot(second, expected_authority_cid="A", accept_stint=False)
    assert coordinator.authority_instance == "stint-1"
    assert coordinator.apply_snapshot(second, expected_authority_cid="A", accept_stint=True)
    assert coordinator.authority_instance == "stint-2"


def test_a_snapshot_from_another_authority_is_rejected():
    coordinator = GroupPresenceCoordinator(self_cid="C", role="member")
    payload = _presence_payload("B", "stint-1", 1, 1)

    assert not coordinator.apply_snapshot(payload, expected_authority_cid="A")


def _presence_payload(authority: str, instance: str, generation: int, revision: int) -> dict:
    return {
        "authority_cid": authority,
        "authority_instance": instance,
        "generation": generation,
        "revision": revision,
        "updated_at": 0.0,
        "devices": [
            {
                "cid": authority,
                "label": authority,
                "role": "master",
                "connection": "connected",
                "activity": "idle",
                "inventory": "not_applicable",
            },
            {
                "cid": "C",
                "label": "C",
                "role": "member",
                "connection": "connected",
                "activity": "idle",
                "inventory": "pending",
            },
        ],
    }


def test_a_new_bootstrap_session_cannot_reuse_a_published_inventory():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    now = time.monotonic()
    coordinator.note_data_activity("C", publishes_index=True)
    coordinator.note_inventory_batch(["C"], ["C"])
    coordinator.prune(now=now + HTTPS_LEASE_S + 1.0)

    coordinator.note_data_activity("C", publishes_index=True)

    c = next(device for device in coordinator.snapshot().devices if device.cid == "C")
    assert c.connection is ConnectionState.CONNECTED
    assert c.inventory is InventoryState.PENDING
    assert c.backlog is None


def test_a_connected_publisher_cannot_be_flipped_to_not_applicable():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("B", True, publishes_index=True)
    assert coordinator.note_data_activity("B", publishes_index=False, client_ip="10.0.0.2")
    b = next(device for device in coordinator.snapshot().devices if device.cid == "B")
    assert b.inventory is InventoryState.PENDING


def test_the_authority_cannot_admit_its_own_cid_over_https():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    assert not coordinator.note_data_activity("A", publishes_index=True, client_ip="10.0.0.9")
    a = next(device for device in coordinator.snapshot().devices if device.cid == "A")
    assert a.inventory is InventoryState.NOT_APPLICABLE


def test_a_live_websocket_cid_cannot_be_reclaimed_from_another_ip():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("B", True, publishes_index=True)
    assert coordinator.note_data_activity("B", client_ip="10.0.0.2")
    assert not coordinator.note_data_activity("B", client_ip="10.0.0.3")


def test_an_inventory_batch_bumps_the_generation_once_per_commit():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("B", True, publishes_index=True)
    before = coordinator.generation

    coordinator.note_inventory_batch(("B",), {"B"}, commit_epoch=1)
    committed = coordinator.generation
    assert committed > before

    coordinator.note_inventory_batch(("B",), {"B"}, commit_epoch=1)
    assert coordinator.generation == committed

    coordinator.note_inventory_batch(("B",), {"B"}, commit_epoch=2)
    assert coordinator.generation > committed


def test_a_socket_close_during_a_serve_keeps_the_peer_connected():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")
    coordinator.note_session("B", True, publishes_index=True)

    coordinator.begin_transfer("B")
    coordinator.note_session("B", False, publishes_index=True)
    b = next(device for device in coordinator.snapshot().devices if device.cid == "B")
    assert b.connection is ConnectionState.CONNECTED

    coordinator.end_transfer("B")
    b = next(device for device in coordinator.snapshot().devices if device.cid == "B")
    assert b.connection is ConnectionState.OFFLINE


def test_touch_session_only_renews_an_admitted_peer():
    coordinator = GroupPresenceCoordinator(self_cid="A", role="master")

    assert not coordinator.touch_session("B")

    coordinator.note_data_activity("B", lease_s=0.1)
    assert coordinator.touch_session("B", lease_s=5.0)
    assert all(device.cid != "C" for device in coordinator.snapshot().devices)
    assert not coordinator.touch_session("C")
