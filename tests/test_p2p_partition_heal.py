# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Two serving masters converge on one when they see each other again (ADR-0055)."""

import pytest
from hsync_common.protocol.p2p import EPOCH_MAX

from hsync_client.p2p.peer_models import HEARTBEAT_SOURCE
from hsync_client.p2p.peers import Peer, PeerManager

LOW, HIGH = "A" * 21, "B" * 21


def _manager(cid: str) -> PeerManager:
    return PeerManager(cid, "b")


def _record(cid: str, *, ready: bool, epoch: int) -> Peer:
    address = "10.0.0.1" if cid == LOW else "10.0.0.2"
    return Peer(cid=cid, bucket="b", address=address, port=1, server_ready=ready, epoch=epoch)


def _exchange(low: PeerManager, high: PeerManager) -> None:
    """Each side receives the other's current (serving) record."""
    low.add_peer(_record(HIGH, ready=True, epoch=high.epoch))
    high.add_peer(_record(LOW, ready=True, epoch=low.epoch))


def test_equal_mandates_leave_one_master():
    low, high = _manager(LOW), _manager(HIGH)
    low.add_peer(_record(HIGH, ready=False, epoch=0))
    high.add_peer(_record(LOW, ready=False, epoch=0))
    low.set_local_server_ready(True)
    high.set_local_server_ready(True)

    _exchange(low, high)

    assert (low.is_master(), high.is_master()) == (True, False)


def test_the_later_mandate_wins_after_the_old_master_was_forgotten():
    """The term of an expired master still counts: its successor opens above it."""
    low, high = _manager(LOW), _manager(HIGH)
    low.add_peer(_record(HIGH, ready=False, epoch=0))
    low.set_local_server_ready(True)
    high.add_peer(_record(LOW, ready=True, epoch=low.epoch))
    high.remove_peer(LOW)
    high.set_local_server_ready(True)
    assert high.epoch == low.epoch + 1

    _exchange(low, high)

    assert (low.is_master(), high.is_master()) == (False, True)


def test_a_term_alone_triggers_the_election():
    """A known peer that only raises its term must still trigger a re-election."""
    low = _manager(LOW)
    low.add_peer(_record(HIGH, ready=True, epoch=0))
    low.set_local_server_ready(True)
    assert low.is_master()

    low.add_peer(_record(HIGH, ready=True, epoch=low.epoch + 1))

    assert not low.is_master()


def test_a_restarted_node_does_not_take_over_a_serving_master():
    """A term lives in memory only: a restart that finds the master late must yield."""
    low = _manager(LOW)
    low.add_peer(_record(HIGH, ready=True, epoch=4))
    low.remove_peer(HIGH)
    low.set_local_server_ready(True)
    restarted = _manager(HIGH)
    restarted.set_local_server_ready(True)

    _exchange(low, restarted)

    assert (low.is_master(), restarted.is_master()) == (True, False)


def test_a_lagging_source_settles_on_the_current_term():
    """mDNS and a discovery server may disagree until the slower one refreshes."""
    low, high = _manager(LOW), _manager(HIGH)
    low.register_source("rdv", unit="samples", window=3)
    low.add_peer(_record(HIGH, ready=False, epoch=0), source=HEARTBEAT_SOURCE)
    low.set_local_server_ready(True)
    high.add_peer(_record(LOW, ready=True, epoch=low.epoch))
    high.set_local_server_ready(True)

    low.add_peer(_record(HIGH, ready=True, epoch=high.epoch), source=HEARTBEAT_SOURCE)
    low.add_peer(_record(HIGH, ready=False, epoch=0), source="rdv")
    low.add_peer(_record(HIGH, ready=True, epoch=high.epoch), source="rdv")

    assert (low.is_master(), high.is_master()) == (False, True)


@pytest.mark.parametrize(("announced", "kept"), [(-5, 0), (EPOCH_MAX + 1, EPOCH_MAX)])
def test_a_term_outside_the_wire_domain_is_clamped(announced, kept):
    """The mDNS TXT value is free text: it must not out-rank every valid term."""
    low = _manager(LOW)
    for _ in range(2):  # discovery, then update
        low.add_peer(_record(HIGH, ready=True, epoch=announced))
        assert low.get_alive_peers()[0].epoch == kept
