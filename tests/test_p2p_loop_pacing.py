# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The rendezvous loop never spins while the elected master is not ready."""

import threading
import time
from unittest.mock import MagicMock

import pytest
from hsync_common.exit_codes import ExitCode

import hsync_client.p2p.handler as handler
from hsync_client.p2p.peers import Peer, PeerManager
from hsync_client.p2p.rendezvous.rdv import RdvRendezvous

LOCAL, MASTER = "Z" * 21, "A" * 21


def _master(*, ready: bool = False) -> Peer:
    return Peer(cid=MASTER, bucket="b", address="10.0.0.1", port=1, server_ready=ready)


@pytest.fixture
def manager() -> PeerManager:
    manager = PeerManager(LOCAL, "b")
    manager.add_peer(_master())
    return manager


@pytest.fixture
def rdv_only(manager) -> RdvRendezvous:
    """The plan of a node whose only discovery source is one server."""
    plan = RdvRendezvous(LOCAL, "b", rendezvous_host="127.0.0.1", udp_enabled=False)
    plan._peer_manager = manager
    return plan


def test_a_known_peer_does_not_cancel_the_wait(rdv_only):
    rdv_only.wait_for_rendezvous(timeout=5.0)  # consumes the peer's own arrival

    start = time.monotonic()
    rdv_only.wait_for_rendezvous(timeout=0.3)

    assert time.monotonic() - start >= 0.3


def test_the_master_becoming_ready_ends_the_wait(rdv_only, manager):
    rdv_only.wait_for_rendezvous(timeout=5.0)
    timer = threading.Timer(0.1, manager.add_peer, args=[_master(ready=True)])

    start = time.monotonic()
    timer.start()
    rdv_only.wait_for_rendezvous(timeout=10.0)
    timer.join()

    assert time.monotonic() - start < 5.0


def test_a_zero_wait_returns_without_peers():
    """A retry requested by a lost link must not park until a peer shows up."""
    plan = RdvRendezvous(LOCAL, "b", rendezvous_host="127.0.0.1", udp_enabled=False)
    plan._peer_manager = PeerManager(LOCAL, "b")
    waiter = threading.Thread(target=plan.wait_for_rendezvous, args=(0,), daemon=True)

    waiter.start()
    waiter.join(timeout=5.0)

    assert not waiter.is_alive()


def test_an_expired_one_shot_ends_when_the_master_is_not_ready(manager, monkeypatch):
    """With the window over the waits are zero-length: going on would only spin."""
    events: list[object] = []
    monkeypatch.setattr(handler, "emit_event", lambda name, **_kw: events.append(name))

    verdict = handler._rendezvous_loop_gate(manager, MagicMock(), time.monotonic() - 1, MagicMock())

    assert verdict == ("return", int(ExitCode.P2P_NO_PEER))
    assert events == [handler.UiEventName.no_peers]


@pytest.mark.parametrize(
    ("ready", "remaining"), [(True, -1), (False, 60)], ids=["ready", "window-open"]
)
def test_a_one_shot_goes_on_while_it_can_still_sync(manager, ready, remaining):
    manager.add_peer(_master(ready=ready))

    verdict = handler._rendezvous_loop_gate(
        manager, MagicMock(), time.monotonic() + remaining, MagicMock()
    )

    assert verdict == ("proceed", 0)
