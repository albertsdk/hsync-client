# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""With a group key a remote peer counts in the election only once proven."""

from __future__ import annotations

import time

import pytest
from hsync_common.protocol.p2p import EPOCH_MAX
from hsync_common.protocol.peer_auth import ElectionState

from hsync_client.p2p import peer_probe
from hsync_client.p2p import peers as peers_module
from hsync_client.p2p.peer_probe import PeerProver
from hsync_client.p2p.peer_session import UNPROVEN_DEVICE_MESSAGE, PeerAuthError
from hsync_client.p2p.peers import Peer, PeerManager

LOCAL = "TestLocalXX1234567890"
REMOTE = "TestClientA1234567890"
FINGERPRINT = "ab" * 32


def _manager() -> PeerManager:
    return PeerManager(local_cid=LOCAL, bucket="shared", require_proof=True)


def _peer(fingerprint: str = FINGERPRINT, **changes) -> Peer:
    values = {
        "cid": REMOTE,
        "bucket": "shared",
        "address": "192.168.1.9",
        "port": 4000,
        "use_https": True,
        "cert_fingerprint": fingerprint,
        "server_ready": True,
        "prefer_master": True,
        "epoch": EPOCH_MAX,
    } | changes
    return Peer(**values)


def _state(**changes) -> ElectionState:
    values = {
        "server_ready": True,
        "epoch": 1,
        "prefer_master": False,
        "never_master": False,
        "inbound": False,
        "sync_direction": "bidirectional",
    } | changes
    return ElectionState(**values)


def test_an_unproven_advertiser_never_takes_the_role_of_a_serving_master() -> None:
    manager = _manager()
    manager.elect()
    manager.set_local_server_ready(True)

    manager.add_peer(_peer())

    assert manager.is_master()
    assert manager.epoch == 1, "an advertised term must not raise ours"


def test_an_unproven_advertiser_does_not_stall_the_group() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.elect()

    assert manager.is_master()


def test_the_claim_is_held_while_the_first_proof_is_sought() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.probe_started(REMOTE)
    manager.elect()
    assert not manager.is_master()

    manager.record_proof(_peer(), _state())

    assert manager.get_master_cid() == REMOTE


def test_the_claim_is_taken_when_the_proof_never_comes(monkeypatch) -> None:
    monkeypatch.setattr(peers_module, "FIRST_PROOF_GRACE_S", 0.0)
    manager = _manager()
    manager.add_peer(_peer())
    manager.probe_started(REMOTE)

    manager.reconcile_stale_peers()

    assert manager.is_master()


def test_the_proven_state_wins_over_the_advertisement() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.record_proof(_peer(), _state(server_ready=False, never_master=True))

    assert manager.get_master_cid() == LOCAL


def test_another_certificate_does_not_replace_a_proven_record() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.record_proof(_peer(), _state())

    manager.add_peer(_peer("cd" * 32, address="192.168.1.66"))

    master = manager.get_master()
    assert master is not None
    assert (master.cert_fingerprint, master.address) == (FINGERPRINT, "192.168.1.9")


def test_a_refused_proof_ends_the_standing_at_once() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.record_proof(_peer(), _state())

    manager.probe_failed(REMOTE, FINGERPRINT, rejected=True)

    assert manager.is_master()


def test_a_peer_that_stops_answering_keeps_its_standing_for_a_while() -> None:
    manager = _manager()
    manager.add_peer(_peer())
    manager.record_proof(_peer(), _state())

    manager.probe_failed(REMOTE, FINGERPRINT, rejected=False)

    assert manager.get_master_cid() == REMOTE


def _wait(condition) -> None:
    deadline = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


@pytest.mark.parametrize("proves", [True, False])
def test_the_prover_probes_advertised_peers(proves: bool) -> None:
    probed: list[str] = []

    def probe(peer: Peer) -> ElectionState:
        probed.append(peer.cid)
        if proves:
            return _state()
        raise PeerAuthError("no proof")

    manager = _manager()
    prover = PeerProver(manager, probe)
    manager.set_proof_requester(prover.request)
    try:
        manager.add_peer(_peer())
        _wait(lambda: probed and not manager._first_probes)
        manager.add_peer(_peer())
        manager.elect()

        assert manager.get_master_cid() == (REMOTE if proves else LOCAL)
        assert probed == [REMOTE], "an unchanged advertisement is not probed again at once"
    finally:
        prover.close()


def test_a_device_without_the_key_is_reported_once(monkeypatch) -> None:
    events: list[str] = []
    monkeypatch.setattr(
        peer_probe, "emit_event", lambda _name, **data: events.append(data["message"])
    )
    clock = [0.0]

    def probe(_peer):
        raise PeerAuthError("the peer did not prove it holds the group key")

    manager = _manager()
    prover = PeerProver(manager, probe, clock=lambda: clock[0])
    try:
        for _ in range(3):
            prover.request(_peer())
            _wait(lambda: not prover._in_flight)
            clock[0] += peer_probe.MAX_RETRY_S + 1
    finally:
        prover.close()

    assert events == [UNPROVEN_DEVICE_MESSAGE]
