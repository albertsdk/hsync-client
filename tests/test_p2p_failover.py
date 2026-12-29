# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Failover signalling of the p2p rendezvous loop.

Three facts the loop must act on instead of waiting a discovery record out:

* a master that answers **no** transport is gone, so its record is demoted after
  a bounded number of failed rounds (a fresh announce proves the peer announces,
  never that it is reachable);
* a session that died on a healthy link reconnects at once, while a flapping one
  keeps the heartbeat cadence as its throttle;
* "no master" carries *why* (nobody else running vs. nobody allowed to serve).
"""

from __future__ import annotations

import os
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

from hsync_common.protocol.events import parse_event_line

import hsync_client.p2p.handler as handler
import hsync_client.p2p.transport.master_connect as master_connect
from hsync_client.p2p.handler import (
    RETRY_IMMEDIATE_MIN_SESSION_S,
    _request_immediate_retry,
    _run_as_slave,
    _session_loss_warrants_immediate_retry,
    _wait_for_rendezvous,
    _warn_no_master,
)
from hsync_client.p2p.peers import Peer, PeerManager
from hsync_client.telemetry import events

LOCAL = "slave"
MASTER = "master"


class _Log:
    def __getattr__(self, name):
        return lambda *args, **kwargs: None


def _config() -> dict:
    return {
        "CID": LOCAL,
        "P2P_GROUP": None,
        "REMOTE_BUCKET": "shared",
        "LOCAL_BUCKET": "/tmp",
        "P2P_SERVE_BLOCKS": True,
        "P2P_FETCH_FROM_PEERS": True,
        "P2P_PUBLISH_INVENTORY": True,
        "HTTP_TIMEOUT": 30,
        "P2P_KEY": "secret",
        "REQUEST_HEADERS": {},
        "API": {"buckets": "", "events": ""},
        "DRYRUN": False,
    }


def _manager() -> PeerManager:
    pm = PeerManager(local_cid=LOCAL, bucket="shared", group="home")
    pm.add_peer(
        Peer(
            cid=MASTER,
            bucket="shared",
            address="10.0.0.2",
            port=8443,
            group="home",
            use_https=True,
            cert_fingerprint="ab" * 32,
            server_ready=True,
            prefer_master=True,
            connected=0,
        )
    )
    return pm


def _isolate(monkeypatch) -> None:
    """Reset the module-level transport state each test shares."""
    monkeypatch.setattr(master_connect, "_master_unreachable_rounds", {})
    monkeypatch.setattr(master_connect, "_active_direct_tunnel", None)
    monkeypatch.setattr(master_connect, "_active_relay_dialer", None)
    monkeypatch.setattr(master_connect, "_relay_liveness", None)
    monkeypatch.setattr(master_connect, "_direct_liveness", None)
    monkeypatch.setattr(master_connect, "_direct_warning_cid", None)
    monkeypatch.setattr(handler, "_retry_immediately", False)


def _unreachable(monkeypatch) -> None:
    """Every transport tier fails without touching the network."""
    monkeypatch.setattr(handler, "_evaluate_master_pin", lambda *a, **k: True)
    monkeypatch.setattr(handler, "_select_master_endpoint", lambda *a, **k: None)
    monkeypatch.setattr(handler, "_direct_master_endpoint", lambda *a, **k: None)
    monkeypatch.setattr(handler, "_relay_master_endpoint", lambda *a, **k: None)
    monkeypatch.setattr(handler, "_endpoint_retry_delay", lambda config: 0.0)
    monkeypatch.setattr(handler, "emit_event", lambda *a, **k: None)


def test_an_alternative_path_retracts_the_relay_notice(monkeypatch):
    """The notice must not outlive the fallback it described.

    When the master answers on a direct TCP candidate again, the session is no
    longer relayed, so a standing ``p2p_quic`` warning would be a lie.
    """
    _isolate(monkeypatch)
    monkeypatch.setattr(handler, "_evaluate_master_pin", lambda *a, **k: True)
    monkeypatch.setattr(handler, "_select_master_endpoint", lambda *a, **k: ("10.0.0.2", 8443))
    monkeypatch.setattr(handler, "challenge_peer", lambda *a, **k: MagicMock())
    monkeypatch.setattr(handler, "open_session", lambda *a, **k: "t" * 64)
    monkeypatch.setattr(handler, "set_config", lambda *a, **k: None)
    monkeypatch.setattr(handler, "emit_event", lambda *a, **k: None)
    monkeypatch.setattr(handler, "P2PSourceResolver", lambda *a, **k: object())
    monkeypatch.setattr(handler, "_restore_relay_transfer_tuning", lambda *a, **k: None)
    monkeypatch.setattr(handler, "_refresh_p2p_network_tuning", lambda *a, **k: None)
    monkeypatch.setattr(
        "hsync_client.net.timesync.start_authority_clock_offset_probe", lambda *a, **k: None
    )
    monkeypatch.setattr(master_connect, "_direct_warning_cid", MASTER)

    read_fd, write_fd = os.pipe()
    events.init_emitter(write_fd)
    events.reset_warning_dedup()
    events.emit_warning(
        "relayed", source="p2p_quic", reason="direct_unavailable"
    )  # the condition is standing
    try:
        conn = handler._connect_to_master(
            _config(),
            _Log(),
            _manager().get_master(),
            None,
            _manager(),
            one_shot=True,
            wait_indefinitely_for_peer=False,
            notified=None,
        )
    finally:
        events.get_emitter().close()

    assert isinstance(conn, handler._SlaveMasterConn)
    assert conn.tunneled is False
    chunks: list[bytes] = []
    while True:
        chunk = os.read(read_fd, 65536)
        if not chunk:
            break
        chunks.append(chunk)
    os.close(read_fd)
    parsed = [parse_event_line(line) for line in b"".join(chunks).decode().splitlines()]
    cleared = [e for e in parsed if e and e["event"] == "warning_cleared"]
    assert [e["source"] for e in cleared] == ["p2p_quic"]


def test_a_master_that_answers_no_transport_is_demoted_after_the_limit(monkeypatch):
    """Without the demotion the group waits for the record to expire (minutes)."""
    _isolate(monkeypatch)
    _unreachable(monkeypatch)
    pm = _manager()

    for _ in range(master_connect.MASTER_UNREACHABLE_ROUNDS - 1):
        assert _run_as_slave(_config(), _Log(), one_shot=True, peer_manager=pm) == (False, 0)
    assert pm._peers.get(MASTER) is not None, "a round short of the limit must keep it"

    assert _run_as_slave(_config(), _Log(), one_shot=True, peer_manager=pm) == (False, 0)

    assert pm._peers.get(MASTER) is None
    # The election ran on the demotion: this node took the role instead of the
    # group staying without a primary.
    assert pm.is_master() is True


def test_the_count_is_reset_by_any_round_that_reaches_the_master(monkeypatch):
    """A peer that answers intermittently must keep its record."""
    _isolate(monkeypatch)
    pm = _manager()
    master = pm.get_master()

    master_connect._note_master_unreachable(master, pm, _Log())
    master_connect._note_master_unreachable(master, pm, _Log())
    master_connect._reset_master_unreachable(MASTER)  # a transport answered

    master_connect._note_master_unreachable(master, pm, _Log())
    master_connect._note_master_unreachable(master, pm, _Log())
    assert pm._peers.get(MASTER) is not None

    master_connect._note_master_unreachable(master, pm, _Log())
    assert pm._peers.get(MASTER) is None
    assert master_connect._master_unreachable_rounds == {}


def test_a_lost_transport_skips_the_next_rendezvous_wait(monkeypatch):
    _isolate(monkeypatch)
    plan = _Plan()
    _request_immediate_retry()

    _wait_for_rendezvous(_Peers(), plan, 5.0, None)
    assert plan.waits == [0.0], "the failed link must not wait a heartbeat"

    # The flag is one-shot: the following wait keeps the configured cadence.
    _wait_for_rendezvous(_Peers(), plan, 5.0, None)
    assert plan.waits == [0.0, 5.0]


def test_only_a_session_that_lived_retries_at_once():
    """A link that dies immediately is flapping, not a lost connection."""
    now = time.monotonic()
    assert _session_loss_warrants_immediate_retry(now - RETRY_IMMEDIATE_MIN_SESSION_S - 1)
    assert not _session_loss_warrants_immediate_retry(now)


class _Plan:
    def __init__(self) -> None:
        self.waits: list[float] = []

    def wait_for_rendezvous(self, timeout: float) -> None:
        self.waits.append(timeout)


class _Peers:
    def reconcile_stale_peers(self) -> None:
        return None


class _PeerManagerStub:
    """Just the two reads ``_warn_no_master`` needs."""

    def __init__(self, master_cid: str | None, peers: list[object]) -> None:
        self._master_cid = master_cid
        self._peers = peers

    def get_master_cid(self) -> str | None:
        return self._master_cid

    def get_alive_peers(self) -> list[object]:
        return list(self._peers)


def _stale_state() -> SimpleNamespace:
    """A loop that has been without a primary past the warning threshold."""
    return SimpleNamespace(
        no_master_since=time.time() - handler.NO_MASTER_WARNING_TIMEOUT - 1,
        no_master_warned=False,
    )


def _capture_no_master(monkeypatch) -> list[dict]:
    events: list[dict] = []
    monkeypatch.setattr(
        handler, "emit_event", lambda event, **payload: events.append({"event": event, **payload})
    )
    monkeypatch.setattr(handler, "note_condition_standing", lambda source: None)
    return events


def test_no_master_with_no_other_device_blames_the_missing_device(monkeypatch):
    events = _capture_no_master(monkeypatch)
    _warn_no_master(_stale_state(), _PeerManagerStub(None, []), _Log())
    assert events[0]["reason"] == "no_peers"


def test_no_master_with_ineligible_devices_blames_the_role_settings(monkeypatch):
    events = _capture_no_master(monkeypatch)
    peer = SimpleNamespace(cid="other", never_master=True)
    _warn_no_master(_stale_state(), _PeerManagerStub(None, [peer]), _Log())
    assert events[0]["reason"] == "no_eligible"
