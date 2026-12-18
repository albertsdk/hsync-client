# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for HsyncServiceListener (mDNS discovery) in the P2P module."""

from __future__ import annotations

from unittest.mock import MagicMock

from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P
from zeroconf import NotRunningException

from hsync_client.net.nat import CandidateEndpoint
from hsync_client.p2p.peers import PeerManager
from hsync_client.p2p.rendezvous.mdns_listener import HsyncServiceListener

_TYPE = "_hsync._tcp.local."


def _make_info(properties: dict[bytes, bytes], *, port: int | None = 9753) -> MagicMock:
    """Build a minimal ServiceInfo stand-in with the given TXT properties."""
    info = MagicMock()
    info.name = f"photos-{'deadbeef'}.{_TYPE}"
    info.properties = properties
    info.parsed_addresses.return_value = ["192.168.1.50"]
    info.port = port
    return info


def _full_props(overrides: dict[bytes, bytes] | None = None) -> dict[bytes, bytes]:
    props: dict[bytes, bytes] = {
        b"cid": b"peer-cid-1",
        b"bucket": b"photos",
        b"protocol": PROTOCOL_VERSION_P2P.encode(),
        b"version": b"1.2.3",
        b"group": b"team-a",
        b"https": b"true",
        b"cert_fp": b"ab" * 32,
        b"compression": b"true",
        b"delta": b"true",
        b"peer_download": b"true",
        b"server_ready": b"true",
        b"prefer_master": b"true",
        b"never_master": b"false",
        b"epoch": b"5",
        b"sync_direction": b"upload-only",
    }
    if overrides:
        props.update(overrides)
    return props


def _listener_with_pm(
    goodbye_grace_s: float = 0.0, **pm_kwargs
) -> tuple[HsyncServiceListener, PeerManager]:
    pm = PeerManager(local_cid="local-cid", bucket="photos", **pm_kwargs)
    return HsyncServiceListener(pm, goodbye_grace_s=goodbye_grace_s), pm


def _capture_warnings(monkeypatch) -> list[str]:
    """Collect ``p2p_mdns_listener`` WARNING messages via the module logger."""
    import hsync_client.p2p.rendezvous.mdns_listener as mod

    mock_log = MagicMock()
    messages: list[str] = []
    mock_log.warning.side_effect = lambda message, *args, **kwargs: messages.append(str(message))
    monkeypatch.setattr(mod, "log", mock_log)
    return messages


class TestRegisterPeerFromInfo:
    def test_full_properties_parsed(self):
        listener, pm = _listener_with_pm(group="team-a")
        listener._register_peer_from_info(_make_info(_full_props()))
        peer = pm._peers.get("peer-cid-1")
        assert peer is not None
        assert peer.address == "192.168.1.50"
        assert peer.port == 9753
        assert peer.version == "1.2.3"
        assert peer.group == "team-a"
        assert peer.use_https is True
        assert peer.cert_fingerprint == "ab" * 32
        assert peer.compression_enabled is True
        assert peer.delta_enabled is True
        assert peer.serves_blocks is True
        assert peer.server_ready is True
        assert peer.prefer_master is True
        assert peer.never_master is False
        assert peer.epoch == 5
        assert peer.sync_direction == "upload-only"

    def test_minimal_properties_use_defaults(self):
        listener, pm = _listener_with_pm()
        props = {
            b"cid": b"peer-cid-1",
            b"bucket": b"photos",
            b"protocol": PROTOCOL_VERSION_P2P.encode(),
        }
        listener._register_peer_from_info(_make_info(props))
        peer = pm._peers.get("peer-cid-1")
        assert peer is not None
        assert peer.version == "0.0.0"
        assert peer.group is None
        assert peer.use_https is False
        assert peer.cert_fingerprint is None
        assert peer.compression_enabled is False
        assert peer.delta_enabled is False
        assert peer.serves_blocks is False
        assert peer.server_ready is False
        assert peer.prefer_master is False
        assert peer.never_master is False
        assert peer.epoch == 0
        assert peer.sync_direction == "bidirectional"

    def test_missing_cid_is_ignored(self):
        listener, pm = _listener_with_pm(group="team-a")
        props = _full_props({b"cid": b""})
        listener._register_peer_from_info(_make_info(props))
        assert pm._peers == {}

    def test_missing_bucket_is_ignored(self):
        listener, pm = _listener_with_pm(group="team-a")
        props = _full_props({b"bucket": b""})
        listener._register_peer_from_info(_make_info(props))
        assert pm._peers == {}

    def test_wrong_protocol_is_ignored(self, monkeypatch):
        listener, pm = _listener_with_pm(group="team-a")
        warnings = _capture_warnings(monkeypatch)
        props = _full_props({b"protocol": b"lan/1"})
        listener._register_peer_from_info(_make_info(props, port=37429))
        assert pm._peers == {}
        # The warning is actionable: peer, its version, its address and the fix.
        message = warnings[0]
        assert "Ignoring peer peer-cid-1" in message
        assert "hsync 1.2.3" in message
        assert "at 192.168.1.50:37429" in message
        assert "incompatible protocol lan/1 (local: p2p/2)" in message
        assert "update and restart the hsync client on that device" in message

    def test_missing_protocol_is_ignored(self, monkeypatch):
        listener, pm = _listener_with_pm(group="team-a")
        warnings = _capture_warnings(monkeypatch)
        props = _full_props()
        del props[b"protocol"]
        listener._register_peer_from_info(_make_info(props, port=37429))
        assert pm._peers == {}
        assert "incompatible protocol missing (local: p2p/2)" in warnings[0]

    def test_wrong_protocol_without_address_still_actionable(self, monkeypatch):
        listener, pm = _listener_with_pm(group="team-a")
        warnings = _capture_warnings(monkeypatch)
        info = _make_info(_full_props({b"protocol": b"lan/1"}))
        info.parsed_addresses.return_value = []
        listener._register_peer_from_info(info)
        assert pm._peers == {}
        assert "at unknown address" in warnings[0]

    def test_no_addresses_is_ignored(self):
        listener, pm = _listener_with_pm(group="team-a")
        info = _make_info(_full_props())
        info.parsed_addresses.return_value = []
        listener._register_peer_from_info(info)
        assert pm._peers == {}

    def test_no_port_is_ignored(self):
        listener, pm = _listener_with_pm(group="team-a")
        listener._register_peer_from_info(_make_info(_full_props(), port=None))
        assert pm._peers == {}

    def test_malformed_info_does_not_raise(self):
        """A broken ServiceInfo must be logged and swallowed, never crash."""
        listener, pm = _listener_with_pm()
        info = MagicMock()
        type(info).properties = property(lambda _s: (_ for _ in ()).throw(RuntimeError("boom")))
        listener._register_peer_from_info(info)  # must not raise
        assert pm._peers == {}


class TestServiceCallbacks:
    def test_add_service_registers_peer(self):
        listener, pm = _listener_with_pm(group="team-a")
        zc = MagicMock()
        zc.get_service_info.return_value = _make_info(_full_props())
        listener.add_service(zc, _TYPE, "photos-peer-cid-1." + _TYPE)
        assert "peer-cid-1" in pm._peers

    def test_add_service_without_info_is_noop(self):
        listener, pm = _listener_with_pm(group="team-a")
        zc = MagicMock()
        zc.get_service_info.return_value = None
        listener.add_service(zc, _TYPE, "photos-peer-cid-1." + _TYPE)
        assert pm._peers == {}

    def test_update_service_registers_peer(self):
        listener, pm = _listener_with_pm(group="team-a")
        zc = MagicMock()
        zc.get_service_info.return_value = _make_info(_full_props())
        listener.update_service(zc, _TYPE, "photos-peer-cid-1." + _TYPE)
        assert "peer-cid-1" in pm._peers

    def test_update_service_without_info_is_noop(self):
        listener, pm = _listener_with_pm(group="team-a")
        zc = MagicMock()
        zc.get_service_info.return_value = None
        listener.update_service(zc, _TYPE, "photos-peer-cid-1." + _TYPE)
        assert pm._peers == {}

    def test_stopped_zeroconf_is_ignored(self):
        """A browse callback arriving after Zeroconf closed must not raise."""
        for callback in ("add_service", "update_service"):
            listener, pm = _listener_with_pm(group="team-a")
            zc = MagicMock()
            zc.get_service_info.side_effect = NotRunningException()

            getattr(listener, callback)(zc, _TYPE, "photos-peer-cid-1." + _TYPE)

            assert pm._peers == {}

    def test_remove_service_removes_peer(self):
        listener, pm = _listener_with_pm(group="team-a")
        # The removal parser takes the substring after the *last* dash of the
        # service name, so use a dash-less CID here.
        listener._register_peer_from_info(_make_info(_full_props({b"cid": b"peercid1"})))
        assert "peercid1" in pm._peers
        listener.remove_service(MagicMock(), _TYPE, "photos-peercid1." + _TYPE)
        assert "peercid1" not in pm._peers

    def test_remove_service_malformed_name_is_noop(self):
        listener, pm = _listener_with_pm(group="team-a")
        listener._register_peer_from_info(_make_info(_full_props()))
        # No dash in the service name: nothing to parse, nothing to remove.
        listener.remove_service(MagicMock(), _TYPE, "photos." + _TYPE)
        assert "peer-cid-1" in pm._peers

    def test_remove_service_error_is_swallowed(self):
        """Errors during peer removal must be logged, not propagated."""
        from unittest.mock import patch

        listener, _pm = _listener_with_pm(goodbye_grace_s=0)
        listener._peer_manager = MagicMock()
        listener._peer_manager.is_wss_connected.return_value = False
        listener._peer_manager.remove_peer.side_effect = RuntimeError("boom")

        with patch("hsync_client.p2p.rendezvous.mdns_listener.log") as mock_log:
            # Must not raise
            listener.remove_service(MagicMock(), _TYPE, "photos-peer-cid-1." + _TYPE)

        # The error must be logged at debug level (the only log call in the except handler)
        assert mock_log.debug.called
        # Verify remove_peer was attempted before the exception
        listener._peer_manager.remove_peer.assert_called_once()


class TestMultiHomedDiscovery:
    """A peer advertising several interfaces must be dialed on the shared one."""

    def test_the_same_subnet_address_becomes_primary(self):
        """Regression: the first advertised address was used blindly.

        A multi-homed peer reachable on our LAN was dialed on its other
        (unreachable) interface, so the two fell back to the relay.
        """
        pm = PeerManager(local_cid="local-cid", bucket="photos", group="team-a")
        listener = HsyncServiceListener(pm, goodbye_grace_s=0.0, local_ips=lambda: ["192.168.1.50"])
        info = _make_info(_full_props())
        info.parsed_addresses.return_value = ["10.145.201.139", "192.168.1.42"]
        listener._register_peer_from_info(info)

        peer = pm._peers.get("peer-cid-1")
        assert peer is not None
        assert (peer.address, peer.port) == ("192.168.1.42", 9753)
        # The full list is kept so the dial probe can fall back on a wider LAN.
        assert peer.endpoints == (
            CandidateEndpoint("tcp", "10.145.201.139", 9753),
            CandidateEndpoint("tcp", "192.168.1.42", 9753),
        )

    def test_a_single_address_peer_is_unchanged(self):
        pm = PeerManager(local_cid="local-cid", bucket="photos", group="team-a")
        listener = HsyncServiceListener(pm, goodbye_grace_s=0.0, local_ips=lambda: ["192.168.1.50"])
        listener._register_peer_from_info(_make_info(_full_props()))
        peer = pm._peers.get("peer-cid-1")
        assert peer is not None
        assert (peer.address, peer.port) == ("192.168.1.50", 9753)
        # A single address keeps the empty list and the no-probe fast path.
        assert peer.endpoints == ()


class TestDiscoveryReannounce:
    """A newly discovered device gets an answer at once, not at the next heartbeat.

    Discovery is one-sided: the record received proves that peer announced, not
    that it saw this node, so the listener reports the discovery and the
    advertiser re-announces.
    """

    def _listener(self, calls: list[int], **kwargs) -> tuple[HsyncServiceListener, PeerManager]:
        pm = PeerManager(local_cid="local-cid", bucket="photos", group="team-a")
        listener = HsyncServiceListener(
            pm,
            goodbye_grace_s=0.0,
            local_ips=lambda: ["192.168.1.50"],
            on_new_peer=lambda: calls.append(1),
            **kwargs,
        )
        return listener, pm

    @staticmethod
    def _zc(info):
        zc = MagicMock()
        zc.get_service_info.return_value = info
        return zc

    def test_a_discovered_device_triggers_one_reannounce(self):
        calls: list[int] = []
        listener, _pm = self._listener(calls)
        listener.add_service(
            self._zc(_make_info(_full_props())), _TYPE, "peer.photos._hsync._tcp.local."
        )
        assert calls == [1]

    def test_our_own_record_never_triggers_it(self):
        """A browser also sees this node's own record: that is not a new peer."""
        calls: list[int] = []
        listener, _pm = self._listener(calls)
        info = _make_info(_full_props({b"cid": b"local-cid"}))
        assert listener._register_peer_from_info(info) is False
        assert calls == []

    def test_an_incompatible_record_never_triggers_it(self):
        calls: list[int] = []
        listener, _pm = self._listener(calls)
        info = _make_info(_full_props({b"protocol": b"lan/1"}))
        listener.add_service(self._zc(info), _TYPE, "old.ptotos._hsync._tcp.local.")
        assert calls == []

    def test_a_failing_callback_does_not_break_discovery(self):
        pm = PeerManager(local_cid="local-cid", bucket="photos", group="team-a")

        def boom() -> None:
            raise RuntimeError("boom")

        listener = HsyncServiceListener(pm, goodbye_grace_s=0.0, on_new_peer=boom)
        listener.add_service(
            self._zc(_make_info(_full_props())), _TYPE, "peer.photos._hsync._tcp.local."
        )
        assert pm._peers.get("peer-cid-1") is not None

    def test_without_a_callback_discovery_still_registers(self):
        pm = PeerManager(local_cid="local-cid", bucket="photos", group="team-a")
        listener = HsyncServiceListener(pm, goodbye_grace_s=0.0)
        listener.add_service(
            self._zc(_make_info(_full_props())), _TYPE, "peer.photos._hsync._tcp.local."
        )
        assert pm._peers.get("peer-cid-1") is not None


class TestRosterAdmission:
    """Only a member of this share joins the serving node's group roster.

    Regression: every other share announcing on the LAN (one fresh CID per
    run of the black-box suite) was added as "discovered", so the desktop's
    connected/known counter grew without bound.
    """

    def _roster_cids(self, info) -> set[str]:
        from hsync_client.p2p.presence import GroupPresenceCoordinator, clear_active, set_active

        coordinator = GroupPresenceCoordinator(self_cid="local-cid", role="master")
        set_active(coordinator)
        try:
            listener, _pm = _listener_with_pm(group="team-a")
            listener._register_peer_from_info(info)
            return {device.cid for device in coordinator.snapshot().devices}
        finally:
            clear_active(coordinator)

    def test_a_member_is_discovered(self):
        assert self._roster_cids(_make_info(_full_props())) == {"local-cid", "peer-cid-1"}

    def test_another_bucket_stays_out(self):
        info = _make_info(_full_props({b"bucket": b"lan-bb-ff0efbc5ba"}))
        assert self._roster_cids(info) == {"local-cid"}

    def test_another_group_stays_out(self):
        info = _make_info(_full_props({b"group": b"team-b"}))
        assert self._roster_cids(info) == {"local-cid"}
