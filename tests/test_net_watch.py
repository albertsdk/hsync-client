# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Unit tests for the shared network-change monitor (no real network).

Both probes are injected, so every transition is driven by the test: the real
implementation samples the host's default-route address with a UDP ``connect``
and enumerates every interface for the full one.
"""

from __future__ import annotations

import os
import threading

import pytest
from hsync_common.protocol.events import parse_event_line

from hsync_client.net import watch as net_watch
from hsync_client.net.utils import LocalAddresses
from hsync_client.net.watch import (
    NETWORK_WARNING_SOURCE,
    OFFLINE_SOURCE_IP,
    NetworkChangeMonitor,
    NetworkSignature,
    network_signature,
)
from hsync_client.telemetry import events

ONLINE = NetworkSignature(source_ip="192.168.1.10", online=True)
OFFLINE = NetworkSignature(source_ip=OFFLINE_SOURCE_IP, online=False)


class _Probe:
    """Deterministic signature source the test changes by hand."""

    def __init__(self, signature: NetworkSignature) -> None:
        self.signature = signature
        self.calls = 0
        self._lock = threading.Lock()

    def __call__(self) -> NetworkSignature:
        with self._lock:
            self.calls += 1
            return self.signature

    def set(self, signature: NetworkSignature) -> None:
        with self._lock:
            self.signature = signature


class _Route:
    """Cheap probe stub: the default-route address the host would report."""

    def __init__(self, address: str) -> None:
        self.address = address
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        return self.address


@pytest.fixture(autouse=True)
def _isolated_warning_channel():
    """Each test starts and ends with no standing warning and no channel."""
    events.reset_warning_dedup()
    yield
    events.init_emitter(None)
    events.reset_warning_dedup()


def _capture() -> int:
    """Install a pipe-backed emitter; return the read end."""
    read_fd, write_fd = os.pipe()
    events.init_emitter(write_fd)
    return read_fd


def _drain(read_fd: int) -> list[dict]:
    """Close the writer and return every parsed line the channel produced."""
    em = events.get_emitter()
    if em is not None:
        em.close()
    chunks: list[bytes] = []
    while True:
        try:
            chunk = os.read(read_fd, 65536)
        except OSError:
            break
        if not chunk:
            break
        chunks.append(chunk)
    os.close(read_fd)
    lines = b"".join(chunks).decode("utf-8").splitlines()
    parsed = [parse_event_line(line) for line in lines]
    return [event for event in parsed if event]


class TestNetworkSignature:
    """The signature carries every family, so an IPv6-only change is a transition."""

    def test_loopback_fallback_is_offline(self, monkeypatch):
        monkeypatch.setattr(
            net_watch,
            "get_local_addresses",
            lambda: LocalAddresses(ipv4=(OFFLINE_SOURCE_IP,), ipv6=()),
        )
        signature = network_signature()
        assert signature.online is False
        assert signature.source_ip == OFFLINE_SOURCE_IP
        assert signature.addresses == (OFFLINE_SOURCE_IP,)

    def test_routable_address_is_online(self, monkeypatch):
        monkeypatch.setattr(
            net_watch,
            "get_local_addresses",
            lambda: LocalAddresses(ipv4=("192.168.1.10",), ipv6=()),
        )
        assert network_signature() == NetworkSignature(
            source_ip="192.168.1.10", online=True, addresses=("192.168.1.10",)
        )

    def test_ipv6_addresses_are_part_of_the_signature(self, monkeypatch):
        monkeypatch.setattr(
            net_watch,
            "get_local_addresses",
            lambda: LocalAddresses(ipv4=("192.168.1.10",), ipv6=("fd00::1",)),
        )
        assert network_signature() == NetworkSignature(
            source_ip="192.168.1.10",
            online=True,
            addresses=("192.168.1.10", "fd00::1"),
        )


class TestQuickProbe:
    """The cheap tick only escalates to a full sample when the route moved."""

    def test_an_unchanged_route_takes_no_full_sample(self):
        probe = _Probe(ONLINE)
        route = _Route(ONLINE.source_ip)
        monitor = NetworkChangeMonitor(
            interval=5.0, probe=probe, quick_probe=route, quick_interval=1.0
        )
        calls_after_init = probe.calls
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        assert monitor.probe_once() is False
        assert probe.calls == calls_after_init
        assert seen == []

    def test_a_moved_route_publishes_the_full_signature(self):
        probe = _Probe(ONLINE)
        route = _Route("10.9.8.7")
        monitor = NetworkChangeMonitor(
            interval=5.0, probe=probe, quick_probe=route, quick_interval=1.0
        )
        moved = NetworkSignature(
            source_ip="10.9.8.7", online=True, addresses=("10.9.8.7", "fd00::7")
        )
        probe.set(moved)
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        assert monitor.probe_once() is True
        assert seen == [moved]
        assert monitor.signature == moved

    def test_a_dropped_route_is_detected_by_the_cheap_tick(self):
        probe = _Probe(ONLINE)
        route = _Route(OFFLINE_SOURCE_IP)
        monitor = NetworkChangeMonitor(
            interval=5.0, probe=probe, quick_probe=route, quick_interval=1.0
        )
        probe.set(OFFLINE)
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        assert monitor.probe_once() is True
        assert seen == [OFFLINE]


class TestConnectivityWarning:
    """A host with no network says so, and retracts it when a route returns."""

    def test_going_offline_publishes_the_offline_warning(self):
        read_fd = _capture()
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        probe.set(OFFLINE)
        assert monitor.poll_once() is True
        warnings = [e for e in _drain(read_fd) if e["event"] == "warning"]
        assert len(warnings) == 1
        assert warnings[0]["source"] == NETWORK_WARNING_SOURCE
        assert warnings[0]["reason"] == "network_offline"
        assert "No network connection" in warnings[0]["message"]

    def test_recovery_retracts_the_warning(self):
        read_fd = _capture()
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        probe.set(OFFLINE)
        assert monitor.poll_once() is True
        probe.set(ONLINE)
        assert monitor.poll_once() is True
        out = _drain(read_fd)
        assert any(e["event"] == "warning" for e in out)
        cleared = [e for e in out if e["event"] == "warning_cleared"]
        assert [e["source"] for e in cleared] == [NETWORK_WARNING_SOURCE]

    def test_a_daemon_started_offline_reports_it_without_a_transition(self):
        read_fd = _capture()
        monitor = NetworkChangeMonitor(interval=0.01, probe=_Probe(OFFLINE))
        monitor.start()  # no transition follows: start() reports the posture
        monitor.stop()
        warnings = [e for e in _drain(read_fd) if e["event"] == "warning"]
        assert [e["source"] for e in warnings] == [NETWORK_WARNING_SOURCE]

    def test_an_online_start_reports_nothing(self):
        read_fd = _capture()
        monitor = NetworkChangeMonitor(interval=0.01, probe=_Probe(ONLINE))
        monitor.start()
        monitor.stop()
        assert _drain(read_fd) == []


class TestPollOnce:
    """Only transitions are published, and one subscriber cannot mute another."""

    def test_unchanged_signature_notifies_nobody(self):
        monitor = NetworkChangeMonitor(interval=0.01, probe=_Probe(ONLINE))
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        assert monitor.poll_once() is False
        assert seen == []

    def test_change_notifies_with_the_new_signature_and_becomes_current(self):
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        moved = NetworkSignature(source_ip="10.9.8.7", online=True)
        probe.set(moved)
        assert monitor.poll_once() is True
        assert seen == [moved]
        assert monitor.signature == moved

    def test_going_offline_is_published_too(self):
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        probe.set(OFFLINE)
        assert monitor.poll_once() is True
        assert seen == [OFFLINE]

    def test_a_failing_subscriber_does_not_stop_the_others(self):
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)

        def boom(_signature: NetworkSignature) -> None:
            raise RuntimeError("boom")

        seen: list[NetworkSignature] = []
        monitor.subscribe(boom)
        monitor.subscribe(seen.append)
        probe.set(OFFLINE)
        assert monitor.poll_once() is True
        assert seen == [OFFLINE]

    def test_unsubscribe_stops_notifications(self):
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        seen: list[NetworkSignature] = []
        monitor.subscribe(seen.append)
        monitor.unsubscribe(seen.append)
        probe.set(OFFLINE)
        assert monitor.poll_once() is True
        assert seen == []


class TestThread:
    """The polling thread publishes a change and stops cleanly."""

    def test_start_polls_and_stop_ends_the_thread(self):
        probe = _Probe(ONLINE)
        monitor = NetworkChangeMonitor(interval=0.01, probe=probe)
        seen = threading.Event()
        monitor.subscribe(lambda _signature: seen.set())
        monitor.start()
        monitor.start()  # idempotent: one thread only
        try:
            probe.set(OFFLINE)
            assert seen.wait(2.0), "the polling thread never published the change"
        finally:
            monitor.stop()
            monitor.stop()  # idempotent
        assert monitor._thread is None
