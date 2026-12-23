# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A failed mDNS rebuild is retried until the node is advertised again."""

import contextlib
import time
from unittest.mock import MagicMock

import pytest

import hsync_client.p2p.rendezvous.base as base
import hsync_client.p2p.rendezvous.mdns as mdns
from hsync_client.net.watch import NetworkSignature

ONLINE = NetworkSignature(source_ip="10.9.8.7", online=True)
OFFLINE = NetworkSignature(source_ip="127.0.0.1", online=False)


class _Stack:
    """A started plan over a fake zeroconf whose next steps can be made to fail."""

    def __init__(self, monkeypatch) -> None:
        self.failing: str | None = None
        self.signature = ONLINE
        self.instances: list[MagicMock] = []
        self.browsers: list[object] = []
        monkeypatch.setattr(mdns, "Zeroconf", self._zeroconf)
        monkeypatch.setattr(mdns, "ServiceBrowser", self._browser)
        monkeypatch.setattr(mdns, "network_signature", lambda: self.signature)
        monkeypatch.setattr(mdns, "MDNS_ANNOUNCE_BURST_INTERVAL", 0.02)
        monkeypatch.setattr(base, "get_network_monitor", MagicMock())
        self.plan = mdns.MdnsRendezvous(cid="A" * 21, bucket="b", heartbeat_interval=0.02)
        self.plan.start()

    def _step(self, name: str) -> None:
        if self.failing == name:
            raise OSError(f"{name}: network is unreachable")

    def _zeroconf(self) -> MagicMock:
        self._step("zeroconf")
        instance = MagicMock()
        instance.register_service.side_effect = lambda _info: self._step("register")
        self.instances.append(instance)
        return instance

    def _browser(self, zc, *_args) -> MagicMock:
        self._step("browser")
        self.browsers.append(zc)
        return MagicMock()

    def fail_rebuild(self, step: str) -> None:
        self.failing = step
        with contextlib.suppress(OSError):  # the network monitor swallows it too
            self.plan._on_network_change(ONLINE)

    def live(self) -> bool:
        """Announcing on, and browsing with, one and the same open instance."""
        zc = self.plan._zeroconf
        return bool(
            zc is not None
            and self.browsers[-1] is zc
            and zc.update_service.called
            and not zc.close.called
        )

    def advertised(self) -> dict:
        return dict(self.plan._service_info.properties)


def _eventually(condition) -> bool:
    deadline = time.monotonic() + 5
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True


@pytest.fixture
def stack(monkeypatch):
    stack = _Stack(monkeypatch)
    yield stack
    stack.plan.stop()


@pytest.mark.parametrize("step", ["zeroconf", "register", "browser"])
def test_a_failed_rebuild_is_retried(stack, step):
    stack.fail_rebuild(step)
    time.sleep(0.1)  # several retries, all failing
    stack.failing = None

    assert _eventually(stack.live)
    assert stack.plan._heartbeat_thread.is_alive()
    retired = [zc for zc in stack.instances if zc is not stack.plan._zeroconf]
    assert all(zc.close.called for zc in retired), "a failed attempt leaked its sockets"


def test_nothing_is_retried_while_offline(stack):
    stack.fail_rebuild("register")
    stack.signature = OFFLINE
    time.sleep(0.1)
    attempts = len(stack.instances)

    time.sleep(0.1)

    assert len(stack.instances) == attempts


def test_readiness_reached_during_the_outage_is_advertised(stack):
    """The master announces readiness once: dropping it hides the master for good."""
    stack.fail_rebuild("register")

    stack.plan.update_server_ready()
    assert stack.plan.peer_manager.is_master()
    stack.failing = None

    assert _eventually(stack.live)
    assert stack.advertised()[b"server_ready"] == b"true"


def test_a_yield_during_the_outage_is_advertised(stack):
    stack.plan.update_server_ready()
    stack.fail_rebuild("register")

    stack.plan.update_server_not_ready()
    stack.failing = None

    assert _eventually(stack.live)
    assert b"server_ready" not in stack.advertised()


def test_stop_ends_the_retries(stack):
    stack.fail_rebuild("register")
    stack.plan.stop()
    attempts = len(stack.instances)
    stack.failing = None

    time.sleep(0.1)

    assert len(stack.instances) == attempts
    assert stack.plan._zeroconf is None
