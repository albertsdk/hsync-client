# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the client UPnP mapper lifecycle (no network).

``UpnpMapper.verify`` is what lets a serving master survive a router reboot:
``AddPortMapping`` is idempotent, so re-adding the same mapping both detects and
repairs a dropped one. The SSDP/SOAP core lives in ``hsync_common.upnp`` and is
covered by its own suite; these tests pin the client-side lifecycle.
"""

from __future__ import annotations

from hsync_common.upnp import IgdService, UpnpError

import hsync_client.net.upnp as upnp_module
from hsync_client.net.upnp import UpnpFailure, UpnpMapper

OLD = IgdService(control_url="http://192.168.1.1:5000/ctl/IPConn", local_ip="192.168.1.50")
NEW = IgdService(control_url="http://192.168.1.1:5001/ctl/IPConn", local_ip="192.168.1.50")


class FakeRouter:
    """Router stand-in: ``discover`` drains queued IGDs, ``add`` may refuse one."""

    def __init__(self, *, igds: list[IgdService], refuse: set[IgdService] | None = None) -> None:
        self.igds = list(igds)
        self.refuse = refuse or set()
        self.discovered = 0
        self.added: list[IgdService] = []
        self.deleted: list[IgdService] = []

    def discover(self) -> IgdService | None:
        self.discovered += 1
        return self.igds.pop(0) if self.igds else None

    def add(self, service: IgdService, **_kwargs: object) -> None:
        self.added.append(service)
        if service in self.refuse:
            raise UpnpError("mapping refused")

    def delete(self, service: IgdService, **_kwargs: object) -> None:
        self.deleted.append(service)


def _install(monkeypatch, router: FakeRouter) -> UpnpMapper:
    monkeypatch.setattr(upnp_module, "discover_igd", router.discover)
    monkeypatch.setattr(upnp_module, "add_port_mapping", router.add)
    monkeypatch.setattr(upnp_module, "delete_port_mapping", router.delete)
    return UpnpMapper()


def test_verify_is_a_no_op_before_a_mapping(monkeypatch):
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)

    assert mapper.verify() is False
    assert router.discovered == 0
    assert mapper.active is False


def test_verify_reconfirms_an_installed_mapping(monkeypatch):
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) == 8080

    assert mapper.verify() is True

    # The cached IGD answered, so no rediscovery was needed.
    assert router.added == [OLD, OLD]
    assert router.discovered == 1
    assert mapper.active is True


def test_verify_rediscovers_when_the_cached_igd_refuses(monkeypatch):
    """A reboot may move the gateway: the cached URL is retried, then discovery."""
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) == 8080
    router.refuse.add(OLD)
    router.igds.append(NEW)

    assert mapper.verify() is True

    assert router.added == [OLD, OLD, NEW]
    assert router.discovered == 2
    assert mapper.active is True


def test_verify_reports_failure_when_no_igd_is_found_after_rediscovery(monkeypatch):
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) == 8080
    router.refuse.add(OLD)
    router.igds.clear()  # the router is gone (reboot or network down)

    assert mapper.verify() is False

    assert router.discovered == 2
    assert mapper.active is False


def test_verify_recovers_by_itself_after_a_failed_recheck(monkeypatch):
    """A failed verify keeps the requested port, so the next check re-maps it."""
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) == 8080
    router.refuse.add(OLD)
    router.igds.clear()
    assert mapper.verify() is False

    router.refuse.clear()
    router.igds.append(NEW)

    # No explicit map_port: the periodic check rediscovers on its own.
    assert mapper.verify() is True

    assert router.added == [OLD, OLD, NEW]
    assert router.discovered == 3
    assert mapper.active is True
    assert mapper.external_port == 8080


def test_unmap_drops_the_mapping_and_the_active_state(monkeypatch):
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) == 8080

    mapper.unmap()

    assert router.deleted == [OLD]
    assert mapper.active is False
    assert mapper.external_port is None
    assert mapper.verify() is False
    # A deliberate teardown is never resurrected: no discovery, no re-map.
    assert router.discovered == 1
    assert router.added == [OLD]


def test_a_network_without_an_igd_reports_no_gateway(monkeypatch):
    """A hotspot or a guest network has no router to forward on: not a refusal."""
    router = FakeRouter(igds=[])
    mapper = _install(monkeypatch, router)

    assert mapper.map_port(8080) is None

    assert mapper.failure is UpnpFailure.no_gateway


def test_an_ssdp_probe_that_cannot_run_reports_no_gateway(monkeypatch):
    """A dead interface fails discovery, not the gateway's mapping."""
    mapper = UpnpMapper()

    def unreachable() -> IgdService | None:
        raise UpnpError("SSDP rendezvous failed: network is unreachable")

    monkeypatch.setattr(upnp_module, "discover_igd", unreachable)

    assert mapper.map_port(8080) is None

    assert mapper.failure is UpnpFailure.no_gateway


def test_a_refused_mapping_is_reported_as_refused(monkeypatch):
    """The IGD answered and said no: the operator can change that."""
    router = FakeRouter(igds=[OLD], refuse={OLD})
    mapper = _install(monkeypatch, router)

    assert mapper.map_port(8080) is None

    assert mapper.failure is UpnpFailure.refused


def test_a_working_mapping_leaves_no_failure_behind(monkeypatch):
    router = FakeRouter(igds=[OLD])
    mapper = _install(monkeypatch, router)

    assert mapper.map_port(8080) == 8080

    assert mapper.failure is None


def test_unmap_clears_a_previous_failure(monkeypatch):
    router = FakeRouter(igds=[OLD], refuse={OLD})
    mapper = _install(monkeypatch, router)
    assert mapper.map_port(8080) is None
    assert mapper.failure is UpnpFailure.refused

    mapper.unmap()

    assert mapper.failure is None
