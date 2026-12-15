# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""UPnP-IGD for the p2p master's **TCP** listen port.

The SSDP/SOAP implementation (including the SSRF hardening) is the
``hsync_common.upnp`` SSOT shared with ``hsync-rendezvous``; this module only adds
``UpnpMapper`` — the best-effort TCP mapping lifecycle with clean teardown and a
periodic re-check that survives a router reboot. Every failure degrades to the
documented "no UPnP" state: the node stays slave-only instead of advertising an
endpoint it cannot serve.

Consumers: ``hsync-client`` (p2p_rendezvous_rdv), tests.
"""

from __future__ import annotations

from enum import StrEnum

from hsync_common.upnp import (
    IgdService,
    UpnpError,
    add_port_mapping,
    delete_port_mapping,
    discover_igd,
)
from loguru import logger as log

__all__ = [
    "IgdService",
    "UpnpError",
    "UpnpFailure",
    "UpnpMapper",
]


class UpnpFailure(StrEnum):
    """Why no external mapping exists (``UpnpMapper.failure``).

    The two causes are not the same problem: a network with no IGD at all (a
    phone hotspot, a guest network, a router with UPnP switched off) offers no
    router on which the operator could forward the port, while an IGD that
    refuses ``AddPortMapping`` is a setting the operator can change. The p2p
    rendezvous reports them as different conditions because only the second one
    is actionable.

    Consumers: ``hsync-client`` (p2p rendezvous warning reason), tests.
    """

    no_gateway = "no_gateway"
    refused = "refused"


class UpnpMapper:
    """Best-effort TCP port mapping for the p2p master, with clean teardown."""

    def __init__(self, protocol: str = "TCP", description: str = "hsync-p2p") -> None:
        self._protocol = protocol
        self._description = description
        self._service: IgdService | None = None
        self._external_port: int | None = None
        # The port the caller asked to map: kept after a failure so ``verify`` can
        # re-map from scratch once the router is back. ``unmap`` clears it, so a
        # deliberate teardown is never resurrected by the next check.
        self._internal_port: int | None = None
        self._failure: UpnpFailure | None = None

    @property
    def active(self) -> bool:
        """True while a mapping is believed to be installed."""
        return self._service is not None and self._external_port is not None

    @property
    def external_port(self) -> int | None:
        """The mapped external port, or ``None`` while no mapping is installed."""
        return self._external_port

    @property
    def failure(self) -> UpnpFailure | None:
        """Why the last attempt left no mapping, or ``None`` while one is installed."""
        return self._failure

    def map_port(self, internal_port: int) -> int | None:
        """Map ``internal_port`` on the IGD; return the external port or ``None``.

        A failure leaves the mapper inactive (the node must then stay
        slave-only rather than advertise an unreachable endpoint), but the
        requested port is remembered so ``verify`` can retry it, and the cause
        is kept in :attr:`failure` so the caller can tell a network without any
        gateway from a router that refused.
        """
        self._internal_port = internal_port
        try:
            service = discover_igd()
        except UpnpError as exc:
            log.debug(f"UPnP rendezvous failed: {exc}")
            self._failure = UpnpFailure.no_gateway
            return None
        if service is None:
            log.debug("UPnP: no IGD discovered")
            self._failure = UpnpFailure.no_gateway
            return None
        try:
            add_port_mapping(
                service,
                internal_port=internal_port,
                external_port=internal_port,
                protocol=self._protocol,
                description=self._description,
            )
        except UpnpError as exc:
            log.debug(f"UPnP mapping failed: {exc}")
            self._failure = UpnpFailure.refused
            return None
        self._service = service
        self._external_port = internal_port
        self._failure = None
        log.info(f"UPnP mapped {self._protocol} {internal_port} for the p2p master")
        return internal_port

    def verify(self) -> bool:
        """Re-confirm the mapping, re-creating it when the router lost it.

        ``AddPortMapping`` is idempotent, so re-adding the same port both detects
        a router reboot (which drops every mapping) and restores it in one step.
        The cached IGD is tried first; when it no longer answers — or when an
        earlier check left none — discovery runs again, because a reboot may have
        moved the gateway. Returns whether a mapping is installed afterwards; a
        mapper that never mapped (or was unmapped) has nothing to check.
        """
        if self._internal_port is None:
            return False
        if self._service is not None and self._external_port is not None:
            port = self._external_port
            try:
                add_port_mapping(
                    self._service,
                    internal_port=port,
                    external_port=port,
                    protocol=self._protocol,
                    description=self._description,
                )
            except UpnpError as exc:
                log.debug(f"UPnP verify: cached IGD refused the mapping ({exc}); rediscovering")
            else:
                return True
            # The cached IGD is gone or refuses the mapping: forget it so
            # ``active`` never reports a mapping the router no longer has.
            self._service = None
            self._external_port = None
        return self.map_port(self._internal_port) is not None

    def unmap(self) -> None:
        """Remove the mapping if one is installed (idempotent)."""
        service, external_port = self._service, self._external_port
        self._service = None
        self._external_port = None
        self._internal_port = None
        # A deliberate teardown is not a failure: nothing was refused.
        self._failure = None
        if service is None or external_port is None:
            return
        try:
            delete_port_mapping(
                service,
                external_port=external_port,
                protocol=self._protocol,
            )
        except UpnpError as exc:
            log.debug(f"UPnP unmap failed: {exc}")
