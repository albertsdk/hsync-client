# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Candidate endpoints a p2p master publishes to a rendezvous (best-effort NAT).

The register frame's ``endpoints[]`` must list the addresses another peer can
dial for the data-plane (HTTPS/WSS). Behind NAT that is the server-reflexive
address the rendezvous echoed (``stun.observed_address``) mapped through UPnP, or
at least the same public IP with the local listen port. Candidates are advisory:
the rendezvous relays them and a requester falls back to the master handshake, so
an unreachable candidate wastes at most one attempt.

Consumers: ``hsync-client`` (p2p_rendezvous_rdv), tests.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

from hsync_common.protocol.rendezvous import BucketProto, Endpoint
from hsync_common.stun import MappedAddress

from hsync_client.config.constants import MAX_ADVERTISED_ENDPOINTS

__all__ = ["TCP_PROTO", "UDP_PROTO", "CandidateEndpoint", "candidate_endpoints"]

# Wire ``proto`` values of the two direct data planes: the HTTPS/WSS listener
# (``tcp``) and the QUIC socket the peers hole-punch to (``udp``). A candidate is
# a dial path, so the same host:port over both protocols is two candidates.
TCP_PROTO: Final = "tcp"
UDP_PROTO: Final = "udp"


@dataclass(frozen=True, slots=True)
class CandidateEndpoint:
    """One dialable data-plane endpoint advertised to the rendezvous."""

    proto: BucketProto
    host: str
    port: int

    def as_wire(self) -> Endpoint:
        """The ``endpoints[]`` element of a ``rdv/1`` register frame.

        Raises ``pydantic.ValidationError`` when the host is not one a remote
        peer can dial.
        """
        return Endpoint(proto=self.proto, host=self.host, port=self.port)


def candidate_endpoints(
    *,
    local_ips: Sequence[str],
    listen_port: int,
    observed: MappedAddress | None = None,
    external_port: int | None = None,
    udp_port: int | None = None,
    udp_observed: MappedAddress | None = None,
) -> list[CandidateEndpoint]:
    """Ordered, de-duplicated dialable endpoints for the register frame.

    Both direct tiers are represented, most useful first, because the rendezvous
    relays only the first ``MAX_ADVERTISED_ENDPOINTS`` declared endpoints
    (rdv-1.md):

    1. the ``udp`` server-reflexive endpoint — the punched path, reached without
       a NAT hairpin and with no inbound TCP port;
    2. the ``tcp`` server-reflexive endpoint — the HTTPS/WSS data plane through
       the public NAT (the UPnP-mapped port when the router accepted one);
    3. the ``tcp`` endpoint of the default-route interface — a same-network peer
       dials it directly;
    4. the ``udp`` endpoint of the default-route interface, then the remaining
       interfaces for both protocols.

    A multi-homed node advertises every interface so a peer on any of its
    networks can dial it directly. The UPnP external port maps the *default-route*
    interface's router, so it is combined only with that interface; the ``udp``
    candidates all use the direct data plane's own socket port. The dialable port
    is never ``observed.port`` (the ephemeral QUIC/UDP source port). Duplicates
    are collapsed on ``(proto, host, port)``.
    """
    candidates: list[CandidateEndpoint] = []
    if udp_observed is not None:
        candidates.append(CandidateEndpoint(UDP_PROTO, udp_observed.host, udp_observed.port))
    if observed is not None:
        candidates.append(CandidateEndpoint(TCP_PROTO, observed.host, external_port or listen_port))
    primary = local_ips[0] if local_ips else None
    if external_port and primary is not None:
        candidates.append(CandidateEndpoint(TCP_PROTO, primary, external_port))
    if primary is not None:
        candidates.append(CandidateEndpoint(TCP_PROTO, primary, listen_port))
        if udp_port:
            candidates.append(CandidateEndpoint(UDP_PROTO, primary, udp_port))
    for host in local_ips[1:]:
        candidates.append(CandidateEndpoint(TCP_PROTO, host, listen_port))
        if udp_port:
            candidates.append(CandidateEndpoint(UDP_PROTO, host, udp_port))

    seen: set[tuple[str, str, int]] = set()
    unique: list[CandidateEndpoint] = []
    for candidate in candidates:
        key = (candidate.proto, candidate.host, candidate.port)
        if key in seen:
            continue
        seen.add(key)
        unique.append(candidate)
    return unique[:MAX_ADVERTISED_ENDPOINTS]
