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

from hsync_client.constants import MAX_ADVERTISED_ENDPOINTS
from hsync_client.stun import ObservedAddress

__all__ = ["TCP_PROTO", "CandidateEndpoint", "candidate_endpoints"]

# The wire ``proto`` of the HTTPS/WSS data plane, and the only protocol a dial
# path has today (a UDP/QUIC candidate is a data plane of its own).
TCP_PROTO = "tcp"


@dataclass(frozen=True, slots=True)
class CandidateEndpoint:
    """One dialable data-plane endpoint advertised to the rendezvous."""

    proto: str
    host: str
    port: int

    def as_wire(self) -> dict[str, object]:
        """The ``endpoints[]`` element shape of a ``rdv/1`` register frame."""
        return {"proto": self.proto, "host": self.host, "port": self.port}


def candidate_endpoints(
    *,
    local_ips: Sequence[str],
    listen_port: int,
    observed: ObservedAddress | None = None,
    external_port: int | None = None,
) -> list[CandidateEndpoint]:
    """Ordered, de-duplicated dialable endpoints for the register frame.

    Order: the server-reflexive ``observed`` address first (reached through the
    public NAT), then the UPnP-mapped endpoint, then one local-address candidate
    per active interface (the default-route address first) as a same-network
    fallback. A multi-homed node advertises every interface so a peer on any of
    its networks can dial it directly instead of falling back to the relay.

    The UPnP external port maps the *default-route* interface's router, so it is
    combined only with that interface; other interfaces always advertise the
    listen port. The dialable port is never ``observed.port`` (the ephemeral
    QUIC/UDP source port). Duplicates are collapsed and the result is capped at
    ``MAX_ADVERTISED_ENDPOINTS``: the rendezvous relays only the first four
    declared endpoints (rdv-1.md), so the list is ordered so the most useful
    four — the public address, the default-route interface, then the other
    interfaces — are the ones that survive.
    """
    candidates: list[CandidateEndpoint] = []
    if observed is not None:
        candidates.append(CandidateEndpoint(TCP_PROTO, observed.host, external_port or listen_port))
    primary = local_ips[0] if local_ips else None
    if external_port and primary is not None:
        candidates.append(CandidateEndpoint(TCP_PROTO, primary, external_port))
    candidates.extend(CandidateEndpoint(TCP_PROTO, host, listen_port) for host in local_ips)

    seen: set[tuple[str, int]] = set()
    unique: list[CandidateEndpoint] = []
    for candidate in candidates:
        key = (candidate.host, candidate.port)
        if key in seen:
            continue
        seen.add(key)
        unique.append(candidate)
    return unique[:MAX_ADVERTISED_ENDPOINTS]
