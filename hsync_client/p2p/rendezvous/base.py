# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Minimal rendezvous-plan interface for ``hsync p2p``.

``hsync p2p`` discovers peers over two orthogonal sources:

* the **mDNS plan** (``p2p_rendezvous_mdns.MdnsRendezvous``) — Zeroconf browse +
  advertise on the local network, always active;
* the **rendezvous plan** (``p2p_rendezvous_rdv.RdvRendezvous``) —
  registration/query against a ``rdv/1`` rendezvous node for cross-network
  rendezvous, added when a rendezvous is configured.

With no rendezvous the mDNS plan runs alone. With a rendezvous configured both run
together (``p2p_rendezvous_hybrid.HybridRendezvous``) over **one shared**
:class:`~hsync_client.p2p.peers.PeerManager`, so a node is reachable both on the
local network and across networks and the two sources never double-count peers
or split the election.

Every source feeds the same rendezvous-agnostic peer state in ``p2p_peers`` and
exposes the same surface to the sync core (``p2p_handler.run_p2p_mode``). The
core receives a plan instance already built — it never branches on which plan is
active, so the implementations are interchangeable by construction.

Consumers: ``hsync-client`` (p2p handler, the two rendezvous plans, tests).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Protocol, TypedDict, runtime_checkable

from hsync_common.protocol.pairing import endpoint_pin_key
from hsync_common.protocol.tls_trust import TrustPolicy
from loguru import logger as log

from hsync_client.config.constants import (
    HEARTBEAT_INTERVAL,
    PEER_TIMEOUT,
    RENDEZVOUS_DEFAULT_PORT,
    RENDEZVOUS_REFRESH_INTERVAL,
)
from hsync_client.net.utils import address_family, get_local_addresses
from hsync_client.p2p.peer_roles import serve_blocks
from hsync_client.p2p.peers import PeerManager
from hsync_client.trust.prompt import build_trust_prompt

if TYPE_CHECKING:
    from hsync_client.config.model import HsyncConfig


__all__ = [
    "RendezvousPlan",
    "RendezvousPlanState",
    "RendezvousSource",
    "build_rendezvous_plan",
]


@runtime_checkable
class RendezvousPlan(Protocol):
    """Rendezvous-agnostic surface consumed by the p2p sync core."""

    @property
    def port(self) -> int:
        """TCP port this node serves on when it becomes master (0 = auto)."""
        ...

    @property
    def peer_manager(self) -> PeerManager | None:
        """Shared peer state, or ``None`` before :meth:`start`."""
        ...

    def start(self, register_service: bool = True, *, announce_started: bool = True) -> PeerManager:
        """Start rendezvous and return the shared :class:`PeerManager`.

        ``announce_started`` is False for a child of a composite plan, so the
        "P2P rendezvous started" line is logged once, by the top-level plan.
        """
        ...

    def stop(self) -> None:
        """Stop rendezvous and release all resources."""
        ...

    def wait_for_rendezvous(self, timeout: float) -> None:
        """Block until the rendezvous plan turns up peers (or ``timeout``).

        Never raises for a failing source: a source that cannot deliver peers
        (an unreachable or untrusted rendezvous) is disabled while the remaining
        sources keep feeding the shared peer state, so the wait always ends on
        its own timeout or a rendezvous change.
        """
        ...

    def update_endpoint_ready(
        self, ready: bool, *, bound_families: frozenset[int] | None = None
    ) -> None:
        """Publish whether this node's data-plane endpoint is reachable."""
        ...

    def endpoint_published(self) -> bool:
        """True once the plan has advertised this node's data-plane endpoint.

        The mDNS plan has no separate publication step (readiness is unchanged)
        and returns ``True``; the rendezvous plan returns ``True`` only after the
        second ``register`` that publishes ``endpoints[]``.
        """
        ...

    def update_server_ready(self, *, bound_families: frozenset[int] | None = None) -> None:
        """Publish that the local master server is ready to accept peers."""
        ...

    def update_server_not_ready(self) -> None:
        """Publish that the local master server is no longer ready."""
        ...

    def set_master_eligibility(self, eligible: bool) -> None:
        """Advertise or withdraw this node's master candidacy at runtime.

        A node parked in continuous dry-run cannot serve, so it withdraws its
        candidacy (``never_master`` on the wire, no ``prefer_master``) and peers
        stop electing it. ``eligible=True`` restores the configured flags.
        """
        ...

    def refresh_election_advertisement(self) -> None:
        """Re-announce the election flags on every rendezvous source."""
        ...

    def set_connected_clients(self, count: int) -> None:
        """Publish the number of currently connected peer clients."""
        ...

    def set_connected_clients_provider(self, provider: Callable[[], int] | None) -> None:
        """Install a callback that yields the live connected-client count."""
        ...

    def request_sample(self) -> None:
        """Ask the plan to sample its sources now, without waiting the cadence.

        A caller that has just proved a peer exists out of band — the master
        admitting a slave's WebSocket — must not wait for the next scheduled
        query: the sample is what puts that peer into the shared peer state, so
        the peer list would otherwise stay stale for up to the refresh interval.
        Best-effort and coalescing: the owner of the cadence decides how soon it
        can afford the round.
        """
        ...

    def relay_dialer(self, target_cid: str) -> Any:
        """A data-relay tunnel factory towards *target_cid*, or ``None``.

        Rendezvous plans that cannot relay (mDNS) return ``None``; a rendezvous
        source returns a ready-to-open
        :class:`hsync_client.p2p.transport.relay.RelayDialer`. The caller owns the
        returned object and must close it.
        """
        ...

    def relay_acceptor(self, local_port: int) -> Any:
        """A data-relay listener for this node, or ``None`` when unsupported.

        Only a rendezvous source can ask the node to relay inbound sessions; the
        caller starts and stops the returned acceptor with the serving role.
        """
        ...

    def direct_tunnel(self, target_cid: str, candidates: Any, cert_fingerprint: str | None) -> Any:
        """A direct (hole-punched QUIC) tunnel to *target_cid*, or ``None``.

        Only a rendezvous plan has the udp candidates and the data socket the
        punch needs; the caller owns the returned tunnel (``open``/``close``).
        """
        ...

    def direct_acceptor(self, local_port: int) -> Any:
        """A direct-tier listener feeding the local master, or ``None``.

        Started and stopped with the serving role, like the relay listener.
        """
        ...


@runtime_checkable
class RendezvousSource(Protocol):
    """The ``rdv/1`` surface a combined plan drives, for one node or several.

    One implementation is a single :class:`~hsync_client.p2p.rendezvous.rdv.RdvRendezvous`;
    :class:`~hsync_client.p2p.rendezvous.rdv.MultiRdvRendezvous` is the
    fan-out over N of them. ``HybridRendezvous`` depends only on this surface, so
    mDNS plus one node and mDNS plus N nodes are the same composition.
    """

    def start(
        self,
        register_service: bool = True,
        peer_manager: PeerManager | None = None,
        *,
        announce_started: bool = True,
    ) -> PeerManager:
        """Start the lease loop(s) and return the shared :class:`PeerManager`.

        ``announce_started`` is False when a composite logs the "started" line.
        """
        ...

    def stop(self) -> None:
        """Stop the lease loop(s) and release the transport resources."""
        ...

    def log_peer_count(self) -> None:
        """Log the alive-peer count once per rendezvous window."""
        ...

    def update_endpoint_ready(
        self, ready: bool, *, bound_families: frozenset[int] | None = None
    ) -> None:
        """Publish (or retract) this node's data-plane endpoint."""
        ...

    def endpoint_published(self) -> bool:
        """True once the data-plane endpoint reached every source that can carry it."""
        ...

    def source_disabled(self) -> bool:
        """True when the source stopped for good (an untrusted node)."""
        ...

    def discovery_settled(self) -> bool:
        """True once a first query round was answered, or the grace elapsed.

        The master-claim gate reads it, so a node never advertises itself as
        the serving master before it has had one chance to see an
        already-serving peer. Bounded by the source's own grace, so an
        unreachable rendezvous never blocks a lone node from serving.
        """
        ...

    def update_server_ready(self, *, bound_families: frozenset[int] | None = None) -> None:
        """Publish that the local master server is ready to accept peers."""
        ...

    def update_server_not_ready(self) -> None:
        """Publish that the local master server is no longer ready."""
        ...

    def set_connected_clients(self, count: int) -> None:
        """Publish the number of currently connected peer clients."""
        ...

    def set_connected_clients_provider(self, provider: Callable[[], int] | None) -> None:
        """Install a callback that yields the live connected-client count."""
        ...

    def request_sample(self) -> None:
        """Run one ``query`` round now instead of at the next cadence tick."""
        ...

    def set_master_eligibility(self, eligible: bool) -> None:
        """Advertise or withdraw this node's master candidacy."""
        ...

    def refresh_election_advertisement(self) -> None:
        """Re-announce the election flags."""
        ...

    def relay_dialer(self, target_cid: str) -> Any:
        """A data-relay tunnel factory towards *target_cid*, or ``None``."""
        ...

    def relay_acceptor(self, local_port: int) -> Any:
        """A data-relay listener feeding the local master, or ``None``."""
        ...

    def direct_tunnel(self, target_cid: str, candidates: Any, cert_fingerprint: str | None) -> Any:
        """A direct (hole-punched QUIC) tunnel to *target_cid*, or ``None``."""
        ...

    def direct_acceptor(self, local_port: int) -> Any:
        """A direct-tier listener feeding the local master, or ``None``."""
        ...


class RendezvousPlanState:
    """Shared trivial state for the concrete rendezvous plans.

    ``MdnsRendezvous`` and ``RdvRendezvous`` expose the same
    :class:`RendezvousPlan` surface and keep the same trivial state: the serving
    port, the shared :class:`PeerManager` and the connected-client provider.
    Holding that here keeps the two plans aligned on the interface without
    merging their transport-specific logic (each keeps its own
    ``start``/``stop``/refresh behavior).

    Consumers: the two rendezvous plans only.
    """

    _port: int
    _peer_manager: PeerManager | None
    _connected_clients_provider: Callable[[], int] | None
    # Shared configuration every plan holds (identical values across plans), so
    # one PeerManager can be built for either plan or for a combined plan.
    _cid: str
    _bucket: str
    _group: str | None
    _prefer_master: bool
    _never_master: bool
    # Configured election flags, kept so a runtime withdrawal (a node parked in
    # continuous dry-run, see set_master_eligibility) can be undone.
    _configured_prefer_master: bool
    _configured_never_master: bool
    _sync_direction: str
    _eligible_master_cid: str | None
    _cert_fingerprint: str | None
    _use_https: bool
    _local_ip: str | None
    _peer_timeout: float
    # Address families the data-plane listener actually bound (4 and/or 6);
    # advertisement is filtered to them. Defaults to IPv4 until reported.
    _bound_families: frozenset[int] = frozenset({4})
    # Whether the plan has already announced the rendezvous wait, so a continuous
    # run logs it once at INFO and every later wake-up at DEBUG.
    _rendezvous_announced: bool

    def _announce_wait(self, timeout: float) -> None:
        """Log the rendezvous wait: once at INFO, then at DEBUG.

        The plans park the same window (mDNS, one lease loop or a multi-source
        fan-out), so the line has one implementation: a peer watching a continuous
        run must not see the same INFO every cycle.
        """
        if not self._rendezvous_announced:
            log.info(f"Waiting {timeout}s for peer rendezvous...")
            self._rendezvous_announced = True
        else:
            log.debug(f"Waiting {timeout}s for peer rendezvous...")

    def _init_common_fields(
        self,
        *,
        cid: str,
        bucket: str,
        group: str | None,
        use_https: bool,
        cert_fingerprint: str | None,
        prefer_master: bool,
        never_master: bool,
        sync_direction: str,
        peer_timeout: float,
        eligible_master_cid: str | None = None,
    ) -> None:
        """Set the election-advertisement fields shared by every rendezvous plan.

        Single definition of the values both plans carry identically (also the
        ones :meth:`create_peer_manager` reads), so they cannot drift.
        """
        self._cid = cid
        self._bucket = bucket
        self._group = group
        self._use_https = use_https
        self._cert_fingerprint = cert_fingerprint
        self._configured_prefer_master = prefer_master
        self._configured_never_master = never_master
        self._prefer_master = prefer_master
        self._never_master = never_master
        self._sync_direction = sync_direction
        self._eligible_master_cid = eligible_master_cid
        self._peer_timeout = peer_timeout
        self._bound_families = frozenset({4})

    @property
    def port(self) -> int:
        """TCP port this node serves on when it becomes master (0 = auto)."""
        return self._port

    @property
    def peer_manager(self) -> PeerManager | None:
        """Shared peer state, or ``None`` before :meth:`start`."""
        return self._peer_manager

    def set_connected_clients_provider(self, provider: Callable[[], int] | None) -> None:
        """Install a callback that yields the live connected-client count."""
        self._connected_clients_provider = provider

    def request_sample(self) -> None:
        """Advance the peer sample now (default: the plan has no such cadence).

        The mDNS plan learns a peer from its announce burst and has no server to
        query, so the out-of-band trigger is a no-op there; a signaling plan
        overrides this to open its query gate.
        """
        return

    def relay_dialer(self, target_cid: str) -> Any:
        """No data relay: a LAN-only plan has no public rendezvous point."""
        return None

    def relay_acceptor(self, local_port: int) -> Any:
        """No data relay: a LAN-only plan serves its listen port directly."""
        return None

    def direct_tunnel(self, target_cid: str, candidates: Any, cert_fingerprint: str | None) -> Any:
        """No direct tier: a LAN-only plan has no punched public path."""
        return None

    def direct_acceptor(self, local_port: int) -> Any:
        """No direct tier on a LAN-only plan."""
        return None

    def _advertised_local_addresses(self) -> list[str]:
        """The addresses this node announces, primary first.

        The mDNS plan carries the full per-interface list (``_local_ips``); a
        plan without it uses its configured address, or the live probe when none
        was configured. Feeds ``PeerManager`` so its self-record check accepts our
        own record whatever interface it lists first.
        """
        ips = getattr(self, "_local_ips", None)
        if ips:
            return list(ips)
        if self._local_ip:
            return [self._local_ip]
        return list(get_local_addresses().all)

    def _filtered_local_addresses(self) -> list[str]:
        """Local addresses on the families the listener actually bound.

        Defaults to IPv4 until ``update_server_ready``/``update_endpoint_ready``
        reports the real bind, so a peer is never handed an AAAA the data-plane
        listener does not serve.
        """
        families = self._bound_families
        return [ip for ip in self._advertised_local_addresses() if address_family(ip) in families]

    def _apply_bound_families(self, bound_families: frozenset[int] | None) -> None:
        """Store the families the listener bound (a no-op when not reported).

        An empty set means "not bound yet" (the listener reports only after
        ``start``), so it keeps the previous default instead of muting the
        advertisement.
        """
        if bound_families:
            self._bound_families = frozenset(bound_families)

    def create_peer_manager(self) -> PeerManager:
        """Build the :class:`PeerManager` from this plan's shared configuration.

        The single construction point for both plans and for the combined plan,
        which builds one manager and injects it into both so peer state and the
        election are shared rather than duplicated.
        """
        return PeerManager(
            local_cid=self._cid,
            bucket=self._bucket,
            group=self._group,
            prefer_master=self._prefer_master,
            never_master=self._never_master,
            sync_direction=self._sync_direction,
            eligible_master_cid=self._eligible_master_cid,
            local_cert_fingerprint=self._cert_fingerprint,
            local_addresses=self._advertised_local_addresses(),
            peer_timeout=self._peer_timeout,
        )

    def set_master_eligibility(self, eligible: bool) -> None:
        """Advertise or withdraw this node's master candidacy at runtime.

        A node parked in continuous dry-run (waiting for the desktop's
        ``PREVIEW``/``SYNC`` commands) cannot serve, so while it waits it
        advertises ``never_master`` and drops ``prefer_master``: peers must not
        elect it and then wait forever for its ``server_ready``. The local
        election drops the node too. ``eligible=True`` restores the configured
        flags and candidacy.
        """
        self._prefer_master = self._configured_prefer_master if eligible else False
        self._never_master = self._configured_never_master if eligible else True
        if self._peer_manager is not None:
            self._peer_manager.set_master_candidacy(eligible)
        self.refresh_election_advertisement()

    def refresh_election_advertisement(self) -> None:
        """Re-announce the election flags on every rendezvous source."""
        raise NotImplementedError


class _PlanArgs(TypedDict):
    """Constructor arguments every rendezvous plan takes identically."""

    cid: str
    bucket: str
    port: int
    group: str | None
    use_https: bool
    cert_fingerprint: str | None
    prefer_master: bool
    never_master: bool
    sync_direction: str
    eligible_master_cid: str | None
    peer_timeout: float


def build_rendezvous_plan(
    config: HsyncConfig,
    *,
    cert_fingerprint: str | None,
    port: int | None = None,
) -> RendezvousPlan:
    """Select the rendezvous plan from ``CONFIG`` — the single decision point.

    No rendezvous configured → the mDNS plan (historical behavior); a rendezvous
    endpoint set (`--rendezvous-server` or ``HSYNC_RENDEZVOUS_SERVER_ENDPOINTS``)
    → the rendezvous plan. The
    sync core (``p2p_handler.run_p2p_mode``) never branches on the plan: it
    receives the adapter here and only uses the :class:`RendezvousPlan` surface.

    ``port`` overrides ``CONFIG["P2P_LISTEN_PORT"]`` with the already-bound
    serving port, so rendezvous advertises the real port instead of probing for
    one (no probe/release race).
    """
    from hsync_client.p2p.rendezvous.mdns import MdnsRendezvous
    from hsync_client.p2p.rendezvous.multi import MultiRdvRendezvous
    from hsync_client.p2p.rendezvous.rdv import (
        RdvRendezvous,
        SharedUpnpMapping,
    )
    from hsync_client.p2p.transport.udp import P2pUdpSocket

    resolved_port = config["P2P_LISTEN_PORT"] if port is None else port
    endpoints = tuple(config.get("RENDEZVOUS_SERVER_ENDPOINTS") or ())
    rendezvous_refresh = (
        config.get("RENDEZVOUS_SERVER_REFRESH_INTERVAL") or RENDEZVOUS_REFRESH_INTERVAL
    )
    peer_timeout: float = float(config.get("PEER_TIMEOUT") or PEER_TIMEOUT)
    # ``peer_timeout`` is the **heartbeat** window: it judges the peers the mDNS
    # plan announces, which arrive every ``HEARTBEAT_INTERVAL``. A peer discovered
    # through a rendezvous server is judged by that server's own sample window
    # (``p2p_peers.LivenessSource``), so a discovery cadence is never encoded in
    # this timeout.
    shared: _PlanArgs = {
        "cid": config["CID"],
        "bucket": config["REMOTE_BUCKET"],
        "port": resolved_port,
        "group": config["P2P_GROUP"],
        "use_https": True,
        "cert_fingerprint": cert_fingerprint,
        "prefer_master": config["P2P_PREFER_MASTER"],
        "never_master": config["P2P_NEVER_MASTER"],
        "sync_direction": config["SYNC_DIRECTION"],
        "eligible_master_cid": config.get("P2P_ELIGIBLE_MASTER_CID"),
        "peer_timeout": peer_timeout,
    }
    heartbeat_interval = config.get("HEARTBEAT_INTERVAL") or HEARTBEAT_INTERVAL
    if not endpoints:
        if not bool(config.get("MDNS_ENABLED", True)):
            # No discovery channel left: the operator disabled mDNS and
            # configured no discovery server. Warn loudly and keep mDNS as the
            # only workable plan rather than start a daemon that never finds a
            # peer (the CLI refuses this configuration up front).
            log.warning(
                "MDNS_ENABLED is off but no discovery server is configured; "
                "falling back to mDNS (no other discovery channel)"
            )
        return MdnsRendezvous(**shared, heartbeat_interval=heartbeat_interval)
    # Every rendezvous source follows the rdv/1 lease cadence (spec: refresh
    # every 30 s), sized against the node's query/register rate limits; it must
    # not reuse the mDNS heartbeat, which is far faster.
    pins = dict(config.get("RENDEZVOUS_SERVER_PINS") or {})
    map_data_port = bool(config.get("MAP_DATA_PORT", False))
    # One UPnP mapping for the whole process: N sources publish the same
    # data-plane port, so a mapper per source would create N mappings. With a
    # single source the child owns the mapping it creates.
    shared_upnp = SharedUpnpMapping() if map_data_port and len(endpoints) > 1 else None
    # Same rule for the direct data plane's UDP socket: every source advertises
    # the same port, and the punch will dial from it, so there is exactly one.
    shared_udp = P2pUdpSocket() if len(endpoints) > 1 else None
    sources = [
        RdvRendezvous(
            **shared,
            refresh_interval=rendezvous_refresh,
            rendezvous_host=endpoint.host,
            rendezvous_port=endpoint.port or RENDEZVOUS_DEFAULT_PORT,
            rendezvous_ports=tuple(config.get("RENDEZVOUS_SERVER_EXTRA_PORTS") or ()),
            p2p_key=config.get("P2P_KEY"),
            # Pins are per endpoint: each child only ever sees its own server's
            # digests, so two independent identities never share a pin.
            fingerprints=pins.get(endpoint_pin_key(endpoint.host, endpoint.port), ()),
            policy=config.get("RENDEZVOUS_SERVER_TRUST", TrustPolicy.ask),
            prompt=build_trust_prompt(config),
            upnp_enabled=map_data_port,
            shared_upnp=shared_upnp,
            udp_socket=shared_udp,
            udp_enabled=bool(config.get("P2P_QUIC", True)),
            capacity=config.get("P2P_PEER_READ_CAP", 0),
            serve_blocks=serve_blocks(config),
            rendezvous_transport=str(config.get("RENDEZVOUS_TRANSPORT") or "auto"),
        )
        for endpoint in endpoints
    ]
    rendezvous_plan = (
        sources[0]
        if len(sources) == 1
        else MultiRdvRendezvous(sources, shared_upnp=shared_upnp, shared_udp=shared_udp)
    )
    if not bool(config.get("MDNS_ENABLED", True)):
        # Exclude the local network: only the discovery servers find peers.
        return rendezvous_plan
    # mDNS stays active alongside the discovery servers: a node next to us on the
    # local network is found without a round trip through a server, and the
    # sources share one PeerManager so the election stays single.
    from hsync_client.p2p.rendezvous.hybrid import HybridRendezvous

    return HybridRendezvous(
        mdns=MdnsRendezvous(**shared, heartbeat_interval=heartbeat_interval),
        rendezvous=rendezvous_plan,
    )
