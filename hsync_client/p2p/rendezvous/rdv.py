# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""rdv rendezvous plan for ``hsync p2p`` (cross-network, ``rdv/1``).

The second implementation of the :class:`~hsync_client.p2p.rendezvous.base.RendezvousPlan`
interface: instead of browsing mDNS, it keeps a lease on a ``rdv/1`` rendezvous
node (register → refresh, TTL 60 s), queries it for a random peer sample and
feeds the shared :class:`~hsync_client.p2p.peers.PeerManager`. Master election,
pairing and the data-plane are unchanged — this module only supplies peers.

This source is optional: when the node cannot be reached the lease loop retries
(``RendezvousError``), and when it is not trusted the source is disabled for the
rest of the run instead of failing the whole run, so the remaining sources keep
the group reachable.

Lease semantics (spec ``rdv-1.md``): the first ``register`` has no endpoint
(the public address is not known yet); the ``ack`` carries the observed
endpoint (STUN-echo). Once the handler says the data-plane endpoint is ready,
the adapter maps the TCP port with UPnP (best-effort) and sends a **second
``register``** that publishes ``endpoints[]`` and the advisory ``capacity``
hint. ``refresh`` renews the TTL and the ``connected`` count only.

Consumers: ``hsync-client`` (p2p subcommand), tests.
"""

from __future__ import annotations

import os
import random
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from hsync_common.constants import RDV_TRANSPORT_DEFAULT
from hsync_common.endpoint import format_authority, is_valid_endpoint_host
from hsync_common.protocol.rendezvous import (
    RdvPeer,
    derive_bucket_token,
    verify_advertisement_mac,
)
from hsync_common.protocol.tls_trust import TrustPolicy
from hsync_common.stun import MappedAddress
from loguru import logger as log

from hsync_client.config.constants import (
    HSYNC_VERSION,
    MASTER_CLAIM_SETTLE_S,
    PEER_TIMEOUT,
    RDV_FAILURE_BACKOFF_BASE_S,
    RDV_FAILURE_BACKOFF_MAX_S,
    RDV_FAILURE_WARN_AFTER,
    RENDEZVOUS_DEFAULT_PORT,
    RENDEZVOUS_MISSED_SAMPLES,
    RENDEZVOUS_QUERY_ACTIVE_INTERVAL,
    RENDEZVOUS_QUERY_BURST_COUNT,
    RENDEZVOUS_QUERY_BURST_INTERVAL,
    RENDEZVOUS_QUERY_BURST_JITTER_S,
    RENDEZVOUS_REFRESH_INTERVAL,
    RENDEZVOUS_REFRESH_INTERVAL_MIN,
    RENDEZVOUS_SOURCE_LEASE_S,
    RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES,
    UPNP_VERIFY_INTERVAL_S,
    ActionLabel,
)
from hsync_client.net.nat import TCP_PROTO, UDP_PROTO, CandidateEndpoint, candidate_endpoints
from hsync_client.net.stun import observed_address
from hsync_client.net.timesync import record_rendezvous_clock_offset
from hsync_client.net.upnp import UpnpFailure, UpnpMapper
from hsync_client.net.utils import get_local_ip
from hsync_client.net.watch import (
    OFFLINE_SOURCE_IP,
    NetworkChangeMonitor,
    NetworkSignature,
    get_network_monitor,
)
from hsync_client.p2p.peers import (
    HSYNC_P2P_LISTEN_PORT,
    Peer,
    PeerManager,
    dial_candidates,
    get_free_port,
)
from hsync_client.p2p.rendezvous.base import RendezvousPlanState
from hsync_client.p2p.rendezvous.rdv_client import (
    RendezvousClient,
    RendezvousError,
    RendezvousFingerprintMismatch,
    RendezvousNotTrusted,
    RendezvousRefused,
    TrustPrompt,
)
from hsync_client.p2p.rendezvous.rdv_frames import (
    build_leave_frame,
    build_query_frame,
    build_refresh_frame,
    build_register_frame,
)
from hsync_client.p2p.transport.direct import DirectAcceptor, DirectTunnel
from hsync_client.p2p.transport.relay import (
    RelayAcceptor,
    RelayDialer,
)
from hsync_client.p2p.transport.udp import P2pUdpSocket
from hsync_client.telemetry.events import (
    WarningReason,
    WarningSource,
    emit_warning,
    emit_warning_cleared,
)

__all__ = ["RdvRendezvous", "SharedUpnpMapping"]

# How often the lease loop wakes to register/refresh/query: the spec's 30 s
# refresh window (``rdv-1.md``), not the mDNS heartbeat cadence. A lease cycle
# is a small fraction of the node's per-source budgets (§Auth of the spec), so
# the cadence is a freshness choice.
_DEFAULT_REFRESH_S = RENDEZVOUS_REFRESH_INTERVAL

# Stable warning source for the UPnP port-mapping condition. The front-end keys
# its badge entry on this value (``warning_cleared`` retracts the same source).
_UPNP_WARNING_SOURCE = WarningSource.upnp

# Test-only override of the endpoint list a master publishes. Test-only: no CLI
# flag, no config field, no packaging/docs surface — it exists so a black-box
# test can make a real master advertise undialable candidates on a single host
# and force the relayed path (``tests/test_bb_p2p_rendezvous_relay.py``).
_TEST_ADVERTISED_ENDPOINTS_ENV = "HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS"
# File-based variant of the same override: re-read on every publish, so a test
# can change the advertised endpoints of a *running* peer (the env value is fixed
# at process start). The file holds the same comma-separated ``host:port`` list.
_TEST_ADVERTISED_ENDPOINTS_FILE_ENV = "HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS_FILE"


def _test_advertised_endpoints_raw() -> str | None:
    """Read the test override from the file seam, else the env seam."""
    path = os.environ.get(_TEST_ADVERTISED_ENDPOINTS_FILE_ENV)
    if path:
        try:
            with open(path, encoding="utf-8") as handle:
                return handle.read().strip() or None
        except OSError:
            return None
    return os.environ.get(_TEST_ADVERTISED_ENDPOINTS_ENV)


def _wire_signature(wire: Sequence[Mapping[str, object]]) -> tuple[tuple[str, int], ...]:
    """The ``(host, port)`` pairs of a wire ``endpoints[]`` list, as a signature."""
    return tuple((str(entry["host"]), int(str(entry["port"]))) for entry in wire)


def _test_advertised_endpoints() -> list[CandidateEndpoint] | None:
    """Return the test's advertised candidates, or ``None`` for the derived list.

    The value is comma-separated ``[proto:]host:port`` entries, where ``proto`` is
    ``tcp`` (the default) or ``udp``. When set it replaces the UPnP/STUN-derived
    candidates in the register frame, so a master can be made to publish exactly
    what a CGNAT deployment can — guesses that are useless to a remote peer —
    while its real listener keeps serving loopback for the relay bridge. The
    ``udp:`` form is what forces the direct tier in a black-box test. ``None``
    (the production case) keeps the derived list.
    """
    raw = _test_advertised_endpoints_raw()
    if not raw:
        return None
    endpoints: list[CandidateEndpoint] = []
    for part in raw.split(","):
        proto, host, port = _parse_test_endpoint(part.strip())
        endpoints.append(CandidateEndpoint(proto, host, port))
    return endpoints or None


def _parse_test_endpoint(part: str) -> tuple[str, str, int]:
    """Parse one ``[proto:]host:port`` test entry, defaulting to ``tcp``."""
    proto = TCP_PROTO
    prefix, sep, rest = part.partition(":")
    # Only the two real protocols are a prefix; anything else is part of the host
    # (an IPv6 literal is full of colons).
    if sep and prefix in (TCP_PROTO, UDP_PROTO) and rest:
        proto, part = prefix, rest
    host, sep, port_text = part.rpartition(":")
    if not sep or not host:
        raise ValueError(
            f"{_TEST_ADVERTISED_ENDPOINTS_ENV} must be comma-separated [proto:]host:port pairs"
        )
    try:
        port = int(port_text)
    except ValueError:
        raise ValueError(
            f"{_TEST_ADVERTISED_ENDPOINTS_ENV} must be comma-separated [proto:]host:port pairs"
        ) from None
    if not 1 <= port <= 65535:
        raise ValueError(f"{_TEST_ADVERTISED_ENDPOINTS_ENV} port out of range: {port}")
    return proto, host, port


class SharedUpnpMapping:
    """One UPnP mapping shared by every rendezvous source of this process.

    N sources publish the same data-plane port, so mapping per source would
    create N mappings and up to N different external ports for one service. The
    first publisher creates the mapping and every source reads the same value; a
    network change invalidates it for all of them.
    """

    def __init__(self, mapper_factory: Callable[[], UpnpMapper] = UpnpMapper) -> None:
        self._factory = mapper_factory
        self._lock = threading.Lock()
        self._mapper: UpnpMapper | None = None
        self._external_port: int | None = None
        self._failure: UpnpFailure | None = None

    @property
    def failure(self) -> UpnpFailure | None:
        """Why the shared mapping is absent, or ``None`` while one is installed."""
        return self._failure

    def external_port(self, local_port: int) -> int | None:
        """Map *local_port* once; ``None`` when the router exposes no mapping."""
        with self._lock:
            if self._external_port is None:
                if self._mapper is None:
                    self._mapper = self._factory()
                self._external_port = self._mapper.map_port(local_port)
                self._failure = self._mapper.failure if self._external_port is None else None
            return self._external_port

    def verify(self) -> int | None:
        """Re-confirm the shared mapping; return its external port or ``None``.

        A router reboot drops every mapping while the lease keeps advertising the
        external endpoint, so the lease loop re-checks periodically. ``UpnpMapper.verify``
        re-creates the mapping when the router accepts one (``AddPortMapping`` is
        idempotent); a ``None`` result also drops the cached port so the next
        ``external_port`` call maps from scratch.
        """
        with self._lock:
            if self._mapper is None:
                return None
            if not self._mapper.verify():
                self._external_port = None
                self._failure = self._mapper.failure
                return None
            # The mapper may have recovered through a rediscovery, so read its
            # port instead of the value cached before the previous failure.
            self._external_port = self._mapper.external_port
            self._failure = None
            return self._external_port

    def unmap(self) -> None:
        """Drop the mapping so the next publish re-creates it (best-effort)."""
        with self._lock:
            mapper, self._mapper, self._external_port = self._mapper, None, None
            self._failure = None
        if mapper is not None:
            try:
                mapper.unmap()
            except Exception as exc:  # best-effort teardown
                log.debug(f"UPnP unmap failed: {exc}")


def _token_required_guidance(bucket: str) -> str:
    """Recovery steps for a ``token_required`` refusal, for the log only.

    The structured warning stays one line (it becomes a desktop toast); this
    multi-line block is where the operator finds the exact fix.
    """
    return (
        f"Discovery server gates bucket '{bucket}': it only accepts a token derived\n"
        f"from the group key in its '{bucket}=<key>' line, and the token derived from\n"
        "this client's shared password did not match.\n"
        "On the server, that line must hold the DERIVED key, not the password:\n"
        "  1. hsync derive-group-key        # same shared password -> 64 hex\n"
        f"  2. put '{bucket}=<64 hex>' in the server's group-keys file\n"
        f"  3. restart it with --protected-bucket {bucket} --keys-file <path>\n"
        "Or point the group at a discovery server whose bucket is open.\n"
        "Local-network discovery (mDNS) does not use this server, so LAN sync keeps working."
    )


class RdvRendezvous(RendezvousPlanState):
    """``RendezvousPlan`` backed by a ``rdv/1`` rendezvous node."""

    def __init__(
        self,
        cid: str,
        bucket: str,
        *,
        rendezvous_host: str,
        rendezvous_port: int = RENDEZVOUS_DEFAULT_PORT,
        rendezvous_ports: tuple[int, ...] = (),
        port: int = HSYNC_P2P_LISTEN_PORT,
        group: str | None = None,
        use_https: bool = True,
        cert_fingerprint: str | None = None,
        prefer_master: bool = False,
        never_master: bool = False,
        sync_direction: str = "bidirectional",
        peer_timeout: float = PEER_TIMEOUT,
        refresh_interval: float = _DEFAULT_REFRESH_S,
        p2p_key: str | None = None,
        fingerprints: tuple[str, ...] = (),
        policy: TrustPolicy = TrustPolicy.ask,
        prompt: TrustPrompt | None = None,
        upnp_enabled: bool = False,
        shared_upnp: SharedUpnpMapping | None = None,
        udp_socket: P2pUdpSocket | None = None,
        udp_enabled: bool = True,
        capacity: int = 0,
        serve_blocks: bool = False,
        client_factory: Callable[..., RendezvousClient] = RendezvousClient,
        upnp_factory: Callable[[], UpnpMapper] = UpnpMapper,
        local_ip: str | None = None,
        rendezvous_transport: str = RDV_TRANSPORT_DEFAULT,
        eligible_master_cid: str | None = None,
    ) -> None:
        self._rendezvous_host = rendezvous_host
        self._rendezvous_port = rendezvous_port
        # This server is one liveness source of its own: its peers are judged by
        # the samples it answers, never by the mDNS heartbeat clock.
        self._source_name = f"rdv:{rendezvous_host}:{rendezvous_port}"
        self._init_common_fields(
            cid=cid,
            bucket=bucket,
            group=group,
            use_https=use_https,
            cert_fingerprint=cert_fingerprint,
            prefer_master=prefer_master,
            never_master=never_master,
            sync_direction=sync_direction,
            peer_timeout=peer_timeout,
            eligible_master_cid=eligible_master_cid,
        )
        self._refresh_interval = max(float(RENDEZVOUS_REFRESH_INTERVAL_MIN), refresh_interval)
        # Earliest monotonic time the next ``query`` may run: it honours a
        # ``rate_limited`` ``retry_after`` instead of hammering the node.
        self._next_query_at = 0.0
        # Queries left in the start-up burst (see ``_query_interval``) and the
        # earliest time it may begin: a network change re-arms both, because a new
        # network is a new chance to be seen.
        self._burst_left = 0
        self._burst_gate = 0.0
        # The advertised capacity is the serving verdict itself: a node that
        # serves no blocks advertises 0 so peers never queue on it.
        self._capacity = capacity if serve_blocks else 0
        self._local_ip = local_ip
        self._port = port if port != 0 else get_free_port()

        self._client: Any = client_factory(
            rendezvous_host,
            rendezvous_port,
            ports=rendezvous_ports,
            fingerprints=fingerprints,
            policy=policy,
            prompt=prompt,
            transport=rendezvous_transport,
        )
        # One mapping per process, not per source: the multi-source plan passes a
        # shared holder, a single-source plan owns the one it creates here.
        self._shared_upnp = shared_upnp
        if self._shared_upnp is None and upnp_enabled:
            self._shared_upnp = SharedUpnpMapping(upnp_factory)
        self._owns_upnp_mapping = shared_upnp is None
        # One UDP socket per process, same rule as the mapping: the multi-source
        # plan passes the shared one, a single-source plan owns what it opens.
        self._udp = udp_socket if udp_socket is not None else P2pUdpSocket()
        self._owns_udp_socket = udp_socket is None
        # The direct (UDP/QUIC) data plane's kill-switch: off publishes no udp
        # candidate and never probes, leaving the TCP and relay tiers only.
        self._udp_enabled = udp_enabled
        self._token = derive_bucket_token(p2p_key.encode("utf-8"), bucket) if p2p_key else None
        # The group key also signs this node's election advertisement and
        # verifies every relayed peer's (``adv_mac``).
        self._adv_key = p2p_key.encode("utf-8") if p2p_key else None

        self._peer_manager: PeerManager | None = None
        self._running = False
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None

        self._observed: MappedAddress | None = None
        self._endpoint_ready = False
        self._published_endpoints = False
        # Address carried by the last endpoint register. Only a full register
        # publishes endpoints (a refresh does not), so this is what detects that
        # the candidates relayed by the node went stale after a network change.
        self._published_local_ip: str | None = None
        # Candidate list carried by the last endpoint register. A changed list
        # (a new/removed interface, or the test file seam) is republished like a
        # changed address, so the node stops relaying stale candidates.
        self._published_endpoints_sig: tuple[tuple[str, int], ...] | None = None
        self._external_port: int | None = None
        self._inbound = False
        # Earliest monotonic time the next periodic UPnP re-check may run (see
        # ``_verify_upnp_mapping``). 0.0 means "not armed yet": the first
        # publication arms it one interval ahead.
        self._next_upnp_verify_at = 0.0
        # Master-claim gate state: whether a query round has been answered, and
        # when the plan started (see ``discovery_settled``).
        self._observed_sample = False
        # A drawn peer whose endpoints are not published yet (its record exists
        # but cannot be dialed) keeps the fast cadence and earns a bounded burst
        # of immediate re-samples — see ``_track_unpublished_peer``.
        self._unpublished_peer = False
        self._unpublished_retries = 0
        # Consecutive failed lease rounds (a timeout is a slow link until proven
        # otherwise): drives the warning escalation and the retry backoff — see
        # ``_record_lease_failure``.
        self._consecutive_failures = 0
        self._started_at = 0.0
        self._network_monitor: NetworkChangeMonitor | None = None

        self._server_ready = False
        self._connected_clients = 0
        self._connected_clients_provider: Callable[[], int] | None = None

        # Advertisement publication: ``register`` is the only frame carrying the
        # election advertisement (and the endpoint/capacity), so a role change
        # bumps the generation and the lease loop re-registers until the node
        # acknowledged the new value. A generation (not a boolean) cannot lose a
        # flip that lands while a re-register is in flight.
        self._advert_generation = 0
        self._sent_advert_generation = 0
        # Uniform refusals (rate limit / token) are legitimate rdv/1 answers:
        # log the first occurrence of each error at WARNING, repeats at DEBUG,
        # so a persistent misconfiguration stays visible without spamming.
        self._refusals_logged: set[str] = set()

        self._rendezvous_announced = False
        # Alive-peer count at the previous rendezvous window, so the "found N
        # peer(s)" line is emitted only when the count changes.
        self._last_peer_count = 0
        # This source stopped for good (the node is not trusted). The lease loop
        # has exited, so it delivers no more peers for the rest of the run while
        # the combined plan keeps serving its remaining sources.
        self._source_disabled = False
        # The node failed authentication: never contact it again, not even for
        # the departure frame.
        self._untrusted = False

    # -- RendezvousPlan surface -------------------------------------------------

    def start(
        self,
        register_service: bool = True,
        peer_manager: PeerManager | None = None,
        *,
        announce_started: bool = True,
    ) -> PeerManager:
        """Start the lease loop and return the shared :class:`PeerManager`.

        ``peer_manager`` lets a combined plan share one manager across both
        rendezvous sources (mDNS + rendezvous); it is built from this plan's
        configuration when omitted. ``announce_started`` is accepted for the
        uniform plan surface; this source logs no "started" line of its own.
        """
        manager = peer_manager or self.create_peer_manager()
        self._peer_manager = manager
        # Register this server as a sample source before the first query: the
        # peers it reports are then judged by the answered samples it returns,
        # while the mDNS heartbeat window keeps judging the peers it announced.
        # The lease bounds how long its evidence outlives its last answer.
        manager.register_source(
            self._source_name,
            unit="samples",
            window=float(RENDEZVOUS_MISSED_SAMPLES),
            lease=float(RENDEZVOUS_SOURCE_LEASE_S),
        )
        # Resolve the local role before the first wait: a lone --prefer-master
        # node must become master and serve immediately so a joining slave can
        # connect (the election otherwise runs only on peer events).
        manager.elect()
        self._running = True
        # The direct tier dials from the process data socket even when this node
        # publishes nothing (a slave): bind it with the rendezvous, not with the
        # first dial, so the port is stable for the socket's whole life.
        if self._udp_enabled:
            self._udp.ensure_open()
        self._started_at = time.monotonic()
        # The first samples run in a burst: a node that is joining (or restarting)
        # must find the group in seconds, not in a lease cycle.
        self._arm_burst()
        self._thread = threading.Thread(
            target=self._lease_loop, name="p2p-rendezvous-lease", daemon=True
        )
        self._thread.start()
        # Wake the lease loop on a network change so a changed address is
        # republished at once instead of after the next 30 s lease tick.
        self._network_monitor = get_network_monitor()
        self._network_monitor.subscribe(self._on_network_change)
        return manager

    def stop(self) -> None:
        """Stop the lease loop, announce departure and tear the UPnP mapping down."""
        if not self._running and self._thread is None:
            return
        self._running = False
        self._stop.set()
        self._wake.set()
        if self._network_monitor is not None:
            self._network_monitor.unsubscribe(self._on_network_change)
            self._network_monitor = None
        if self._thread is not None:
            self._thread.join(timeout=10.0)
            self._thread = None
        # Never contact a node we declared untrusted: a trust refusal stops the
        # lease loop before any register, so there is no lease to release.
        if not self._untrusted:
            self._send_leave()
        if self._owns_upnp_mapping and self._shared_upnp is not None:
            self._shared_upnp.unmap()
            # The mapping is gone with the run: retract the badge entry so a
            # stale "port not reachable" warning never outlives the process.
            emit_warning_cleared(_UPNP_WARNING_SOURCE)
        if self._owns_udp_socket:
            # The shared holder (multi-source run) outlives every source.
            self._udp.close()

    def wait_for_rendezvous(self, timeout: float) -> None:
        """Block until at least one live peer is known, or ``timeout`` elapses.

        The network cadence (register/refresh/query) belongs to the lease loop,
        which runs at :data:`RENDEZVOUS_REFRESH_INTERVAL` (spec: 30 s). This wait
        therefore only parks on the shared peer-change event; it never polls
        ``query`` itself, so the lease loop stays the one owner of the node's
        per-source query budget.
        """
        if self._peer_manager is None:
            return
        self._announce_wait(timeout)

        # Event-driven wait on the shared peer-change condition (no network),
        # in short slices: peers from the other sources keep arriving while
        # this one is parked.
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            if self._peer_manager.get_alive_peers():
                break
            remaining = deadline - time.monotonic()
            if timeout > 0 and remaining <= 0:
                break
            self._peer_manager.wait_for_change(1.0 if timeout <= 0 else min(remaining, 1.0))

        self.log_peer_count()

    def discovery_settled(self) -> bool:
        """True once the first query round has been answered, or the grace elapsed.

        The master-claim gate reads it so a node never advertises itself as the
        serving master before it has had one chance to see an already-serving
        peer. Bounded by :data:`MASTER_CLAIM_SETTLE_S` so an unreachable
        rendezvous never blocks a lone node from serving.
        """
        return self._observed_sample or (
            time.monotonic() - self._started_at >= MASTER_CLAIM_SETTLE_S
        )

    def source_disabled(self) -> bool:
        """True when this source delivers no more peers for the rest of the run.

        Set when the node is not trusted (policy ``ask`` without a terminal, a
        changed pin, ``strict`` without one). The combined plan reads it so it
        stops requiring this source's endpoint publication; the sync core never
        sees it: a disabled source is a degraded rendezvous state, never a fatal
        run, and the remaining sources keep the group reachable.
        """
        return self._source_disabled

    def log_peer_count(self) -> None:
        """Log the rdv rendezvous result when the alive-peer count changes."""
        peers = self._peer_manager.get_alive_peers() if self._peer_manager else []
        if len(peers) != self._last_peer_count:
            self._last_peer_count = len(peers)
            if peers:
                log.info(f"rdv rendezvous: found {len(peers)} peer(s)")

    def update_endpoint_ready(
        self, ready: bool, *, bound_families: frozenset[int] | None = None
    ) -> None:
        """Publish (or retract) this node's data-plane endpoint.

        Retracting is a wire action: the node relays the candidates of the last
        ``register`` until a frame replaces that record, so the lease loop sends
        one without ``endpoints[]``/``capacity`` after the transition
        (``_retract_endpoint``). Peers therefore stop dialling an endpoint this
        node no longer serves instead of waiting for the record to expire.
        """
        self._apply_bound_families(bound_families)
        self._endpoint_ready = ready
        self._wake.set()

    def relay_dialer(self, target_cid: str) -> RelayDialer | None:
        """Tunnel factory towards *target_cid* through the node's data relay.

        The relay is the last resort of ``_select_master_endpoint``: it is only
        asked for after every advertised candidate failed, which is exactly the
        case of two peers behind carrier-grade NAT. The caller owns the returned
        dialer (``open()`` then ``close()``).
        """
        if not self._running:
            return None
        return RelayDialer(
            self._client,
            cid=self._cid,
            bucket=self._bucket,
            target_cid=target_cid,
            group=self._group,
            bucket_token=self._token,
        )

    def direct_tunnel(
        self, target_cid: str, candidates: Any, cert_fingerprint: str | None
    ) -> DirectTunnel | None:
        """A direct (hole-punched QUIC) tunnel to *target_cid*, or ``None``.

        The tier is the middle one: the TCP candidates have already failed, so a
        punched path is the last direct chance before the relay. The caller owns
        the returned tunnel (``open()`` then ``close()``).
        """
        if not self._running or not self._udp_enabled or not candidates:
            return None
        if self._udp.port is None and not self._udp.ensure_open():
            # No data socket could be bound: the punch has no source port.
            return None
        return DirectTunnel(
            self._udp,
            target_cid=target_cid,
            cert_fingerprint=cert_fingerprint,
            candidates=tuple(candidates),
        )

    def direct_acceptor(self, local_port: int) -> DirectAcceptor | None:
        """Direct-tier listener on the shared data socket (serving role)."""
        if not self._running or not self._udp_enabled or self._udp.port is None:
            # Adopt only a socket that is already published: the listener must
            # serve the port peers were told about.
            return None
        return DirectAcceptor(self._udp, local_port=local_port)

    def relay_acceptor(self, local_port: int) -> RelayAcceptor | None:
        """Listener that accepts relayed sessions and feeds the local master."""
        if not self._running:
            return None
        return RelayAcceptor(
            self._client,
            cid=self._cid,
            bucket=self._bucket,
            local_port=local_port,
            group=self._group,
            bucket_token=self._token,
        )

    def endpoint_published(self) -> bool:
        """True once the rendezvous has been sent our endpoint (second register)."""
        return self._published_endpoints

    def update_server_ready(self, *, bound_families: frozenset[int] | None = None) -> None:
        """The local master server is ready to accept peers.

        Publishes the incumbency twice: in the rendezvous advertisement (so relayed
        peers rank this node as the serving master, exactly like the mDNS
        ``server_ready`` TXT flag) and in the shared :class:`PeerManager` (an
        incumbent must also win its *own* election, otherwise the next relayed
        seeder would demote it and the role would flap). ``bound_families``
        filters the endpoint candidates to the families the listener bound.
        """
        self._apply_bound_families(bound_families)
        self._server_ready = True
        self._advert_generation += 1
        self._wake.set()
        self._notify_local_server_ready(True)

    def update_server_not_ready(self) -> None:
        """The local master server is no longer ready (mastership yielded).

        Clears both the relayed advertisement and the local incumbent flag: a
        yielded node left marked ``server_ready`` would be a *zombie incumbent*
        — still ranked top of every peer's election while no longer serving
        (ADR-0027).
        """
        self._server_ready = False
        self._advert_generation += 1
        self._wake.set()
        self._notify_local_server_ready(False)

    def _notify_local_server_ready(self, ready: bool) -> None:
        """Mirror the local incumbency into the shared peer state (once started)."""
        manager = self._peer_manager
        if manager is not None:
            manager.set_local_server_ready(ready)

    def set_connected_clients(self, count: int) -> None:
        """Publish the number of connected peer clients."""
        self._connected_clients = count
        self._wake.set()

    def request_sample(self) -> None:
        """Open the query gate and wake the lease loop for one sample.

        Called from the master's WebSocket admission callback, i.e. from the
        listener loop thread: a float store plus ``Event.set`` is all it does,
        and the lease loop coalesces — it runs at most one ``query`` per
        iteration and re-arms the gate — so a burst of connections costs one
        sample per tick instead of one per peer (the node's per-(IP, bucket)
        budget stays intact). The start-up jitter is cleared: this sample is
        explicitly requested to make a joining peer visible in about a second.
        """
        self._next_query_at = 0.0
        self._burst_gate = 0.0
        self._wake.set()

    def refresh_election_advertisement(self) -> None:
        """Re-publish the election flags (``prefer_master``/``never_master``).

        The lease loop rebuilds the register frame from the live flags, so a
        generation bump is enough to re-announce them.
        """
        self._advert_generation += 1
        self._wake.set()

    def _on_network_change(self, signature: NetworkSignature) -> None:
        """Wake the lease loop so a changed local address is republished.

        The loop owns every publication flag: it compares the freshly sampled
        address with the one carried by the last endpoint register and forces a
        full register when they differ. Waking it keeps the republish prompt
        instead of waiting up to one lease interval. Called on the
        network-monitor thread.
        """
        if not signature.online:
            return
        # A new network is a new chance to be seen: sample in a burst again.
        self._arm_burst()
        reset = getattr(self._client, "reset_transport_memo", None)
        if reset is not None:
            # A new network is a new reachability landscape: forget a TCP-only
            # winner so QUIC gets its fair chance on the new path.
            reset()
        self._wake.set()

    def _advertised_signature(self) -> tuple[tuple[str, int], ...]:
        """The local candidate list the next register would publish, as (host, port)."""
        local_ips = self._filtered_local_addresses()
        return _wire_signature(self._endpoint_wire(local_ips, include_observed=False))

    def _advertises_endpoints(self) -> bool:
        """Whether this node has a data plane a peer could dial right now.

        The unified listener carries both roles (a seeder's blocks and a master's
        control plane), so either readiness flag validates the advertised
        candidates; with neither, the record must carry none.
        """
        return self._endpoint_ready or self._server_ready

    def _republish_stale_endpoint(self) -> bool:
        """Invalidate the published endpoints when the address or list changed.

        ``refresh`` carries no endpoints (only a full ``register`` does), so
        while the lease survives a network change the node keeps relaying the
        pre-outage candidates: the address a DHCP reassignment replaced, plus a
        UPnP mapping that belongs to the previous network. A changed candidate
        list (a new/removed interface, or the test file seam) is republished the
        same way. Returns ``True`` when the caller must publish again.
        """
        if not self._advertises_endpoints():
            # Nothing to replace: the lease loop retracts the record instead
            # (``_retract_endpoint``).
            return False
        if self._published_local_ip is None:
            return False
        # Offline: ``get_local_ip`` falls back to loopback, which is not an
        # address any peer could use. Treating it as a change republished the
        # node with a loopback candidate and dropped the previously valid
        # endpoint, during an outage nobody could dial anyway: wait for the link
        # instead. The monitor wakes this loop once the address is real again.
        current = self._local_ip or get_local_ip()
        if current == OFFLINE_SOURCE_IP:
            return False
        address_changed = current != self._published_local_ip
        candidates_changed = (
            self._published_endpoints_sig is not None
            and self._advertised_signature() != self._published_endpoints_sig
        )
        if not address_changed and not candidates_changed:
            return False
        if address_changed:
            log.info(
                f"Local address changed from {self._published_local_ip} to {current}; "
                "republishing the rendezvous endpoint"
            )
        else:
            log.info("Advertised endpoint list changed; republishing the rendezvous endpoint")
        self._published_endpoints = False
        if address_changed:
            # Both external views belonged to the previous network (another
            # router or public address): drop them so the next publish re-maps
            # the TCP port and re-probes the UDP one.
            if self._shared_upnp is not None:
                self._shared_upnp.unmap()
                self._external_port = None
            self._udp.reset_observation()
        return True

    # -- Lease loop ------------------------------------------------------------

    def _lease_loop(self) -> None:
        first = True
        while self._running and not self._stop.is_set():
            backoff = 0.0
            action = "query"
            try:
                action, first = self._lease_action(first)
                self._query_peers()
            except RendezvousNotTrusted as exc:
                # Policy ``ask`` could not establish trust (declined, or no
                # terminal). Never re-prompt every cycle, and never contact the
                # node again — but it is an optional cross-network source, so
                # disable it instead of ending the run the local network can
                # still serve.
                self._disable_source(
                    f"Rendezvous {format_authority(self._rendezvous_host, self._rendezvous_port)} "
                    f"not trusted: {exc}",
                )
                return
            except RendezvousFingerprintMismatch as exc:
                # The rendezvous failed authentication: never retry an
                # unpinned/untrusted node (the token would leak to an attacker).
                # The source is disabled for the rest of the run while the other
                # rendezvous sources keep the group reachable; the full SSH-style
                # recovery block is logged here, once.
                self._disable_source(str(exc), guidance=exc.guidance)
                return
            except RendezvousRefused as exc:
                # A uniform refusal (token / rate limit / node capacity) is a valid
                # rdv/1 answer: keep the lease state and retry at the normal
                # cadence instead of resetting to a full register (which would
                # deepen a rate limit). Honour the node's ``retry_after`` so a
                # rate-limited or overloaded client waits at least as long as the
                # node asked, never less.
                self._log_refusal(exc)
                self._consecutive_failures = 0
                backoff = float(exc.retry_after or 0)
            except RendezvousError as exc:
                # Either a broken link or a slow one. On a saturated uplink the
                # reply needs the transport's own loss-recovery time (see
                # ``RDV_REPLY_TIMEOUT_S``), so one failed round says little: it is
                # logged at INFO and only a run of them becomes a warning. The
                # burst is cancelled either way — each attempt already cost the
                # whole reply budget, so retrying at the burst spacing would
                # hammer a node that cannot answer — and the wait grows
                # exponentially, with jitter because peers behind one public IP
                # share the node's query budget.
                backoff = self._record_lease_failure(exc)
                first = True  # re-register once the node is reachable again
            except Exception as exc:
                log.warning(f"Rendezvous lease loop error: {exc}")
            else:
                # One concise line per successful lease cycle instead of the
                # per-frame QUIC/TLS chatter aioquic logs at INFO (now DEBUG).
                peers = self._peer_manager.get_alive_peers() if self._peer_manager else []
                log.info(
                    f"Rendezvous {format_authority(self._rendezvous_host, self._rendezvous_port)}: "
                    f"{action} ok ({len(peers)} peer(s))"
                )
                # The node answered: whatever refusal or unreachability it
                # reported no longer holds, so the warning is retracted (a no-op
                # when nothing was standing).
                self._clear_lease_failure()
            self._wake.wait(timeout=self._next_wake_delay(backoff))
            self._wake.clear()

    def _lease_action(self, first: bool) -> tuple[str, bool]:
        """Run this lease cycle's action and return its name plus the new ``first``.

        The branches are ordered by urgency: a stale endpoint or a role change must
        be republished before a plain refresh, and the periodic UPnP re-check only
        runs when nothing else needs the frame.
        """
        if first:
            # A re-register after an unreachable node is also the first
            # chance to republish endpoints that a network change made
            # stale: publish them in this frame (which re-creates the
            # UPnP mapping for the new network) instead of one tick later.
            if self._republish_stale_endpoint():
                self._publish_endpoint()
            else:
                self._register(publish_endpoint=False)
            return "register", False
        if self._republish_stale_endpoint():
            self._publish_endpoint()
            return "publish endpoint", first
        if self._sent_advert_generation != self._advert_generation:
            # The role changed (promotion or yield): re-register so the
            # node relays the fresh advertisement immediately instead of
            # advertising a stale role until the next full register.
            self._republish_advert()
            return "republish", first
        if self._advertises_endpoints() and not self._published_endpoints:
            self._publish_endpoint()
            return "publish endpoint", first
        if self._published_endpoints and not self._advertises_endpoints():
            # The record mirrors the data plane: a node that stopped
            # serving stops being dialled now, not at the record TTL.
            self._retract_endpoint()
            return "retract endpoint", first
        if self._upnp_recheck_due():
            self._verify_upnp_mapping()
            return "verify upnp", first
        if self._server_ready or self._published_endpoints:
            self._refresh()
            return "refresh", first
        return "query", first

    def _arm_burst(self) -> None:
        """Arm the start-up sample burst, delayed by a per-process jitter.

        Clients behind one public address share the node's per-IP budgets and are
        typically started together (a reboot, a rollout, a router that came back),
        so a random offset spreads their bursts instead of arriving as one spike:
        the household stays off the refusal path, and no client pays a
        ``retry_after`` before its first sample.
        """
        self._burst_left = RENDEZVOUS_QUERY_BURST_COUNT
        self._burst_gate = time.monotonic() + random.uniform(0.0, RENDEZVOUS_QUERY_BURST_JITTER_S)

    def _query_interval(self) -> float:
        """How soon the next sample may run.

        A node that is joining — or that lost its master — must find the group
        quickly, so the first samples run every
        ``RENDEZVOUS_QUERY_BURST_INTERVAL`` for ``RENDEZVOUS_QUERY_BURST_COUNT``
        cycles (a fraction of the node's per-source query burst) and, while no
        master is known, the fastest sustainable cadence
        (``RENDEZVOUS_QUERY_ACTIVE_INTERVAL``). A known master is *not* proof the
        group is complete: a peer that joined after our last sample is only found
        by another query, so the same cadence holds while the peers we see report
        more members than we know. Once the group is complete the lease cadence
        applies.
        """
        if self._burst_left > 0:
            return RENDEZVOUS_QUERY_BURST_INTERVAL
        manager = self._peer_manager
        if manager is None:
            return self._refresh_interval
        peers = manager.get_alive_peers()
        if (
            manager.get_master_cid() is None
            or self._unpublished_peer
            or self._group_looks_incomplete(peers)
        ):
            return RENDEZVOUS_QUERY_ACTIVE_INTERVAL
        return self._refresh_interval

    def _clear_lease_failure(self) -> None:
        """A round succeeded: reset the streak and retract the warning."""
        self._consecutive_failures = 0
        emit_warning_cleared("rendezvous")

    def _record_lease_failure(self, exc: RendezvousError) -> float:
        """Count a failed lease round; return the backoff before the next one.

        A failed round is either a broken link or a *slow* one, and one slow round
        is what a saturating upload looks like on the same uplink (the reply needs
        the transport's loss-recovery time, see ``RDV_REPLY_TIMEOUT_S``). It is
        therefore logged at INFO and only reported — WARNING plus the structured
        UI warning — once ``RDV_FAILURE_WARN_AFTER`` rounds failed in a row, so
        the banner describes a node or path problem instead of a busy link. The
        burst is cancelled: every attempt already cost the whole reply budget, so
        retrying at the burst spacing would hammer a node that cannot answer.
        The delay doubles per failure with jitter, because peers behind one public
        IP share the node's per-``(IP, bucket)`` query budget and un-jittered
        retries would synchronize.
        """
        self._consecutive_failures += 1
        authority = format_authority(self._rendezvous_host, self._rendezvous_port)
        detail = getattr(exc, "detail", None) or str(exc)
        message = f"Rendezvous {authority} unreachable: {detail}"
        # The UI banner keeps the plain message; the log carries one extra clue
        # for the silent-drop signature (the node answered the handshake but not
        # the frame). A stale/older node or a client/node version skew drops such
        # a frame with no reply — the frame models are strict (``extra="forbid"``)
        # — so the operator sees a plausible cause instead of a bare timeout.
        hint = (
            " — the node answered the handshake but not the frame: a stale/older node or a "
            "version skew can drop it silently (keep client and node versions in lockstep)"
            if "waiting for an ack" in detail
            else ""
        )
        if self._consecutive_failures >= RDV_FAILURE_WARN_AFTER:
            log.warning(message + hint)
            emit_warning(
                message,
                source=WarningSource.rendezvous,
                reason=WarningReason.rendezvous_unreachable,
                url=authority,
            )
        else:
            log.info(message + hint)
        self._burst_left = 0
        exponent = min(self._consecutive_failures - 1, 3)
        delay = min(RDV_FAILURE_BACKOFF_BASE_S * (2**exponent), RDV_FAILURE_BACKOFF_MAX_S)
        return delay * random.uniform(0.5, 1.0)

    def _next_wake_delay(self, backoff: float = 0.0) -> float:
        """How long the lease loop may sleep before its next iteration.

        The iteration re-checks the query gate itself, so sleeping only the lease
        cadence would make an *earlier* scheduled sample wait a whole cadence: a
        node-imposed ``retry_after`` after a refusal, and the out-of-band pull
        that keeps an unpublished peer from going stale. ``backoff`` is a floor
        (two sources can refuse independently), never a ceiling.
        """
        wait = self._query_interval()
        gate = self._next_query_at - time.monotonic()
        if gate > 0:
            wait = min(wait, gate)
        return max(wait, backoff)

    @staticmethod
    def _group_looks_incomplete(peers: Sequence[Peer]) -> bool:
        """Whether a peer this node has not drawn yet can still exist.

        A serving peer relays how many clients it holds (``connected``), so the
        group has at least ``1 + max(connected)`` members; seeing fewer peers
        than that means the node's random sample missed someone, and only
        another query finds them. The claim is unauthenticated, but it can only
        make this node *query more often* — bounded by
        ``RENDEZVOUS_QUERY_ACTIVE_INTERVAL`` and by the node's own rate limit —
        never change which peer is adopted.
        """
        if not peers:
            return False
        expected = max((peer.connected or 0) for peer in peers) + 1
        return len(peers) + 1 < expected

    def _republish_advert(self) -> None:
        """Re-``register`` with the current advertisement (role changed).

        ``register`` is the only frame that carries the advertisement, so a
        promotion/yield republishes through it. The frame also mirrors the data
        plane: a node that still serves publishes its candidates, a yielded one
        that does not retracts them (``_retract_endpoint`` semantics). The sent
        marker is updated by :meth:`_register` only after the node acknowledged
        the frame, so a transient failure retries on the next wake instead of
        stranding a stale role.
        """
        if self._advertises_endpoints():
            self._publish_endpoint()
        else:
            self._retract_endpoint()

    def _disable_source(self, message: str, *, guidance: str | None = None) -> None:
        """Stop this rendezvous source for the rest of the run.

        A node that is not trusted must never be contacted again (the
        ``bucket_token`` would leak to an attacker), but it cannot remove the
        local network either: the combined plan keeps serving its remaining
        sources, so the failure is reported as a warning and the source simply
        delivers no more peers. ``guidance`` carries the long SSH-style recovery
        block to the log only — the structured warning stays one line.
        """
        self._source_disabled = True
        self._untrusted = True
        log.error(guidance or message)
        emit_warning(
            f"{message} — rdv rendezvous stopped, local network discovery continues",
            source=WarningSource.rendezvous,
            reason=WarningReason.rendezvous_untrusted,
            url=format_authority(self._rendezvous_host, self._rendezvous_port),
        )
        if self._peer_manager is not None:
            # The node will never be contacted again, so the evidence it
            # contributed must go with it: the peers it introduced are re-judged
            # by the remaining sources (and dropped when nothing else holds them).
            self._peer_manager.forget_source(self._source_name)

    def _log_refusal(self, exc: RendezvousRefused) -> None:
        """Report a uniform rdv/1 refusal once per error, then at DEBUG."""
        message = (
            f"Rendezvous {format_authority(self._rendezvous_host, self._rendezvous_port)} refused the lease "
            f"frame: {exc.error}"
        )
        if exc.retry_after:
            message += f" (retry after {exc.retry_after}s)"
        if exc.error in self._refusals_logged:
            log.debug(message)
            return
        self._refusals_logged.add(exc.error)
        log.warning(message)
        if exc.error == "token_required":
            # The node gates this bucket with a token derived from the group key,
            # so this is the one refusal the user can act on. ``rate_limited`` /
            # ``overloaded`` are transient and self-healing, so they stay
            # log-only. The structured warning stays one actionable line (the
            # desktop toast); the full recovery steps go to the log.
            log.warning(_token_required_guidance(self._bucket))
            emit_warning(
                f"{message} — the discovery server gates bucket '{self._bucket}': "
                "its bucket=<key> line must hold the group key derived from the "
                "shared password (hsync derive-group-key), not the password itself",
                source=WarningSource.rendezvous,
                reason=WarningReason.rendezvous_token_required,
                url=format_authority(self._rendezvous_host, self._rendezvous_port),
                path=self._bucket,
            )

    def _current_connected(self) -> int:
        if self._connected_clients_provider is not None:
            try:
                return int(self._connected_clients_provider())
            except Exception:
                return self._connected_clients
        return self._connected_clients

    def _register(self, *, publish_endpoint: bool) -> bool:
        """Send ``register`` with the current lease + election advertisement.

        The advertisement is read once, before the frame is built, and recorded
        as *sent* only after the node acknowledged it: a role flip landing
        mid-exchange leaves the generation unsent, so the lease loop republishes
        on the next wake instead of advertising a stale role indefinitely.

        Returns whether the node acknowledged the frame. The published markers
        follow what this frame carried, because ``register`` replaces the whole
        record (``hsync_rendezvous.routing.PeerRecord.from_register``): a frame
        without ``endpoints[]`` also retracts the ones a previous one published.
        """
        cert_fp = self._cert_fingerprint
        if not cert_fp:
            # ``cert_fp`` is the pin the requester compares: the frame carries a
            # full SHA-256 digest or it is not sent at all (an empty/placeholder
            # value would be an invalid frame — and a pin nobody can compare).
            log.warning("Rendezvous register skipped: no local certificate fingerprint yet")
            return False
        generation = self._advert_generation
        # Sample the addresses once: they build the endpoint candidates and the
        # default-route address records what this publication carries, so the
        # comparison against a later network change is exact. A configured
        # override (``--local-ip``) pins a single address.
        local_ips = self._filtered_local_addresses()
        local_ip = local_ips[0] if local_ips else get_local_ip()
        endpoints = self._endpoint_wire(local_ips) if publish_endpoint else []
        # The stale-endpoint signature is sampled with the frame, not after the
        # acknowledgement: a candidate change during the round trip must still
        # read as unpublished, or it is never sent.
        endpoints_sig = (
            _wire_signature(self._endpoint_wire(local_ips, include_observed=False))
            if publish_endpoint
            else None
        )
        sent_at = time.time()
        # Bind once: mypy cannot narrow two separate ``getattr`` calls, so the
        # ``epoch`` below would read as ``Any | None`` and reject ``.epoch``.
        peer_manager = getattr(self, "_peer_manager", None)
        ack = self._client.register(
            build_register_frame(
                cid=self._cid,
                bucket=self._bucket,
                cert_fp=cert_fp,
                version=_client_version(),
                group=self._group,
                bucket_token=self._token,
                capacity=self._capacity if publish_endpoint else 0,
                endpoints=endpoints,
                connected=self._current_connected() if self._server_ready else None,
                server_ready=self._server_ready,
                prefer_master=self._prefer_master,
                never_master=self._never_master,
                inbound=self._inbound,
                epoch=peer_manager.epoch if peer_manager is not None else 0,
                sync_direction=self._sync_direction,
                adv_key=self._adv_key,
            )
        )
        received_at = time.time()
        if ack is not None:
            # The echo carries the node's clock: a degraded host takes its
            # reference here, on the same TLS path that already crosses the
            # NAT (ADR-0055). A better source keeps precedence.
            record_rendezvous_clock_offset(
                ack.get("server_time"), sent_at=sent_at, received_at=received_at
            )
            self._observed = observed_address(ack)
            self._published_endpoints = publish_endpoint
            self._published_local_ip = local_ip if publish_endpoint else None
            self._published_endpoints_sig = endpoints_sig
            self._sent_advert_generation = generation
            log.debug(
                "Rendezvous register ok: observed "
                f"{format_authority(self._observed.host, self._observed.port)}, "
                f"ttl {ack['ttl']}s"
            )
        return ack is not None

    def _publish_endpoint(self) -> None:
        if self._shared_upnp is not None:
            self._external_port = self._shared_upnp.external_port(self._port)
            # Arm the periodic re-check from the publication, not from process
            # start: a fresh mapping is valid now, and a failed one must not be
            # retried on every lease tick (each attempt is a blocking SSDP probe).
            self._next_upnp_verify_at = time.monotonic() + UPNP_VERIFY_INTERVAL_S
            if self._external_port is None:
                self._warn_upnp_unavailable(self._shared_upnp.failure)
            else:
                emit_warning_cleared(_UPNP_WARNING_SOURCE)
        # The udp candidate must name the socket the direct tier will punch from,
        # so the observation runs before the frame is built. A node that does not
        # answer (STUN disabled, TLS/TCP only) leaves the tier unpublished: the
        # tcp and LAN candidates still carry the run.
        if self._udp_enabled:
            self._udp.observe(self._rendezvous_host, self._rendezvous_port)
            external = self._udp.external
            if external is not None:
                log.info(
                    f"{ActionLabel.P2P_QUIC} publishing udp candidate "
                    f"{external.host}:{external.port}"
                )
            elif self._udp.port is not None:
                log.debug(
                    f"{ActionLabel.P2P_QUIC} no public udp endpoint; "
                    f"socket {self._udp.port} published for the local network"
                )
        self._set_inbound(self._external_port is not None)
        self._register(publish_endpoint=True)

    def _upnp_recheck_due(self) -> bool:
        """Whether the periodic UPnP re-check is due for an advertised endpoint."""
        return (
            self._shared_upnp is not None
            and self._published_endpoints
            and time.monotonic() >= self._next_upnp_verify_at
        )

    def _verify_upnp_mapping(self) -> None:
        """Re-confirm the UPnP mapping a serving master advertises.

        A router reboot drops every mapping while the lease keeps advertising the
        external endpoint, so peers dial a port nothing answers on. The periodic
        re-check re-creates the mapping when the router accepts one; when it does
        not, the external candidate is withdrawn while the LAN ones stay published,
        the next interval re-maps from scratch, and the warning tells the operator
        why the port is not reachable.
        """
        self._next_upnp_verify_at = time.monotonic() + UPNP_VERIFY_INTERVAL_S
        if self._shared_upnp is None:
            return
        if self._external_port is None:
            # The previous check found no usable mapping: retry it now that the
            # interval elapsed, so a router that came back is picked up.
            self._publish_endpoint()
            return
        if self._shared_upnp.verify() is not None:
            emit_warning_cleared(_UPNP_WARNING_SOURCE)
            return
        log.warning("UPnP mapping lost; withdrawing the advertised external endpoint")
        self._warn_upnp_unavailable(self._shared_upnp.failure)
        # Only the external candidate died: the LAN candidates still serve the
        # local network, so re-register them instead of retracting the whole
        # record. That also keeps ``_published_endpoints`` true, so the next
        # interval retries the mapping (``verify`` already dropped the dead IGD,
        # and ``_publish_endpoint`` maps from scratch).
        self._external_port = None
        self._set_inbound(False)
        self._register(publish_endpoint=True)

    def _warn_upnp_unavailable(self, failure: UpnpFailure | None) -> None:
        """Report a failed UPnP mapping to the log and the structured channel.

        UPnP is opt-in, so this only fires when the user asked for automatic port
        opening: the run continues over the LAN/relay candidates. The cause
        decides what the operator can do about it — a network with no IGD at all
        (a phone hotspot, a guest network, UPnP switched off) has no router on
        which a port could be forwarded, so it is reported as the path fact it
        is, while a gateway that refuses the mapping gets the manual-forward
        remedy and the port to open.

        The refusal is also logged: a run with no front-end has no event channel
        to read, and the port in the sentence is what the operator has to
        forward. The no-gateway fact stays out of the log — nothing on this
        device could change it, and the mapping attempt is already logged at
        debug level by ``UpnpMapper.map_port``.
        """
        if failure is UpnpFailure.no_gateway:
            emit_warning(
                "UPnP: no internet gateway device found on this network, so the p2p port "
                "could not be opened automatically; the endpoint stays reachable on the "
                "local network only",
                source=_UPNP_WARNING_SOURCE,
                reason=WarningReason.upnp_no_gateway,
                # A hotspot or a guest network has no router to forward on: the fact
                # is permanent, so a front-end shows it and lets it fade.
                transient=True,
            )
            return
        message = (
            f"UPnP port mapping unavailable: the router did not accept the mapping of "
            f"TCP {self._port}; the p2p endpoint is not reachable from outside "
            f"(forward that port manually)"
        )
        log.warning(message)
        emit_warning(
            message,
            source=_UPNP_WARNING_SOURCE,
            reason=WarningReason.upnp_refused,
            port=self._port,
        )

    def _retract_endpoint(self) -> None:
        """Re-``register`` without candidates so the node stops relaying them.

        The unified listener stopped serving (the seeder role ended, or the
        mastership was yielded), so the candidates a previous ``register``
        published are dead: a peer dialling them only learns what the record TTL
        would have said anyway. ``register`` replaces the whole record, so this
        frame carries no ``endpoints[]`` and ``capacity`` 0, which also turns the
        peer's relayed ``reachable`` flag false immediately. The UPnP mapping
        pointed at the port nothing serves any more, so it goes with it.
        """
        self._set_inbound(False)
        if self._shared_upnp is not None:
            self._shared_upnp.unmap()
            self._external_port = None
        self._register(publish_endpoint=False)

    def _set_inbound(self, inbound: bool) -> None:
        """Record whether this node has a confirmed externally dialable endpoint.

        The rendezvous relays it to peers as the election ``inbound`` flag: a
        node that can be dialled directly serves every peer without the relay,
        so it out-ranks a relay-only peer in the shared master election.
        """
        if self._inbound == inbound:
            return
        self._inbound = inbound
        manager = self._peer_manager
        if manager is not None:
            manager.set_local_inbound(inbound)

    def _refresh(self) -> None:
        ack = self._client.refresh(
            build_refresh_frame(
                cid=self._cid,
                bucket=self._bucket,
                group=self._group,
                bucket_token=self._token,
                connected=self._current_connected() if self._server_ready else None,
            )
        )
        if ack is None:  # the node dropped the lease: fall back to a full register
            self._published_endpoints = False
            # A serving master's candidates must not be dropped with the lease:
            # publishing again is what makes it reachable for the next peer.
            self._register(publish_endpoint=self._endpoint_ready or self._server_ready)

    def _query_peers(self) -> None:
        if self._peer_manager is None:
            return
        authority = format_authority(self._rendezvous_host, self._rendezvous_port)
        now = time.monotonic()
        if now < self._next_query_at or now < self._burst_gate:
            # Inside a node-imposed backoff, or inside the start-up jitter: skip
            # this tick rather than spend a query token.
            return
        response = self._client.query(
            build_query_frame(bucket=self._bucket, group=self._group, bucket_token=self._token)
        )
        if response is None:
            return
        if response.get("error"):
            # Uniform refusal (rate limit / token): the sample is empty by
            # contract — keep the peers already known and honour ``retry_after``
            # (falling back to the normal cadence) so the client backs off
            # instead of deepening the refusal. A refusal is *no* sample: it
            # carries no information about any peer, so it must not move the
            # liveness window (the peers are not absent, they were not asked
            # about). INFO (not DEBUG) is what makes the gap visible in a field
            # log.
            retry_after = response.get("retry_after")
            if isinstance(retry_after, int) and retry_after > 0:
                self._next_query_at = now + float(retry_after)
            else:
                self._next_query_at = now + self._refresh_interval
            # A refusal ends the burst: the node asked us to slow down, so the
            # unspent tokens stay unspent instead of deepening the refusal.
            self._burst_left = 0
            log.info(
                f"Rendezvous {authority} query refused: {response['error']}; "
                f"next sample in {self._next_query_at - now:.0f}s"
            )
            return
        self._next_query_at = now + self._query_interval()
        if self._burst_left > 0:
            self._burst_left -= 1
        # One answered round: the gate that holds off the incumbency claim until
        # the rendezvous has been seen once is satisfied.
        self._observed_sample = True
        sampled = {wire["cid"] for wire in response["peers"]}
        # One answered sample: the source moves forward and the peers it drew are
        # stamped with the new generation. A peer missing from `window` answered
        # samples (``RENDEZVOUS_MISSED_SAMPLES``) is the one that expires.
        self._peer_manager.advance_source(self._source_name)
        unpublished = 0
        for wire_peer in response["peers"]:
            peer = self._peer_from_wire(wire_peer)
            if peer is None:
                if wire_peer.get("cid") != self._cid:
                    unpublished += 1
                continue
            if peer.cid != self._cid:
                self._peer_manager.add_peer(peer, source=self._source_name)
        self._track_unpublished_peer(unpublished, now)
        others = sum(1 for wire_peer in response["peers"] if wire_peer.get("cid") != self._cid)
        # Forensics for "I do not see the other peer": the drawn count and the
        # bucket/group tell a config mismatch (a live other peer drawn, or none)
        # apart from a timeout (no sample at all) without packet captures.
        log.debug(
            f"Rendezvous {authority} sample: {len(response['peers'])} drawn, "
            f"{others} other peer(s), {unpublished} unpublished "
            f"(bucket {self._bucket}, group {self._group!r})"
        )
        master = self._peer_manager.get_master_cid()
        if master is not None and master != self._cid and master not in sampled:
            # The elected master was not drawn: forensics for the election, since
            # enough consecutive misses is what expires it.
            log.info(
                f"Rendezvous {authority} sample without the elected master "
                f"{master} ({len(sampled)} peer(s) drawn)"
            )

    def _track_unpublished_peer(self, unpublished: int, now: float) -> None:
        """Re-sample soon while a drawn peer is not dialable yet.

        A peer's first ``register`` carries no ``endpoints[]`` (the client learns
        its public address from the STUN echo and publishes them one lease tick
        later), so a sample can draw a peer that exists but cannot be dialed —
        exactly the state the master is in right after admitting that peer's
        WebSocket. Waiting a full cadence would leave the peer invisible, so
        retry at the burst spacing instead, bounded: a peer that never publishes
        (block serving disabled) must not spend the node's query budget.
        """
        self._unpublished_peer = unpublished > 0
        if not self._unpublished_peer:
            self._unpublished_retries = 0
            return
        if self._unpublished_retries >= RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES:
            return
        self._unpublished_retries += 1
        self._next_query_at = min(self._next_query_at, now + RENDEZVOUS_QUERY_BURST_INTERVAL)

    def _peer_from_wire(self, wire: RdvPeer) -> Peer | None:
        """Map a relayed peer to the shared :class:`Peer`; skip unreachable ones.

        ``reachable=false`` entries carry no dialable data-plane endpoint (a
        rendezvous-only register), so they are not peers yet. Every other field —
        including the election advertisement (``server_ready``/``prefer_master``/
        ``never_master``/``sync_direction``) — is relayed
        verbatim by the node, so a rendezvous-discovered peer enters the shared
        election with the same inputs as a mDNS-discovered one. They are
        unauthenticated claims: the data plane pins the peer certificate before
        any file is exchanged.

        The full ``endpoints`` candidate list is kept on the peer and a
        same-subnet candidate is promoted to the primary address, so two peers
        behind the same NAT dial the local path instead of the public endpoint
        (which has no hairpin route on most home routers). Only a *dialable*
        host is kept: the node validates the list, but a relayed candidate is
        still an unauthenticated claim, so the client never dials a loopback or
        link-local address that would point at its own local services.
        """
        if not wire.get("reachable", True):
            return None
        candidates = tuple(
            CandidateEndpoint(endpoint["proto"], endpoint["host"], endpoint["port"])
            for endpoint in wire["endpoints"]
            if is_valid_endpoint_host(endpoint["host"])
        )
        if not candidates:
            return None
        # The primary endpoint is a dialable TCP one: the HTTPS/WSS data plane and
        # the connect probe speak TCP, while a udp candidate is the direct tier's
        # punch target and only ever dialed by it.
        tcp_candidates = tuple(c for c in candidates if c.proto == TCP_PROTO) or candidates
        # Promote a same-subnet/loopback candidate to the primary address (the
        # ordering policy lives once, in dial_candidates), so a same-NAT peer
        # dials the local path; the full list is kept for connect-time fallback.
        primary = dial_candidates(
            tcp_candidates,
            tcp_candidates[0].host,
            tcp_candidates[0].port,
            self._advertised_local_addresses(),
        )[0]
        if self._advertisement_verified(wire):
            server_ready = wire["server_ready"]
            prefer_master = wire["prefer_master"]
            never_master = wire["never_master"]
            inbound = wire["inbound"]
            epoch = int(wire.get("epoch") or 0)
        else:
            # Anyone who knows the bucket name can register on an open bucket:
            # an unauthenticated claim must not win (or poison the term of) the
            # election, so the peer stays visible but is never a candidate.
            server_ready = prefer_master = inbound = False
            never_master = True
            epoch = 0
            # A udp candidate is only ever a punch target, and the serving master
            # bursts at every one it knows: an unverified one would turn this node
            # into a reflector toward any address a stranger registers.
            candidates = tuple(c for c in candidates if c.proto != UDP_PROTO)
        return Peer(
            cid=wire["cid"],
            bucket=wire["bucket"],
            address=primary.host,
            port=primary.port,
            version=wire.get("version", "0.0.0"),
            group=wire.get("group"),
            use_https=True,
            cert_fingerprint=wire.get("cert_fp"),
            serves_blocks=False,
            server_ready=server_ready,
            epoch=epoch,
            connected=int(wire.get("connected") or 0),
            prefer_master=prefer_master,
            never_master=never_master,
            inbound=inbound,
            sync_direction=wire["sync_direction"],
            endpoints=candidates,
        )

    def _advertisement_verified(self, wire: RdvPeer) -> bool:
        """Whether a relayed peer's election advertisement may be trusted.

        Without a group key there is nothing to verify against, so the claim is
        taken as relayed (the pre-existing trust-on-discovery model). With one,
        only an ``adv_mac`` made with the same key admits it.
        """
        key = self._adv_key
        if key is None:
            return True
        verified = verify_advertisement_mac(
            key,
            wire.get("adv_mac"),
            cid=wire["cid"],
            bucket=wire["bucket"],
            group=wire.get("group"),
            cert_fp=wire["cert_fp"],
            server_ready=wire["server_ready"],
            prefer_master=wire["prefer_master"],
            never_master=wire["never_master"],
            inbound=wire["inbound"],
            epoch=int(wire.get("epoch") or 0),
            sync_direction=wire["sync_direction"],
        )
        if not verified:
            log.debug(f"Rendezvous peer {wire['cid']}: unverified election advertisement")
        return verified

    def _endpoint_wire(
        self, local_ips: Sequence[str], *, include_observed: bool = True
    ) -> list[dict[str, object]]:
        """The ``endpoints[]`` list for the register frame.

        ``include_observed=False`` drops the server-reflexive candidate: the
        stale-endpoint signature tracks only the *local* candidate set (the
        interfaces and the UPnP mapping), which is what a network change
        invalidates. The observed address is re-learned on every register, so it
        must not look like a change.
        """
        override = _test_advertised_endpoints()
        candidates = (
            override
            if override is not None
            else candidate_endpoints(
                local_ips=local_ips,
                listen_port=self._port,
                observed=self._observed if include_observed else None,
                external_port=self._external_port,
                udp_port=self._udp.port if self._udp_enabled else None,
                udp_observed=(
                    self._udp.external if include_observed and self._udp_enabled else None
                ),
            )
        )
        # Only advertise hosts a remote peer can actually dial: a non-routable
        # candidate (a test seam, or a host with only loopback) would make the
        # whole register frame invalid. Dropping it keeps the register valid;
        # an empty list is the legal endpoint-less (reachable=false) form.
        wired: list[dict[str, object]] = []
        for candidate in candidates:
            wire = candidate.as_wire()
            if is_valid_endpoint_host(str(wire["host"])):
                wired.append(wire)
        return wired

    def _send_leave(self) -> None:
        """Tell the node we are leaving; strictly best-effort.

        This runs from ``stop()``, i.e. during shutdown, where nothing may raise:
        a ``RendezvousError`` is the expected failure (unreachable node), but an
        unexpected one — notably the event-loop errors a stop signal produces
        while the client's own loop is being torn down — must not escape either,
        because it would replace a clean stop with a crash traceback.
        """
        try:
            self._client.leave(
                build_leave_frame(cid=self._cid, bucket=self._bucket, bucket_token=self._token)
            )
        except Exception as exc:  # shutdown must never raise
            log.debug(f"Rendezvous leave failed (best-effort): {exc}")


def _client_version() -> str:
    return HSYNC_VERSION
