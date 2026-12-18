# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""mDNS/Zeroconf rendezvous plan for ``hsync p2p`` (LAN, no rendezvous).

Owns the Zeroconf service listener/advertiser and the ``MdnsRendezvous``
coordinator that browses and advertises ``_hsync._tcp.local.``, stamps the TXT
flags (``server_ready``, ``connected``), runs the heartbeat and coalesces
presence refreshes. Peer
state and election live in ``p2p_peers``; this module is one of the two
implementations of the ``p2p_rendezvous`` interface.

Consumers: ``hsync-client`` (p2p handler / CLI when no rendezvous is set), tests.
"""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Callable

from hsync_common.permissions import local_permissions_are_lossy
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P
from loguru import logger as log
from zeroconf import (
    NonUniqueNameException,
    ServiceBrowser,
    ServiceInfo,
    Zeroconf,
)

from hsync_client.config.constants import (
    HEARTBEAT_INTERVAL,
    HSYNC_VERSION,
    MDNS_ANNOUNCE_BURST_COUNT,
    MDNS_ANNOUNCE_BURST_INTERVAL,
    PEER_TIMEOUT,
    RENDEZVOUS_TIMEOUT_DEFAULT,
)
from hsync_client.config.model import CONFIG
from hsync_client.net.utils import (
    LocalAddresses,
    address_family,
    get_local_addresses,
    get_local_ip,
)
from hsync_client.net.watch import (
    NetworkChangeMonitor,
    NetworkSignature,
    get_network_monitor,
    network_signature,
)
from hsync_client.p2p.peer_roles import serve_blocks
from hsync_client.p2p.peers import (
    HSYNC_P2P_LISTEN_PORT,
    PeerManager,
    get_free_port,
)
from hsync_client.p2p.rendezvous.base import RendezvousPlanState
from hsync_client.p2p.rendezvous.mdns_listener import HsyncServiceListener

HSYNC_SERVICE_TYPE = "_hsync._tcp.local."

# Rendezvous timeout in seconds.
RENDEZVOUS_TIMEOUT = RENDEZVOUS_TIMEOUT_DEFAULT

# Join/leave events can arrive in bursts (e.g. a slave reconnecting): instead
# of re-registering the mDNS TXT record per event, a single refresh runs this
# many seconds after the last change, so peers see a converged ``connected``
# count without mDNS churn.
PRESENCE_REFRESH_COALESCE_S = 2.0

# Minimum spacing between two discovery-triggered re-announcements: a group
# starting together must produce one extra announcement, not one per device.
REANNOUNCE_MIN_INTERVAL_S = 2.0

# Delay before the re-announcement runs: it moves the call off the zeroconf
# callback thread, where calling back into zeroconf could block on the library.
REANNOUNCE_DELAY_S = 0.1


# A service record carries every advertised address; a handful per family is
# enough and keeps the mDNS packet within the classic 9000-byte budget.
_MDNS_MAX_ADDRESSES = 16


def _pack_address(value: str) -> bytes:
    """Pack an address literal for ``ServiceInfo.addresses`` (A or AAAA)."""
    if ":" in value:
        return socket.inet_pton(socket.AF_INET6, value)
    return socket.inet_aton(value)


def _merged_local_addresses(primary: str) -> LocalAddresses:
    """The live addresses after a network change, with *primary* forced first.

    The monitor names the recovered default-route IPv4 address, which must head
    the list; the rest of the current interfaces (both families) follow.
    """
    addresses = get_local_addresses()
    if not primary:
        return addresses
    ipv4 = tuple(dict.fromkeys((primary, *addresses.ipv4)))
    return LocalAddresses(ipv4=ipv4, ipv6=addresses.ipv6)


class MdnsRendezvous(RendezvousPlanState):
    """
    Coordinates P2P-based peer-to-peer synchronization.

    Handles:
    - mDNS service registration (advertising this client)
    - mDNS service rendezvous (finding other clients)
    - Master election coordination
    - Starting/stopping based on role (master vs client)
    """

    def __init__(
        self,
        cid: str,
        bucket: str,
        port: int = HSYNC_P2P_LISTEN_PORT,
        group: str | None = None,
        use_https: bool = False,
        cert_fingerprint: str | None = None,
        prefer_master: bool = False,
        never_master: bool = False,
        sync_direction: str = "bidirectional",
        peer_timeout: float = PEER_TIMEOUT,
        eligible_master_cid: str | None = None,
        heartbeat_interval: float = HEARTBEAT_INTERVAL,
    ) -> None:
        """
        Initialize P2P sync coordinator.

        Args:
            cid: This client's unique identifier.
            bucket: The bucket name to sync.
            port: Port to use when acting as master. Use 0 for random port.
            group: Optional group name for peer filtering.
            use_https: Whether to use HTTPS for communication.
            cert_fingerprint: SHA-256 fingerprint of the SSL certificate (if HTTPS).
            prefer_master: If True, this client will always try to be master.
            sync_direction: This client's sync direction
                ("bidirectional", "upload-only", "download-only").
            peer_timeout: Staleness threshold (seconds) for peer liveness,
                threaded through to :class:`PeerManager` (honours
                ``HSYNC_PEER_TIMEOUT``).
            heartbeat_interval: Cadence (seconds) of the liveness heartbeat
                re-announce (honours ``HSYNC_HEARTBEAT_INTERVAL``). Must be
                shorter than ``peer_timeout`` so a single missed heartbeat never
                expires a live peer.
        """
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
        self._heartbeat_interval = heartbeat_interval
        # Announces left in the start-up burst (see ``_heartbeat_loop``).
        self._announce_burst = 0
        # If port is 0, get a random free port
        self._port = port if port != 0 else get_free_port()
        # The addresses this node advertises over mDNS: every active interface,
        # so a peer on any of its networks discovers it directly. Sampled once
        # here and refreshed by the network-change recovery below; the record is
        # re-announced on every heartbeat, so a stale address would keep peers
        # dialing a dead endpoint until the process restarted. ``_local_ip`` is
        # the default-route address, used for logging and change detection.
        self._local_addresses = get_local_addresses()
        self._local_ips = list(self._local_addresses.all)
        self._local_ip = (
            self._local_addresses.ipv4[0] if self._local_addresses.ipv4 else get_local_ip()
        )
        self._network_monitor: NetworkChangeMonitor | None = None
        self._network_offline = False

        self._zeroconf: Zeroconf | None = None
        self._browser: ServiceBrowser | None = None
        self._service_info: ServiceInfo | None = None
        self._peer_manager: PeerManager | None = None
        self._running = False

        # Rendezvous logging state: the rendezvous loop polls continuously, so
        # these guards keep the "waiting"/result messages from being repeated
        # on every iteration once nothing relevant changes.
        self._rendezvous_announced = False
        self._last_rendezvous_state: int | None = None

        # Presence state: the number of WebSocket clients currently connected
        # to this node (only meaningful while it serves as master) and the
        # provider that exposes it (installed by the P2P handler once the
        # WebSocket server is running).
        self._connected_clients: int = 0
        self._connected_clients_provider: Callable[[], int] | None = None

        # Debounced record refresh: the TXT ``connected`` count changes on
        # every slave join/leave, which can happen in bursts. Only the last
        # change per coalescing window re-registers the record.
        self._refresh_lock = threading.Lock()
        self._refresh_timer: threading.Timer | None = None

        # Liveness heartbeat: a monotonic counter re-announced every
        # HEARTBEAT_INTERVAL so peers' staleness sweep sees a *changing* TXT
        # value for otherwise-quiescent nodes (idle slaves never change their
        # record otherwise). The counter is opaque; the value change is the
        # signal. Tracks the serving state so the heartbeat re-announces the
        # record exactly as it currently is.
        self._heartbeat_counter = 0
        self._server_ready = False
        self._endpoint_ready = False
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

        # Serializes every mDNS record publication (initial register, heartbeat
        # re-announce, in-place refresh, teardown) across the three threads that
        # touch the record: the heartbeat thread, the debounced presence-refresh
        # timer and the main thread. Without it, concurrent ``update_service``
        # calls and ``_service_info`` assignments can interleave and leave the
        # published record inconsistent with the local state.
        self._record_lock = threading.Lock()

        # Discovery-triggered re-announce: a peer that just appeared cannot see
        # this node until its own browser answers, so one in-place announcement
        # closes the gap. Rate-limited (a group starting together is one burst)
        # and executed on a timer, never on the zeroconf callback thread.
        self._reannounce_lock = threading.Lock()
        self._last_reannounce_at = 0.0

    @property
    def group(self) -> str | None:
        """Get the group name."""
        return self._group

    @property
    def use_https(self) -> bool:
        """Check if HTTPS is enabled."""
        return self._use_https

    @property
    def cert_fingerprint(self) -> str | None:
        """Get the SSL certificate fingerprint."""
        return self._cert_fingerprint

    def start(
        self,
        register_service: bool = True,
        peer_manager: PeerManager | None = None,
        *,
        announce_started: bool = True,
    ) -> PeerManager:
        """
        Start P2P rendezvous and optionally register service.

        Args:
            register_service: If True, register mDNS service immediately.
                If False, call register_service() later (e.g., after starting
                the HTTP server when becoming master).
            peer_manager: A pre-built :class:`PeerManager` to share with another
                plan (the combined mDNS + rdv rendezvous). Built from this
                plan's configuration when omitted.
            announce_started: False when a parent composite logs the "started"
                line itself (the hybrid plan).

        Returns:
            PeerManager for monitoring discovered peers and master election.
        """
        group_info = f", group='{self._group}'" if self._group else ""
        log.info(f"Starting P2P mode for bucket '{self._bucket}' (CID: {self._cid}{group_info})")

        # Initialize Zeroconf
        self._zeroconf = Zeroconf()

        # Initialize (or adopt the shared) peer manager
        self._peer_manager = peer_manager or self.create_peer_manager()
        # Resolve the local role before the first wait: a lone --prefer-master
        # node must become master and serve immediately so a joining slave can
        # connect (the election otherwise runs only on peer events).
        self._peer_manager.elect()

        # Register our service (can be deferred if register_service=False)
        if register_service:
            self._register_service()

        # Start listening for other services
        listener = HsyncServiceListener(
            self._peer_manager,
            local_ips=lambda: self._local_ips,
            on_new_peer=self._announce_for_new_peer,
        )
        self._browser = ServiceBrowser(self._zeroconf, HSYNC_SERVICE_TYPE, listener)

        self._running = True
        if announce_started:
            log.info("P2P rendezvous started")

        # Start the liveness heartbeat: peers must see a changing TXT value at
        # least every HEARTBEAT_INTERVAL or their staleness sweep falsely
        # expires quiescent-but-alive nodes (split-brain on failover).
        self._heartbeat_stop.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="hsync-lan-heartbeat", daemon=True
        )
        self._heartbeat_thread.start()

        # React to address changes for the whole run: the rebuild below is what
        # turns a master stuck in the desktop's "waiting" state back into a
        # reachable one after the host loses and regains connectivity.
        self._network_monitor = get_network_monitor()
        self._network_monitor.subscribe(self._on_network_change)

        return self._peer_manager

    def register_service(self, server_ready: bool = False) -> None:
        """
        Register this client's mDNS service.

        Args:
            server_ready: If True, indicates the HTTP server is listening.
                Call with server_ready=True after starting the HTTP server
                when becoming master.
        """
        if self._service_info is not None:
            log.debug("Service already registered")
            return
        self._register_service(server_ready=server_ready)

    def endpoint_published(self) -> bool:
        """mDNS has no separate endpoint publication: readiness is unchanged."""
        return True

    def update_server_ready(self, *, bound_families: frozenset[int] | None = None) -> None:
        """
        Update the mDNS service to indicate the server is ready.

        Call this after starting the HTTP server when becoming master.
        This re-registers the service with server_ready=true. ``bound_families``
        is the family set the listener actually bound, so the record never
        advertises an AAAA the server does not serve.
        """
        self._apply_bound_families(bound_families)
        self._refresh_service(server_ready=True, endpoint_ready=False)
        log.info("Updated mDNS service: server_ready=true")

    def update_server_not_ready(self) -> None:
        """Revoke the serving incumbency on the wire (leadership lease, ADR-0027).

        Call this when the node **yields** mastership (it stopped serving): the
        mDNS record is re-registered without ``server_ready``/``connected`` and
        the local ``server_ready`` flag is cleared, so neither this node nor any
        peer treats it as an incumbent in the next election. A yielded node that
        left ``server_ready=true`` would be a *zombie incumbent* — still ranked
        top of the election while no longer serving — prolonging a split-brain.
        """
        self._refresh_service(server_ready=False, endpoint_ready=False)
        log.info("Updated mDNS service: server_ready=false")

    def update_endpoint_ready(
        self, ready: bool, *, bound_families: frozenset[int] | None = None
    ) -> None:
        """Advertise or withdraw this slave's reachable read-only seeder endpoint.

        Drives the endpoint-material TXT keys (``https``/``cert_fp``) only: whether
        this node can actually serve a peer download is advertised over the
        authenticated WSS handshake, never on the rendezvous record (ADR-0030).
        ``bound_families`` filters the advertised addresses to the bound families.
        """
        self._apply_bound_families(bound_families)
        # Endpoint-material keys only: preserve the incumbent flag. A serving
        # master also refreshes its seeder endpoint, and passing ``False`` here
        # demoted it every cycle, so a late/restarted slave waited forever for
        # a master that had already been ready (see refresh_election_advertisement
        # for the same invariant).
        self._refresh_service(server_ready=self._server_ready, endpoint_ready=ready)
        log.info(f"Updated mDNS service: seeder endpoint={'ready' if ready else 'down'}")

    def refresh_election_advertisement(self) -> None:
        """Re-announce the election flags (``prefer_master``/``never_master``).

        Called when the node withdraws or restores its master candidacy at
        runtime (a node parked in continuous dry-run). The readiness state is
        preserved so the update only changes the election flags.
        """
        self._refresh_service(server_ready=self._server_ready)
        log.info(
            "Updated mDNS service: election flags "
            f"(prefer_master={self._prefer_master}, never_master={self._never_master})"
        )

    def _refresh_service(self, server_ready: bool, endpoint_ready: bool | None = None) -> None:
        """Update the mDNS service's TXT record in place (no goodbye).

        Shared by :meth:`update_server_ready` (server just started),
        :meth:`update_server_not_ready` (mastership yielded) and
        :meth:`set_connected_clients` (presence count changed). The update
        sets the local incumbent flag to ``server_ready``: a serving incumbent
        wins the election over newcomers (prevents takeover/split-brain), and a
        yielded node clears it so it is no longer ranked as an incumbent.

        The record is updated via ``zeroconf.update_service`` rather than an
        unregister+register cycle. An unregister broadcasts a goodbye packet
        that makes every slave observe a spurious ``remove_service`` for the
        master (a "Peer disconnected" + re-election churn) on a value that only
        changed for diagnostics. ``update_service`` re-announces the fresh TXT
        record in place, so peers see a value *change* (an ``update_service``
        callback) and never a removal.
        """
        with self._record_lock:
            if not self._zeroconf or not self._service_info or not self._running:
                log.warning("Cannot update service: not registered")
                return

            if endpoint_ready is None:
                endpoint_ready = self._endpoint_ready
            if server_ready:
                endpoint_ready = False
            new_info = self._build_service_info(
                server_ready=server_ready,
                endpoint_ready=endpoint_ready,
            )
            # ``register_service`` sets the server hostname implicitly; an in-place
            # ``update_service`` requires it explicitly so the registry key matches.
            new_info.set_server_if_missing()
            self._zeroconf.update_service(new_info)
            self._service_info = new_info
            self._server_ready = server_ready
            self._endpoint_ready = endpoint_ready
        # Notify outside the record lock: the peer manager takes its own locks
        # and no code path ever acquires them in the opposite order, but holding
        # two locks would needlessly widen the critical section.
        if self._peer_manager:
            self._peer_manager.set_local_server_ready(server_ready)

    def set_connected_clients(self, count: int) -> None:
        """Record how many WebSocket clients are connected to this master.

        The count feeds the rendezvous status log line only: the retired
        ``connected`` TXT value is no longer advertised (presence comes from the
        authoritative group snapshot). A serving master re-registers its record
        so peers observe the new election state on their next
        mDNS heartbeat.
        """
        count = max(count, 0)
        if count == self._connected_clients:
            return
        self._connected_clients = count
        # Schedule one record refresh for the burst: rapid join/leave sequences
        # coalesce into a single mDNS re-registration instead of flooding the
        # network with one TXT update per event. The rendezvous loop always
        # reads the live count immediately, so the delay only affects the
        # record consumers on other peers (who poll mDNS anyway).
        with self._refresh_lock:
            if self._refresh_timer is not None:
                self._refresh_timer.cancel()
            if self._service_info is None:
                self._refresh_timer = None
                return
            timer = threading.Timer(PRESENCE_REFRESH_COALESCE_S, self._refresh_after_coalesce)
            self._refresh_timer = timer
            timer.daemon = True
            timer.start()

    def _refresh_after_coalesce(self) -> None:
        """Run the record refresh once the join/leave burst window elapsed."""
        with self._refresh_lock:
            self._refresh_timer = None
            if self._service_info is None:
                return
        self._refresh_service(server_ready=self._server_ready, endpoint_ready=self._endpoint_ready)

    def _announce_for_new_peer(self) -> None:
        """Re-announce this node shortly after another device was discovered.

        Discovery is one-sided: the newcomer's record proves it announced, not
        that it saw this node, so without this it can wait a whole heartbeat
        before it learns about a peer that is already here. The announcement is
        the regular in-place TXT refresh (an incremented liveness counter), just
        delivered now instead of at the next heartbeat.

        Rate-limited, and deferred to a timer: this runs on the zeroconf
        callback thread, which must not call back into zeroconf.
        """
        now = time.monotonic()
        with self._reannounce_lock:
            if now - self._last_reannounce_at < REANNOUNCE_MIN_INTERVAL_S:
                return
            self._last_reannounce_at = now
        timer = threading.Timer(REANNOUNCE_DELAY_S, self._heartbeat)
        timer.daemon = True
        timer.start()

    def _heartbeat(self) -> None:
        """Re-announce the mDNS record with an incremented liveness counter.

        zeroconf only re-delivers a TXT record when its *value* changes, so a
        periodically incrementing counter is the only way to make a quiescent
        peer's ``last_seen`` stay fresh on every other node. Without it, idle
        slaves (whose record never otherwise changes) go stale and are falsely
        demoted during master failover — a split-brain.
        """
        with self._record_lock:
            if not self._zeroconf or not self._service_info or not self._running:
                return
            self._heartbeat_counter += 1
            new_info = self._build_service_info(
                server_ready=self._server_ready,
                endpoint_ready=self._endpoint_ready,
            )
            new_info.set_server_if_missing()
            self._zeroconf.update_service(new_info)
            self._service_info = new_info

    def _heartbeat_loop(self) -> None:
        """Re-announce the record: a burst on start, then the steady cadence.

        A peer that is already running learns about this node only from an
        announce, so a fresh record (process start, a changed address, a recovered
        interface) is repeated every ``MDNS_ANNOUNCE_BURST_INTERVAL`` for the
        first ``MDNS_ANNOUNCE_BURST_COUNT`` cycles — RFC 6762's query-burst
        behaviour — and then at ``heartbeat_interval``. The burst is a multicast
        TXT update, so it takes LAN discovery from up to a heartbeat interval to
        about a second and costs nothing.
        """
        interval = MDNS_ANNOUNCE_BURST_INTERVAL
        self._announce_burst = MDNS_ANNOUNCE_BURST_COUNT
        while not self._heartbeat_stop.wait(interval):
            try:
                self._heartbeat()
            except Exception:
                log.exception("Heartbeat re-announce failed")
                # A failed announcement is how a bounced interface manifests:
                # repair instead of staying silent until the process restarts.
                self._recover_mdns()
            if self._announce_burst > 0:
                self._announce_burst -= 1
            interval = (
                MDNS_ANNOUNCE_BURST_INTERVAL
                if self._announce_burst > 0
                else self._heartbeat_interval
            )

    def _on_network_change(self, signature: NetworkSignature) -> None:
        """Recover the mDNS stack after the host lost or regained its link.

        While the link is down nothing can be announced, so the record keeps the
        last address; the recovery happens on the way back, when the address is
        known again. Called on the network-monitor thread.
        """
        if not signature.online:
            self._network_offline = True
            log.warning(
                "Network connection lost: mDNS announcements stay suspended until it returns"
            )
            return
        # A tethering/AP interface or a second NIC can appear while the
        # default-route address stays the same; the record must follow the full
        # address set, not only ``source_ip``.
        same_addresses = not signature.addresses or frozenset(signature.addresses) == frozenset(
            self._local_ips
        )
        if not self._network_offline and signature.source_ip == self._local_ip and same_addresses:
            return
        self._network_offline = False
        # The rebuilt record is new to every peer: announce it in a burst again.
        self._announce_burst = MDNS_ANNOUNCE_BURST_COUNT
        self._rebuild_mdns(signature.source_ip)

    def _recover_mdns(self) -> None:
        """Repair the mDNS sockets after a failed announcement.

        ``update_interfaces`` reconciles the per-interface sockets with the live
        adapter set — the state a bounced interface leaves behind (a socket
        bound to an address that vanished). A failed reconcile escalates to a
        full rebuild, so one dead socket never strands rendezvous.
        """
        zc = self._zeroconf
        if zc is None or not self._running:
            return
        try:
            zc.update_interfaces()
        except Exception as exc:
            log.warning(f"mDNS interface reconcile failed ({exc}); rebuilding rendezvous")
            signature = network_signature()
            if signature.online:
                self._rebuild_mdns(signature.source_ip)
            return
        log.info("mDNS sockets reconciled after a failed announcement")

    def _rebuild_mdns(self, local_ip: str) -> None:
        """Rebuild the Zeroconf stack on the recovered address and re-announce.

        A rebuild, not an in-place update, is what restores a working
        announcement: the sockets opened before the outage can be bound to an
        address that no longer exists, and only a fresh instance guarantees new
        per-interface sockets and multicast memberships. It also replaces the
        advertised A records, so a DHCP reassignment stops pointing peers at the
        old address. *local_ip* is the recovered default-route address; every
        other live interface is advertised alongside it.
        """
        with self._record_lock:
            if not self._running:
                return
            previous_ip = self._local_ip
            previous_zc = self._zeroconf
            previous_browser = self._browser
            previous_info = self._service_info
            merged = _merged_local_addresses(local_ip)
            self._local_addresses = merged
            self._local_ips = list(merged.all)
            self._local_ip = merged.ipv4[0] if merged.ipv4 else local_ip
            self._service_info = None
            self._browser = None
            self._zeroconf = None

        # The teardown is slow (unregister broadcasts a goodbye), so it runs
        # outside the record lock: the heartbeat thread must not stall behind it.
        if previous_browser is not None:
            try:
                previous_browser.cancel()
            except Exception as exc:
                log.debug(f"mDNS browser cancel during the rebuild failed: {exc}")
        if previous_zc is not None:
            if previous_info is not None:
                try:
                    previous_zc.unregister_service(previous_info)
                except Exception as exc:
                    log.debug(f"mDNS unregister during the rebuild failed: {exc}")
            try:
                previous_zc.close()
            except Exception as exc:
                log.debug(f"mDNS teardown during the rebuild failed: {exc}")

        zc = Zeroconf()
        with self._record_lock:
            if not self._running:
                # stop() ran while the stack was being rebuilt: close the fresh
                # instance instead of publishing after a teardown.
                zc.close()
                return
            self._zeroconf = zc

        self._register_service(server_ready=self._server_ready, endpoint_ready=self._endpoint_ready)
        with self._record_lock:
            if not self._running:
                # A teardown that landed while the record was being registered
                # owns the new instance: never start a browser on a closed one.
                return
            peer_manager = self._peer_manager
            if peer_manager is not None:
                # Creating the browser under the record lock closes the window
                # between the ``_running`` check and the constructor: a
                # concurrent stop() either lets the browser exist (and then
                # cancels it) or has already frozen the lifecycle, never closing
                # the instance this constructor needs.
                self._browser = ServiceBrowser(
                    zc,
                    HSYNC_SERVICE_TYPE,
                    HsyncServiceListener(
                        peer_manager,
                        local_ips=lambda: self._local_ips,
                        on_new_peer=self._announce_for_new_peer,
                    ),
                )
                peer_manager.set_local_addresses(self._local_ips)
        log.info(f"mDNS discovery rebuilt after a network change: {previous_ip} -> {local_ip}")

    def stop(self) -> None:
        """Stop P2P rendezvous and unregister service."""
        if not self._running:
            return

        log.info("Stopping P2P mode")

        # Stop reacting to network changes first: a rebuild that starts now
        # would race the teardown below and leave a fresh Zeroconf instance
        # behind. A callback already in flight bails out on ``_running``.
        if self._network_monitor is not None:
            self._network_monitor.unsubscribe(self._on_network_change)
            self._network_monitor = None

        # Stop the heartbeat loop first and wait for a possibly in-flight
        # re-announce (bounded by the zeroconf update_service timeout) so it
        # cannot race the unregister/close below.
        self._heartbeat_stop.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=2.0)
            self._heartbeat_thread = None

        # Cancel any pending debounced refresh before touching Zeroconf.
        with self._refresh_lock:
            if self._refresh_timer is not None:
                self._refresh_timer.cancel()
                self._refresh_timer = None

        # Freeze the lifecycle and take ownership of the live resources in one
        # critical section: after ``_running = False`` no rebuild can create a
        # browser, and clearing the references keeps every other path off the
        # instance we are about to close. The teardown itself runs outside the
        # lock: cancelling the browser joins its thread, and unregistering
        # broadcasts a goodbye, so neither may stall a concurrent publisher.
        with self._record_lock:
            self._running = False
            browser = self._browser
            zc = self._zeroconf
            service_info = self._service_info
            self._browser = None
            self._zeroconf = None

        # Cancel the browser before closing its Zeroconf: a queued callback
        # (e.g. update_service) must finish against a live instance, and the
        # join guarantees no callback can run after this point.
        if browser is not None:
            try:
                browser.cancel()
            except Exception as exc:
                log.debug(f"mDNS browser cancel during stop failed: {exc}")

        if zc is not None:
            if service_info is not None:
                zc.unregister_service(service_info)
                log.debug("Service unregistered")
            zc.close()

        log.info("P2P mode stopped")

    def _register_service(self, server_ready: bool = False, endpoint_ready: bool = False) -> None:
        """Register this client as an mDNS service.

        Args:
            server_ready: If True, indicates the HTTP server is listening.
            endpoint_ready: If True, this slave's read-only seeder endpoint is
                bound. The rebuild after a network change passes both flags so
                the fresh record advertises exactly what the retired one did.
        """
        with self._record_lock:
            if not self._zeroconf:
                return

            self._service_info = self._build_service_info(
                server_ready=server_ready, endpoint_ready=endpoint_ready
            )

            # Register the service
            try:
                self._zeroconf.register_service(self._service_info)
            except NonUniqueNameException:
                # The service name is "{bucket}-{device_id}": a clash means another
                # process presenting THIS device identity already announces THIS
                # bucket on the network — almost always a second instance on this
                # host sharing the same device directory.
                raise RuntimeError(
                    f"mDNS name clash: another hsync instance with the same device "
                    f"identity already announces bucket '{self._bucket}' on this host. "
                    "Instances syncing the same bucket on one host must run as distinct "
                    "devices: set HSYNC_DEVICE_DIR to a separate directory for this "
                    "instance. (Instances syncing different buckets can share one "
                    "device identity.)"
                ) from None
            log.info(
                f"Registered mDNS service: {self._service_info.name} at {self._local_ip}:{self._port}"
            )

    def _build_service_info(
        self,
        server_ready: bool = False,
        endpoint_ready: bool = False,
    ) -> ServiceInfo:
        """Build the :class:`ServiceInfo` for this client's current TXT state.

        Shared by :meth:`_register_service` (initial announce) and
        :meth:`_refresh_service` (in-place update), so both paths advertise the
        exact same property set for a given ``server_ready`` value.
        """
        # A record that announces readiness opens the term before it is
        # serialized, so the value it carries is the one this mandate owns.
        # ``_peer_manager`` exists only once the plan has been started.
        manager = getattr(self, "_peer_manager", None)
        if server_ready and manager is not None:
            manager.note_serving()
        # The addresses advertised for this node (kept current by the
        # network-change recovery in __init__/start, so the record never
        # advertises a dead endpoint). Every active interface is published so a
        # peer on any of the node's networks can dial it directly.
        # Only the sampled interfaces this listener can actually serve; an
        # unsampled plan still advertises one probe address.
        families = self._bound_families
        sampled = self._local_ips or [get_local_ip()]
        local_ips = [ip for ip in sampled if address_family(ip) in families] or [get_local_ip()]

        # Create service name: bucket-cid
        service_name = f"{self._bucket}-{self._cid}.{HSYNC_SERVICE_TYPE}"

        # Create TXT record properties
        properties: dict[str, str] = {
            "cid": self._cid,
            "bucket": self._bucket,
            "version": HSYNC_VERSION,
            "protocol": PROTOCOL_VERSION_P2P,
        }
        # Add group if specified
        if self._group:
            properties["group"] = self._group
        # Endpoint material is advertised only while a listener is actually
        # bound: the master's HTTP server or a slave's read-only seeder. A
        # rendezvous-only node must never claim a reachable TLS endpoint.
        advertise_endpoint = server_ready or endpoint_ready
        if advertise_endpoint and self._use_https:
            properties["https"] = "true"
            if self._cert_fingerprint:
                properties["cert_fp"] = self._cert_fingerprint
        # Add compression capability
        if CONFIG.get("COMPRESSION_ENABLED", False):
            properties["compression"] = "true"
        # Add delta transfer capability
        if CONFIG.get("DELTA_ENABLED", False):
            properties["delta"] = "true"
        if serve_blocks():
            properties["peer_download"] = "true"
        # Lossy permission model (Windows): peers project permission-only
        # comparisons to the owner-write bit instead of the full POSIX mode.
        if local_permissions_are_lossy():
            properties["readonly_permissions"] = "true"
        # Add server ready flag
        if server_ready:
            properties["server_ready"] = "true"
        # Add prefer_master flag for master election
        if self._prefer_master:
            properties["prefer_master"] = "true"
        # Add never_master flag so other peers never elect this node
        if self._never_master:
            properties["never_master"] = "true"
        # Leadership term: peers compare it between two serving incumbents.
        properties["epoch"] = str(manager.epoch if manager is not None else 0)
        # Add sync direction for master election (bidirectional preferred)
        properties["sync_direction"] = self._sync_direction
        # Liveness heartbeat: opaque monotonic counter, re-announced every
        # HEARTBEAT_INTERVAL. Receivers only rely on it *changing* so a
        # quiescent node's record is never falsely expired. Never part of the
        # election.
        properties["heartbeat"] = str(self._heartbeat_counter)
        return ServiceInfo(
            HSYNC_SERVICE_TYPE,
            service_name,
            port=self._port,
            properties=properties,
            addresses=[_pack_address(ip) for ip in local_ips[:_MDNS_MAX_ADDRESSES]],
        )

    def wait_for_rendezvous(self, timeout: float = RENDEZVOUS_TIMEOUT) -> None:
        """
        Wait for peer rendezvous to complete.

        The rendezvous loop calls this on every iteration, so the status
        messages are emitted only when they carry new information: the
        "waiting" notice is announced once at the start of the countdown, and
        the rendezvous result is logged only when the alive-peer count changes.
        Steady-state polling stays silent (downgraded to ``debug``).

        Args:
            timeout: Time to wait for this rendezvous polling window in seconds.
        """
        if not self._rendezvous_announced:
            log.info(f"Waiting {timeout}s for peer rendezvous...")
            self._rendezvous_announced = True
        else:
            log.debug(f"Waiting {timeout}s for peer rendezvous...")
        # Wake on a rendezvous change (peer added/updated/removed, local
        # server_ready flip) instead of sleeping the full window: a peer that
        # is already advertising is detected in mDNS time, not after ``timeout``.
        if self._peer_manager is not None:
            self._peer_manager.wait_for_change(timeout)
        else:
            time.sleep(timeout)

        self.emit_rendezvous_status()

    def emit_rendezvous_status(self) -> None:
        """Emit the presence pair and the peer-count log for the last window.

        Called from :meth:`wait_for_rendezvous`, and by the combined rendezvous
        plan after it waits on the shared peer manager, so the presence pair is
        reported exactly once.
        """
        if not self._peer_manager:
            return
        peers = self._peer_manager.get_alive_peers()
        total = 1 + len(peers)

        changed = total != self._last_rendezvous_state
        self._last_rendezvous_state = total

        if peers:
            if changed:
                log.info(f"Discovered {len(peers)} peer(s)")
            for peer in peers:
                log.debug(f"  - {peer.cid} at {peer.address}:{peer.port}")
        elif changed:
            if self._connected_clients > 0:
                log.info(
                    f"No other peers discovered - {self._connected_clients} client(s) connected"
                )
            else:
                log.info("No other peers discovered - this client is alone")
