# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""mDNS/Zeroconf service listener for the LAN rendezvous plan.

Discovers ``_hsync._tcp.local.`` peers and registers them with the
``PeerManager``. The advertising/browsing coordinator lives in
``hsync_client.p2p.rendezvous.mdns``.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping

from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P
from loguru import logger as log
from zeroconf import NotRunningException, ServiceInfo, ServiceListener, Zeroconf

from hsync_client.net.nat import TCP_PROTO, CandidateEndpoint
from hsync_client.net.utils import get_local_addresses
from hsync_client.p2p.peers import (
    HEARTBEAT_SOURCE,
    Peer,
    PeerManager,
    dial_candidates,
)

# Android NSD cannot update TXT in place, so its heartbeat is an
# unregister+register cycle that broadcasts a goodbye. Receivers delay
# acting on that goodbye so a fresh announce can cancel the removal.
# A true leave still expires after this window (or via the staleness sweep).
GOODBYE_GRACE_S = 2.0


def _tx_bool(properties: Mapping[bytes, bytes | None], key: bytes) -> bool:
    """Read a TXT boolean flag (present-only-when-true) from mDNS properties.

    Per the p2p-protocol.md rule, boolean TXT flags are advertised only when
    true, so an absent/empty key means false.
    """
    raw = properties.get(key, b"")
    return raw.decode("utf-8").lower() == "true" if raw else False


def _tx_str(properties: Mapping[bytes, bytes | None], key: bytes, default: str = "") -> str:
    """Read a TXT string value, or *default* when absent or empty."""
    raw = properties.get(key)
    return raw.decode("utf-8") if raw else default


def _tx_int(properties: Mapping[bytes, bytes | None], key: bytes, default: int = 0) -> int:
    """Read a TXT integer; an absent or malformed value yields *default*, never a crash."""
    try:
        return int(_tx_str(properties, key) or default)
    except (UnicodeDecodeError, ValueError):
        return default


def _all_local_ips() -> list[str]:
    """The node's own addresses, both families (listener default provider)."""
    return list(get_local_addresses().all)


class HsyncServiceListener(ServiceListener):
    """
    Listens for hsync service announcements via mDNS.

    Discovers other hsync clients on the local network and
    registers them with the PeerManager.
    """

    def __init__(
        self,
        peer_manager: PeerManager,
        goodbye_grace_s: float = GOODBYE_GRACE_S,
        local_ips: Callable[[], list[str]] | None = None,
        on_new_peer: Callable[[], None] | None = None,
    ) -> None:
        """
        Initialize the service listener.

        Args:
            peer_manager: PeerManager to register discovered peers.
            goodbye_grace_s: Delay before honouring a ``remove_service`` so an
                Android heartbeat re-register can cancel the removal. ``0``
                removes immediately (tests).
            local_ips: Supplies this node's own addresses, used to promote a
                discovered peer's same-subnet address to its primary endpoint.
                Defaults to every local address of both families.
            on_new_peer: Called once per newly discovered service that registered
                a peer, so the advertiser can re-announce itself (see
                :meth:`_notify_new_peer`).
        """
        self._peer_manager = peer_manager
        self._goodbye_grace_s = goodbye_grace_s
        self._local_ips = local_ips or _all_local_ips
        self._on_new_peer = on_new_peer
        self._pending_goodbyes: dict[str, threading.Timer] = {}
        # Service name -> CID of the live records that belong to this share.
        self._share_records: dict[str, str] = {}
        self._pending_lock = threading.Lock()

    def _admit_record(self, name: str, peer: Peer) -> bool:
        """Hand *peer* to the manager; return whether it belongs to this share.

        Only a record of this share is remembered and cancels a delayed removal:
        the same device may announce other buckets, each with its own record.
        """
        with self._pending_lock:
            member = self._peer_manager.add_peer(peer, source=HEARTBEAT_SOURCE)
            if not member:
                self._share_records.pop(name, None)
                return False
            self._share_records[name] = peer.cid
            timer = self._pending_goodbyes.pop(peer.cid, None)
        if timer is not None:
            timer.cancel()
        return True

    def _commit_goodbye(self, cid: str) -> None:
        """Honour a goodbye after the grace window, unless the peer is still live."""
        with self._pending_lock:
            self._pending_goodbyes.pop(cid, None)
            if cid in self._share_records.values():
                # Re-announced in the meantime, possibly under another name.
                log.debug(f"Ignoring goodbye for a peer that announced again: {cid}")
                return
            if self._peer_manager.is_wss_connected(cid):
                log.debug(f"Ignoring expired goodbye for WSS-connected peer: {cid}")
                return
            try:
                self._peer_manager.remove_peer(cid)
            except Exception as e:
                log.debug(f"Error removing peer after goodbye grace: {e}")

    def _schedule_goodbye(self, cid: str) -> None:
        """Delay *cid* removal so a heartbeat re-announce can cancel it."""
        if self._goodbye_grace_s <= 0:
            self._commit_goodbye(cid)
            return
        with self._pending_lock:
            old = self._pending_goodbyes.pop(cid, None)
            if old is not None:
                old.cancel()
            timer = threading.Timer(self._goodbye_grace_s, self._commit_goodbye, args=(cid,))
            timer.daemon = True
            self._pending_goodbyes[cid] = timer
            timer.start()

    def _register_peer_from_info(self, info: ServiceInfo) -> bool:
        """Extract peer information from ServiceInfo and register it.

        Returns ``True`` when the record described another device and was handed
        to the manager: the caller re-announces on that, and our own record (a
        browser sees it too) must never trigger it.
        """
        try:
            # Get properties from TXT record
            properties = info.properties
            cid = _tx_str(properties, b"cid")
            bucket = _tx_str(properties, b"bucket")
            # Version is optional - default to "0.0.0" for old clients
            version = _tx_str(properties, b"version", "0.0.0")
            # Wire-protocol version: a mismatch is a hard failure (no legacy peers)
            protocol = _tx_str(properties, b"protocol")
            # Group is optional - empty string means no group
            group = _tx_str(properties, b"group") or None
            # HTTPS info is optional
            use_https = _tx_bool(properties, b"https")
            cert_fingerprint = _tx_str(properties, b"cert_fp") or None
            compression_enabled = _tx_bool(properties, b"compression")
            delta_enabled = _tx_bool(properties, b"delta")
            serves_blocks = _tx_bool(properties, b"peer_download")
            readonly_permissions = _tx_bool(properties, b"readonly_permissions")
            # Server ready flag (indicates HTTP server is listening)
            server_ready = _tx_bool(properties, b"server_ready")
            # Leadership term: a Lamport counter, 0 when the peer never
            # served. A malformed value advertises no mandate, never a crash.
            epoch = _tx_int(properties, b"epoch")
            # Prefer master flag (for master election)
            prefer_master = _tx_bool(properties, b"prefer_master")
            # Never-master flag (peer refuses to ever be master)
            never_master = _tx_bool(properties, b"never_master")
            # Inbound flag: the peer confirms an externally dialable endpoint
            # (it can serve without the relay). Part of the election.
            inbound = _tx_bool(properties, b"inbound")
            # Sync direction for master election (bidirectional preferred)
            sync_direction = _tx_str(properties, b"sync_direction", "bidirectional")
            if not cid or not bucket:
                log.debug(f"Incomplete service info: cid={cid}, bucket={bucket}")
                return False

            # Enforce the wire-protocol version: peers on a different protocol
            # are ignored outright (capabilities never bridge protocol versions).
            # The usual cause is an older client still advertising the retired
            # ``lan/1``; name the peer, its version and source address, and say
            # what to do, so the operator can find and update that device.
            if protocol != PROTOCOL_VERSION_P2P:
                mismatch_addresses = info.parsed_addresses()
                location = (
                    f"{mismatch_addresses[0]}:{info.port}"
                    if mismatch_addresses and info.port
                    else (mismatch_addresses[0] if mismatch_addresses else "unknown address")
                )
                log.warning(
                    f"Ignoring peer {cid} (hsync {version}, at {location}) with "
                    f"incompatible protocol {protocol or 'missing'} "
                    f"(local: {PROTOCOL_VERSION_P2P}); update and restart the hsync "
                    "client on that device"
                )
                return False

            # Get address and port
            addresses = info.parsed_addresses()
            if not addresses:
                log.debug(f"No addresses for service: {info.name}")
                return False

            port = info.port
            if port is None:
                log.debug(f"No port for service: {info.name}")
                return False

            # Every advertised address is a dial candidate; a same-subnet one is
            # promoted to the primary address (the ordering policy lives once, in
            # dial_candidates) so a multi-homed peer is dialed on the interface
            # it shares with this node. With more than one address the full list
            # is kept so ``_select_master_endpoint`` can probe the reachable one
            # (``same_subnet`` is only a /24 heuristic, so on a wider LAN the
            # promoted address may not be the right one); a single-address peer
            # keeps the empty list and the no-probe fast path. The record is a
            # complete snapshot, so ``PeerManager.add_peer`` reads that empty list
            # as "only the primary remains" and retracts the source's old
            # candidates.
            candidates = tuple(
                CandidateEndpoint(TCP_PROTO, address_ip, port) for address_ip in addresses
            )
            primary = dial_candidates(candidates, addresses[0], port, self._local_ips())[0]
            address, primary_port = primary.host, primary.port
            endpoints = candidates if len(candidates) > 1 else ()

            peer = Peer(
                cid=cid,
                bucket=bucket,
                address=address,
                port=primary_port,
                version=version,
                group=group,
                use_https=use_https,
                cert_fingerprint=cert_fingerprint,
                compression_enabled=compression_enabled,
                delta_enabled=delta_enabled,
                serves_blocks=serves_blocks,
                readonly_permissions=readonly_permissions,
                capabilities_known=True,
                server_ready=server_ready,
                epoch=epoch,
                prefer_master=prefer_master,
                never_master=never_master,
                inbound=inbound,
                sync_direction=sync_direction,
                endpoints=endpoints,
            )
            member = self._admit_record(info.name, peer)
            from hsync_client.p2p.presence import get_active

            coordinator = get_active()
            if member and coordinator is not None and coordinator.role == "master":
                # Only a member of this share joins the roster: every other
                # share announcing on the LAN would otherwise grow its
                # denominator, one fresh CID per announcement.
                coordinator.note_discovered(cid)
            return cid != self._peer_manager.local_cid

        except Exception as e:
            log.error(f"Error registering peer from service info: {e}")
            return False

    def _notify_new_peer(self) -> None:
        """Tell the advertiser that a peer just appeared on the local network.

        A discovery is one-sided: the record we receive proves that peer
        announced, not that it saw us, so a newcomer may wait a full heartbeat
        before it finds this node. One in-place re-announce answers it within a
        second (RFC 6762 re-announces on new information). The advertiser owns
        the debounce and the deferred execution; a failure here must never
        interrupt discovery.
        """
        callback = self._on_new_peer
        if callback is None:
            return
        try:
            callback()
        except Exception:
            log.debug("mDNS re-announce on discovery failed", exc_info=True)

    def _service_info(self, zc: Zeroconf, type_: str, name: str) -> ServiceInfo | None:
        """Query a service record, ignoring a callback on a stopped instance.

        A queued browse callback can reach the listener while ``stop()`` or a
        network-change rebuild is closing the shared ``Zeroconf``; the record
        can no longer be requested, so the event is dropped.
        """
        try:
            return zc.get_service_info(type_, name)
        except NotRunningException:
            log.debug("Ignoring mDNS service callback after Zeroconf stopped")
            return None

    def add_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        """Called when a new service is discovered."""
        info = self._service_info(zc, type_, name)
        if info and self._register_peer_from_info(info):
            self._notify_new_peer()

    def update_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        """Called when a service is updated."""
        info = self._service_info(zc, type_, name)
        if info:
            self._register_peer_from_info(info)

    def remove_service(self, zc: Zeroconf, type_: str, name: str) -> None:
        """Called when a service is removed.

        The record is matched by the name it was announced with, not by parsing
        that name: the desktop client puts the bucket in it, Android does not.
        """
        with self._pending_lock:
            cid = self._share_records.pop(name, None)
        if cid is None:
            log.debug(f"Ignoring goodbye of a record outside this share: {name}")
            return
        # Goodbye grace: Android NSD heartbeats re-announce as
        # unregister+register, so every interval broadcasts a goodbye even for
        # live slave<->slave peers (no WSS). A live WSS link is still an
        # immediate ignore; otherwise delay the removal so a following
        # add/update can cancel.
        if self._peer_manager.is_wss_connected(cid):
            log.debug(f"Ignoring goodbye for WSS-connected peer: {cid}")
            return
        self._schedule_goodbye(cid)
