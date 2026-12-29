# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""P2P WebSocket server, admission and slave CID registry."""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
from collections import Counter, deque
from collections.abc import Callable, Mapping
from concurrent.futures import Future
from pathlib import Path
from time import monotonic
from typing import Any, cast

from aiohttp import WSCloseCode, web
from hsync_common.constants import HEADER_CLIENT_ID
from hsync_common.device_name import is_valid_device_name
from hsync_common.ids import is_valid_cid
from hsync_common.net import normalize_peer_ip
from hsync_common.protocol.handshake import (
    PROTOCOL_VERSION_P2P,
    Capability,
    build_p2p_auth_failed,
    build_p2p_auth_ok,
    build_p2p_auth_required,
    build_p2p_hello,
    decode_capabilities,
)
from hsync_common.protocol.p2p import P2P_ADMISSION_RETRY_AFTER_S
from hsync_common.protocol.peer_download import (
    P2P_WIRE_INT_MAX,
    P2PInventoryAckFrame,
    build_p2p_inventory_ack,
    is_valid_serve_slots,
)
from hsync_common.text import compact_json_str, escape_loguru_markup
from loguru import logger as log

from hsync_client.config.constants import (
    WS_MAX_MESSAGE_BYTES,
    ActionLabel,
)
from hsync_client.p2p.admission import admission_key, auth_backoff
from hsync_client.p2p.inventory import (
    InventorySessionLimitError,
    P2PInventoryStore,
)
from hsync_client.p2p.peer_session import authority
from hsync_client.p2p.ws import runtime
from hsync_client.p2p.ws.events import _apply_slave_progress
from hsync_client.p2p.ws.handlers import P2PMasterFileEventHandler
from hsync_client.runtime.capabilities import local_capabilities
from hsync_client.runtime.known_devices import remember_device
from hsync_client.sync.watcher import WatcherManager
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.utils.cid import cid_suffix, describe_cid

# Realtime sessions open at once: in total, per caller, and without a group key.
WS_MAX_SESSIONS = 128
WS_MAX_SESSIONS_PER_CALLER = 8
WS_MAX_KEYLESS_SESSIONS = 32
# The one frame read from a caller nothing authenticates.
WS_HELLO_MAX_CHARS = 4096


def _inventory_rejection(payload: Mapping[str, object], reason: str) -> P2PInventoryAckFrame:
    """Build a safe rejection ACK when no writable inventory session exists."""
    raw_gen = payload.get("gen")
    raw_seq = payload.get("seq")
    gen = raw_gen if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else 0
    seq = raw_seq if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) else 0
    return build_p2p_inventory_ack(
        gen=max(0, min(gen, P2P_WIRE_INT_MAX)),
        seq=max(0, min(seq, P2P_WIRE_INT_MAX)),
        status="rejected",
        reason=reason,
    )


# =============================================================================
# Slave CID Registry (shared duplicate-identity guard: WSS + HTTP)
# =============================================================================


class SlaveCidRegistry:
    """Thread-safe registry of the slave CIDs currently admitted by this master.

    Shared by the WSS realtime channel and the HTTP transfer endpoints: the
    WSS server reserves/releases ``(cid, source IP)`` bindings as slaves
    connect and disconnect, while the HTTP write endpoints refuse requests
    whose ``cid`` equals the master's own or is bound to a *different* source
    address. A duplicated device identity — two live hosts presenting the same
    CID — would corrupt the causal vector-clock and tombstone authorship, so
    every admission and write point consults this registry.

    **Same-CID reconnects always replace the superseded binding**, whatever the
    source address, mirroring the central server's ``_register_client``: the
    device identity is stable across a network change, so a new source IP is a
    legitimate reconnect, not a clone. Keeping at most one live session per CID
    is what protects the causal authorship; an actual cloned ``HSYNC_DEVICE_DIR``
    manifests as repeated different-address takeovers, which
    :meth:`consume_suspicion` reports once per burst instead of locking the
    legitimate device out.
    """

    # A genuine network change is one different-address takeover; two cloned
    # devices flip the binding back and forth. This many takeovers by one CID
    # within the window is a clone, not a reconnect.
    TAKEOVER_WINDOW_S = 120.0
    TAKEOVER_THRESHOLD = 3

    def __init__(self, master_cid: str | None = None) -> None:
        self._master_cid = master_cid
        # cid -> (normalized source IP, websocket that reserved it)
        self._entries: dict[str, tuple[str, Any]] = {}
        self._lock = threading.Lock()
        # Dedup'd (cid, source IP) rejection signatures: mDNS heartbeats and
        # slave retries re-deliver the same conflict, the error is logged once.
        self._reported: set[str] = set()
        # cid -> timestamps of recent different-address takeovers; a burst (a
        # clone fighting the legitimate device) marks the cid as suspected.
        self._takeovers: dict[str, deque[float]] = {}
        self._suspected: set[str] = set()

    @staticmethod
    def normalize_ip(ip: str | None) -> str:
        """Normalize an address for comparison (IPv4-mapped IPv6 → dotted quad)."""
        if not ip:
            return ""
        if ip.startswith("::ffff:") and "." in ip:
            return ip.removeprefix("::ffff:")
        return ip

    @staticmethod
    def _is_loopback(address: str) -> bool:
        """Whether *address* names no host: every relayed peer arrives from loopback."""
        return address == "::1" or address.startswith("127.")

    def try_reserve(self, cid: str, peer_ip: str | None, websocket: Any) -> tuple[bool, Any | None]:
        """Atomically reserve *cid* for *websocket* arriving from *peer_ip*.

        Returns ``(allowed, stale_websocket)``. On success *stale_websocket* is
        the superseded connection of any same-CID reconnect (the caller must
        close it) or ``None``; only the master's own CID is refused. A different
        source address is a legitimate network change, not a clone, so the
        binding is replaced and the eviction recorded for thrash detection (unless
        one side came through a relay, whose loopback address names no host).
        """
        if self._master_cid and cid == self._master_cid:
            return False, None
        normalized = self.normalize_ip(peer_ip)
        now = monotonic()
        with self._lock:
            bound = self._entries.get(cid)
            stale = bound[1] if bound is not None else None
            if (
                bound is not None
                and bound[0] != normalized
                and not self._is_loopback(bound[0])
                and not self._is_loopback(normalized)
            ):
                recent = self._takeovers.setdefault(cid, deque())
                recent.append(now)
                while recent and now - recent[0] > self.TAKEOVER_WINDOW_S:
                    recent.popleft()
                if len(recent) >= self.TAKEOVER_THRESHOLD:
                    self._suspected.add(cid)
                    recent.clear()
            self._entries[cid] = (normalized, websocket)
            return True, stale

    def consume_suspicion(self, cid: str) -> bool:
        """Return True once when *cid* showed clone-like takeover thrash."""
        with self._lock:
            if cid in self._suspected:
                self._suspected.discard(cid)
                return True
            return False

    def websocket_for(self, cid: str) -> Any | None:
        """The live WebSocket bound to *cid*, or ``None`` when it is not connected."""
        with self._lock:
            entry = self._entries.get(cid)
        return entry[1] if entry is not None else None

    def release(self, cid: str, websocket: Any) -> bool:
        """Drop the *cid* binding, but only if it still belongs to *websocket*.

        Idempotent and safe to call from any teardown path: after a
        same-address replacement the superseded connection's release is a
        no-op, so it can never evict the newer binding.

        Returns:
            ``True`` when this *websocket* was still the current owner and the
            binding was removed, ``False`` otherwise (it was already replaced
            by a same-address reconnect). The caller uses this to decide
            whether to emit a liveness "disconnected" notification, so a
            superseded connection never clears a still-live CID's mark.
        """
        with self._lock:
            bound = self._entries.get(cid)
            if bound is not None and bound[1] is websocket:
                del self._entries[cid]
                self._takeovers.pop(cid, None)
                self._suspected.discard(cid)
                return True
            return False

    def request_conflict(self, cid: str, client_ip: str | None) -> bool:
        """Return True when an HTTP write from *client_ip* claiming *cid* is a
        duplicated device identity (the master's own CID, or a CID bound to a
        different source address)."""
        if not cid:
            return False
        if self._master_cid and cid == self._master_cid:
            return True
        normalized = self.normalize_ip(client_ip)
        with self._lock:
            bound = self._entries.get(cid)
            return bound is not None and bound[0] != normalized

    def should_report(self, cid: str, peer_ip: str | None) -> bool:
        """Return True once per ``(cid, source IP)`` duplicate-identity report."""
        signature = f"{cid}@{self.normalize_ip(peer_ip)}"
        with self._lock:
            if signature in self._reported:
                return False
            self._reported.add(signature)
            return True

    def clear(self) -> None:
        """Drop every binding (called when the WSS server stops)."""
        with self._lock:
            self._entries.clear()
            self._takeovers.clear()
            self._suspected.clear()

    def connected_cids(self) -> set[str]:
        """Snapshot of the currently-bound CIDs (for teardown notifications)."""
        with self._lock:
            return set(self._entries)


# =============================================================================
# WebSocket Server
# =============================================================================


class P2PWebSocketServer:
    """
    WebSocket server for P2P master mode.

    Broadcasts file system events to connected clients through the shared
    listener's event loop (see :meth:`set_loop`).
    """

    def __init__(
        self,
        port: int,
        master_cid: str | None = None,
        cid_registry: SlaveCidRegistry | None = None,
        inventory_store: P2PInventoryStore | None = None,
    ) -> None:
        """
        Initialize the WebSocket server.

        Args:
            port: The master's single HTTPS/WSS port (this control plane shares
                the :class:`P2PServer` listener; it opens no socket of its own).
            master_cid: This master's own CID. When set, a slave that declares
                this CID (a duplicated device identity) is refused instead of
                being admitted as a peer.
            cid_registry: Shared :class:`SlaveCidRegistry` (also consulted by
                the HTTP write endpoints). A private one is created when
                omitted, so standalone/test usage keeps working.
        """
        self._port = port
        self._cid_registry = (
            cid_registry if cid_registry is not None else SlaveCidRegistry(master_cid)
        )
        self._inventory_store = inventory_store
        self._clients: set[Any] = set()  # WebSocket connections
        self._open_sockets: Counter[str] = Counter()  # caller -> open sockets
        self._loop: asyncio.AbstractEventLoop | None = None
        self._running = False
        # Role gate for event pushes: a yielded master stops publishing the
        # instant its role is retired, before its clients are closed, so no
        # event can slip out during the yield window (ADR-0027). The epoch is
        # bumped on every gate close so a broadcast or handshake already in
        # flight observes the retirement.
        self._publishing = False
        self._publish_epoch = 0
        self._watcher: WatcherManager | None = None
        self._event_handler: P2PMasterFileEventHandler | None = None
        self._clients_lock = threading.Lock()
        # Devices that copy transfer sessions before their commit (ADR-0071).
        self._early_readers: set[str] = set()
        self._on_clients_changed: Callable[[int], None] | None = None
        self._on_peer_connection: Callable[[str, bool], None] | None = None
        self._on_peer_session: Callable[[str, bool, bool], None] | None = None
        self._on_local_change: Callable[[], None] | None = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Adopt the unified listener's event loop.

        The control plane runs as a route on the shared aiohttp listener; it
        publishes events through the listener's loop (``broadcast_sync`` from the
        watcher thread).
        """
        self._loop = loop

    def set_port(self, port: int) -> None:
        """Record the unified listener's actual bound port (``port=0`` resolved)."""
        self._port = port

    def set_inventory_store(self, store: P2PInventoryStore | None) -> None:
        """Install the master role's inventory store (or clear it on yield).

        The control plane is bound once for the process lifetime; a role change
        installs the store used to acknowledge slave inventory frames.
        """
        self._inventory_store = store

    @property
    def port(self) -> int:
        """The unified listener's port (HTTP and WebSocket share it)."""
        return self._port

    @property
    def running(self) -> bool:
        """Whether the master realtime channel (watcher) is active."""
        return self._running

    @property
    def connected_clients(self) -> int:
        """Number of WebSocket clients currently connected."""
        with self._clients_lock:
            return len(self._clients)

    def set_clients_changed_callback(self, callback: Callable[[int], None] | None) -> None:
        """Install (or clear) the callback invoked with the new client count.

        The callback fires from the asyncio loop thread on every connect and
        disconnect; it must be non-blocking (the master re-registers its mDNS
        record with the updated ``connected`` count).
        """
        self._on_clients_changed = callback

    def set_peer_session_callback(self, callback: Callable[[str, bool, bool], None] | None) -> None:
        """Install (or clear) the callback invoked as ``(cid, connected, publishes_index)``.

        Fires from the asyncio loop thread on every slave connect/disconnect and
        feeds the group-presence coordinator. ``publishes_index`` is false only
        for a peer that cannot publish an inventory at all; a peer whose
        publication was refused for quota/storage is still expected to publish.
        """
        self._on_peer_session = callback

    def set_peer_connection_callback(self, callback: Callable[[str, bool], None] | None) -> None:
        """Install (or clear) the callback invoked as ``(cid, connected)``.

        Fires from the asyncio loop thread on every slave connect/disconnect.
        ``connected`` is ``True`` after a slave CID is admitted and ``False``
        after it disconnects. The P2P handler uses it to feed the
        :class:`~hsync_client.p2p.peers.PeerManager`'s WebSocket-authoritative
        liveness signal, so an mDNS-quiescent but WSS-connected slave is never
        falsely expired.
        """
        self._on_peer_connection = callback

    def set_local_change_callback(self, callback: Callable[[], None] | None) -> None:
        """Install (or clear) the callback invoked after a served-share change.

        Fires from the watchdog thread for every local change the master serves
        (including the files a device uploads through the HTTP API) and before
        the broadcast-direction guard, because ``download-only`` suppresses the
        broadcast, never the local change. The serving role re-classifies from
        it, so an upload must refresh the reported status; the callback must be
        non-blocking.
        """
        self._on_local_change = callback

    def _notify_local_change(self) -> None:
        """Invoke the served-share change callback, if installed."""
        callback = self._on_local_change
        if callback is None:
            return
        try:
            callback()
        except Exception:
            log.exception("Local-change callback failed")

    def _notify_peer_connection(self, cid: str, connected: bool) -> None:
        """Invoke the per-CID connect/disconnect callback, if installed."""
        callback = self._on_peer_connection
        if callback is None:
            return
        callback(cid, connected)

    def _notify_clients_changed(self) -> None:
        """Invoke the count-change callback with the current client count."""
        callback = self._on_clients_changed
        if callback is None:
            return
        try:
            callback(self.connected_clients)
        except Exception:
            log.exception("Connected-clients callback failed")

    @staticmethod
    def _peer_ip(client_addr) -> str:
        """Extract and normalize the peer IP from a websocket remote address.

        A dual-stack listener reports IPv4 peers as ``::ffff:a.b.c.d``; the peer
        records and the ownership checks store one form, never two.
        """
        raw = client_addr[0] if isinstance(client_addr, tuple) else str(client_addr)
        return normalize_peer_ip(str(raw))

    @staticmethod
    def _resolve_serve_slots(
        value: object, capabilities: set[Capability]
    ) -> tuple[int | None, str | None]:
        """Validate a slave's capacity advertisement against its capability claim.

        Returns ``(serve_slots, rejection_reason)``. A node that serves peer
        downloads advertises a bounded capacity **and** the ``peer_download``
        capability (it is a source candidate); a node that does not serve
        advertises nothing and gets no publisher session at all.
        """
        if value is None:
            return None, None
        if not is_valid_serve_slots(value):
            return None, "invalid_serve_slots"
        if Capability.peer_download not in capabilities:
            return None, "serve_slots_without_peer_download"
        # The guard above is the proof: ``is_valid_serve_slots`` accepts only a
        # bounded int (bool included in its rejection set). ``cast`` states that
        # for the type checker, which does not propagate the TypeGuard from the
        # imported hsync-common module.
        return cast(int, value), None

    async def _admit_slave(
        self,
        client_cid: str,
        client_addr,
        websocket,
        *,
        authenticated: bool,
        label: str,
        publishes_index: bool,
        serve_slots: int | None,
    ) -> tuple[bool, str | None, str | None]:
        """Reserve the slave's CID and admit the connection, or reject it.

        A duplicated device identity — the master's own CID — is refused (with an
        ``auth_failed`` frame on the authenticated path) and the connection is
        closed. A same-CID reconnect from **any** source address replaces the
        superseded binding and the stale connection is closed, mirroring the
        central server's ``_register_client`` eviction: the device identity is
        stable across a network change, so a new address is a legitimate
        reconnect, not a clone. Repeated different-address takeovers are reported
        as a duplicate identity (a cloned ``HSYNC_DEVICE_DIR``) while the device
        is still admitted.

        ``label`` is the declared device name, remembered once the CID is reserved.

        ``publishes_index`` opens an inventory session regardless of whether the
        slave serves blocks, so the master can classify its share against every
        connected device. ``serve_slots`` is the advertised block-serving
        capacity (``None`` for an inventory-only publisher); a source candidate
        is built only from a session with a non-zero capacity (ADR-0030).

        Returns the admission result, inventory owner token, and any reason
        inventory publication is unavailable. On success the CID is already
        reserved before a superseded same-address socket is closed.
        """
        peer_ip = self._peer_ip(client_addr)
        allowed, stale_ws = self._cid_registry.try_reserve(client_cid, peer_ip, websocket)
        if not allowed:
            if self._cid_registry.should_report(client_cid, peer_ip):
                self._log_duplicate_identity(client_addr, client_cid)
            if authenticated:
                with contextlib.suppress(Exception):
                    await websocket.send_str(
                        compact_json_str(build_p2p_auth_failed(reason="cid_conflict"))
                    )
            await websocket.close()
            return False, None, None

        if self._cid_registry.consume_suspicion(client_cid):
            # A cloned identity flips the binding between addresses: surface the
            # duplicate on the master, but still admit this session (at most one
            # live per CID is kept, so causality is not corrupted).
            self._log_duplicate_identity(client_addr, client_cid, refused=False)

        await asyncio.to_thread(remember_device, client_cid, label)

        inventory_token: str | None = None
        inventory_rejection: str | None = None
        if publishes_index and self._inventory_store is not None:
            try:
                # Install the replacement owner before closing a superseded
                # same-address WSS. Its later teardown is then an old-owner no-op.
                # Off the event loop: the store is SQLite behind a lock shared
                # with the HTTP worker pool.
                inventory_token = await asyncio.to_thread(
                    self._inventory_store.begin_session,
                    client_cid,
                    serve_slots=serve_slots or 0,
                    remote_address=peer_ip,
                )
            except InventorySessionLimitError:
                inventory_rejection = "quota"
            except Exception:
                inventory_rejection = "storage"
                log.exception(f"Could not start P2P inventory session for {client_cid}")
        else:
            inventory_rejection = "unsupported"
        if stale_ws is not None and stale_ws is not websocket:
            log.info(
                f"Slave {client_cid} reconnected from {peer_ip}: closing superseded connection"
            )
            with contextlib.suppress(Exception):
                await stale_ws.close(code=4000, message=b"Replaced by a newer connection")
        return True, inventory_token, inventory_rejection

    def _log_duplicate_identity(
        self, client_addr, client_cid: str, *, refused: bool = True
    ) -> None:
        """Report a duplicated device identity, refused or only suspected."""
        outcome = (
            "is already in use (this master or another connected slave). Refusing the connection."
            if refused
            else "keeps moving between addresses: two devices may share this identity."
        )
        log.error(
            f"{ActionLabel.SECURITY} Duplicate device identity: slave at "
            f"{client_addr} presents CID {client_cid}, which {outcome}"
        )
        emit_event(
            UiEventName.duplicate_identity,
            peer_cid=client_cid,
            peer_address=self._peer_ip(client_addr),
            message=(
                "Duplicate device identity: a peer presents a CID already in use. "
                "Each machine must use its own HSYNC_DEVICE_DIR."
            ),
        )

    async def _release_failed_admission(
        self, client_cid: str, websocket: object, inventory_token: str | None
    ) -> None:
        """Release ownership when handshake setup fails after CID reservation."""
        if client_cid != "unknown":
            self._cid_registry.release(client_cid, websocket)
        if inventory_token is not None and self._inventory_store is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    self._inventory_store.end_session, client_cid, inventory_token
                )

    async def _recv_text(self, websocket: web.WebSocketResponse, timeout: float) -> str:
        """Await one text frame, or raise on timeout/close/non-text."""
        msg = await asyncio.wait_for(websocket.receive(), timeout=timeout)
        if msg.type is not web.WSMsgType.TEXT:
            raise ConnectionError(f"expected a text frame, got {msg.type!r}")
        return msg.data

    async def _reject_auth(
        self, websocket: web.WebSocketResponse, reason: str, message: str
    ) -> None:
        """End a handshake: warn once, send the failure frame, close the socket.

        Every rejection path must both tell the peer *why* and close; inlining
        the pair let a new refusal return while leaving the socket attached.
        """
        log.warning(message)
        await websocket.send_str(compact_json_str(build_p2p_auth_failed(reason=reason)))
        await websocket.close()

    async def _authenticate_websocket(
        self, websocket, client_addr: str, master_caps, session_cid: str | None
    ) -> tuple[bool, str, str | None, str | None]:
        """Run the greeting handshake of an authenticated socket (shared secret).

        The session credential of the upgrade was issued to *session_cid*, the
        only identity the frame may declare.

        Returns ``(admitted, client_cid, inventory_token, inventory_rejection)``.
        """
        await websocket.send_str(
            compact_json_str(build_p2p_auth_required(capabilities=master_caps))
        )
        client_cid = "unknown"
        inventory_token: str | None = None
        inventory_rejection: str | None = "unsupported"
        try:
            # Wait for auth message
            auth_msg = await self._recv_text(websocket, 10.0)
            auth_data = json.loads(auth_msg)
            declared_cid = auth_data.get("cid")
            if not isinstance(declared_cid, str) or not is_valid_cid(declared_cid):
                await self._reject_auth(
                    websocket,
                    "invalid_cid",
                    f"WebSocket auth rejected – invalid CID from {client_addr}: {declared_cid!r}",
                )
                return False, client_cid, None, None
            client_cid = declared_cid
            # Protocol is a hard gate inside the auth contract: a slave speaking a
            # different P2P protocol must never authenticate.
            if auth_data.get("protocol_version") != PROTOCOL_VERSION_P2P:
                await self._reject_auth(
                    websocket,
                    "protocol_incompatible",
                    f"WebSocket auth rejected – incompatible P2P protocol from "
                    f"{client_addr} (CID: {client_cid}): "
                    f"{auth_data.get('protocol_version')!r}",
                )
                return False, client_cid, None, None
            if auth_data.get("type") != "auth" or client_cid != session_cid:
                await self._reject_auth(
                    websocket,
                    "invalid_frame",
                    f"WebSocket auth failed from {client_addr} (CID: {client_cid})",
                )
                return False, "unknown", None, None
            label = auth_data.get("label")
            if not is_valid_device_name(label):
                await self._reject_auth(
                    websocket,
                    "invalid_label",
                    f"WebSocket auth rejected – invalid device name from {client_addr} "
                    f"(CID: {client_cid})",
                )
                return False, client_cid, None, None
            # Reserve the slave's CID before admitting the connection: a duplicated
            # device identity must never reach the causal model.
            slave_caps = decode_capabilities(auth_data.get("capabilities"))
            serve_slots, slot_rejection = self._resolve_serve_slots(
                auth_data.get("serve_slots"), slave_caps
            )
            if slot_rejection is not None:
                await self._reject_auth(
                    websocket,
                    slot_rejection,
                    f"WebSocket auth rejected – invalid capacity advertisement from "
                    f"{client_addr} (CID: {client_cid}): {slot_rejection}",
                )
                return False, client_cid, None, None
            admitted, inventory_token, inventory_rejection = await self._admit_slave(
                client_cid,
                client_addr,
                websocket,
                authenticated=True,
                label=label,
                publishes_index=Capability.publishes_index in slave_caps,
                serve_slots=serve_slots,
            )
            if not admitted:
                return False, client_cid, None, None
            with self._clients_lock:
                if Capability.early_download in slave_caps:
                    self._early_readers.add(client_cid)
                else:
                    self._early_readers.discard(client_cid)
            log.debug(
                f"WebSocket slave {client_cid} capabilities: "
                f"{sorted(c.value for c in slave_caps) or 'none'}"
            )
            await websocket.send_str(compact_json_str(build_p2p_auth_ok(capabilities=master_caps)))
            log.info(f"WebSocket client authenticated: {client_addr}{cid_suffix(client_cid)}")
            return True, client_cid, inventory_token, inventory_rejection
        except TimeoutError:
            await self._release_failed_admission(client_cid, websocket, inventory_token)
            await self._reject_auth(
                websocket,
                "timeout",
                f"WebSocket auth timeout from {client_addr} (CID: {client_cid})",
            )
            return False, client_cid, None, None
        except Exception as e:
            # The CID may already be reserved at this point (a failure after a
            # successful admission): release it so a retrying same-address slave is
            # not locked out. Idempotent.
            await self._release_failed_admission(client_cid, websocket, inventory_token)
            log.warning(f"WebSocket auth error from {client_addr} (CID: {client_cid}): {e}")
            await websocket.close()
            return False, client_cid, None, None

    async def _hello_websocket(
        self, websocket, client_addr: str, master_caps
    ) -> tuple[bool, str, str | None, str | None]:
        """Run the unauthenticated hello handshake (no shared secret).

        Returns ``(admitted, client_cid, inventory_token, inventory_rejection)``.
        """
        await websocket.send_str(compact_json_str(build_p2p_hello(capabilities=master_caps)))
        client_cid = "unknown"
        inventory_token: str | None = None
        try:
            hello_msg = await self._recv_text(websocket, 5.0)
            if len(hello_msg) > WS_HELLO_MAX_CHARS:
                raise ValueError("oversized hello frame")
            hello_data = json.loads(hello_msg)
            declared_cid = hello_data.get("cid")
            if not (
                hello_data.get("type") == "hello"
                and hello_data.get("protocol_version") == PROTOCOL_VERSION_P2P
                and isinstance(declared_cid, str)
                and is_valid_cid(declared_cid)
                and is_valid_device_name(hello_data.get("label"))
            ):
                log.warning(
                    f"WebSocket hello invalid from {client_addr}: "
                    f"type={hello_data.get('type')!r} cid={declared_cid!r} "
                    f"label={hello_data.get('label')!r} "
                    f"protocol={hello_data.get('protocol_version')!r}"
                )
                await websocket.close()
                return False, client_cid, None, None
            client_cid = declared_cid
            # Reserve the slave's CID before admitting the connection (no failed
            # frame exists on the unauthenticated hello path).
            slave_caps = decode_capabilities(hello_data.get("capabilities"))
            serve_slots, slot_rejection = self._resolve_serve_slots(
                hello_data.get("serve_slots"), slave_caps
            )
            if slot_rejection is not None:
                log.warning(f"WebSocket hello invalid from {client_addr}: {slot_rejection}")
                await websocket.close()
                return False, client_cid, None, None
            admitted, inventory_token, inventory_rejection = await self._admit_slave(
                client_cid,
                client_addr,
                websocket,
                authenticated=False,
                label=hello_data["label"],
                publishes_index=Capability.publishes_index in slave_caps,
                serve_slots=serve_slots,
            )
            if not admitted:
                return False, client_cid, None, None
            log.info(
                f"WebSocket client connected (no auth): {client_addr} "
                f"(CID: {describe_cid(client_cid)}, unauthenticated, capabilities: "
                f"{sorted(c.value for c in slave_caps) or 'none'})"
            )
            return True, client_cid, inventory_token, inventory_rejection
        except TimeoutError:
            await self._release_failed_admission(client_cid, websocket, inventory_token)
            log.warning(f"WebSocket hello timeout from {client_addr}")
            await websocket.close()
            return False, client_cid, None, None
        except Exception as e:
            await self._release_failed_admission(client_cid, websocket, inventory_token)
            log.warning(f"WebSocket hello error from {client_addr}: {e}")
            await websocket.close()
            return False, client_cid, None, None

    async def _serve_slave_messages(
        self,
        websocket,
        client_addr: str,
        client_cid: str,
        inventory_token: str | None,
        inventory_rejection: str | None,
    ) -> None:
        """Serve one admitted slave's message loop and release it on exit."""
        try:
            # Keep connection alive and handle incoming messages
            async for msg in websocket:
                if msg.type is web.WSMsgType.TEXT:
                    message: Any = msg.data
                elif msg.type is web.WSMsgType.BINARY:
                    message = msg.data
                else:
                    continue
                try:
                    payload = json.loads(message)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    log.warning(f"Invalid JSON from slave {client_cid}")
                    continue
                if isinstance(payload, Mapping) and payload.get("type") == "inventory":
                    if inventory_token is not None and self._inventory_store is not None:
                        # The inventory store is SQLite behind a re-entrant lock
                        # also taken by the HTTP worker pool; running it inline would
                        # stall this shared loop. Keep per-connection ordering by
                        # awaiting the result before the ACK is sent.
                        ack = await asyncio.to_thread(
                            self._inventory_store.apply_frame,
                            client_cid,
                            inventory_token,
                            payload,
                        )
                    else:
                        ack = _inventory_rejection(payload, inventory_rejection or "unsupported")
                    await websocket.send_str(compact_json_str(ack))
                    continue
                if isinstance(payload, Mapping) and _apply_slave_progress(
                    dict(payload), client_cid
                ):
                    continue
                log.debug(
                    f"Received from {client_addr} (CID: {client_cid}): "
                    f"{escape_loguru_markup(str(message))}"
                )
        except Exception as e:
            log.debug(f"WebSocket client {client_addr} (CID: {client_cid}) disconnected: {e}")
        finally:
            with self._clients_lock:
                self._clients.discard(websocket)
            if inventory_token is not None and self._inventory_store is not None:
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(
                        self._inventory_store.end_session, client_cid, inventory_token
                    )
            if client_cid != "unknown":
                # Only the current owner of the binding may clear the liveness mark:
                # a superseded connection must not emit "disconnected" for a CID the
                # replacement still holds.
                if self._cid_registry.release(client_cid, websocket):
                    with self._clients_lock:
                        self._early_readers.discard(client_cid)
                    self._notify_peer_connection(client_cid, False)
                    if self._on_peer_session is not None:
                        self._on_peer_session(
                            client_cid, False, inventory_rejection != "unsupported"
                        )
            self._notify_clients_changed()
            log.info(f"WebSocket client disconnected: {client_addr}{cid_suffix(client_cid)}")

    async def handle(self, request: web.Request) -> web.WebSocketResponse:
        """aiohttp route handler for one master WebSocket connection.

        With a group key the upgrade itself needs a session credential, so an
        unauthenticated caller never holds a socket. Sessions are bounded in
        total and per caller, and more tightly when there is no key.
        """
        caller = admission_key(normalize_peer_ip(request.remote or ""), request)
        keyed = bool(runtime.CONFIG.get("P2P_KEY"))
        wait = auth_backoff.retry_after(caller)
        token: str | None = None
        if keyed:
            cid = request.headers.get(HEADER_CLIENT_ID)
            if request.match_info.get("cid", cid) == cid:
                token = authority.authorize(request.headers.get("Authorization", ""), cid)
            if token is None:
                auth_backoff.fail(caller)
                log.warning(f"WebSocket upgrade refused without a session from {request.remote}")
                raise web.HTTPUnauthorized(text="Authentication required")
        elif wait > 0:
            raise web.HTTPTooManyRequests(
                text="Too many failed handshakes",
                headers={"Retry-After": str(max(1, int(wait)))},
            )
        limit = WS_MAX_SESSIONS if keyed else WS_MAX_KEYLESS_SESSIONS
        open_now = self._open_sockets
        if open_now.total() >= limit or open_now[caller] >= WS_MAX_SESSIONS_PER_CALLER:
            raise web.HTTPServiceUnavailable(
                text="Too many realtime sessions",
                headers={"Retry-After": str(P2P_ADMISSION_RETRY_AFTER_S)},
            )
        open_now[caller] += 1
        if token is not None:
            authority.hold(token)
        try:
            return await self._serve_socket(request, caller, token)
        finally:
            if token is not None:
                authority.release(token)
            open_now[caller] -= 1
            if not open_now[caller]:
                del open_now[caller]

    async def _serve_socket(
        self, request: web.Request, caller: str, token: str | None
    ) -> web.WebSocketResponse:
        """Greeting/auth/hello handshake and the inventory loop of one socket."""
        websocket = web.WebSocketResponse(heartbeat=30.0, max_msg_size=WS_MAX_MESSAGE_BYTES)
        await websocket.prepare(request)
        # Capture the publish epoch: a yield landing during the (awaited)
        # handshake retires the role, so the socket must not be registered.
        publish_epoch = self._publish_epoch
        client_addr = request.remote or ""
        client_cid = "unknown"
        inventory_token: str | None = None
        inventory_rejection: str | None = "unsupported"
        log.info(f"WebSocket client connected (pre-auth): {client_addr}")

        # Send greeting: tell the client whether authentication is required.
        # Both paths carry the P2P protocol version and this master's
        # capabilities (ADR-0024): the authenticated path's reply is the
        # capability source of truth; the hello path is at least consistent.
        master_caps = local_capabilities()
        if token is not None:
            (
                admitted,
                client_cid,
                inventory_token,
                inventory_rejection,
            ) = await self._authenticate_websocket(
                websocket, client_addr, master_caps, authority.session_cid(token)
            )
            if not admitted:
                return websocket
        else:
            # No shared secret: request the client's CID via a lightweight hello
            # handshake so the operator can distinguish peers in logs (the CID is
            # NOT authenticated).
            (
                admitted,
                client_cid,
                inventory_token,
                inventory_rejection,
            ) = await self._hello_websocket(websocket, client_addr, master_caps)
            if not admitted:
                auth_backoff.fail(caller)
                return websocket
            auth_backoff.succeed(caller)

        # A yield that raced this handshake must not admit the client: the epoch
        # moves on every role retirement (the gate close), and the socket is only
        # registered after the awaited handshake.
        if publish_epoch != self._publish_epoch:
            await self._release_failed_admission(client_cid, websocket, inventory_token)
            await websocket.close()
            return websocket

        # Add client to set (its CID is already reserved by _admit_slave)
        with self._clients_lock:
            self._clients.add(websocket)
        self._notify_clients_changed()
        if client_cid != "unknown":
            self._notify_peer_connection(client_cid, True)
            if self._on_peer_session is not None:
                self._on_peer_session(client_cid, True, inventory_rejection != "unsupported")
            from hsync_common.protocol.handshake import build_p2p_group_presence

            from hsync_client.p2p.presence import get_active

            coordinator = get_active()
            if coordinator is not None:
                with contextlib.suppress(Exception):
                    await websocket.send_str(
                        compact_json_str(
                            build_p2p_group_presence(coordinator.snapshot().to_payload())
                        )
                    )

            if client_cid in self._early_readers:
                from hsync_client.p2p.endpoints.streams import stream_reads

                for frame in stream_reads().open_frames(
                    str(runtime.CONFIG["LOCAL_BUCKET"]), client_cid
                ):
                    await self.send_to(client_cid, frame)

        await self._serve_slave_messages(
            websocket, client_addr, client_cid, inventory_token, inventory_rejection
        )
        return websocket

    async def broadcast(self, event_dict: Mapping[str, Any]) -> None:
        """Broadcast an event to all connected clients."""
        epoch = self._publish_epoch
        if not self._publishing or not self._clients:
            return

        message = compact_json_str(event_dict)
        origin_cid = event_dict.get("cid")
        origin_info = f" (origin: {origin_cid})" if origin_cid else ""
        log.debug(
            f"Broadcasting to {len(self._clients)} clients: {event_dict.get('name')}{origin_info}"
        )

        # Send to all clients, removing disconnected ones. The epoch is
        # re-checked before every send, so a retirement that lands mid-broadcast
        # stops the remaining pushes instead of delivering to a retired role.
        disconnected = set()
        with self._clients_lock:
            clients = list(self._clients)
        for client in clients:
            if epoch != self._publish_epoch:
                log.debug("Serving role retired mid-broadcast; stopping event push")
                return
            try:
                await client.send_str(message)
            except Exception:
                disconnected.add(client)

        if disconnected:
            with self._clients_lock:
                self._clients.difference_update(disconnected)

    def broadcast_sync(self, event_dict: Mapping[str, Any]) -> None:
        """Broadcast an event synchronously (from file watcher thread)."""
        if self._loop and self._running and self._publishing:
            asyncio.run_coroutine_threadsafe(self.broadcast(event_dict), self._loop)

    async def send_to(self, cid: str, event_dict: dict) -> None:
        """Send one frame to a single connected peer.

        Addressed by CID, so the bytes a master stored for one peer's upload
        reach that peer alone — a broadcast would tell every slave about a
        transfer it is not part of.
        """
        if not self._publishing:
            return
        websocket = self._cid_registry.websocket_for(cid)
        if websocket is None:
            return
        try:
            await websocket.send_str(compact_json_str(event_dict))
        except Exception:
            with self._clients_lock:
                self._clients.discard(websocket)

    def publish_session_frame(self, frame: dict[str, Any], origin_cid: str) -> None:
        """Send a transfer-session frame to the devices that read early.

        Called from any thread. *origin_cid* sends the file and is left out.
        """
        with self._clients_lock:
            readers = self._early_readers - {origin_cid}
        for cid in readers:
            self.send_to_sync(cid, frame)

    def has_early_reader(self, origin_cid: str) -> bool:
        """Whether a device other than *origin_cid* reads early."""
        with self._clients_lock:
            return bool(self._early_readers - {origin_cid})

    def send_to_sync(self, cid: str, event_dict: dict) -> None:
        """Send one frame to a single peer from a non-loop thread."""
        if self._loop and self._running and self._publishing:
            asyncio.run_coroutine_threadsafe(self.send_to(cid, event_dict), self._loop)

    def set_publishing(self, enabled: bool) -> None:
        """Gate event pushes on the current role.

        Called by the listener when the serving role is installed or retired: a
        yielded master must stop pushing events *before* its clients are closed,
        so nothing is delivered during the yield window (ADR-0027). Closing the
        gate bumps the epoch, which an in-flight broadcast or handshake checks.
        """
        if not enabled:
            self._publish_epoch += 1
        self._publishing = enabled

    def start(self, watch_path: str | None = None) -> None:
        """Start the master file watcher (the listener is the unified server).

        The WebSocket control plane opens no socket or thread of its own: the
        :class:`P2PServer` listener routes the canonical WebSocket path here,
        and this method only starts the filesystem watcher that broadcasts
        through the shared loop. ``set_loop`` must have been called first.
        """
        if self._running:
            log.warning("P2P WebSocket server already running")
            return
        if self._loop is None:
            raise RuntimeError("P2PWebSocketServer.set_loop() must be called before start()")

        self._running = True
        self._publishing = True
        from hsync_client.p2p.endpoints.streams import set_frame_sink, stream_reads
        from hsync_client.transfer.early_transfer import early_transfers

        set_frame_sink(self.publish_session_frame, self.has_early_reader)
        early_transfers().serve_local(stream_reads())

        if watch_path is None:
            watch_path = runtime.CONFIG["LOCAL_BUCKET"]

        # Ensure watch_path exists: watchdog raises FileNotFoundError otherwise.
        # This can happen when the bucket has been emptied or removed externally.
        if not Path(watch_path).exists():
            log.warning(f"Watch path '{watch_path}' does not exist, creating it")
            Path(watch_path).mkdir(parents=True, exist_ok=True)

        watcher = WatcherManager(watch_path)
        self._event_handler = P2PMasterFileEventHandler(self, watcher)
        watcher.start(self._event_handler)
        self._watcher = watcher
        log.info(f"File watcher started for: {watch_path}")

    def close_clients(self, code: int = WSCloseCode.OK) -> Future[None] | None:
        """Close every live control-plane client with *code*.

        A role change keeps the normal close; the process shutdown passes
        ``P2P_WS_CLOSE_GOING_AWAY`` (via ``_stop_p2p_serving``) so slaves drop
        this master at once.
        Scheduled on the shared listener loop; idempotent and safe when the
        control plane never served. The client set is validated/iterated on the
        loop (where it is mutated), never read cross-thread here. Returns the
        completion future so a caller can wait for the clients to be gone
        (``None`` when the listener loop is not attached).
        """
        if self._loop is None:
            return None
        return asyncio.run_coroutine_threadsafe(self._close_all_clients(code), self._loop)

    async def _close_all_clients(self, code: int) -> None:
        """Close all control-plane clients on the listener loop."""
        with self._clients_lock:
            clients = list(self._clients)
        for client in clients:
            with contextlib.suppress(Exception):
                await client.close(code=code)

    def stop(self) -> None:
        """Stop the master file watcher and drop every connected client."""
        if not self._running:
            return

        self._running = False
        self._publishing = False

        if self._watcher:
            self._watcher.stop()
            self._watcher = None
        from hsync_client.p2p.endpoints.streams import set_frame_sink
        from hsync_client.transfer.early_transfer import early_transfers

        early_transfers().serve_local(None)
        set_frame_sink(None)

        # Close all client connections on the shared listener loop
        self.close_clients()

        # Every admitted slave is gone: emit a disconnect for each so the
        # PeerManager clears its WebSocket liveness marks (the handlers' own
        # ``release`` is a no-op after ``clear()`` below, so it can no longer
        # drive the notification), then drop the duplicate-identity bindings so
        # a later re-admission (role regained) starts from a clean registry.
        for cid in self._cid_registry.connected_cids():
            self._notify_peer_connection(cid, False)
        self._cid_registry.clear()
        with self._clients_lock:
            self._early_readers.clear()

        log.info("P2P WebSocket server stopped")
