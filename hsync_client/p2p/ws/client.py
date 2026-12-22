# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""P2P WebSocket client connection, handshake and dispatch loop."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from time import monotonic
from typing import Any

from hsync_common.endpoint import build_url, format_authority
from hsync_common.protocol.handshake import (
    PROTOCOL_VERSION_P2P,
    Capability,
    build_p2p_auth,
    build_p2p_hello,
    decode_capabilities,
)
from hsync_common.protocol.p2p import P2P_WS_CLOSE_GOING_AWAY, p2p_ws_events_path
from hsync_common.protocol.peer_auth import derive_peer_token
from hsync_common.text import compact_json_str
from loguru import logger as log

from hsync_client.config.constants import (
    P2P_PEER_READ_CAP_DEFAULT,
    WS_MAX_MESSAGE_BYTES,
    ActionLabel,
)
from hsync_client.net.watch import NetworkSignature, get_network_monitor
from hsync_client.p2p.inventory import (
    NOOP_INVENTORY_OBSERVER,
    InventoryObserver,
)
from hsync_client.p2p.inventory_publisher import P2PInventoryPublisher
from hsync_client.p2p.peer_roles import serve_blocks
from hsync_client.p2p.sources import P2PSourceResolver
from hsync_client.p2p.ws import runtime
from hsync_client.p2p.ws.events import _apply_master_progress
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.p2p.ws.runtime import _ws_liveness_timeouts
from hsync_client.runtime.capabilities import adopt_remote_capabilities, local_capabilities
from hsync_client.runtime.pools import log_future_error
from hsync_client.sync.event_dispatch import EventDispatchContext
from hsync_client.sync.inbound_queue import InboundEventQueue
from hsync_client.sync.watcher import WatcherManager
from hsync_client.telemetry.events import UiEventName, emit_event, set_link_status

# One-shot guard for the slave-side ``cid_conflict`` UI event: the slave keeps
# retrying the rejected connection, but the operator must see a single
# notification rather than one per reconnect attempt.
_duplicate_identity_event_sent = False


class _NetworkCloseWaker:
    """Close the slave WebSocket the moment the local network changes.

    A WSS bound to an interface that no longer exists blackholes until the
    keepalive ping times out (tens of seconds), leaving the peer stuck
    "connected" with no events. The shared monitor's notification ends that
    dead window at once, so the caller returns to the rendezvous loop and
    re-establishes the link on the fresh interface. Subscribing in the
    constructor and unsubscribing in :meth:`close` keeps the callback from
    outliving the connection (the event loop is gone once it ends).
    """

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._event = asyncio.Event()
        self._monitor = get_network_monitor()
        self._monitor.subscribe(self._on_change)

    def _on_change(self, signature: NetworkSignature) -> None:
        """Wake the loop on any posture change (runs on the monitor thread)."""
        try:
            self._loop.call_soon_threadsafe(self._event.set)
        except RuntimeError:
            # The loop is already shutting down: nothing left to wake.
            return

    async def wait(self) -> None:
        """Block until the network posture changes."""
        await self._event.wait()

    def close(self) -> None:
        """Unsubscribe from the monitor (idempotent)."""
        self._monitor.unsubscribe(self._on_change)


async def _close_ws_when(
    websocket: Any, wait_for: Callable[[], Awaitable[None]], reason: str
) -> None:
    """Close *websocket* once *wait_for* resolves, logging *reason*.

    Runs as a background task for the connection's lifetime: the awaited
    condition resolves on an external notification (the network monitor, a
    master-endpoint change), then the socket is closed so the ``async for``
    loop ends and the caller re-enters the rendezvous loop.
    """
    await wait_for()
    log.info(reason)
    with contextlib.suppress(Exception):
        await websocket.close()


async def _close_ws_on_network_change(websocket: Any, waker: _NetworkCloseWaker) -> None:
    """Close *websocket* once the local network changes.

    The awaited :meth:`_NetworkCloseWaker.wait` resolves on the monitor thread's
    notification, so the caller re-enters the rendezvous loop and reconnects on
    the new interface.
    """
    await _close_ws_when(
        websocket,
        waker.wait,
        "Network changed; closing the master WebSocket to reconnect on the new interface",
    )


async def _close_ws_on_endpoint_change(websocket: Any, guard: Any) -> None:
    """Close *websocket* once the master's advertised endpoint changes.

    The slave pins the master's data-plane URL for the whole session, so a
    master that moved networks would keep being dialed at its stale address;
    closing here lets the caller re-select the endpoint (directly or through the
    relay) as soon as the fresh endpoint is known.
    """
    await _close_ws_when(
        websocket,
        guard.wait_async,
        "Master endpoint changed; closing the master WebSocket to re-select it",
    )


def _ws_ssl_context(use_https: bool, expected_fingerprint) -> Any:
    """Build the WSS SSL context (chain validation off; trust by pin, TOFU)."""
    if not use_https:
        return None
    from hsync_client.net.tls import create_fingerprint_ssl_context

    return create_fingerprint_ssl_context(str(expected_fingerprint or ""))


def _pin_peer_certificate(websocket, expected_fingerprint) -> bool:
    """Bind the certificate presented on the live WSS connection to the pin.

    Chain validation is disabled on the WSS context by design (the self-signed
    master certificate is trusted by pin, not by a CA), so this is what establishes
    trust. Returns False on mismatch (the caller drops the link).
    """
    if not expected_fingerprint:
        return True
    from hsync_client.net.tls import verify_peer_cert_fingerprint, websocket_ssl_object

    ssl_object = websocket_ssl_object(websocket)
    if not verify_peer_cert_fingerprint(ssl_object, str(expected_fingerprint)):
        log.error("Master WSS certificate fingerprint mismatch; refusing connection")
        return False
    return True


def _maybe_start_inventory_publisher(inventory_publisher, master_caps, websocket) -> None:
    """Start publishing the index only when both sides advertise the capability."""
    if (
        inventory_publisher is not None
        and Capability.index in master_caps
        and Capability.index in local_capabilities()
    ):
        inventory_publisher.start(websocket)


async def _ws_greeting_handshake(
    websocket,
    host: str,
    connect_started: float,
    serving_slots: int | None,
    source_resolver: P2PSourceResolver | None,
) -> tuple[bool, set[Capability]]:
    """Read the master greeting and run the auth/hello handshake.

    Returns ``(admitted, master_caps)``; ``admitted=False`` means the caller must
    drop the connection. The greeting carries the P2P protocol version and the
    master's capabilities (ADR-0024): a protocol mismatch is a hard fail and, on
    the authenticated path, the master's advertised set becomes the session's
    capability source of truth.
    """
    global _duplicate_identity_event_sent
    greeting = await asyncio.wait_for(websocket.recv(), timeout=10.0)
    log.info(f"WebSocket greeting received in {monotonic() - connect_started:.1f}s")
    greeting_data = json.loads(greeting)
    master_caps = decode_capabilities(greeting_data.get("capabilities"))
    if greeting_data.get("type") == "auth_required":
        # Protocol gate first: a greeting we do not speak must never proceed to
        # authentication.
        if greeting_data.get("protocol_version") != PROTOCOL_VERSION_P2P:
            log.error(
                "Master P2P protocol mismatch "
                f"({greeting_data.get('protocol_version')!r} vs "
                f"{PROTOCOL_VERSION_P2P}); refusing connection"
            )
            return False, master_caps
        p2p_key = runtime.CONFIG.get("P2P_KEY")
        if not p2p_key:
            log.error("WebSocket authentication failed – server requires P2P key")
            return False, master_caps
        master_fingerprint = runtime.CONFIG.get("MASTER_CERT_FINGERPRINT")
        if not master_fingerprint:
            log.error("WebSocket authentication refused – the master certificate is not pinned")
            return False, master_caps
        auth_msg = compact_json_str(
            build_p2p_auth(
                token=derive_peer_token(p2p_key, master_fingerprint),
                cid=runtime.CONFIG["CID"],
                capabilities=local_capabilities(),
                serve_slots=serving_slots,
            )
        )
        await websocket.send(auth_msg)
        response = await asyncio.wait_for(websocket.recv(), timeout=10.0)
        auth_result = json.loads(response)
        if auth_result.get("status") != "ok":
            reason = auth_result.get("reason") or "unknown"
            if reason == "cid_conflict":
                log.error(
                    f"{ActionLabel.SECURITY} Master refused this client: its device "
                    f"identity (CID {runtime.CONFIG['CID']}) is already in use by the master "
                    f"or another connected peer. This machine's device directory "
                    f"was likely copied from another machine; give each instance "
                    f"its own HSYNC_DEVICE_DIR."
                )
                if not _duplicate_identity_event_sent:
                    _duplicate_identity_event_sent = True
                    emit_event(
                        UiEventName.duplicate_identity,
                        peer_cid=runtime.CONFIG["CID"],
                        peer_address=host,
                        message=(
                            "This machine's device identity is already in use by the "
                            "master or another peer. Give each machine its own "
                            "HSYNC_DEVICE_DIR."
                        ),
                    )
            else:
                log.error(f"WebSocket authentication failed ({reason})")
            return False, master_caps
        master_caps = decode_capabilities(auth_result.get("capabilities"))
        adopt_remote_capabilities(master_caps)
        if source_resolver is not None:
            source_resolver.set_authenticated_master_capability(
                Capability.peer_download in master_caps
            )
        log.info("WebSocket authenticated with master")
        return True, master_caps
    if greeting_data.get("type") == "hello":
        # Lightweight hello handshake: the master has no P2P_KEY but still wants
        # our CID for log attribution; capabilities are exchanged for coherence,
        # not trusted (no shared secret).
        await websocket.send(
            compact_json_str(
                build_p2p_hello(
                    capabilities=local_capabilities(),
                    cid=runtime.CONFIG["CID"],
                    serve_slots=serving_slots,
                )
            )
        )
        log.info("WebSocket hello sent to master (no auth)")
        return True, master_caps
    log.error(f"Unexpected master greeting {greeting_data.get('type')!r}; refusing connection")
    return False, master_caps


async def _teardown_ws_client(
    *,
    network_waker,
    network_task,
    endpoint_task,
    resync_task,
    catchup_task,
    inventory_publisher,
    inbound,
    watcher,
    connected: bool,
) -> None:
    """Release every resource a WebSocket slave session started."""
    global _slave_event_handler
    # Drop the network-change watcher first: its callback must not fire for a
    # connection that is already tearing down.
    if network_waker is not None:
        network_waker.close()
    if network_task is not None:
        network_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await network_task
    if endpoint_task is not None:
        endpoint_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await endpoint_task
    # Stop the periodic resync task before tearing down the watcher. CancelledError
    # is a BaseException, so it must be suppressed explicitly.
    if resync_task is not None:
        resync_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await resync_task
    if catchup_task is not None:
        # A catch-up still comparing belongs to this link: it must not keep
        # transferring after it.
        catchup_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await catchup_task
    if inventory_publisher is not None:
        await inventory_publisher.stop()
    # Drain the pending inbound mutations before returning to the rendezvous loop:
    # the reconnect's full sync must not race writes still in flight.
    if inbound is not None:
        await inbound.drain()
    # Wait for pending client→master operations to complete before the full sync.
    if _slave_event_handler is not None:
        # Cancel any not-yet-fired on_created-deferred uploads first so they cannot
        # start new uploads during/after the wait.
        _slave_event_handler.cancel_all_create_timers()
        _slave_event_handler.wait_pending(timeout=30.0)
    watcher.stop()
    _slave_event_handler = None
    log.info("Client file watcher stopped")
    if connected:
        # The link dropped: report the same "waiting" state server mode uses for a
        # lost link (not "connecting", the pre-connection state).
        set_link_status("waiting")


@dataclass
class _PresenceStreamState:
    """Per-connection state carried across master frames."""

    authority_cid: str | None = None
    accepted_first_presence: bool = False


async def _dispatch_master_message(
    message: str | bytes,
    *,
    inventory_publisher: P2PInventoryPublisher | None,
    inbound: InboundEventQueue,
    state: _PresenceStreamState,
) -> None:
    """Route one master frame; malformed frames are logged and dropped."""
    try:
        event_data = json.loads(message)
        if isinstance(event_data, dict) and event_data.get("type") == "presence":
            from hsync_client.p2p.presence import get_active

            presence = event_data.get("presence")
            active = get_active()
            if active is not None and isinstance(presence, dict):
                try:
                    if state.authority_cid is None:
                        candidate = presence.get("authority_cid")
                        if isinstance(candidate, str):
                            state.authority_cid = candidate
                    if active.apply_snapshot(
                        presence,
                        expected_authority_cid=state.authority_cid,
                        accept_stint=not state.accepted_first_presence,
                    ):
                        state.accepted_first_presence = True
                        from hsync_client.p2p.handler import stop_presence_bootstrap

                        stop_presence_bootstrap(state.authority_cid)
                except ValueError:
                    log.warning("Ignored malformed group presence snapshot")
            return
        if inventory_publisher is not None and inventory_publisher.handle_ack(event_data):
            return
        if not isinstance(event_data, dict):
            log.warning("Invalid non-object event from master")
            return
        if _apply_master_progress(event_data):
            return
        await inbound.submit(event_data)
    except json.JSONDecodeError as e:
        log.warning(f"Invalid JSON from master: {e}")
    except Exception as e:
        log.error(f"Error handling event: {e}")


async def p2p_websocket_client(
    host: str,
    port: int,
    use_https: bool = False,
    inventory_publisher: P2PInventoryPublisher | None = None,
    source_resolver: P2PSourceResolver | None = None,
    endpoint_guard: Any = None,
) -> bool:
    """
    Connect to the P2P master's WebSocket server and handle events.

    This function runs until the connection is closed or an error occurs.
    Returns whether the master closed the session with
    ``P2P_WS_CLOSE_GOING_AWAY`` (its process is shutting down).
    Also starts a local file watcher to upload changes to the master
    (bidirectional sync).

    In WSS mode the master's certificate is pinned on the live connection: the
    certificate actually presented during the handshake is bound to the expected
    SHA-256 fingerprint (TOFU), and the connection is refused on mismatch.

    Args:
        host: Master's IP address or hostname.
        port: Master's unified HTTPS/WSS port (REST and WebSocket share it).
        use_https: Whether to use WSS instead of WS.
    """
    global _slave_event_handler
    import websockets

    from hsync_client.p2p.presence import GroupPresenceCoordinator, get_active, set_active

    coordinator = get_active()
    if coordinator is None or coordinator.role != "member":
        set_active(
            GroupPresenceCoordinator(
                self_cid=str(runtime.CONFIG.get("CID") or ""),
                role="member",
                log=log,
            )
        )

    protocol = "wss" if use_https else "ws"
    uri = build_url(
        protocol,
        host,
        port,
        p2p_ws_events_path(runtime.CONFIG["REMOTE_BUCKET"], runtime.CONFIG["CID"]),
    )

    # A node that serves peer downloads announces its capacity on the handshake:
    # the master records it with the publisher session and echoes it to
    # requesters, which use it as their per-seeder admission limit (ADR-0030).
    # An inventory-only publisher (no block serving) advertises nothing, but it
    # still opens the session so the master can classify its share.
    serves_blocks = serve_blocks()
    serving_slots = (
        int(runtime.CONFIG.get("P2P_PEER_READ_CAP", P2P_PEER_READ_CAP_DEFAULT))
        if serves_blocks
        else None
    )

    log.info(f"Connecting to master WebSocket: {uri}")

    # The master serves the REST data plane and the WebSocket control plane on
    # the SAME port (unified listener).
    http_port = port
    inventory_observer: InventoryObserver = inventory_publisher or NOOP_INVENTORY_OBSERVER
    _slave_event_handler = P2PSlaveFileEventHandler(
        host,
        http_port,
        use_https,
        inventory_observer=inventory_observer,
    )
    watch_path = runtime.CONFIG["LOCAL_BUCKET"]

    # Ensure watch_path exists: watchdog raises FileNotFoundError otherwise.
    # This can happen when the bucket has been emptied or removed externally.
    if not Path(watch_path).exists():
        log.warning(f"Watch path '{watch_path}' does not exist, creating it")
        Path(watch_path).mkdir(parents=True, exist_ok=True)

    watcher = WatcherManager(watch_path)
    watcher.start(_slave_event_handler)

    # Periodic full resync as a safety net against silently missed
    # file-system events (e.g. inotify queue overflow). The master is the
    # source of truth in P2P mode, so a full sync pulls back any drift.
    resync_task: asyncio.Task[None] | None = None
    if runtime.CONFIG.get("RESYNC"):
        resync_task = asyncio.create_task(
            _p2p_periodic_resync(inventory_publisher, source_resolver)
        )

    # Watches for a local network change so the link is re-established at once
    # instead of blackholing on the old interface (see ``_NetworkCloseWaker``).
    network_waker: _NetworkCloseWaker | None = None
    network_task: asyncio.Task[None] | None = None
    # Closes the link when the master's advertised endpoint changes, so the
    # caller re-selects it (see ``_close_ws_on_endpoint_change``).
    endpoint_task: asyncio.Task[None] | None = None

    # Set up SSL context for WSS. The self-signed master cert is trusted by
    # pinned fingerprint (TOFU), not by chain validation, so we accept any cert
    # at the handshake and verify the fingerprint on the live connection below.
    expected_fingerprint = runtime.CONFIG.get("MASTER_CERT_FINGERPRINT")
    ssl_context = _ws_ssl_context(use_https, expected_fingerprint)

    # Bound so the teardown path below can drain the inbound mutations even when
    # the connection failed before the dispatch context was built.
    ctx: EventDispatchContext | None = None
    inbound: InboundEventQueue | None = None
    # The one-shot reconcile that closes the window between the initial-sync
    # listing and this event stream (see the READY block below).
    catchup_task: asyncio.Task[None] | None = None
    # Tracks whether the slave→master link was established, so the teardown can
    # report the drop back to the UI (continuous mode reconnects afterwards).
    connected = False
    master_left = False
    # Handshake forensics: every step below is bounded by a fixed timeout, so the
    # elapsed time is what tells a slow (relayed) path from a refused one.
    connect_started = monotonic()

    try:
        ws_open_timeout, ws_ping_interval, ws_ping_timeout = _ws_liveness_timeouts()
        async with websockets.connect(
            uri,
            ssl=ssl_context,
            open_timeout=ws_open_timeout,
            ping_interval=ws_ping_interval,
            ping_timeout=ws_ping_timeout,
            close_timeout=5,
            max_size=WS_MAX_MESSAGE_BYTES,
        ) as websocket:
            # Pin the master's identity on this live WSS connection: bind the
            # certificate actually presented during the handshake to the pinned
            # fingerprint, refusing on mismatch. Chain validation is disabled on
            # the WSS context by design (the self-signed master certificate is
            # trusted by pin, not by a CA), so the check below is what
            # establishes trust.
            if use_https and not _pin_peer_certificate(websocket, expected_fingerprint):
                return False

            log.info("WebSocket connected to master")

            admitted, master_caps = await _ws_greeting_handshake(
                websocket,
                host,
                connect_started,
                serving_slots,
                source_resolver,
            )
            if not admitted:
                return False

            _maybe_start_inventory_publisher(inventory_publisher, master_caps, websocket)
            log.info(f"WebSocket handshake completed in {monotonic() - connect_started:.1f}s")
            log.info("Listening for events from master...")

            # Readiness threshold: the local watcher is running and the master
            # handshake is complete — the slave now reacts to events in both
            # directions.
            log.info(
                f"{ActionLabel.READY} Client ready for sync — watching "
                f"'{runtime.CONFIG['LOCAL_BUCKET']}', master at {format_authority(host, port)}"
            )

            # The slave is linked to the master and reacting to events: the link
            # status leaves "connecting".
            set_link_status("connected")
            connected = True

            # The initial sync listed the master before this socket was admitted,
            # so a change that landed in between is in neither: not in the
            # listing this slave compared, and not an event the socket could
            # carry. Close that window with one reconcile cycle now, instead of
            # waiting for the periodic safety net; it runs as a task, so the
            # reader keeps draining events while it compares (the engine runs
            # both concurrently, exactly as with ``periodic_resync``).
            log.info("Catch-up sync: reconciling changes made while the link was establishing")
            catchup_task = asyncio.create_task(
                _p2p_catchup_sync(inventory_publisher, source_resolver)
            )
            catchup_task.add_done_callback(partial(log_future_error, label="Catch-up sync failed"))

            # Re-establish the link the moment the local network changes: the
            # task closes this socket on the monitor's notification, so the
            # ``async for`` below ends and the caller reconnects on the fresh
            # interface instead of waiting for the keepalive ping to time out.
            network_waker = _NetworkCloseWaker(asyncio.get_running_loop())
            network_task = asyncio.create_task(
                _close_ws_on_network_change(websocket, network_waker)
            )
            # Re-select the master the moment its advertised endpoint changes: a
            # master that moved networks would otherwise be dialed at its stale
            # address for the whole session (see ``_close_ws_on_endpoint_change``).
            if endpoint_guard is not None:
                endpoint_task = asyncio.create_task(
                    _close_ws_on_endpoint_change(websocket, endpoint_guard)
                )

            # One dispatch context per connection: the inbound directory
            # dedup cache must persist across events (a per-event context
            # would reset the cache each time and the duplicate added/
            # modified burst a single mkdir broadcast produces could
            # never be suppressed).
            ctx = _build_p2p_dispatch_ctx(
                _slave_event_handler,
                inventory_observer,
                source_resolver,
            )
            inbound = InboundEventQueue(ctx)

            # Process incoming events
            presence_state = _PresenceStreamState()
            async for message in websocket:
                await _dispatch_master_message(
                    message,
                    inventory_publisher=inventory_publisher,
                    inbound=inbound,
                    state=presence_state,
                )
            master_left = websocket.close_code == P2P_WS_CLOSE_GOING_AWAY

    except asyncio.CancelledError:
        log.info("WebSocket connection cancelled")
        raise
    except websockets.exceptions.ConnectionClosedError as e:
        # The link dropped without a close handshake (the master crashed or the
        # network failed): an expected event that the failover path handles.
        log.warning(
            f"Connection to the master lost after {monotonic() - connect_started:.1f}s: {e}"
        )
    except Exception as e:
        log.error(f"WebSocket connection error after {monotonic() - connect_started:.1f}s: {e}")
    finally:
        await _teardown_ws_client(
            network_waker=network_waker,
            network_task=network_task,
            endpoint_task=endpoint_task,
            resync_task=resync_task,
            catchup_task=catchup_task,
            inventory_publisher=inventory_publisher,
            inbound=inbound,
            watcher=watcher,
            connected=connected,
        )
    return master_left


async def _p2p_periodic_resync(
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """Periodic full resync for the P2P slave (safety net for missed events)."""
    from hsync_client.sync.cycle import periodic_resync

    await periodic_resync(
        p2p_mode=True,
        inventory_observer=inventory_observer,
        source_resolver=source_resolver,
    )


async def _p2p_catchup_sync(
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """One reconcile cycle right after the event channel is admitted.

    The initial sync compares the master's listing from *before* this socket
    existed: a change made in between is neither in that listing nor carried by
    an event, so it would wait for the periodic safety net. This pass runs the
    same cycle the net does, once per link. It yields to a cycle already in
    progress (the flag is advisory): two concurrent cycles would fight over the
    same paths.
    """
    from hsync_client.sync.cycle import sync
    from hsync_client.sync.cycle_state import is_sync_cycle_active

    if is_sync_cycle_active():
        log.debug("Catch-up sync skipped: a sync cycle is already running")
        return
    await sync(
        p2p_mode=True,
        inventory_observer=inventory_observer,
        source_resolver=source_resolver,
    )


def _build_p2p_dispatch_ctx(
    slave_handler: P2PSlaveFileEventHandler | None,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    source_resolver: P2PSourceResolver | None = None,
) -> EventDispatchContext:
    """Build the P2P slave's inbound event dispatch context.

    A P2P-specific :class:`EventDispatchContext` with echo suppression via
    ``slave_handler.mark_receiving``/``unmark_receiving``, no symlink
    materialisation and no rename-source recovery. One context is built
    per WebSocket connection: the ``dir_dedup`` cache (default factory)
    must survive across events, otherwise every event starts with an empty
    cache and the duplicate added/modified burst a single directory
    broadcast produces is re-logged as a fresh change. Scheduling and
    concurrency of the applied events belong to the connection's
    :class:`InboundEventQueue`, not to this context.
    """
    return EventDispatchContext(
        mark_receiving=slave_handler.mark_receiving if slave_handler else None,
        unmark_receiving=slave_handler.unmark_receiving if slave_handler else None,
        record_inbound_rename=(slave_handler.record_inbound_rename if slave_handler else None),
        record_inbound_delete=(slave_handler.record_inbound_delete if slave_handler else None),
        record_inbound_dir=(slave_handler.record_inbound_dir_created if slave_handler else None),
        record_inbound_dir_mode=(slave_handler.record_inbound_dir_mode if slave_handler else None),
        settle_inbound_dir=(slave_handler.settle_inbound_dir if slave_handler else None),
        recover_on_missing_rename_src=False,
        inventory_observer=inventory_observer,
        source_resolver=source_resolver,
    )


# Global client event handler for marking files as receiving
_slave_event_handler: P2PSlaveFileEventHandler | None = None
