# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
P2P Mode Handler for HSYNC Client.

This module handles P2P synchronization including peer rendezvous,
master election, and WebSocket communication.
"""

import os
import socket
import threading
import time
from dataclasses import dataclass
from functools import partial
from time import monotonic
from typing import TYPE_CHECKING, Any

from hsync_common.endpoint import format_authority
from hsync_common.exit_codes import ExitCode, exit_code_for_result
from hsync_common.protocol.p2p import P2P_WS_CLOSE_GOING_AWAY
from hsync_common.protocol.peer_auth import P2P_AUTH_NONCE_TTL_S
from hsync_common.protocol.rest import http_to_ws, rest_buckets_url
from hsync_common.protocol.tls_trust import DEFAULT_SELF_SIGNED_POLICY

from hsync_client.config.constants import (
    HEARTBEAT_INTERVAL,
    HTTP_TIMEOUT_DEFAULT,
    MASTER_CLAIM_SETTLE_S,
    MASTER_REFUSAL_PROBE_TIMEOUT_S,
    RENDEZVOUS_DEFAULT_PORT,
    WATCHER_START_RETRY_DELAY_S,
    ActionLabel,
)
from hsync_client.config.model import CONFIG, set_config
from hsync_client.p2p.endpoints.core import P2PServerMode
from hsync_client.p2p.inventory import P2PInventoryStore
from hsync_client.p2p.inventory_publisher import (
    P2PInventoryPublisher,
)
from hsync_client.p2p.master_channel import _MasterChannel, _p2p_status
from hsync_client.p2p.master_maintenance import start_master_maintenance
from hsync_client.p2p.master_status import NO_DEVICE_MESSAGE
from hsync_client.p2p.peer_models import server_url
from hsync_client.p2p.peer_probe import PeerProver
from hsync_client.p2p.peer_roles import fetch_from_peers, serve_blocks
from hsync_client.p2p.peer_session import (
    UNPROVEN_DEVICE_MESSAGE,
    PeerAuthError,
    authority,
    bearer,
    challenge_peer,
    open_session,
)
from hsync_client.p2p.rendezvous.base import (
    RendezvousPlan,
    build_rendezvous_plan,
)
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.serving import (
    _apply_relay_transfer_tuning,
    _master_claim_settled,
    _master_endpoint_reachable,
    _refresh_p2p_network_tuning,
    _restore_relay_transfer_tuning,
    _start_slave_inventory,
    _stop_p2p_serving,
    _stop_slave_inventory,
)
from hsync_client.p2p.sources import P2PSourceResolver, P2PSourceService
from hsync_client.p2p.transport.master_connect import (
    _clear_direct_warning,
    _close_direct_tunnel,
    _close_relay_dialer,
    _direct_master_endpoint,
    _evaluate_master_pin,
    _MasterEndpointGuard,
    _note_master_unreachable,
    _punch_known_peers,
    _relay_master_endpoint,
    _reset_master_unreachable,
    _select_master_endpoint,
    _start_master_direct,
    _start_master_relay,
    probe_peer,
)
from hsync_client.p2p.ws.client import p2p_websocket_client
from hsync_client.p2p.ws.server import P2PWebSocketServer, SlaveCidRegistry
from hsync_client.runtime.asyncio_utils import is_event_loop_teardown_error
from hsync_client.runtime.errors import (
    AuthenticationError,
    NetworkError,
    ServerError,
    WatcherStartError,
)
from hsync_client.sync.cycle import SyncCycleResult, sync
from hsync_client.sync.cycle_state import log_initial_sync_start
from hsync_client.sync.preview import _run_preview, _run_stdin_wait, _with_stdin_commands
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
    emit_warning_cleared,
    note_condition_standing,
    set_link_status,
)
from hsync_client.utils.http import (
    get_http_session,
    get_ssl_verify,
    http_connect_timeout,
    request_headers,
)

if TYPE_CHECKING:
    from hsync_client.config.model import HsyncConfig


# Seconds to wait before warning that no master has been elected (e.g. when every
# peer in the group is configured with --never-master). Emitted as a parsable
# ``[NO MASTER]`` warning so front-ends (desktop UI) can surface a notification.
NO_MASTER_WARNING_TIMEOUT = 60.0

# A session that ended because its transport died must not wait out a full
# rendezvous heartbeat before retrying: the link is already known to be gone and
# the peer facts are in hand. Only a session that had been healthy for a while
# qualifies — one that dies immediately is flapping, and the heartbeat wait is the
# throttle that keeps a full initial sync from running in a loop.
RETRY_IMMEDIATE_MIN_SESSION_S = 10.0
_retry_immediately = False

# Message carried by the ``no_peers`` event when a p2p one-shot aborts because no
# peer was discovered (exit code ``P2P_NO_PEER``).
NO_PEERS_MESSAGE = NO_DEVICE_MESSAGE
# Same event and exit code, when a primary was found but never started serving.
MASTER_NOT_READY_MESSAGE = "The primary device was found but did not become ready in time"

# Data relay over the rendezvous: the serving role owns one acceptor (a listener
# control stream plus one bridged stream per requester) and the requesting role
# owns at most one dialer (a tunnel to the elected master). Both are process-wide
# because the rendezvous loop re-enters the role functions every second and the
# tunnel must outlive that call.
# The relay state and the per-candidate probe budget now live in
# ``p2p_master_connect`` (the slave connection policy).


# Upper bound on how long the rendezvous plan may delay the master's [READY]
# while it waits for the endpoint publication (second register). UPnP is
# best-effort, so publication happens even when no mapping could be created;
# the bound only guards a wedged lease loop.
READINESS_ENDPOINT_TIMEOUT_S = 10.0


def _start_peer_verification(
    config: "HsyncConfig", p2p_sync: RendezvousPlan, peer_manager
) -> PeerProver | None:
    """Answer authenticating peers and, with a group key, verify candidates."""
    authority.set_state_provider(peer_manager.local_election_state)
    if not config["P2P_KEY"]:
        return None
    prover = PeerProver(peer_manager, partial(probe_peer, p2p_sync, config))
    peer_manager.set_proof_requester(prover.request)
    return prover


def _stop_peer_verification(prover: PeerProver | None, peer_manager) -> None:
    if prover is not None:
        peer_manager.set_proof_requester(None)
        prover.close()
    authority.set_state_provider(None)


def run_p2p_mode(config: "HsyncConfig", log: Any) -> int:
    """
    Handle P2P mode synchronization.

    This function orchestrates peer rendezvous, master election,
    and either runs as master or connects to a master peer.

    Args:
        config: The hsync configuration dictionary.
        log: Logger instance for messages.

    Returns:
        The process exit code for the run: a completed one-shot slave
        sync maps its verdict through the documented code table, no
        discovered peer yields P2P_NO_PEER, and an interrupted run
        yields OK.
    """
    log.info("P2P mode enabled")

    # Clock offset (ADR-0023 / ADR-0055): the probe starts with the role. A
    # master installs its local basis (and probes an explicit SNTP source as an
    # opt-in upgrade) as soon as it serves; a slave measures the authority and
    # falls back to explicit SNTP only when no authority answers. Probing here,
    # before the election, would turn an optional SNTP failure into a warning
    # even though the group is about to have a usable basis.

    one_shot = config.get("ONE_SHOT", False)
    if not one_shot:
        log.info("Continuous mode enabled - will wait indefinitely for peers")

    rendezvous_timeout = config["PEER_RENDEZVOUS_TIMEOUT"]
    wait_indefinitely_for_peer = rendezvous_timeout == 0
    # The effective heartbeat (env-overridable) sets the rendezvous poll cadence,
    # so staleness is re-evaluated at least once per announce cycle.
    heartbeat = config.get("HEARTBEAT_INTERVAL") or HEARTBEAT_INTERVAL
    rendezvous_wait = heartbeat if wait_indefinitely_for_peer else rendezvous_timeout
    if wait_indefinitely_for_peer and one_shot:
        log.info("Rendezvous timeout disabled - waiting indefinitely for the first P2P peer/master")

    from hsync_client.runtime.identity import load_or_create_device_identity

    # Reuses the device identity resolved at startup (cached): the keypair
    # presented to peers always belongs to this installation's device.
    cert_info = load_or_create_device_identity().cert_info
    log.info(f"Certificate fingerprint: {cert_info.fingerprint[:32]}...")

    # One shared duplicate-identity registry for both serving channels (HTTP
    # write endpoints and WSS admissions): a clone refused on one is refused on
    # the other too. It persists for the process lifetime and across mastership
    # changes (the WSS stop clears the bindings).
    cid_registry = SlaveCidRegistry(master_cid=config["CID"])

    # The serving stack is bound ONCE for the process lifetime: the unified
    # HTTPS/WSS listener reserves the port before rendezvous starts, so the
    # advertised port is the real bound one (no probe/release race). The role
    # (master / read-only seeder / off) is a context swapped in place.
    p2p_ws_server = P2PWebSocketServer(
        port=config["P2P_LISTEN_PORT"] or 0,
        master_cid=config["CID"],
        cid_registry=cid_registry,
    )
    p2p_server = P2PServer(
        port=config["P2P_LISTEN_PORT"],
        use_https=True,
        cert_file=cert_info.cert_file,
        key_file=cert_info.key_file,
        cid_guard=cid_registry,
        websocket_server=p2p_ws_server,
    )
    p2p_server.start()
    p2p_server.stop_serving()

    # The rendezvous plan (mDNS or mDNS + discovery servers) is selected in one
    # place; the core only ever sees the RendezvousPlan surface and never branches
    # on the plan. Rendezvous advertises the already-bound serving port.
    p2p_sync = build_rendezvous_plan(
        config, cert_fingerprint=cert_info.fingerprint, port=p2p_server.port
    )
    endpoints = tuple(config.get("RENDEZVOUS_SERVER_ENDPOINTS") or ())
    mdns_enabled = bool(config.get("MDNS_ENABLED", True))
    _log_discovery_plan(config, endpoints, mdns_enabled, log)
    if config["P2P_NEVER_MASTER"]:
        log.info("Never-master mode enabled - this client will always remain a client/slave")
    peer_manager = p2p_sync.start(register_service=True)
    prover = _start_peer_verification(config, p2p_sync, peer_manager)

    state = _P2PLoopState(p2p_server=p2p_server, p2p_ws_server=p2p_ws_server)
    rendezvous_deadline = (
        time.monotonic() + rendezvous_timeout
        if one_shot and not wait_indefinitely_for_peer
        else None
    )

    # Per-(kind, cid) dedupe of the trust refusal blocks/events: the rendezvous
    # loop retries continuously, so a repeating refusal must not spam the log or
    # the front-end.
    notified: dict[tuple[str, str], str] = {}

    try:
        while True:
            # Wait for peer rendezvous, then expire peers whose heartbeats stopped
            # and re-elect if the master vanished (the periodic sweep bounds
            # failover detection to ``peer_timeout`` even when no further mDNS
            # event arrives — e.g. a two-node group whose master died).
            _wait_for_rendezvous(peer_manager, p2p_sync, rendezvous_wait, rendezvous_deadline)

            action, gate_exit = _rendezvous_loop_gate(
                peer_manager, p2p_sync, rendezvous_deadline, log
            )
            if action == "continue":
                continue
            if action == "return":
                return gate_exit

            if peer_manager.is_master():
                if not _serve_master_stint(
                    state,
                    config=config,
                    log=log,
                    p2p_sync=p2p_sync,
                    peer_manager=peer_manager,
                    cid_registry=cid_registry,
                ):
                    state.last_exit = int(ExitCode.FATAL)
                    break
            else:
                should_continue, exit_code = _serve_slave_stint(
                    state,
                    config=config,
                    log=log,
                    p2p_sync=p2p_sync,
                    peer_manager=peer_manager,
                    one_shot=one_shot,
                    wait_indefinitely_for_peer=wait_indefinitely_for_peer,
                    notified=notified,
                )
                state.last_exit = exit_code
                if not should_continue:
                    break

    except KeyboardInterrupt:
        log.info("Shutting down P2P mode...")
    except RuntimeError as exc:
        # An interrupted shutdown: the stop signal (SIGTERM -> KeyboardInterrupt)
        # lands while asyncio is tearing the loop down, which asyncio reports as
        # "This event loop is already running" / "Cannot close a running event
        # loop". That is the tail of a clean stop, not a failure: log the stop
        # and let the ``finally`` release the servers. Any other RuntimeError is
        # a real defect and keeps propagating.
        if not is_event_loop_teardown_error(exc):
            raise
        log.info("Shutting down P2P mode...")
    finally:
        _stop_peer_verification(prover, peer_manager)
        if state.master_channel is not None:
            state.master_channel.close()
        # The process is leaving: tell the slaves, so they elect the successor
        # without waiting out the heartbeat window.
        _stop_p2p_serving(state.p2p_ws_server, state.p2p_server, close_code=P2P_WS_CLOSE_GOING_AWAY)
        _close_direct_tunnel()
        _close_relay_dialer()
        _stop_slave_inventory(
            p2p_sync,
            state.inventory_publisher,
            serving=state.seeder_attempted and serve_blocks(config),
        )
        state.p2p_server.stop()
        p2p_sync.stop()

    return state.last_exit


@dataclass
class _P2PLoopState:
    """Mutable state threaded through the P2P rendezvous loop."""

    p2p_server: P2PServer
    p2p_ws_server: P2PWebSocketServer
    master_serving: bool = False
    seeder_attempted: bool = False
    inventory_publisher: P2PInventoryPublisher | None = None
    master_channel: _MasterChannel | None = None
    last_exit: int = int(ExitCode.OK)
    # Track how long the group has been without an elected master so we can warn
    # once after NO_MASTER_WARNING_TIMEOUT (when every peer is never-master).
    no_master_since: float | None = None
    no_master_warned: bool = False


def _wire_master_ws_callbacks(p2p_ws_server: P2PWebSocketServer, coordinator) -> None:
    """Wire WebSocket sessions into the authoritative group-presence roster."""

    def on_clients_changed(count: int) -> None:
        # "connected" means an active peer link: a lone serving master is
        # "waiting" for a device to connect.
        set_link_status(_p2p_status(count))

    def on_peer_session(cid: str, connected: bool, publishes_index: bool) -> None:
        coordinator.note_session(cid, connected, publishes_index=publishes_index)

    p2p_ws_server.set_clients_changed_callback(on_clients_changed)
    p2p_ws_server.set_peer_session_callback(on_peer_session)
    initial_count = p2p_ws_server.connected_clients
    set_link_status(_p2p_status(initial_count if isinstance(initial_count, int) else 0))


def _retire_master_channel(state: _P2PLoopState, log) -> bool:
    """Drain the serving classification before a role change proceeds.

    The status worker emits ``status_pass_*`` from its own thread; a pass that
    outlives the yield would land inside the requester's preview and reset the
    front-end's comparison counters, losing a deletion from the confirmation
    (the event pairs share one state and carry no id). The caller retires the
    serving role first — readiness is already revoked — then waits here.
    ``False`` means the worker did not stop within its bound: fail closed rather
    than let requester work start over a live producer. The channel is
    single-use, so a later stint creates a fresh one.
    """
    channel = state.master_channel
    if channel is None:
        return True
    if not channel.retire():
        log.error(
            "The serving classification did not stop in time; refusing to switch "
            "role while its status pass could overwrite the requester's plan."
        )
        return False
    state.master_channel = None
    return True


def _handle_mastership_yield(
    state: _P2PLoopState, p2p_sync: RendezvousPlan, peer_manager, log
) -> bool:
    """Retire the serving role after losing mastership (ADR-0027 leadership lease).

    Serving stops and readiness is revoked before the drain, so the protocol's
    prompt yield is never delayed by a local classification. Returns ``False``
    when the status worker could not be drained: the caller must not enter the
    requester role.
    """
    _stop_p2p_serving(state.p2p_ws_server, state.p2p_server)
    state.master_serving = False
    state.inventory_publisher = None
    p2p_sync.set_connected_clients_provider(None)
    state.p2p_ws_server.set_clients_changed_callback(None)
    p2p_sync.update_server_not_ready()
    # Back to the rendezvous loop: the link status drops to "connecting" until the
    # new master link is established. Show it before the drain so the prompt
    # serving withdrawal is visible even when a classification is still ending.
    set_link_status("connecting")
    log.warning(
        f"{ActionLabel.MASTER_YIELD} this client yielded mastership; "
        f"the deterministic election picked "
        f"{peer_manager.get_master_cid() or 'no eligible peer'}."
    )
    return _retire_master_channel(state, log)


def _serve_master_stint(
    state: _P2PLoopState,
    *,
    config: "HsyncConfig",
    log,
    p2p_sync: RendezvousPlan,
    peer_manager,
    cid_registry: SlaveCidRegistry | None,
) -> bool:
    """Serve one master stint; return ``False`` when the loop must stop."""
    state.no_master_since = None
    state.no_master_warned = False
    # Readiness is withdrawn only if the slave role announced it: this runs on
    # every master-loop iteration, and an unconditional withdrawal republished
    # the mDNS record each time.
    _stop_slave_inventory(
        p2p_sync,
        state.inventory_publisher,
        serving=state.seeder_attempted and serve_blocks(config),
    )
    state.inventory_publisher = None
    state.seeder_attempted = False

    state.p2p_server, state.p2p_ws_server = _run_as_master(
        config=config,
        log=log,
        p2p_sync=p2p_sync,
        p2p_server=state.p2p_server,
        p2p_ws_server=state.p2p_ws_server,
        cid_registry=cid_registry,
    )
    # A watcher-failure return leaves the control plane not running: the flag must
    # reflect whether the master is actually serving.
    state.master_serving = state.p2p_ws_server.running
    # The serving role answers the front-end's PREVIEW/SYNC through its own
    # channel and re-classifies whenever a device publishes a new inventory.
    # No control plane and no mastership mean no status pass either: retire any
    # channel a previous stint left instead of starting a producer that cannot
    # serve or has already lost the lease.
    if state.master_serving and peer_manager.is_master():
        if state.master_channel is None:
            state.master_channel = _MasterChannel(
                state.p2p_server, state.p2p_ws_server, peer_manager, log
            )
        state.master_channel.start()
    elif not _retire_master_channel(state, log):
        return False
    # The lease may have changed while the server was starting: yield it.
    if not peer_manager.is_master():
        return _handle_mastership_yield(state, p2p_sync, peer_manager, log)
    return True


def _warn_no_master(state: _P2PLoopState, peer_manager, log) -> None:
    """Warn once when no master has been elected for a while (and retract it).

    Two causes reach the same state with different remedies, so the event carries
    which one it is: ``no_peers`` (no other device is running) or ``no_eligible``
    (devices are there but none may serve). A single "all peers may be
    never-master" sentence described the second cause only.
    """
    if peer_manager.get_master_cid() is None:
        now = time.time()
        if state.no_master_since is None:
            state.no_master_since = now
        elif not state.no_master_warned and (
            now - state.no_master_since >= NO_MASTER_WARNING_TIMEOUT
        ):
            elapsed = int(now - state.no_master_since)
            # An alive peer that is not this node means the group exists and only
            # the role is refused: this node would be master otherwise.
            reason = "no_eligible" if peer_manager.get_alive_peers() else "no_peers"
            if reason == "no_eligible":
                log.warning(
                    f"{ActionLabel.NO_MASTER} No master elected after {elapsed}s. All "
                    "discovered peers may be configured with --never-master or --subdir; no node "
                    "will serve files and synchronization cannot proceed."
                )
            else:
                log.warning(
                    f"{ActionLabel.NO_MASTER} No master elected after {elapsed}s: no "
                    "other device was found. Start the hsync client on the other device "
                    "with the same shared password."
                )
            emit_event(UiEventName.no_master, elapsed=elapsed, reason=reason)
            # The condition is standing: its retraction must be publishable.
            note_condition_standing("master")
            state.no_master_warned = True
    else:
        state.no_master_since = None
        if state.no_master_warned:
            # The group has a primary again: retract the warning so a front-end
            # never reports a condition that is gone.
            emit_warning_cleared("master")
        state.no_master_warned = False


def _serve_slave_stint(
    state: _P2PLoopState,
    *,
    config: "HsyncConfig",
    log,
    p2p_sync: RendezvousPlan,
    peer_manager,
    one_shot: bool,
    wait_indefinitely_for_peer: bool,
    notified: dict[tuple[str, str], str],
) -> tuple[bool, int]:
    """Act as a requester for one iteration; return ``(continue_loop, exit_code)``."""
    # Retire any serving role before acting as a requester. The process-wide
    # listener stays bound and is reconfigured.
    if state.master_serving:
        _stop_p2p_serving(state.p2p_ws_server, state.p2p_server)
        state.master_serving = False
        p2p_sync.set_connected_clients_provider(None)
        p2p_sync.update_server_not_ready()
        set_link_status("connecting")
    # Readiness is gone before the wait; a channel still draining cannot publish
    # into the requester's comparison.
    if not _retire_master_channel(state, log):
        return False, int(ExitCode.FATAL)

    _warn_no_master(state, peer_manager, log)

    if not state.seeder_attempted:
        state.inventory_publisher = _start_slave_inventory(config, p2p_sync, log, state.p2p_server)
        state.seeder_attempted = True

    return _run_as_slave(
        config=config,
        log=log,
        one_shot=one_shot,
        peer_manager=peer_manager,
        wait_indefinitely_for_peer=wait_indefinitely_for_peer,
        inventory_publisher=state.inventory_publisher,
        notified=notified,
        plan=p2p_sync,
    )


def _log_discovery_plan(config: "HsyncConfig", endpoints, mdns_enabled: bool, log) -> None:
    """Log the effective discovery plan and emit its UI event."""
    if not endpoints:
        log.info("Discovery: mDNS on the local network (no discovery server configured)")
        emit_event(UiEventName.rendezvous, plan="mdns")
        return
    listed = ", ".join(
        format_authority(endpoint.host, endpoint.port or RENDEZVOUS_DEFAULT_PORT)
        for endpoint in endpoints
    )
    upnp = "on" if config.get("MAP_DATA_PORT", True) else "off"
    if mdns_enabled:
        log.info(
            "Discovery: mDNS on the local network + discovery server(s) "
            f"{listed} (cross-network; UPnP {upnp})"
        )
        # The UI event keeps its documented shape: ``plan`` names the combined plan
        # and ``rendezvous`` carries the configured endpoints.
        emit_event(UiEventName.rendezvous, plan="mdns+rendezvous", rendezvous=listed)
    else:
        log.info(
            f"Discovery: discovery server(s) {listed} only (local network excluded; UPnP {upnp})"
        )
        emit_event(UiEventName.rendezvous, plan="rendezvous", rendezvous=listed)


def _wait_for_rendezvous(
    peer_manager, p2p_sync: RendezvousPlan, rendezvous_wait, rendezvous_deadline: float | None
) -> None:
    """Block for the next rendezvous tick, then reconcile stale peers.

    A session that just lost its transport wakes the loop at once (see
    :func:`_request_immediate_retry`): the peer facts are already in hand, so
    waiting a whole heartbeat would only delay the reconnect by that window.
    """
    global _retry_immediately
    immediate, _retry_immediately = _retry_immediately, False
    current_wait = 0.0 if immediate else float(rendezvous_wait)
    if rendezvous_deadline is not None:
        current_wait = min(current_wait, max(0.0, rendezvous_deadline - time.monotonic()))
    p2p_sync.wait_for_rendezvous(timeout=current_wait)
    peer_manager.reconcile_stale_peers()


def _request_immediate_retry() -> None:
    """Skip the next rendezvous wait: the link just failed, the answer is due now."""
    global _retry_immediately
    _retry_immediately = True


def _master_refuses_connections(host: str, port: int) -> bool:
    """Whether the master's port actively refuses a connection (process gone).

    Only a refusal counts: a reachable host whose port is closed has no master
    process any more. A timeout or any other error is ambiguous (a link blip
    looks the same) and leaves the master to the heartbeat window.
    """
    try:
        with socket.create_connection((host, port), timeout=MASTER_REFUSAL_PROBE_TIMEOUT_S):
            return False
    except ConnectionRefusedError:
        return True
    except OSError:
        return False


def _session_loss_warrants_immediate_retry(session_started: float) -> bool:
    """Whether a session that just died should skip the rendezvous wait.

    A session that lived long enough was a real link, so its death is news the
    loop can act on immediately. One that dies right away is flapping, and the
    heartbeat wait stays the throttle.
    """
    return time.monotonic() - session_started >= RETRY_IMMEDIATE_MIN_SESSION_S


def _rendezvous_loop_gate(
    peer_manager, p2p_sync: RendezvousPlan, rendezvous_deadline: float | None, log
) -> tuple[str, int]:
    """Decide the loop's next move after a rendezvous wait.

    Returns ``(action, exit_code)``: ``("continue", 0)`` to re-wait,
    ``("return", code)`` to end the run, or ``("proceed", 0)`` to act.

    Incumbency must not be advertised before the rendezvous has answered once: a
    node that has not seen an already-serving peer would claim ``server_ready``
    first and out-rank it, splitting the bucket until the next election (the plan
    bounds its own wait, so a lone node still serves after a short grace). And a
    one-shot window expired without a live peer, or with a master that never
    became ready, ends the run with the documented no-peer code: the
    self-conferred master role would otherwise keep the continuous master loop
    alive forever, and an unready master would keep the loop spinning.
    """
    if (
        rendezvous_deadline is None
        and peer_manager.is_master()
        and not _master_claim_settled(p2p_sync)
    ):
        time.sleep(MASTER_CLAIM_SETTLE_S / 10)
        return "continue", 0
    # A single clock read feeds both deadlines below so mocked and real clocks
    # advance one step per iteration.
    now_after_rendezvous = time.monotonic()
    if (
        rendezvous_deadline is not None
        and now_after_rendezvous >= rendezvous_deadline
        and not peer_manager.get_alive_peers()
    ):
        log.warning("No master elected - this client is alone, nothing to sync")
        emit_event(UiEventName.no_peers, message=NO_PEERS_MESSAGE)
        return "return", int(ExitCode.P2P_NO_PEER)
    if rendezvous_deadline is not None and now_after_rendezvous >= rendezvous_deadline:
        # Every wait past the deadline is zero-length, so waiting further for a
        # master that has not started serving would spin the loop forever.
        master = peer_manager.get_master()
        if master is not None and not master.server_ready:
            log.warning(f"Master {master.cid} did not start serving in time, nothing synced")
            emit_event(UiEventName.no_peers, message=MASTER_NOT_READY_MESSAGE)
            return "return", int(ExitCode.P2P_NO_PEER)
    # A finite one-shot window must not end merely because an ineligible seeder
    # wakes rendezvous before the serving master is announced.
    if (
        rendezvous_deadline is not None
        and peer_manager.get_master_cid() is None
        and now_after_rendezvous < rendezvous_deadline
    ):
        return "continue", 0
    return "proceed", 0


def _run_as_master(  # noqa: C901
    config: "HsyncConfig",
    log,
    p2p_sync: RendezvousPlan,
    p2p_server: P2PServer,
    p2p_ws_server: P2PWebSocketServer,
    cid_registry: SlaveCidRegistry | None = None,
) -> tuple[P2PServer, P2PWebSocketServer]:
    """Run as master (sync coordinator).

    The master role is inherently continuous: the master must stay available to
    serve any peer that joins. The one-shot flag only affects slave behaviour
    (one-shot vs. continuous sync); the master loop always yields back to the
    outer rendezvous loop after a brief idle window so master/peer election can
    be re-evaluated.

    The process-wide listener is reused: installing the master role swaps the
    serving context in place (no rebind). Returns the (p2p_server,
    p2p_ws_server) tuple so the caller keeps the same instances across rendezvous
    iterations.
    """
    # On every master activation the role context is (re)installed; the watcher
    # is only started when it is not already running.
    first_activation = not p2p_ws_server.running

    if first_activation:
        log.info("This client is the MASTER - acting as sync coordinator")

    peer_manager = p2p_sync.peer_manager
    if peer_manager is None:
        raise RuntimeError("P2P peer manager is unavailable")

    # The serving node is the group's clock basis (ADR-0055): with no external
    # anchor it declares its own clock immediately, and a stale anchor adopted
    # while it was a slave is replaced by that basis. The call is cheap while
    # the basis is in force.
    from hsync_client.net.timesync import maybe_refresh_clock_offset

    maybe_refresh_clock_offset(log)

    from hsync_common.protocol.handshake import build_p2p_group_presence

    from hsync_client.p2p.presence import (
        GroupPresenceCoordinator,
        get_active,
        set_active,
    )

    coordinator = get_active()
    if coordinator is None or coordinator.role != "master":
        coordinator = GroupPresenceCoordinator(
            self_cid=str(CONFIG.get("CID") or ""),
            self_name=CONFIG.get("DEVICE_NAME"),
            role="master",
            log=log,
        )
        set_active(coordinator)

    def _broadcast_presence() -> None:
        p2p_ws_server.broadcast_sync(build_p2p_group_presence(coordinator.snapshot().to_payload()))

    from hsync_client.telemetry.progress import set_default_peer_cid

    set_default_peer_cid("")
    coordinator.set_change_callback(_broadcast_presence)
    _wire_master_ws_callbacks(p2p_ws_server, coordinator)
    coordinator.prune()
    coordinator.emit_local(force=True)

    # The inventory store and source service live for the whole master stint:
    # create them only on the first activation and reuse them on every re-entry
    # (the rendezvous loop re-enters this function roughly once a second while the
    # node stays master). Recreating them would leak a SQLite handle and wipe the
    # live inventory sessions/holders with ``activate()``.
    inventory_store: P2PInventoryStore | None
    source_service: P2PSourceService | None
    if first_activation:
        # The inventory store is the master's classification input, not only its
        # serving source: every master keeps it so it can report the sync status
        # of connected devices even when it does not serve blocks.
        inventory_store = P2PInventoryStore.for_bucket(config["REMOTE_BUCKET"])
        inventory_store.activate()
        source_service = (
            P2PSourceService(
                bucket=config["REMOTE_BUCKET"],
                master_cid=config["CID"],
                inventory_store=inventory_store,
                peer_snapshot_provider=peer_manager.get_alive_peer_snapshots,
            )
            if serve_blocks(config)
            else None
        )
    else:
        inventory_store = p2p_server.inventory_store
        source_service = p2p_server.source_service

    # Wire the WebSocket-authoritative liveness signal on every master start: a
    # re-election may install a fresh PeerManager, so the callback must never
    # stay bound to a stale one.
    def _on_peer_connection(cid: str, connected: bool) -> None:
        """Feed the shared liveness signal; pull a sample on admission.

        The admission is proof the peer exists, but the shared peer state is fed
        by rendezvous *samples*: without the pull the new peer stays invisible
        (absent from the group view, the election and the peer list) until the
        lease cadence's next query, i.e. up to the refresh interval.
        """
        if not connected:
            peer_manager.mark_peer_disconnected(cid)
            return
        peer_manager.mark_peer_connected(cid)
        p2p_sync.request_sample()

    p2p_ws_server.set_peer_connection_callback(_on_peer_connection)
    # The receiver owns the truth about an upload: publish the bytes this master
    # stored on the uploader's own session, so the sender's row shows the
    # delivery instead of its own transport counter.
    p2p_server.set_progress_echo(p2p_ws_server.send_to_sync)
    p2p_ws_server.set_inventory_store(inventory_store)

    # Install the master role on the process-wide listener.
    p2p_server.configure_role(
        P2PServerMode.master,
        bucket=config["REMOTE_BUCKET"],
        cid_guard=cid_registry if cid_registry is not None else p2p_server.registry,
        source_service=source_service,
        inventory_store=inventory_store,
        peer_read_cap=config.get("P2P_PEER_READ_CAP", 2),
    )

    # Start the master watcher. A retry after a kernel-limit failure re-enters
    # here on the next rendezvous iteration.
    if not p2p_ws_server.running:
        try:
            p2p_ws_server.start(watch_path=config["LOCAL_BUCKET"])
        except WatcherStartError:
            # The master watcher could not start (inotify kernel limits). The
            # parsable [WATCHER ERROR] line was already logged at the watcher
            # start site. Back off: without the watcher the master cannot serve
            # realtime events, but the retry must be slow because a kernel limit
            # never clears at the rendezvous cadence. server_ready is NOT
            # advertised, so slaves keep waiting instead of connecting to a
            # master that cannot watch.
            #
            # Retire the role exactly like every other yield path (ADR-0027):
            # clear the serving role, close live WebSocket clients, drop the
            # duplicate-identity registry and any parked delta state — the
            # listener is reused, so none of it may survive into the retry.
            _stop_p2p_serving(p2p_ws_server, p2p_server)
            time.sleep(WATCHER_START_RETRY_DELAY_S)
            return p2p_server, p2p_ws_server
        log.info(f"Master realtime channel on port {p2p_sync.port} (WSS)")

        # Serving with no connected slave is "waiting for devices", not a live
        # link: "connected" means at least one active peer connection.
        set_link_status(_p2p_status(p2p_ws_server.connected_clients))

        if config["P2P_KEY"]:
            log.info("Authentication enabled (shared secret)")
        else:
            log.info("No authentication (trust P2P mode)")

        # Update mDNS service to indicate server is ready.
        #
        # Test seam (black-box tests only): HSYNC_BB_MASTER_READY_DELAY widens
        # the "elected but not yet server_ready" window so a prefer_master peer
        # can deterministically take over and exercise the yield path
        # (ADR-0027). It is read directly from the environment — not via
        # EnvSettings — so it never affects packaged deployments or the
        # documented HSYNC_* configuration surface.
        ready_delay = float(os.environ.get("HSYNC_BB_MASTER_READY_DELAY", "0") or "0")
        if ready_delay > 0:
            time.sleep(ready_delay)
        # A peer may have won the election while this node was starting up: a
        # --prefer-master peer that joined after we self-elected but before we
        # advertised server_ready (or an earlier-started peer that was only just
        # announced). Advertising the incumbency now would out-rank that winner —
        # server_ready beats prefer_master — and re-elect this node, so two nodes
        # would serve the same bucket and a later crash-failover could never
        # converge on a single successor. Yield instead of claiming readiness:
        # returning here lets the caller's yield path retire the serving role and
        # revoke the incumbency (ADR-0027). An already-serving incumbent never
        # reaches this point (the block runs on the first activation only), so
        # the "a serving incumbent keeps the role" rule is unchanged.
        if not peer_manager.is_master():
            log.info(
                "Mastership changed while starting up (master: "
                f"{peer_manager.get_master_cid() or 'no eligible peer'}); not "
                "advertising server_ready so the winner keeps the role."
            )
            return p2p_server, p2p_ws_server
        p2p_sync.update_server_ready(bound_families=p2p_server.bound_families)
        # Rendezvous plan only: the master is reachable across networks only once
        # its endpoint has been published to the rendezvous (UPnP ok or public IP
        # known). mDNS reports published immediately, so its readiness timing is
        # unchanged. The wait is bounded so a wedged lease loop degrades to the
        # configured readiness timing instead of hanging.
        if not p2p_sync.endpoint_published():
            deadline = time.monotonic() + READINESS_ENDPOINT_TIMEOUT_S
            while not p2p_sync.endpoint_published() and time.monotonic() < deadline:
                time.sleep(0.1)
        from hsync_client.utils.ready import _write_ready_file as _signal_ready

        _signal_ready()

        if config.get("TEMPORARY_ACTIVE") and config.get("TEMPORARY_HOST"):
            # The invite may only be published once the actual serving identity is
            # live (listener, watcher and discovery are up at this point). The CID
            # and certificate fingerprint come from the identity that serves, not
            # from configuration, so a rebuilt identity can never be advertised.
            from hsync_client.runtime.identity import load_or_create_device_identity

            host_identity = load_or_create_device_identity()
            emit_event(
                UiEventName.temporary_host_ready,
                cid=str(config.get("CID") or ""),
                fingerprint=host_identity.cert_info.fingerprint,
            )

        # Readiness threshold: HTTP + WebSocket servers are up and the master
        # watcher is running (started inside P2PWebSocketServer.start) — the
        # master serves peers in real time.
        log.info(
            f"{ActionLabel.READY} Master ready — serving '{config['REMOTE_BUCKET']}' "
            f"on port {p2p_sync.port} (HTTPS), watching '{config['LOCAL_BUCKET']}'"
        )

    # Re-assert the relay listener on every master re-entry, not only on the
    # first activation: the acceptor holds its own QUIC control connection to the
    # rendezvous, so a dropped connection (a mobile-network blip, a node restart,
    # an idle-timeout sweep) leaves the master serving with no relay path. Without
    # this re-assertion every relay-only slave — the two peers behind
    # carrier-grade NAT this feature exists for — gets ``relay_unavailable`` and
    # stays stuck on "waiting" forever while a directly reachable peer still
    # works. The call is idempotent: it returns while the acceptor is alive and
    # backs off ``RELAY_RETRY_BACKOFF_S`` after a failed attempt, so the
    # one-second re-entry cannot flood the node (mDNS-only plans no-op).
    if peer_manager.is_master():
        _start_master_relay(p2p_sync, log)
        _start_master_direct(p2p_sync, log)
        # The punched path needs both sides to have sent to each other: a peer's
        # Initial is dropped by an address-restricted NAT until we burst at it.
        _punch_known_peers(peer_manager, log)

    if first_activation:
        log.info("Press Ctrl+C to stop...")
    # The served share's own invariants (sentinels, deletion markers, leftover
    # transfer artifacts) have no other writer while the role is held, so the
    # local pass runs with the stint. Idempotent: a re-entry keeps the running
    # thread and replaces one that died.
    start_master_maintenance()
    # Yield back to the outer rendezvous loop after a short idle window
    # so master/peer election can be re-evaluated.  If we are still
    # master on the next iteration, the outer loop will call us again
    # and reuse the existing server instances.
    time.sleep(1)

    return p2p_server, p2p_ws_server


def _endpoint_retry_delay(config: "HsyncConfig") -> float:
    """Bounded pause before the next rendezvous iteration after a failed link.

    ``RECONNECT_DELAY`` is the operator's own reconnect knob; it is clamped to
    ``[1, 30]`` so a misconfigured value can neither spin the loop nor park a
    slave for minutes. The upper bound matches the lease cadence, so a master
    that moved is retried at least as often as its endpoint can be re-learned.
    """
    try:
        delay = float(config.get("RECONNECT_DELAY") or 0)
    except (TypeError, ValueError):
        delay = 0.0
    if delay <= 0:
        delay = 5.0
    return max(1.0, min(delay, 30.0))


def _presence_bootstrap_url() -> str | None:
    """Return the master's HTTPS presence endpoint derived from the API base."""
    api = CONFIG.get("API")
    if not isinstance(api, dict):
        return None
    buckets = api.get("buckets")
    if not isinstance(buckets, str) or not buckets.endswith("/buckets"):
        return None
    return buckets[: -len("/buckets")] + "/presence"


_presence_bootstrap_lock = threading.Lock()
_presence_bootstrap_active: tuple[threading.Event, threading.Thread, str | None] | None = None


def stop_presence_bootstrap(authority_cid: str | None = None) -> None:
    """Stop the HTTPS roster poll once the admitted WSS owns presence.

    Called on the first WSS presence frame, when the slave role ends, or when a
    new bootstrap replaces the previous one. ``authority_cid`` scopes the stop to
    the stint it belongs to.
    """
    global _presence_bootstrap_active
    entry = None
    with _presence_bootstrap_lock:
        current = _presence_bootstrap_active
        if current is None:
            return
        if authority_cid and current[2] not in (None, authority_cid):
            return
        entry = current
        _presence_bootstrap_active = None
    entry[0].set()
    entry[1].join(timeout=2.0)


def _start_presence_bootstrap(
    log, *, publishes_index: bool, authority_cid: str | None = None
) -> tuple[threading.Event, threading.Thread | None]:
    """Poll the authoritative roster over HTTPS until the WSS takes over.

    C's initial sync runs before the WebSocket exists, so a WSS-only roster would
    leave the newcomer invisible for the whole first transfer. The poll presents
    the mandatory protocol version and the declared inventory capability; the
    WSS pushes the current snapshot at admission, so stopping the poll never
    rewinds state. A token rejected after a serving restart is replaced by a
    fresh admission, which is the only path allowed to adopt a new stint.
    """
    stop = threading.Event()
    url = _presence_bootstrap_url()
    cid = str(CONFIG.get("CID") or "")
    if not url or not cid:
        return stop, None
    from hsync_client.p2p.presence import GroupPresenceCoordinator, get_active, set_active

    coordinator = get_active()
    if coordinator is None or coordinator.role != "member":
        coordinator = GroupPresenceCoordinator(
            self_cid=cid, self_name=CONFIG.get("DEVICE_NAME"), role="member", log=log
        )
        set_active(coordinator)

    def _poll() -> None:
        session = get_http_session()
        token: str | None = None
        timeout = http_connect_timeout()
        while not stop.is_set():
            try:
                from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P

                fresh_admission = token is None
                params = {
                    "cid": cid,
                    "label": CONFIG["DEVICE_NAME"],
                    "protocol_version": PROTOCOL_VERSION_P2P,
                    "publishes_index": "1" if publishes_index else "0",
                }
                if token is not None:
                    params["token"] = token
                # The pinned adapter disables chain validation only in its pool
                # context; requests' default ``verify=True`` re-enables it and
                # refuses the self-signed master certificate.
                response = session.get(
                    url,
                    params=params,
                    headers=request_headers(),
                    timeout=timeout,
                    verify=get_ssl_verify(),
                )
                if response.status_code == 403:
                    # The serving stint changed (or the token expired): the next
                    # poll is a fresh admission and may adopt the new snapshot.
                    token = None
                elif response.status_code == 200:
                    body = response.json()
                    if (
                        isinstance(body, dict)
                        and body.get("protocol_version") == PROTOCOL_VERSION_P2P
                    ):
                        issued = body.get("session_token")
                        if isinstance(issued, str):
                            token = issued
                        presence = body.get("presence")
                        if isinstance(presence, dict):
                            expected = authority_cid
                            if expected is None:
                                candidate = presence.get("authority_cid")
                                expected = candidate if isinstance(candidate, str) else None
                            coordinator.apply_snapshot(
                                presence,
                                expected_authority_cid=expected,
                                accept_stint=fresh_admission,
                            )
            except Exception as exc:
                # Presence is diagnostic: a transient failure must never block
                # or fail the sync itself.
                log.debug(f"Presence snapshot not applied: {exc}")
            stop.wait(2.0)

    thread = threading.Thread(target=_poll, name="hsync-presence-bootstrap", daemon=True)
    thread.start()
    global _presence_bootstrap_active
    with _presence_bootstrap_lock:
        previous = _presence_bootstrap_active
        _presence_bootstrap_active = (stop, thread, authority_cid)
    if previous is not None and previous[1] is not thread:
        previous[0].set()
    return stop, thread


def _run_slave_initial_sync(
    log,
    master,
    peer_manager,
    inventory_publisher,
    source_resolver,
    *,
    one_shot: bool,
    wait_indefinitely_for_peer: bool,
) -> tuple[bool, int] | int:
    """Run the initial sync against the master; return the exit code or an early exit.

    Returns ``(continue_loop, exit_code)`` on a transport/unexpected failure, or the
    mapped ``int`` exit code on success (the caller then continues).
    """
    from asyncio import run

    # The HTTPS data plane itself proves the master is reachable: credit it for
    # presence now, otherwise the UI sits on "1/N" for the whole initial sync (the
    # WebSocket, and the master's advertised client count, only come up
    # afterwards). Cleared again if the sync fails.
    peer_manager.mark_peer_connected(master.cid)
    # The link is the data plane: publish it as connected at the same point, or a
    # long first sync (and every resync after a reconnect) leaves the front-end on
    # "Connecting…" with no master/slave role while the transfer is running.
    set_link_status("connected")

    def _peer_directions() -> list[tuple[str, str]]:
        """Every other device in the group and the direction it advertises.

        Feeds the upload-only report on ``sync_complete``: the master is the
        destination and always stores an upload, so it is left out, while a slave
        that is itself upload-only will ignore the file.
        """
        return [
            (peer.cid, peer.sync_direction)
            for peer in peer_manager.get_alive_peers()
            if peer.cid not in (master.cid, CONFIG.get("CID"))
        ]

    presence_stop, presence_thread = _start_presence_bootstrap(
        log,
        publishes_index=inventory_publisher is not None,
        authority_cid=str(getattr(master, "cid", "") or "") or None,
    )
    keep_presence = False
    try:
        log_initial_sync_start()
        if inventory_publisher is None:
            result = run(
                sync(
                    p2p_mode=True,
                    source_resolver=source_resolver,
                    reconcile_dirs=True,
                    peer_direction_provider=_peer_directions,
                )
            )
        else:
            result = run(
                sync(
                    p2p_mode=True,
                    inventory_observer=inventory_publisher,
                    source_resolver=source_resolver,
                    reconcile_dirs=True,
                    peer_direction_provider=_peer_directions,
                )
            )
        keep_presence = not one_shot
    except (AuthenticationError, NetworkError, ServerError):
        # sync() already reported the failure: as an event, except for a gone
        # primary, which the front-end reports from its own link-loss and
        # no_master paths. A one-shot run maps a transport failure to a fatal
        # exit; a continuous run must survive it (the master may be closed at any
        # moment) and re-enter the rendezvous loop.
        peer_manager.mark_peer_disconnected(master.cid)
        set_link_status("connecting")
        if (not one_shot) or wait_indefinitely_for_peer:
            return True, int(ExitCode.OK)
        return False, int(ExitCode.FATAL)
    except Exception:
        # An unexpected error (a genuine bug) must never be masked as a retryable
        # condition, even in continuous mode: surface it as a fatal exit.
        peer_manager.mark_peer_disconnected(master.cid)
        set_link_status("connecting")
        return False, int(ExitCode.FATAL)
    finally:
        if not keep_presence:
            presence_stop.set()
            if presence_thread is not None:
                presence_thread.join(timeout=2.0)
            stop_presence_bootstrap()
    if isinstance(result, SyncCycleResult):
        return exit_code_for_result(
            failed_transfers=result.failed,
            guard_tripped=result.guard_tripped,
            conflicts=result.conflicts,
            folder_unavailable=result.folder_unavailable,
        )
    # A caller that stubbed ``run()`` without a cycle result reports a clean exit.
    return int(ExitCode.OK)


@dataclass
class _SlaveMasterConn:
    """The master connection established for one slave stint."""

    master: object
    master_url: str
    display_url: str
    master_host: str
    master_port: int
    relayed: bool
    tunneled: bool
    source_resolver: P2PSourceResolver


def _refuse_unauthenticated_master(
    master, error: PeerAuthError, log, *, notified: dict[tuple[str, str], str] | None
) -> None:
    """Report a master that could not be authenticated, once per peer and reason."""
    if error.unreachable:
        log.info(f"Could not authenticate master {master.cid}: {error}; retrying")
        return
    key = ("auth", master.cid)
    if notified is not None:
        if notified.get(key) == str(error):
            return
        notified[key] = str(error)
    log.error(
        f"{ActionLabel.SECURITY} P2P master {master.cid} failed authentication: {error}. "
        "Refusing to connect."
    )
    emit_event(
        UiEventName.security_rejected,
        op="connect",
        path=master.cid,
        message=UNPROVEN_DEVICE_MESSAGE,
    )


def _authenticate_master(
    config: "HsyncConfig",
    log,
    master,
    master_url: str,
    *,
    retry: bool,
    notified: dict[tuple[str, str], str] | None,
) -> str | tuple[bool, int]:
    """Run the mutual authentication with the master, then the pin policy.

    The master proves the group key first; only then is it trusted by the pin
    policy and sent this device's proof. Returns the session credential, or the
    ``(continue_loop, exit_code)`` outcome of a master that cannot be used.
    """
    key = str(config["P2P_KEY"])
    timeout = float(config.get("HTTP_TIMEOUT") or HTTP_TIMEOUT_DEFAULT)
    prove = partial(
        challenge_peer,
        master_url,
        master.cert_fingerprint,
        expected_cid=master.cid,
        key=key,
        cid=config["CID"],
        bucket=config["REMOTE_BUCKET"],
        group=config["P2P_GROUP"],
        timeout=timeout,
    )
    try:
        proven_at = monotonic()
        verified = prove()
        if not verified.state.server_ready:
            log.info(f"Waiting for master {master.cid} to start server...")
            time.sleep(_endpoint_retry_delay(config))
            return True, int(ExitCode.OK)
        if not _evaluate_master_pin(config, master, log, notified=notified):
            return retry, int(ExitCode.OK)
        if monotonic() - proven_at > P2P_AUTH_NONCE_TTL_S / 2:
            # The user took their time to confirm: the challenge may have lapsed.
            verified = prove()
        return open_session(verified, key=key, timeout=timeout)
    except PeerAuthError as exc:
        _refuse_unauthenticated_master(master, exc, log, notified=notified)
        time.sleep(_endpoint_retry_delay(config))
        return retry, int(ExitCode.OK)


def _connect_to_master(
    config: "HsyncConfig",
    log,
    master,
    plan: RendezvousPlan | None,
    peer_manager,
    *,
    one_shot: bool,
    wait_indefinitely_for_peer: bool,
    notified: dict[tuple[str, str], str] | None,
) -> _SlaveMasterConn | tuple[bool, int]:
    """Resolve and validate the master endpoint and build the connection context.

    Returns a :class:`_SlaveMasterConn` on success, or a ``(continue_loop,
    exit_code)`` tuple when the master is not ready / refused (the caller returns
    it to re-enter the rendezvous loop).
    """
    # Wait for master to be ready (server_ready=true in mDNS)
    if not master.server_ready:
        log.info(f"Waiting for master {master.cid} to start server...")
        return True, int(ExitCode.OK)
    # Secure-only P2P: a master must serve over HTTPS and advertise a certificate
    # fingerprint we can pin. Anything else is refused; there is no plain-HTTP
    # downgrade path. We do NOT self-promote on refusal (that would create a second
    # master and split-brain); we stay in the rendezvous loop and warn.
    if not (master.use_https and master.cert_fingerprint):
        log.warning(
            f"{ActionLabel.INSECURE_MASTER} master {master.cid} does not advertise an HTTPS "
            f"endpoint with a certificate fingerprint. Refusing to connect "
            f"(P2P transport is HTTPS-only)."
        )
        # A refusal, not a failure: without this the user only sees "no device
        # found" and cannot tell a missing peer from one the client deliberately
        # refused for security reasons.
        emit_event(
            UiEventName.security_rejected,
            op="connect",
            path=master.cid,
            message=(
                "A device was refused because it does not serve HTTPS with a "
                "certificate fingerprint"
            ),
        )
        return (not one_shot) or wait_indefinitely_for_peer, int(ExitCode.OK)
    retry = (not one_shot) or wait_indefinitely_for_peer
    group_key = config["P2P_KEY"]
    # With a group key the pin policy runs only after the master proved the key.
    if not group_key and not _evaluate_master_pin(config, master, log, notified=notified):
        # Stay in the rendezvous loop (continuous) rather than connecting to a
        # master whose identity can no longer be verified or which has not yet
        # been paired out of band.
        return retry, int(ExitCode.OK)
    log.info(f"Master using HTTPS, fingerprint: {master.cert_fingerprint[:32]}...")

    # Pick the reachable data-plane endpoint: a rendezvous peer advertises several
    # candidates, so the local one is preferred over the NATed public one. A
    # single-candidate peer keeps its endpoint unchanged.
    endpoint = _select_master_endpoint(master, log)
    tunneled = False
    relayed = False
    if endpoint is None:
        # Second tier: a punched QUIC path, which needs no inbound TCP port.
        endpoint = _direct_master_endpoint(plan, master, log, peer_manager)
        tunneled = endpoint is not None
    if endpoint is None:
        # Last resort: the data relay through the discovery server.
        endpoint = _relay_master_endpoint(plan, master, log, peer_manager)
        tunneled = endpoint is not None
        relayed = tunneled
    if endpoint is None:
        log.warning(f"No reachable endpoint for master {master.cid}; retrying rendezvous.")
        # A master that restarted moves to a new ephemeral port, so the peer record
        # still holds a dead endpoint: pull a fresh rendezvous sample now instead of
        # waiting for the lease cadence. The bounded pause keeps a dead endpoint
        # from spinning this loop at CPU speed.
        if plan is not None:
            plan.request_sample()
        # Every tier failed: enough consecutive rounds of that is evidence the peer
        # is gone, and keeping its record only delays the election.
        _note_master_unreachable(master, peer_manager, log)
        time.sleep(_endpoint_retry_delay(config))
        return (not one_shot) or wait_indefinitely_for_peer, int(ExitCode.OK)
    master_host, master_port = endpoint
    # Some transport answered: the peer is alive, whatever happened before.
    _reset_master_unreachable(master.cid)
    if not tunneled:
        # The master answered on a direct candidate again: the "no data relay"
        # problem (its premise was "unreachable directly") no longer holds, and
        # neither does the direct-tier notice that sent this session to the relay.
        emit_warning_cleared("relay")
        _clear_direct_warning()

    # `master_url` is the transport address (loopback when relayed) and is what the
    # HTTP/WS client, the source resolver and the transfer core use. What the
    # operator and the UI see stays the master's own address: a ``127.0.0.1`` row
    # in the status bar would be meaningless.
    master_url = server_url(master_host, master_port, use_https=master.use_https)
    display_url = (
        master_url
        if not tunneled
        else server_url(master.address, master.port, use_https=master.use_https)
    )
    session_token: str | None = None
    if group_key:
        outcome = _authenticate_master(
            config, log, master, master_url, retry=retry, notified=notified
        )
        if not isinstance(outcome, str):
            return outcome
        session_token = outcome
    config["MASTER_CERT_FINGERPRINT"] = master.cert_fingerprint

    log.info(f"Connecting to master: {master.cid} at {display_url}")
    emit_event(UiEventName.server, url=display_url)

    config["API"]["buckets"] = rest_buckets_url(master_url)
    ws_master_url = http_to_ws(master_url)
    config["API"]["events"] = rest_buckets_url(ws_master_url)

    if session_token is not None:
        config["REQUEST_HEADERS"]["Authorization"] = bearer(session_token)
    else:
        config["REQUEST_HEADERS"].pop("Authorization", None)

    # Set compression capability based on master peer
    config["SERVER_COMPRESSION_ENABLED"] = master.compression_enabled
    config["SERVER_DELTA_ENABLED"] = master.delta_enabled
    # Only the authenticated handshake switches it on (ADR-0070).
    config["SERVER_EARLY_TRANSFER_ENABLED"] = False
    if master.readonly_permissions:
        # Advisory only: the mDNS TXT record is unauthenticated, so
        # ``REMOTE_READONLY_PERMISSIONS`` is switched on by the capability the
        # master proves in the WSS handshake, never by this hint.
        log.debug("Master advertises lossy local permissions (advisory TXT hint)")

    set_config(config)
    from hsync_client.telemetry.progress import set_default_peer_cid

    set_default_peer_cid(master.cid)

    # The elected master is the mesh's clock basis (ADR-0055): adopt the basis it
    # declares (its local clock or a measured anchor). Runs on a background
    # thread so the reconnect loop never blocks on the master's time endpoint;
    # the next sync cycle sees the result.
    from hsync_client.net.timesync import start_authority_clock_offset_probe

    start_authority_clock_offset_probe(log)

    if relayed:
        _apply_relay_transfer_tuning(config, log)

    source_resolver = P2PSourceResolver(
        master_url=master_url,
        master_cert_fingerprint=master.cert_fingerprint,
        requester_cid=config["CID"],
        bucket=config["REMOTE_BUCKET"],
        p2p_key=config["P2P_KEY"],
        local_bucket=config["LOCAL_BUCKET"],
        enabled=fetch_from_peers(config),
        master_capable=bool(master.serves_blocks),
        timeout=float(config.get("HTTP_TIMEOUT", 30)),
        group=config["P2P_GROUP"],
        trust_policy=config.get("P2P_TRUST", DEFAULT_SELF_SIGNED_POLICY),
    )

    # Re-derive autotune-managed tuning from the real master RTT. A tunneled master
    # (relay or direct) is reached over loopback, so its measured RTT says nothing
    # about the real path: keep the current tuning instead of tightening timeouts
    # around a localhost round trip.
    if not tunneled:
        # A previously tunneled peer reached directly again: lift the relay's
        # concurrency cap before the RTT refresh.
        _restore_relay_transfer_tuning(config, log)
        _refresh_p2p_network_tuning(master, config, log, host=master_host, port=master_port)

    return _SlaveMasterConn(
        master=master,
        master_url=master_url,
        display_url=display_url,
        master_host=master_host,
        master_port=master_port,
        relayed=relayed,
        tunneled=tunneled,
        source_resolver=source_resolver,
    )


def _run_dry_run_session(
    config: "HsyncConfig",
    log,
    master,
    peer_manager,
    inventory_publisher,
    source_resolver,
    plan: RendezvousPlan | None,
    *,
    master_host: str,
    master_port: int,
    one_shot: bool,
    wait_indefinitely_for_peer: bool,
    exit_code: int,
) -> tuple[bool, int] | None:
    """Run the DRYRUN branch; return an early-exit tuple, or None when applied."""
    from asyncio import run

    # The master may have exited just before this iteration: its peer record can
    # still look fresh, and the automatic preview would run against a dead
    # endpoint. Probe first; when it fails, demote the master and go back to
    # rendezvous so the election can pick a reachable node.
    if not _master_endpoint_reachable(master_host, master_port):
        log.warning(
            f"Master {master.cid} at {master_host}:{master_port} is "
            "unreachable; skipping the preview and re-entering rendezvous."
        )
        peer_manager.remove_peer(master.cid)
        return (not one_shot) or wait_indefinitely_for_peer, int(ExitCode.OK)
    # In dry-run mode, only show preview without syncing.
    _run_preview(log)
    if one_shot:
        return False, exit_code
    # In continuous mode with dry-run, wait for SYNC/PREVIEW commands. This node is
    # parked here and cannot serve, so it must not be elected master: it withdraws
    # its candidacy both locally and on the wire. It is restored when the dry run
    # ends (SYNC or stdin EOF).
    log.info("Dry-run mode: waiting for commands (stdin) or Ctrl+C to exit...")
    if plan is not None:
        plan.set_master_eligibility(False)
    try:

        def _credit_master() -> None:
            # The preview-confirm flow's first real sync uses the HTTPS data plane:
            # credit the master for presence and publish the link now.
            peer_manager.mark_peer_connected(master.cid)
            set_link_status("connected")

        def _clear_master_credit() -> None:
            peer_manager.mark_peer_disconnected(master.cid)
            set_link_status("connecting")

        applied = run(
            _run_stdin_wait(
                log,
                inventory_observer=inventory_publisher,
                source_resolver=source_resolver,
                on_sync_start=_credit_master,
                on_sync_error=_clear_master_credit,
            )
        )
    finally:
        if plan is not None:
            plan.set_master_eligibility(True)
    if not applied:
        # The command channel ended without applying the plan (stdin closed, or it
        # was never a pipe/terminal). Falling through would open the live session
        # with DRYRUN still set, so a "preview only" run could write files. Stop.
        log.info("Dry-run finished without applying a plan; stopping.")
        peer_manager.mark_peer_disconnected(master.cid)
        return False, int(ExitCode.OK)
    # The plan was applied: this process is a live engine now. The SYNC handler
    # cleared DRYRUN on the global CONFIG only, while the rendezvous loop re-reads
    # this local ``config`` on every iteration, so clear it here too.
    config["DRYRUN"] = False
    return None


def _run_as_slave(
    config: "HsyncConfig",
    log,
    one_shot: bool,
    peer_manager,
    wait_indefinitely_for_peer: bool = False,
    inventory_publisher: P2PInventoryPublisher | None = None,
    notified: dict[tuple[str, str], str] | None = None,
    plan: RendezvousPlan | None = None,
) -> tuple[bool, int]:
    """Run as client (connect to master).

    Returns a ``(continue_loop, exit_code)`` tuple: ``continue_loop`` tells
    the rendezvous loop whether to keep running, ``exit_code`` is the process
    exit status to report when the loop terminates.
    """
    from asyncio import run

    # Every attempt starts with a clean transport choice: a tunnel opened for the
    # previous session (or a previous master) must not outlive it.
    _close_direct_tunnel()
    _close_relay_dialer()
    master = peer_manager.get_master()
    if master:
        conn = _connect_to_master(
            config,
            log,
            master,
            plan,
            peer_manager,
            one_shot=one_shot,
            wait_indefinitely_for_peer=wait_indefinitely_for_peer,
            notified=notified,
        )
        if isinstance(conn, tuple):
            return conn
        master_host = conn.master_host
        master_port = conn.master_port
        tunneled = conn.tunneled
        source_resolver = conn.source_resolver

        exit_code = int(ExitCode.OK)
        if config["DRYRUN"]:
            early = _run_dry_run_session(
                config,
                log,
                master,
                peer_manager,
                inventory_publisher,
                source_resolver,
                plan,
                master_host=master_host,
                master_port=master_port,
                one_shot=one_shot,
                wait_indefinitely_for_peer=wait_indefinitely_for_peer,
                exit_code=exit_code,
            )
            if early is not None:
                return early
        else:
            initial = _run_slave_initial_sync(
                log,
                master,
                peer_manager,
                inventory_publisher,
                source_resolver,
                one_shot=one_shot,
                wait_indefinitely_for_peer=wait_indefinitely_for_peer,
            )
            if isinstance(initial, tuple):
                return initial
            exit_code = initial

        if one_shot:
            return False, exit_code

        # In continuous mode, connect via WebSocket for real-time events. The
        # control plane shares the master's single HTTPS/WSS port.
        log.info("Initial sync complete, connecting to WebSocket for real-time events...")
        # The master's mDNS record may be quiescent (its TXT only changes on
        # presence/server_ready flips), which would otherwise let this slave
        # falsely demote it while the WebSocket link is healthy. Mark the master
        # live via the WebSocket channel for the whole connection lifetime.
        peer_manager.mark_peer_connected(master.cid)
        # Watch the master's advertised endpoint for the whole session: a master
        # that moves networks must not keep being dialed at its stale address. A
        # relayed session is reached through a stable loopback tunnel, so its
        # advertised endpoint changing is not a reason to reconnect.
        endpoint_guard: _MasterEndpointGuard | None = None
        if not tunneled:
            endpoint_guard = _MasterEndpointGuard(
                peer_manager,
                master.cid,
                address=master.address,
                port=master.port,
                endpoints=master.endpoints,
            )
            endpoint_guard.start()
        session_started = time.monotonic()
        master_left = False
        try:
            master_left = run(
                _with_stdin_commands(
                    log,
                    p2p_websocket_client(
                        host=master_host,
                        port=master_port,
                        use_https=True,
                        inventory_publisher=inventory_publisher,
                        source_resolver=source_resolver,
                        endpoint_guard=endpoint_guard,
                    ),
                    inventory_observer=inventory_publisher,
                    source_resolver=source_resolver,
                )
            )
        except WatcherStartError:
            # The slave's local watcher could not start (inotify kernel
            # limits). The parsable [WATCHER ERROR] line and remediation hint
            # were already logged at the watcher start site. Re-entering the
            # rendezvous loop at its normal cadence would immediately retry
            # the full initial sync + watcher against the same saturated
            # limit, so back off once before returning to the loop: another
            # process may free inotify resources in the meantime.
            log.info(
                f"Watcher start failed; backing off "
                f"{WATCHER_START_RETRY_DELAY_S:.0f}s before retrying."
            )
            peer_manager.mark_peer_disconnected(master.cid)
            time.sleep(WATCHER_START_RETRY_DELAY_S)
            return True, int(ExitCode.OK)
        except Exception as e:
            log.warning(f"WebSocket connection ended: {type(e).__name__}: {e}")
        finally:
            if endpoint_guard is not None:
                endpoint_guard.close()
            stop_presence_bootstrap(master.cid)
        # The WebSocket is down: clear the liveness mark so a master that died
        # mid-session is demoted by the sweep below, then re-enter rendezvous.
        peer_manager.mark_peer_disconnected(master.cid)
        if master_left:
            # The master announced its shutdown: elect the successor now rather
            # than reconnecting to a node that is going away.
            peer_manager.depart_peer(master.cid)
        elif not tunneled and _master_refuses_connections(master_host, master_port):
            # The master crashed without a close: its port now refuses
            # connections, which is the same proof of departure.
            log.info(f"Master no longer accepts connections: {master.cid}")
            peer_manager.depart_peer(master.cid)
        # A dead transport is a fact, not a timeout: retry at once instead of
        # waiting a heartbeat. A session that barely lived is flapping, so the
        # normal cadence — the throttle against a full re-sync loop — still
        # applies to it.
        if _session_loss_warrants_immediate_retry(session_started):
            _request_immediate_retry()
        # If WebSocket disconnects, re-enter rendezvous loop. Expire any peer
        # whose heartbeat already stopped so a master that died mid-session is
        # demoted immediately instead of waiting for the next rendezvous wake:
        # the surviving peers then elect the pre-agreed successor. A master
        # whose record is still fresh (a local link blip) is left untouched,
        # so a transient drop never triggers a needless takeover/split-brain.
        peer_manager.reconcile_stale_peers()
        log.info("WebSocket disconnected, re-entering rendezvous loop...")
        return True, int(ExitCode.OK)
    # No master and no peers
    if (not one_shot) or wait_indefinitely_for_peer:
        log.info("Waiting for peers to join...")
        return True, int(ExitCode.OK)  # Continue the rendezvous loop
    log.warning("No master elected - this client is alone, nothing to sync")
    emit_event(UiEventName.no_peers, message=NO_PEERS_MESSAGE)
    return False, int(ExitCode.P2P_NO_PEER)
