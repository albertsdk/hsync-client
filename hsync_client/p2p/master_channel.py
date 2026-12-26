# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""P2P link status, presence reporting and the master stdin channel.

The process-wide link state (``connected``/``waiting``), the master/slave presence
events and ``_MasterChannel`` (the master's stdin command loop) extracted from
``hsync_client.p2p.handler``.
"""

import threading

from hsync_common.protocol.pairing import SYNC_DIRECTION_UPLOAD_ONLY

from hsync_client.cli.stdin import StdinCommandHandler
from hsync_client.p2p.link import master_link_status
from hsync_client.p2p.master_status import MasterSyncStatus
from hsync_client.p2p.peers import PeerManager
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.ws.server import P2PWebSocketServer

# How long a role transition waits for an in-flight classification to end before
# failing closed. A pass is a local stat/hash walk, normally seconds; an
# unbounded wait would leave the node neither serving nor requesting, while
# proceeding anyway would let the old status burst land inside the requester's
# preview (the two pairs share the front-end's comparison state, ADR 0041).
MASTER_STATUS_STOP_TIMEOUT_S = 30.0


def _p2p_status(connected_clients: int) -> str:
    """p2p link status: an active peer is required to be "connected".

    A live WebSocket client counts, and so does a peer that used the data plane
    within ``MASTER_LINK_HOLD_SECONDS``: a slave syncs over HTTPS before it opens
    its socket (and after every reconnect), so a serving master must not report
    "waiting" — which the front-end shows as a lost link — while it is plainly
    serving a peer. A master nobody talks to stays ``waiting`` for a device.
    """
    return master_link_status(connected_clients)


def _emit_current_presence() -> None:
    from hsync_client.p2p.presence import get_active

    coordinator = get_active()
    if coordinator is not None:
        coordinator.emit_local(force=True)


class _MasterChannel:
    """Stdin commands + sync-status classification for the serving role.

    The serving role runs outside any asyncio loop (``_run_as_master`` yields
    with a plain sleep), so the slave-side readers in ``preview.py`` never see
    its commands: without this channel a front-end's ``PREVIEW``/``SYNC`` are
    silently dropped while the node is the master, leaving its file table stuck
    on the pre-connect state (all rows "Local") even though the status bar says
    "connected". ``MasterSyncStatus`` answers with a classification of the
    local share against the inventories the devices published. The channel also
    owns the served-share change hook, so a file a device uploads refreshes the
    classification instead of waiting for an unrelated inventory change.
    """

    def __init__(
        self,
        p2p_server: P2PServer,
        p2p_ws_server: P2PWebSocketServer,
        peer_manager: "PeerManager",
        log,
    ) -> None:
        self._p2p_server = p2p_server
        self._p2p_ws_server = p2p_ws_server
        self._peer_manager = peer_manager
        self._log = log
        from hsync_client.p2p.presence import get_active

        def expected_publishers() -> set[str]:
            coordinator = get_active()
            if coordinator is not None:
                return coordinator.expected_publishers()
            store = self._p2p_server.inventory_store
            return set(store.live_session_cids()) if store is not None else set()

        def presence_context() -> tuple[str, int]:
            coordinator = get_active()
            if coordinator is None:
                return "", 0
            return coordinator.authority_instance, coordinator.generation

        def device_backlog(cid: str, pending_here: int, pending_there: int, held: int) -> None:
            coordinator = get_active()
            if coordinator is None:
                return
            from hsync_common.models.presence import Backlog

            coordinator.note_backlog(
                cid,
                Backlog(pending_here=pending_here, pending_there=pending_there, held=held),
            )

        def send_only_devices() -> set[str]:
            return {
                peer.cid
                for peer in self._peer_manager.get_alive_peers()
                if peer.sync_direction == SYNC_DIRECTION_UPLOAD_ONLY
            }

        def reset_device_backlog() -> None:
            coordinator = get_active()
            if coordinator is not None:
                coordinator.clear_backlog()

        self._status = MasterSyncStatus(
            lambda: self._p2p_server.inventory_store,
            log,
            connected_provider=lambda: self._p2p_ws_server.connected_clients,
            expected_publishers_provider=expected_publishers,
            presence_context_provider=presence_context,
            device_backlog_callback=device_backlog,
            device_backlog_reset_callback=reset_device_backlog,
            send_only_provider=send_only_devices,
        )
        self._reader: StdinCommandHandler | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._retired = False

    def start(self) -> None:
        """Start the command reader and classify once (idempotent).

        Called on every rendezvous iteration while the node stays master, so a
        running channel must be left alone: the inventory callback — not the
        loop — drives the re-classification. A retired channel is single-use:
        the next master stint creates a fresh one, because its worker and reader
        are terminal.
        """
        if self._thread is not None:
            return
        if self._retired:
            raise RuntimeError("A retired master channel cannot be restarted")
        reader = StdinCommandHandler(self._log)
        # The answers are bracketed by the serving-side pass pair
        # (status_pass_start/status_pass_end): preview_start/preview_end belong to
        # the front-end's own preview cycles (see MasterSyncStatus.run_now).
        reader.register("PREVIEW", lambda **_kw: self._status.request())
        # A master is the source of the share: there is nothing to pull, but the
        # command must still acknowledge by refreshing the reported status.
        reader.register("SYNC", lambda **_kw: self._status.request())
        reader.register("PEERS", lambda **_kw: _emit_current_presence())
        self._reader = reader
        self._stop.clear()
        self._thread = threading.Thread(
            target=reader.run_in_thread,
            args=(self._stop,),
            name="hsync-stdin-master",
            daemon=True,
        )
        self._thread.start()
        self.refresh()

    def refresh(self) -> None:
        """(Re)wire the change hooks and ask for a classification."""
        store = self._p2p_server.inventory_store
        if store is not None:
            store.set_change_callback(self._on_store_change)
        self._p2p_ws_server.set_local_change_callback(self.local_change)
        self._status.request()

    def _on_store_change(self) -> None:
        """Mirror committed inventories into the roster, then request a pass."""
        from hsync_client.p2p.presence import get_active

        store = self._p2p_server.inventory_store
        coordinator = get_active()
        if store is not None and coordinator is not None:
            published = set(store.published_session_cids())
            coordinator.note_inventory_batch(
                store.live_session_cids(),
                published,
                commit_epoch=store.commit_epoch(),
            )
        self._status.request()

    def local_change(self) -> None:
        """The served share changed on disk: refresh the listing, re-classify.

        Runs from the watchdog thread on every create/modify/delete/rename of
        the share, the files a device uploads included. Without it the next
        pass compares the share with a listing up to
        ``master_status.LOCAL_CACHE_TTL_S`` old (and nothing else wakes the
        role when only its own folder changed), so a front-end keeps seeing the
        transfers a completed cycle already applied.
        """
        self._status.invalidate_local()
        self._status.request()

    def stop(self) -> None:
        """Stop reading commands and detach from the change hooks (idempotent)."""
        self._retired = True
        store = self._p2p_server.inventory_store
        if store is not None:
            store.set_change_callback(None)
        self._p2p_ws_server.set_local_change_callback(None)
        reader, self._reader = self._reader, None
        self._stop.set()
        if reader is not None:
            reader.stop_thread()
        thread, self._thread = self._thread, None
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)

    def retire(self, timeout: float = MASTER_STATUS_STOP_TIMEOUT_S) -> bool:
        """Detach the serving role and drain its classification worker.

        Returns ``True`` only when no ``status_pass_*`` burst can be emitted after
        the call, so the caller may start requester work (preview, initial sync)
        without its comparison counters being reset by the serving pass.
        ``False`` means the worker is still running: the caller must fail closed
        (not switch roles) and may retry once the pass ends. The channel is
        single-use; a later master stint builds a fresh one.
        """
        self.stop()
        return self._status.stop(timeout=timeout)

    def close(self) -> None:
        """Full shutdown: stop the reader and the classification worker."""
        self.stop()
        self._status.stop()

    def invalidate_local(self) -> None:
        """The share changed on disk: do not reuse the cached listing."""
        self._status.invalidate_local()
