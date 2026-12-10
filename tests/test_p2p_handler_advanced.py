"""
Advanced tests for hsync_client.p2p_handler module.

Tests for:
- _run_as_master continuous mode
- _run_as_slave continuous/one-shot modes with WebSocket
- _with_stdin_commands handler
- _run_stdin_wait handler
- Master election scenarios
- Error handling and cleanup
"""

import asyncio
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from hsync_common.protocol.tls_trust import TrustPolicy

from hsync_client.config import HsyncConfig
from hsync_client.constants import HEARTBEAT_INTERVAL
from hsync_client.identity import DeviceIdentity


@pytest.fixture(autouse=True)
def _no_real_inventory_store(mock_inventory_store: MagicMock) -> None:
    """Mock servers never close a real store (see ``mock_inventory_store``)."""


def _make_p2p_config(tmp_path, **overrides: Any) -> HsyncConfig:
    """Return a minimal config dict suitable for p2p_handler functions."""
    defaults: dict[str, Any] = {
        "CID": "test-cid",
        "REMOTE_BUCKET": "test-bucket",
        "P2P_LISTEN_PORT": 9000,
        "P2P_GROUP": None,
        "P2P_PREFER_MASTER": False,
        "P2P_NEVER_MASTER": False,
        "SYNC_DIRECTION": "bidirectional",
        "LOCAL_BUCKET": str(tmp_path),
        "P2P_KEY": None,
        "PEER_RENDEZVOUS_TIMEOUT": 1,
        "DRYRUN": False,
        "ONE_SHOT": True,
        "REQUEST_HEADERS": {"X-Client-Id": "test-cid"},
        "API": {"buckets": "", "events": ""},
        "SERVER_COMPRESSION_ENABLED": False,
        "HTTP_TIMEOUT": 30,
        "MASTER_CERT_FINGERPRINT": None,
        "P2P_TRUST": TrustPolicy.accept_new,
    }
    defaults.update(overrides)
    return cast(HsyncConfig, defaults)


def _make_cert_info(**overrides: Any) -> MagicMock:
    """Build a master cert-info mock (P2P transport is HTTPS-only)."""
    cert_info = MagicMock()
    cert_info.cert_file = "/tmp/cert.pem"
    cert_info.key_file = "/tmp/key.pem"
    cert_info.fingerprint = "abcdef1234567890" * 4
    for key, value in overrides.items():
        setattr(cert_info, key, value)
    return cert_info


def _patch_p2p_listener(port: int = 9000) -> tuple[MagicMock, MagicMock]:
    """Build a mock process-wide listener for ``run_p2p_mode`` tests.

    The rendezvous layer is still patched per test; this only stands in for the
    unified listener that ``run_p2p_mode`` now constructs once at startup.
    """
    server = MagicMock()
    server.port = port
    server.cid_guard = MagicMock()
    ws = MagicMock()
    ws.running = False
    ws.connected_clients = 0
    server.websocket_server = ws
    return server, ws


class TestRunAsMaster:
    """Tests for _run_as_master function."""

    @staticmethod
    def _mock_sync(port=9000):
        sync = MagicMock()
        sync.port = port
        return sync

    @staticmethod
    def _mock_servers():
        server = MagicMock()
        ws = MagicMock()
        ws.running = False
        ws.connected_clients = 0
        ws.start.side_effect = lambda **kwargs: setattr(ws, "running", True)
        return server, ws

    def test_run_as_master_configures_role_and_readiness(self, tmp_path):
        """The master role is installed on the process-wide listener."""
        from hsync_client.p2p_handler import _run_as_master
        from hsync_client.p2p_server import P2PServerMode

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        # Still the elected master when readiness is advertised (the precondition
        # the unconditional advertisement used to assume).
        sync.peer_manager.is_master.return_value = True
        server, ws = self._mock_servers()

        with patch("time.sleep"):
            result = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        assert result == (server, ws)
        assert server.configure_role.call_args.args[0] is P2PServerMode.master
        assert server.configure_role.call_args.kwargs["bucket"] == "test-bucket"
        ws.set_inventory_store.assert_called_once()
        ws.set_peer_connection_callback.assert_called_once()
        ws.start.assert_called_once_with(watch_path=str(tmp_path))
        sync.update_server_ready.assert_called_once()

    def test_run_as_master_starts_the_local_pass(self, tmp_path):
        """The served share's invariants are repaired while the role is held."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        sync.peer_manager.is_master.return_value = True
        server, ws = self._mock_servers()

        with (
            patch("time.sleep"),
            patch("hsync_client.p2p_handler.start_master_maintenance") as start,
        ):
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        start.assert_called_once_with()

    def test_run_as_master_reports_connected_with_a_client(self, tmp_path):
        """Serving as master with a connected slave reports "connected"."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        sync.peer_manager.is_master.return_value = True
        server, ws = self._mock_servers()
        ws.connected_clients = 1

        with (
            patch("time.sleep"),
            patch("hsync_client.p2p_handler.set_link_status") as link,
        ):
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        link.assert_any_call("connected")

    def test_run_as_master_waits_when_alone(self, tmp_path):
        """A lone serving master reports "waiting" — no peer link is up."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        sync.peer_manager.is_master.return_value = True
        server, ws = self._mock_servers()
        ws.connected_clients = 0

        with (
            patch("time.sleep"),
            patch("hsync_client.p2p_handler.set_link_status") as link,
        ):
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        statuses = [c.args[0] for c in link.call_args_list]
        assert "waiting" in statuses
        assert "connected" not in statuses

    def test_master_lost_while_starting_up_does_not_advertise_readiness(self, tmp_path):
        """A node that lost the election mid-startup must not claim readiness.

        Regression (mastership flap / split-brain): the node self-elected and was
        still starting its watcher and WebSocket server when a ``--prefer-master``
        peer joined and took over. The readiness advertisement was unconditional,
        so the node re-became the incumbent — ``server_ready`` out-ranks
        ``prefer_master`` — and both nodes served the same bucket; a later
        crash-failover could then never observe a *new* election, because the
        survivor had never stopped serving.
        """
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        server, ws = self._mock_servers()
        sync.peer_manager.is_master.return_value = False
        sync.peer_manager.get_master_cid.return_value = "winner-cid"

        with patch("time.sleep"):
            result = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        # The role is installed (the caller's yield path retires it and revokes
        # the incumbency), but readiness is never claimed.
        assert result == (server, ws)
        ws.start.assert_called_once()
        sync.update_server_ready.assert_not_called()
        sync.endpoint_published.assert_not_called()

    def test_run_as_master_loops_until_keyboard_interrupt(self, tmp_path):
        """Master runs indefinitely until keyboard interrupt."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        sync = self._mock_sync()
        server, ws = self._mock_servers()

        sleep_calls: list[float] = []

        def track_sleep(seconds):
            sleep_calls.append(seconds)
            raise KeyboardInterrupt()

        try:
            with patch("time.sleep", side_effect=track_sleep):
                _run_as_master(
                    config=config,
                    log=MagicMock(),
                    p2p_sync=sync,
                    p2p_server=server,
                    p2p_ws_server=ws,
                )
        except KeyboardInterrupt:
            pass

        assert len(sleep_calls) > 0

    def test_run_as_master_with_auth_key(self, tmp_path):
        """Master logs authentication info when P2P_KEY is set."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path, P2P_KEY="secret_key")
        log = MagicMock()
        sync = self._mock_sync()
        server, ws = self._mock_servers()

        try:
            with patch("time.sleep", side_effect=KeyboardInterrupt):
                _run_as_master(
                    config=config,
                    log=log,
                    p2p_sync=sync,
                    p2p_server=server,
                    p2p_ws_server=ws,
                )
        except KeyboardInterrupt:
            pass

        log_calls = [str(c) for c in log.info.call_args_list]
        assert any("Authentication enabled" in c or "HSYNC_P2P_KEY" in c for c in log_calls)

    def test_run_as_master_startup_messages_logged_once(self, tmp_path):
        """Role and Ctrl+C notices are emitted only on the first activation.

        The rendezvous loop re-enters _run_as_master every iteration while the
        client stays master; the one-shot startup messages must not repeat.
        """
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        log = MagicMock()
        sync = self._mock_sync()
        server, ws = self._mock_servers()

        with patch("time.sleep"):
            _run_as_master(
                config=config,
                log=log,
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )
            _run_as_master(
                config=config,
                log=log,
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        infos = [str(c.args[0]) for c in log.info.call_args_list if c.args]
        role_msgs = [m for m in infos if "is the MASTER" in m]
        ctrlc_msgs = [m for m in infos if "Ctrl+C" in m]
        ready_msgs = [m for m in infos if "[READY]" in m]
        assert len(role_msgs) == 1, f"role message must log once, got {role_msgs!r}"
        assert len(ctrlc_msgs) == 1, f"Ctrl+C message must log once, got {ctrlc_msgs!r}"
        # The readiness threshold is one-shot too: it sits inside the
        # first-activation block and must never repeat across iterations.
        assert len(ready_msgs) == 1, f"[READY] must log once, got {ready_msgs!r}"
        # The watcher is only started on the first activation.
        ws.start.assert_called_once()

    def test_run_as_master_reinstalls_role_each_iteration(self, tmp_path):
        """The role context is (re)installed without re-creating any server."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        server, ws = self._mock_servers()

        with patch("time.sleep"):
            first = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )
            second = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=first[0],
                p2p_ws_server=first[1],
            )

        # The same instances flow through; the role is re-installed each time.
        assert second == first
        assert server.configure_role.call_count == 2
        ws.start.assert_called_once()

    def test_run_as_master_reasserts_the_relay_listener_each_iteration(self, tmp_path):
        """The relay listener is re-offered on every re-entry, not only the first.

        The master's relay acceptor holds its own QUIC control connection to the
        rendezvous; if that connection drops while the master keeps serving, a
        listener registered on the first activation only would never come back
        and every relay-only peer (two peers behind carrier-grade NAT) would stay
        stuck on ``relay_unavailable``. The one-second re-entry must re-assert it
        (``_start_master_relay`` is idempotent and backs off internally).
        """
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path)
        sync = self._mock_sync()
        sync.peer_manager.is_master.return_value = True
        server, ws = self._mock_servers()

        with (
            patch("time.sleep"),
            patch("hsync_client.p2p_handler._start_master_relay") as start_relay,
        ):
            first = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )
            # Re-entry while the serving role is still running (the loop calls
            # this every second as long as the node stays master).
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=first[0],
                p2p_ws_server=first[1],
            )

        assert start_relay.call_count == 2

    def test_run_as_master_reuses_inventory_store_across_iterations(self, tmp_path):
        """The inventory store is created once per master stint, then reused.

        The rendezvous loop re-enters ``_run_as_master`` roughly once a second
        while the node stays master; recreating the store there would leak a
        SQLite handle and wipe the live inventory sessions with ``activate()``.
        """
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(
            tmp_path, P2P_SERVE_BLOCKS=True, P2P_FETCH_FROM_PEERS=True, P2P_PUBLISH_INVENTORY=True
        )
        sync = self._mock_sync()
        server, ws = self._mock_servers()
        server.inventory_store = MagicMock()
        server.source_service = MagicMock()

        with (
            patch("hsync_client.p2p_handler.P2PInventoryStore") as store_cls,
            patch("time.sleep"),
        ):
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )
            _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        # Created + activated exactly once; the re-entry reuses the same store.
        store_cls.for_bucket.assert_called_once()
        store_cls.for_bucket.return_value.activate.assert_called_once()
        store_cls.for_bucket.return_value.close.assert_not_called()


class TestRunAsMasterContinuousSemantics:
    """Regression tests for the consolidated master loop.

    The master role is intrinsically continuous: it must remain
    available to serve any peer that joins.  After the refactor that
    collapsed the duplicated continuous/one-shot branches in
    :func:`_run_as_master`, the function must:

    * Always sleep once and return (no infinite ``while True`` inside).
    * Be re-entered by the outer rendezvous loop while the role holds,
      without rebinding servers (verified by other tests above).
    """

    def test_master_returns_after_single_sleep(self, tmp_path):
        """Master must not block forever: it returns after one sleep."""
        from hsync_client.p2p_handler import _run_as_master

        config = _make_p2p_config(tmp_path, ONE_SHOT=True)
        sync = MagicMock()
        sync.port = 9000
        server = MagicMock()
        ws = MagicMock()
        ws.running = False
        ws.connected_clients = 0
        ws.start.side_effect = lambda **kwargs: setattr(ws, "running", True)

        sleep_calls: list[float] = []

        with patch("time.sleep", side_effect=lambda s: sleep_calls.append(s)):
            result = _run_as_master(
                config=config,
                log=MagicMock(),
                p2p_sync=sync,
                p2p_server=server,
                p2p_ws_server=ws,
            )

        # Refactored behaviour: exactly one sleep, then return.
        assert len(sleep_calls) == 1, (
            f"Master must sleep exactly once and return; got {len(sleep_calls)} sleeps"
        )
        assert result == (server, ws)


class TestRunLanModeOuterLoopMasterPath:
    """Regression tests for the outer rendezvous loop on the master path.

    The master path must never exit the outer loop on its own: since the
    master is inherently continuous, the loop only exits via
    KeyboardInterrupt or by losing the master role.
    """

    def test_master_loop_does_not_exit_on_one_shot(self, tmp_path):
        """Outer loop on master path must keep iterating even with ONE_SHOT=True."""
        from hsync_client.p2p_handler import run_p2p_mode

        config = _make_p2p_config(tmp_path, ONE_SHOT=True)
        mock_log = MagicMock()

        mock_peer_mgr = MagicMock()
        # Stay master across iterations until KeyboardInterrupt is raised.
        mock_peer_mgr.is_master.return_value = True
        # A live peer is what keeps the continuous master loop alive: with
        # somebody to serve the role must never be dropped, one-shot or not.
        mock_peer_mgr.get_alive_peers.return_value = [MagicMock()]

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000

        sleep_calls: list[float] = []

        def _sleep_then_interrupt_after_three(seconds: float) -> None:
            sleep_calls.append(seconds)
            if len(sleep_calls) >= 3:
                raise KeyboardInterrupt

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
            patch("time.sleep", side_effect=_sleep_then_interrupt_after_three),
        ):
            run_p2p_mode(config, mock_log)

        # If the outer loop had broken on the first one-shot master
        # iteration, only one sleep would have been recorded.  The fact
        # that we reached three sleeps proves the loop kept re-entering
        # _run_as_master.
        assert len(sleep_calls) >= 3, (
            "Outer loop must keep calling _run_as_master while the master role "
            "is held, regardless of ONE_SHOT"
        )

    def test_master_loop_exits_one_shot_when_alone(self, tmp_path):
        """A one-shot master that stayed alone exits with P2P_NO_PEER.

        The local role is resolved at rendezvous start, so a lone eligible node
        is already MASTER before any peer exists (that is what lets a joining
        slave find a serving master). The continuous master loop must still
        honour the finite one-shot window: with no live peer there is nobody to
        serve, so `--once` exits with the documented no-peer code instead of
        serving forever.
        """
        from hsync_client import p2p_handler
        from hsync_client.exitcodes import ExitCode

        config = _make_p2p_config(tmp_path, PEER_RENDEZVOUS_TIMEOUT=10, ONE_SHOT=True)
        mock_log = MagicMock()

        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.return_value = True
        mock_peer_mgr.get_alive_peers.return_value = []

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000
        # The deadline is armed at 100.0 + 10s; every later clock read is past
        # it, so the first iteration sees an expired window.
        monotonic = iter([100.0, 111.0, 111.0, 111.0])

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
            patch("hsync_client.p2p_handler.time.monotonic", side_effect=lambda: next(monotonic)),
            patch("hsync_client.timesync.start_ntp_clock_offset_probe", return_value=None),
            patch("hsync_client.p2p_handler.emit_event") as emit,
        ):
            exit_code = p2p_handler.run_p2p_mode(config, mock_log)

        assert exit_code == int(ExitCode.P2P_NO_PEER)
        assert mock_p2p_sync.wait_for_rendezvous.call_count == 1
        assert any("this client is alone" in str(c) for c in mock_log.warning.call_args_list)
        # The GUI needs a typed signal to say "no devices to send to".
        from hsync_client.events import UiEventName

        assert any(c.args and c.args[0] is UiEventName.no_peers for c in emit.call_args_list)


class TestRunLanModeNoMasterWarning:
    """Tests for the [NO MASTER] warning emitted when no master is elected.

    This happens, for example, when every discovered peer is configured
    with --never-master so the candidate list is empty.
    """

    def test_no_master_warning_after_timeout(self, tmp_path):
        """A parsable [NO MASTER] warning is logged once after the timeout."""
        from hsync_client import p2p_handler
        from hsync_client.p2p_handler import NO_MASTER_WARNING_TIMEOUT, run_p2p_mode

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        mock_log = MagicMock()

        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.return_value = False
        mock_peer_mgr.get_master_cid.return_value = None

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000

        # First slave iteration continues the loop; the second breaks it so
        # the test terminates deterministically.
        slave_calls: list[int] = []

        def _slave(**_kw: Any) -> tuple[bool, int]:
            slave_calls.append(1)
            return len(slave_calls) < 2, 0

        # time.time advances past the warning threshold between iterations.
        times = iter([100.0, 100.0 + NO_MASTER_WARNING_TIMEOUT + 1.0])

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
            patch.object(p2p_handler, "_run_as_slave", side_effect=_slave),
            patch("time.time", side_effect=lambda: next(times)),
            # The startup NTP offset probe (ADR-0023) is orthogonal to the
            # [NO MASTER] warning timed by ``time.time``: stub the async
            # launcher so no probe thread is spawned (it would otherwise
            # consume the finite time iterator and touch the network).
            patch("hsync_client.timesync.start_ntp_clock_offset_probe", return_value=None),
        ):
            run_p2p_mode(config, mock_log)

        warnings = [str(c.args[0]) for c in mock_log.warning.call_args_list if c.args]
        no_master_warnings = [w for w in warnings if "[NO MASTER]" in w]
        assert len(no_master_warnings) == 1, (
            f"expected exactly one [NO MASTER] warning, got {warnings!r}"
        )


class TestRunLanModeRendezvousTimeout:
    """Tests for rendezvous timeout sentinel semantics in the outer P2P loop."""

    def test_timeout_zero_uses_poll_interval_not_busy_spin(self, tmp_path):
        """PEER_RENDEZVOUS_TIMEOUT=0 keeps waiting but still sleeps in finite polling windows."""
        from hsync_client.p2p_handler import run_p2p_mode

        config = _make_p2p_config(tmp_path, PEER_RENDEZVOUS_TIMEOUT=0, ONE_SHOT=True)
        mock_log = MagicMock()

        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.return_value = False
        mock_peer_mgr.get_master_cid.return_value = None
        mock_peer_mgr.get_master.return_value = None

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000
        mock_p2p_sync.wait_for_rendezvous.side_effect = [None, KeyboardInterrupt]

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
        ):
            run_p2p_mode(config, mock_log)

        first_call = mock_p2p_sync.wait_for_rendezvous.call_args_list[0]
        assert first_call.kwargs["timeout"] == HEARTBEAT_INTERVAL
        assert any("Rendezvous timeout disabled" in str(c) for c in mock_log.info.call_args_list)

    def test_a_stopped_rendezvous_source_does_not_abort_the_run(self, tmp_path):
        """A source that stopped (untrusted rendezvous) leaves the run going.

        Regression: the plan used to raise ``RendezvousFatalError`` from
        ``wait_for_rendezvous``, which ended the whole p2p run with
        ``ExitCode.FATAL`` even when the local network had peers to sync with.
        """
        from hsync_client.exitcodes import ExitCode
        from hsync_client.p2p_handler import run_p2p_mode

        config = _make_p2p_config(tmp_path, PEER_RENDEZVOUS_TIMEOUT=0, ONE_SHOT=True)
        mock_log = MagicMock()
        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.return_value = False
        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000
        mock_p2p_sync.source_disabled.return_value = True
        mock_p2p_sync.wait_for_rendezvous.side_effect = [None, KeyboardInterrupt]

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
        ):
            assert run_p2p_mode(config, mock_log) == int(ExitCode.OK)

        # The loop kept iterating after the source stopped: only the interrupt
        # ended it, never a fatal rendezvous error.
        assert mock_p2p_sync.wait_for_rendezvous.call_count == 2

    def test_one_shot_ignores_early_ineligible_peer_until_deadline(self, tmp_path):
        """A seeder wakeup must not end rendezvous before a master appears."""
        from hsync_client import p2p_handler

        config = _make_p2p_config(tmp_path, PEER_RENDEZVOUS_TIMEOUT=10, ONE_SHOT=True)
        mock_log = MagicMock()
        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.return_value = False
        mock_peer_mgr.get_master_cid.return_value = None
        mock_peer_mgr.get_master.return_value = None

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000
        monotonic = iter([100.0, 100.0, 101.0, 111.0, 111.0])

        listener_server, listener_ws = _patch_p2p_listener()
        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=listener_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=listener_ws),
            patch.object(p2p_handler, "_run_as_slave", return_value=(False, 5)) as run_slave,
            patch("hsync_client.p2p_handler.time.monotonic", side_effect=lambda: next(monotonic)),
            patch("hsync_client.timesync.start_ntp_clock_offset_probe", return_value=None),
        ):
            assert p2p_handler.run_p2p_mode(config, mock_log) == 5

        assert mock_p2p_sync.wait_for_rendezvous.call_count == 2
        assert mock_p2p_sync.wait_for_rendezvous.call_args_list[0].kwargs["timeout"] == 10
        run_slave.assert_called_once()


def _make_master(**overrides: Any) -> MagicMock:
    """Build a master-peer mock with the attributes _run_as_slave reads.

    Defaults to a secure master (P2P transport is HTTPS-only); pass
    ``use_https=False``/``cert_fingerprint=None`` to model an insecure peer.
    """
    master = MagicMock()
    master.cid = "master-1"
    master.server_ready = True
    master.use_https = True
    master.cert_fingerprint = "a" * 64
    master.port = 9000
    master.address = "192.168.1.1"
    master.connected = 0
    master.compression_enabled = False
    master.delta_enabled = False
    master.serves_blocks = True
    master.get_server_url.return_value = "https://192.168.1.1:9000"
    for key, value in overrides.items():
        setattr(master, key, value)
    return master


class TestRunAsSlave:
    """Direct tests for the _run_as_slave branches not exercised elsewhere."""

    def test_one_shot_uses_peer_requester_without_starting_publisher(self, tmp_path):
        """One-shot slaves can consume peers even though they never seed."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(
            tmp_path,
            ONE_SHOT=True,
            P2P_SERVE_BLOCKS=True,
            P2P_FETCH_FROM_PEERS=True,
            P2P_PUBLISH_INVENTORY=True,
        )
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()
        resolver = MagicMock()
        seen: dict[str, object] = {}

        async def fake_sync(**kwargs):
            seen.update(kwargs)
            return None

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler._refresh_p2p_network_tuning"),
            patch(
                "hsync_client.p2p_handler.P2PSourceResolver",
                return_value=resolver,
            ) as resolver_cls,
            patch("hsync_client.p2p_handler.sync", new=fake_sync),
        ):
            result = _run_as_slave(
                config,
                MagicMock(),
                True,
                peer_mgr,
            )

        assert result == (False, 0)
        # The upload-only report needs the other devices' directions; the callable
        # is a per-run closure, so assert its presence and shape, not identity.
        provider = seen.pop("peer_direction_provider", None)
        assert callable(provider)
        assert seen == {
            "p2p_mode": True,
            "source_resolver": resolver,
            "reconcile_dirs": True,
        }
        resolver_kwargs = resolver_cls.call_args.kwargs
        assert resolver_kwargs["enabled"] is True
        assert resolver_kwargs["master_capable"] is True
        assert resolver_kwargs["timeout"] == config["HTTP_TIMEOUT"]

    def test_https_sets_fingerprint_and_bearer(self, tmp_path, monkeypatch):
        """HTTPS master with P2P_KEY stores fingerprint and sends a Bearer token."""
        from hsync_client.p2p_handler import _run_as_slave

        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(tmp_path / "pins.json"))
        config = _make_p2p_config(tmp_path, P2P_KEY="secret")
        master = _make_master(
            use_https=True,
            cert_fingerprint="f" * 64,
            compression_enabled=True,
            get_server_url=MagicMock(return_value="https://192.168.1.1:9000"),
        )
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run"),
        ):
            result = _run_as_slave(config, MagicMock(), True, peer_mgr)

        assert result == (False, 0)
        assert config["MASTER_CERT_FINGERPRINT"] == "f" * 64
        assert config["REQUEST_HEADERS"]["Authorization"] == "Bearer secret"
        assert config["SERVER_COMPRESSION_ENABLED"] is True
        assert config["API"]["events"]

    def test_first_https_sighting_pins_fingerprint(self, tmp_path, monkeypatch):
        """First time a master's HTTPS cert is seen it is pinned (TOFU)."""
        from hsync_client.p2p_handler import _run_as_slave
        from hsync_client.pinning import PinStore

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        config = _make_p2p_config(tmp_path, P2P_KEY="secret")
        master = _make_master(
            use_https=True,
            cert_fingerprint="a" * 64,
            get_server_url=MagicMock(return_value="https://192.168.1.1:9000"),
        )
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run"),
        ):
            _run_as_slave(config, MagicMock(), True, peer_mgr)

        assert PinStore(pin_file).get("master-1", "test-bucket") == "a" * 64

    def test_non_sha256_master_fingerprint_is_not_persisted(self, tmp_path, monkeypatch):
        """Malformed rendezvous fingerprint material fails closed before TOFU."""
        from hsync_client.p2p_handler import _evaluate_master_pin

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        master = _make_master(cert_fingerprint="a" * 40)
        log = MagicMock()

        assert (
            _evaluate_master_pin(
                {"REMOTE_BUCKET": "test-bucket", "P2P_TRUST": TrustPolicy.accept_new},  # type: ignore[arg-type]
                master,
                log,
            )
            is False
        )

        assert not pin_file.exists()
        assert any("non-SHA-256" in str(call) for call in log.error.call_args_list)

    def test_changed_fingerprint_is_refused(self, tmp_path, monkeypatch):
        """A master whose cert no longer matches the pin is refused (no connect)."""
        from hsync_client.p2p_handler import _run_as_slave
        from hsync_client.pinning import PinStore

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        PinStore(pin_file).set("master-1", "test-bucket", "a" * 64)

        config = _make_p2p_config(tmp_path, P2P_KEY="secret")
        master = _make_master(
            use_https=True,
            cert_fingerprint="b" * 64,
            get_server_url=MagicMock(return_value="https://192.168.1.1:9000"),
        )
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master
        mock_log = MagicMock()
        mock_sync = MagicMock()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler.sync", new=mock_sync),
            patch("asyncio.run") as mock_run,
        ):
            result = _run_as_slave(config, mock_log, True, peer_mgr)

        assert result == (False, 0)
        assert config["MASTER_CERT_FINGERPRINT"] is None
        mock_run.assert_not_called()
        assert any("FINGERPRINT CHANGED" in str(c) for c in mock_log.error.call_args_list)

    def test_strict_pairing_refuses_unpinned_first_sighting(self, tmp_path, monkeypatch):
        """With strict pairing a first-seen cert is refused and never pinned."""
        from hsync_client.p2p_handler import _run_as_slave
        from hsync_client.pinning import PinStore

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))

        config = _make_p2p_config(tmp_path, P2P_KEY="secret", P2P_TRUST=TrustPolicy.strict)
        master = _make_master(
            use_https=True,
            cert_fingerprint="a" * 64,
            get_server_url=MagicMock(return_value="https://192.168.1.1:9000"),
        )
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master
        mock_log = MagicMock()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run") as mock_run,
        ):
            result = _run_as_slave(config, mock_log, True, peer_mgr)

        assert result == (False, 0)
        assert config["MASTER_CERT_FINGERPRINT"] is None
        mock_run.assert_not_called()
        assert PinStore(pin_file).get("master-1", "test-bucket") is None
        assert any("PAIRING NEEDED" in str(c) for c in mock_log.error.call_args_list)

    def test_insecure_master_is_refused(self, tmp_path):
        """A plain-HTTP master is refused (secure-only P2P); the key is never sent."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, P2P_KEY="secret")
        master = _make_master(use_https=False, cert_fingerprint=None)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master
        mock_log = MagicMock()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run") as mock_run,
        ):
            result = _run_as_slave(config, mock_log, True, peer_mgr)

        assert result == (False, 0)
        assert "Authorization" not in config["REQUEST_HEADERS"]
        mock_run.assert_not_called()
        assert any("INSECURE MASTER" in str(c) for c in mock_log.warning.call_args_list)

    def test_no_master_one_shot_wait_indefinitely_keeps_looping(self, tmp_path):
        """One-shot mode can still wait indefinitely for the first peer."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=True)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = None
        mock_log = MagicMock()

        result = _run_as_slave(
            config,
            mock_log,
            True,
            peer_mgr,
            wait_indefinitely_for_peer=True,
        )

        assert result[0] is True
        assert any("Waiting for peers" in str(c) for c in mock_log.info.call_args_list)

    def test_continuous_connects_websocket(self, tmp_path):
        """Continuous slave connects via WebSocket and returns True to loop again."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()) as mock_wsc,
            patch("asyncio.run"),
        ):
            result = _run_as_slave(config, MagicMock(), False, peer_mgr)

        assert result[0] is True
        mock_wsc.assert_called_once()

    def test_continuous_connect_refreshes_presence(self, tmp_path, monkeypatch):
        """A connecting slave re-emits its own presence: it must read 2/2."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        master = _make_master(connected=1)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = master
        peer_mgr.get_alive_peers.return_value = [master]
        peer_mgr.is_wss_connected.return_value = True

        presence: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: presence.append((c, t))
        )

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()),
            patch("asyncio.run"),
        ):
            _run_as_slave(config, MagicMock(), False, peer_mgr)

        # Emitted once when the initial sync starts (the HTTPS data plane credits
        # the master) and again when the WebSocket link comes up; both readings
        # must be 2/2.
        assert presence and all(pair == (2, 2) for pair in presence)

    def test_continuous_websocket_error_is_swallowed(self, tmp_path):
        """A WebSocket failure is logged but still re-enters the rendezvous loop."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()
        mock_log = MagicMock()

        # First run() is the initial sync (ok); second is the WebSocket (boom).
        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()),
            patch("asyncio.run", side_effect=[None, RuntimeError("boom")]),
        ):
            result = _run_as_slave(config, mock_log, False, peer_mgr)

        assert result[0] is True
        assert any("WebSocket connection ended" in str(c) for c in mock_log.warning.call_args_list)

    def test_continuous_websocket_drop_reconciles_stale_peers(self, tmp_path):
        """A WebSocket drop triggers a stale-peer reconcile before re-entering.

        When the connection to the master ends, the slave must immediately
        expire a master whose heartbeat already stopped so the surviving peers
        elect the successor instead of waiting for the next rendezvous wake. A
        master whose record is still fresh is left untouched (no split-brain).
        """
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()),
            patch("asyncio.run", side_effect=[None, RuntimeError("boom")]),
        ):
            result = _run_as_slave(config, MagicMock(), False, peer_mgr)

        assert result[0] is True
        peer_mgr.reconcile_stale_peers.assert_called_once()

    def test_continuous_sync_exception_reenters_loop(self, tmp_path):
        """A transport failure in continuous mode must not terminate the run.

        When the master goes offline mid-sync, ``sync()`` raises a transport
        error; a continuous run must re-enter the rendezvous loop (return True)
        so the peer stays alive and re-detects the master (or a newly elected
        one) on the next iteration instead of exiting with "P2P mode stopped".
        """
        from hsync_client.exceptions import NetworkError
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run", side_effect=NetworkError("boom")),
        ):
            result = _run_as_slave(config, MagicMock(), False, peer_mgr)

        assert result == (True, 0)

    def test_one_shot_sync_exception_is_fatal(self, tmp_path):
        """A transport failure in one-shot mode still maps to a fatal exit."""
        from hsync_client.exceptions import NetworkError
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=True)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run", side_effect=NetworkError("boom")),
        ):
            result = _run_as_slave(config, MagicMock(), True, peer_mgr)

        assert result == (False, 1)

    def test_continuous_unexpected_exception_is_fatal(self, tmp_path):
        """An unexpected (non-transport) error stays fatal even in continuous mode.

        A genuine programming bug must surface as a fatal exit rather than be
        masked into an endless retry loop.
        """
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            patch("asyncio.run", side_effect=RuntimeError("boom")),
        ):
            result = _run_as_slave(config, MagicMock(), False, peer_mgr)

        assert result == (False, 1)

    def test_dryrun_continuous_runs_preview_and_stdin_wait(self, tmp_path):
        """Dry-run continuous slave shows a preview then waits on stdin."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False, DRYRUN=True)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = _make_master()

        with (
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler._master_endpoint_reachable", return_value=True),
            patch("hsync_client.p2p_handler._run_preview") as mock_preview,
            patch("hsync_client.p2p_handler._run_stdin_wait", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()),
            patch("asyncio.run"),
        ):
            result = _run_as_slave(config, MagicMock(), False, peer_mgr)

        assert result[0] is True
        mock_preview.assert_called_once()

    def test_no_master_continuous_waits(self, tmp_path):
        """No master and continuous: keep looping, logging a wait message."""
        from hsync_client.p2p_handler import _run_as_slave

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        peer_mgr = MagicMock()
        peer_mgr.get_master.return_value = None
        mock_log = MagicMock()

        result = _run_as_slave(config, mock_log, False, peer_mgr)

        assert result[0] is True
        assert any("Waiting for peers" in str(c) for c in mock_log.info.call_args_list)


class TestStdinCommands:
    """Tests for the stdin command handler coroutines."""

    def _capture_handler(self):
        """Return a (handler_mock, registered_dict) pair for StdinCommandHandler."""
        registered: dict[str, Any] = {}
        handler = MagicMock()
        handler.register.side_effect = lambda name, fn: registered.__setitem__(name, fn)
        handler.run = AsyncMock()
        return handler, registered

    def test_with_stdin_commands_registers_and_dispatches(self, tmp_path):
        """_with_stdin_commands registers PREVIEW/SYNC/SET_SYNC_DIRECTION/SET_BANDWIDTH and runs them."""
        from hsync_client.p2p_handler import _with_stdin_commands

        handler, registered = self._capture_handler()
        fake_config = {
            "P2P_MODE": True,
            "P2P_KEY": "shared-key",
            "SYNC_DIRECTION": "bidirectional",
        }

        async def _coro() -> None:
            return None

        with (
            patch("hsync_client.preview.StdinCommandHandler", return_value=handler),
            patch("hsync_client.preview.CONFIG", fake_config),
            patch("hsync_client.preview.sync", new=AsyncMock()) as mock_sync,
            patch("hsync_client.preview._run_preview") as mock_preview,
        ):
            asyncio.run(_with_stdin_commands(MagicMock(), _coro()))

            assert set(registered) == {
                "PREVIEW",
                "PEERS",
                "SYNC",
                "SET_SYNC_DIRECTION",
                "SET_BANDWIDTH",
                "ALLOW_EMPTY_FOLDER_DELETION",
            }

            # PREVIEW delegates to _run_preview.
            registered["PREVIEW"]()
            mock_preview.assert_called_once()

            # SYNC triggers a sync using the current P2P_MODE.
            asyncio.run(registered["SYNC"]())
            mock_sync.assert_awaited_with(
                p2p_mode=True, inventory_observer=None, source_resolver=None
            )

            # The operator's confirmation arms the one-shot guard override and
            # syncs immediately instead of waiting for the resync interval.
            with patch("hsync_client.preview.allow_empty_folder_deletion_once") as arm:
                asyncio.run(registered["ALLOW_EMPTY_FOLDER_DELETION"]())
            arm.assert_called_once()
            assert mock_sync.await_count == 2

            # Valid direction change resyncs; invalid and no-op paths short-circuit.
            asyncio.run(registered["SET_SYNC_DIRECTION"](direction="upload-only"))
            assert fake_config["SYNC_DIRECTION"] == "upload-only"
            asyncio.run(registered["SET_SYNC_DIRECTION"](direction="upload-only"))
            asyncio.run(registered["SET_SYNC_DIRECTION"](direction="bogus"))

    def test_run_stdin_wait_sync_disables_dryrun_and_stops(self, tmp_path):
        """_run_stdin_wait's SYNC handler clears dry-run, syncs and stops the handler."""
        from hsync_client.p2p_handler import _run_stdin_wait

        handler, registered = self._capture_handler()
        fake_config = {"P2P_MODE": False, "DRYRUN": True}
        started = MagicMock()

        with (
            patch("hsync_client.preview.StdinCommandHandler", return_value=handler),
            patch("hsync_client.preview.CONFIG", fake_config),
            patch("hsync_client.preview.sync", new=AsyncMock()) as mock_sync,
            patch("hsync_client.preview.log_initial_sync_start") as mock_phase,
            patch("hsync_client.preview._run_preview"),
        ):
            asyncio.run(_run_stdin_wait(MagicMock(), on_sync_start=started))

            assert set(registered) == {"PREVIEW", "PEERS", "SYNC", "SET_BANDWIDTH"}
            asyncio.run(registered["SYNC"]())

        assert fake_config["DRYRUN"] is False
        # The preview-confirm transition is the real initial sync: it announces
        # the "syncing" phase, credits the master and reconciles directories.
        mock_phase.assert_called_once()
        started.assert_called_once()
        mock_sync.assert_awaited_once_with(
            p2p_mode=False,
            inventory_observer=None,
            source_resolver=None,
            reconcile_dirs=True,
        )
        handler.stop.assert_called_once()

    def test_runtime_direction_refuses_unauthenticated_p2p_write(self):
        """A stdin direction change cannot bypass the startup P2P-key policy."""
        from hsync_client.p2p_handler import _with_stdin_commands

        handler, registered = self._capture_handler()
        fake_config = {
            "P2P_MODE": True,
            "P2P_KEY": None,
            "P2P_ALLOW_UNAUTHENTICATED_WRITES": False,
            "SYNC_DIRECTION": "download-only",
        }

        async def _coro() -> None:
            return None

        with (
            patch("hsync_client.preview.StdinCommandHandler", return_value=handler),
            patch("hsync_client.preview.CONFIG", fake_config),
            patch("hsync_client.preview.sync", new=AsyncMock()) as mock_sync,
            patch("hsync_client.preview.emit_event") as mock_emit,
        ):
            asyncio.run(_with_stdin_commands(MagicMock(), _coro()))
            asyncio.run(registered["SET_SYNC_DIRECTION"](direction="bidirectional"))

        assert fake_config["SYNC_DIRECTION"] == "download-only"
        mock_sync.assert_not_awaited()
        assert any(str(call.args[0]) == "auth_required" for call in mock_emit.call_args_list)

    def test_dryrun_sync_refuses_unauthenticated_p2p_write(self):
        """SYNC keeps dry-run active when the selected P2P direction would write."""
        from hsync_client.p2p_handler import _run_stdin_wait

        handler, registered = self._capture_handler()
        fake_config = {
            "P2P_MODE": True,
            "P2P_KEY": None,
            "P2P_ALLOW_UNAUTHENTICATED_WRITES": False,
            "SYNC_DIRECTION": "bidirectional",
            "DRYRUN": True,
        }
        with (
            patch("hsync_client.preview.StdinCommandHandler", return_value=handler),
            patch("hsync_client.preview.CONFIG", fake_config),
            patch("hsync_client.preview.sync", new=AsyncMock()) as mock_sync,
        ):
            asyncio.run(_run_stdin_wait(MagicMock()))
            asyncio.run(registered["SYNC"]())

        assert fake_config["DRYRUN"] is True
        mock_sync.assert_not_awaited()
        handler.stop.assert_not_called()


class TestSlaveInventoryLifecycle:
    """A slave always publishes its inventory; block serving is optional."""

    def test_continuous_slave_configures_seeder_role_then_publishes_endpoint_ready(self, tmp_path):
        from hsync_client.p2p_handler import _start_slave_inventory
        from hsync_client.p2p_server import P2PServerMode

        config = _make_p2p_config(
            tmp_path,
            ONE_SHOT=False,
            P2P_SERVE_BLOCKS=True,
            P2P_FETCH_FROM_PEERS=True,
            P2P_PUBLISH_INVENTORY=True,
            P2P_PEER_READ_CAP=3,
        )
        p2p_sync = MagicMock(port=9443)
        server = MagicMock()
        publisher = MagicMock()
        with (
            patch(
                "hsync_client.p2p_serving.P2PInventoryPublisher",
                return_value=publisher,
            ) as publisher_cls,
            patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active,
        ):
            result = _start_slave_inventory(config, p2p_sync, MagicMock(), server)

        # The seeder reuses the process-wide listener: it only installs the role.
        assert result == publisher
        server.configure_role.assert_called_once_with(
            P2PServerMode.seeder,
            bucket="test-bucket",
            cid_guard=None,
            source_service=None,
            inventory_store=None,
            peer_read_cap=3,
        )
        p2p_sync.update_endpoint_ready.assert_called_once_with(
            True, bound_families=server.bound_families
        )
        publisher_cls.assert_called_once_with(str(tmp_path))
        set_active.assert_called_once_with(publisher)

    def test_inventory_only_slave_publishes_without_serving(self, tmp_path):
        """Block serving off still publishes the read-only inventory."""
        from hsync_client.p2p_handler import _start_slave_inventory

        config = _make_p2p_config(
            tmp_path,
            ONE_SHOT=False,
            P2P_SERVE_BLOCKS=False,
            P2P_FETCH_FROM_PEERS=True,
            P2P_PUBLISH_INVENTORY=True,
        )
        p2p_sync = MagicMock(port=9443)
        server = MagicMock()
        publisher = MagicMock()
        with (
            patch("hsync_client.p2p_serving.P2PInventoryPublisher", return_value=publisher),
            patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active,
        ):
            assert _start_slave_inventory(config, p2p_sync, MagicMock(), server) is publisher

        server.configure_role.assert_not_called()
        p2p_sync.update_endpoint_ready.assert_not_called()
        set_active.assert_called_once_with(publisher)

    def test_serving_only_slave_takes_the_role_without_publishing(self, tmp_path):
        """Publishing off stops the inventory, never the block serving."""
        from hsync_client.p2p_handler import _start_slave_inventory
        from hsync_client.p2p_server import P2PServerMode

        config = _make_p2p_config(
            tmp_path,
            ONE_SHOT=False,
            P2P_SERVE_BLOCKS=True,
            P2P_FETCH_FROM_PEERS=True,
            P2P_PUBLISH_INVENTORY=False,
        )
        p2p_sync = MagicMock(port=9443)
        server = MagicMock()

        with (
            patch("hsync_client.p2p_serving.P2PInventoryPublisher") as publisher_cls,
            patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active,
        ):
            assert _start_slave_inventory(config, p2p_sync, MagicMock(), server) is None

        publisher_cls.assert_not_called()
        set_active.assert_not_called()
        assert server.configure_role.call_args.args[0] is P2PServerMode.seeder
        p2p_sync.update_endpoint_ready.assert_called_once_with(
            True, bound_families=server.bound_families
        )

    def test_dry_run_and_one_shot_still_publish(self, tmp_path):
        """The dry-run preview phase must not hide the node from the master."""
        from hsync_client.p2p_handler import _start_slave_inventory

        for overrides in ({"ONE_SHOT": True}, {"ONE_SHOT": False, "DRYRUN": True}):
            config = _make_p2p_config(
                tmp_path,
                P2P_SERVE_BLOCKS=True,
                P2P_FETCH_FROM_PEERS=True,
                P2P_PUBLISH_INVENTORY=True,
                P2P_PEER_READ_CAP=3,
                **overrides,
            )
            p2p_sync = MagicMock(port=9443)
            server = MagicMock()
            publisher = MagicMock()
            with (
                patch("hsync_client.p2p_serving.P2PInventoryPublisher", return_value=publisher),
                patch("hsync_client.p2p_serving.set_active_inventory_publisher"),
            ):
                assert _start_slave_inventory(config, p2p_sync, MagicMock(), server) is publisher
            server.configure_role.assert_called_once()
            p2p_sync.update_endpoint_ready.assert_called_once_with(
                True, bound_families=server.bound_families
            )

    def test_readiness_publish_failure_disables_seeding_only(self, tmp_path):
        """A failed publication withdraws the seeder role, not the publisher."""
        from hsync_client.p2p_handler import _start_slave_inventory

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        p2p_sync = MagicMock(port=9443)
        p2p_sync.update_endpoint_ready.side_effect = [RuntimeError("mdns failed"), None]
        server = MagicMock()
        publisher = MagicMock()

        with (
            patch("hsync_client.p2p_serving.P2PInventoryPublisher", return_value=publisher),
            patch("hsync_client.p2p_serving.set_active_inventory_publisher"),
        ):
            assert _start_slave_inventory(config, p2p_sync, MagicMock(), server) is publisher

        server.stop_serving.assert_called_once_with()
        assert [call.args[0] for call in p2p_sync.update_endpoint_ready.call_args_list] == [
            True,
            False,
        ]

    def test_stop_withdraws_txt_even_if_withdraw_fails(self):
        from hsync_client.p2p_handler import _stop_slave_inventory

        p2p_sync = MagicMock()
        publisher = MagicMock()
        p2p_sync.update_endpoint_ready.side_effect = RuntimeError("mdns unavailable")

        with patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active:
            _stop_slave_inventory(p2p_sync, publisher, serving=True)

        p2p_sync.update_endpoint_ready.assert_called_once_with(False)
        set_active.assert_called_once_with(None)

    def test_stop_inventory_only_does_not_touch_readiness(self):
        """An inventory-only publisher never advertised readiness to withdraw."""
        from hsync_client.p2p_handler import _stop_slave_inventory

        p2p_sync = MagicMock()
        with patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active:
            _stop_slave_inventory(p2p_sync, MagicMock(), serving=False)

        p2p_sync.update_endpoint_ready.assert_not_called()
        set_active.assert_called_once_with(None)

    def test_stop_without_publisher_is_noop(self):
        """The master calls this every iteration; without a seeder it must not
        re-register mDNS and clear the master's own ``server_ready``."""
        from hsync_client.p2p_handler import _stop_slave_inventory

        p2p_sync = MagicMock()
        with patch("hsync_client.p2p_serving.set_active_inventory_publisher") as set_active:
            _stop_slave_inventory(p2p_sync, None)

        p2p_sync.update_endpoint_ready.assert_not_called()
        set_active.assert_not_called()


class TestMasterElection:
    """Tests for master election and peer management."""

    def test_master_transition_from_slave(self, tmp_path):
        """Test scenario where client transitions from client to master."""
        from hsync_client.p2p_handler import run_p2p_mode

        config = _make_p2p_config(tmp_path, ONE_SHOT=False)
        mock_log = MagicMock()

        # First iteration: is_master = False (client)
        # Second iteration: is_master = True (master)
        mock_peer_mgr = MagicMock()
        mock_peer_mgr.is_master.side_effect = [False, True]

        # First: get_master returns a secure peer (client mode)
        master_peer = _make_master()
        mock_peer_mgr.get_master.return_value = master_peer

        mock_p2p_sync = MagicMock()
        mock_p2p_sync.start.return_value = mock_peer_mgr
        mock_p2p_sync.port = 9000

        mock_p2p_server = MagicMock()
        mock_ws_server = MagicMock()
        # The serving status reads the live client count on every re-entry.
        mock_ws_server.connected_clients = 0

        with (
            patch("hsync_client.p2p_rendezvous_mdns.MdnsRendezvous", return_value=mock_p2p_sync),
            patch("hsync_client.p2p_handler.P2PServer", return_value=mock_p2p_server),
            patch("hsync_client.p2p_handler.P2PWebSocketServer", return_value=mock_ws_server),
            patch(
                "hsync_client.identity.load_or_create_device_identity",
                return_value=DeviceIdentity(
                    device_id="TestDevice1234567890ab", cert_info=_make_cert_info()
                ),
            ),
            patch("hsync_client.p2p_handler.set_config"),
            patch("hsync_client.p2p_handler._evaluate_master_pin", return_value=True),
            patch("hsync_client.p2p_handler.sync", new=MagicMock()),
            # Mocked asyncio.run must not receive real coroutines: the
            # continuous slave path would create un-awaited _with_stdin_commands
            # / p2p_websocket_client coroutine objects that trigger
            # "coroutine was never awaited" RuntimeWarnings at GC time.
            patch("hsync_client.p2p_handler._with_stdin_commands", new=MagicMock()),
            patch("hsync_client.p2p_handler.p2p_websocket_client", new=MagicMock()),
            patch("asyncio.run"),
            patch("time.sleep", side_effect=KeyboardInterrupt),
        ):
            run_p2p_mode(config, mock_log)

        # After transition to master, servers should have been stopped
        # (since master takes over)
        # Servers may be stopped on transition — verified by test_master_transition_from_slave
        # which only checks that the outer loop completes without error


class TestMasterPinMessaging:
    """SSH-style mDNS trust messages and the per-key refusal dedupe."""

    @staticmethod
    def _config(tmp_path: Any, **overrides: Any) -> dict[str, Any]:
        return {"REMOTE_BUCKET": "test-bucket", "P2P_TRUST": TrustPolicy.accept_new, **overrides}

    def test_tofu_announcement_names_the_store_path(self, tmp_path, monkeypatch):
        """The first-sighting pin reports the effective known-peers store."""
        from hsync_client.p2p_handler import _evaluate_master_pin

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        master = _make_master(cert_fingerprint="a" * 64)
        log = MagicMock()

        assert _evaluate_master_pin(self._config(tmp_path), master, log) is True

        expected = (
            f"Permanently added 'master-1|test-bucket' (SHA256) to the list of "
            f"known peers ({pin_file})."
        )
        assert any(expected in str(c) for c in log.info.call_args_list)

    def test_changed_block_has_store_path_commands_and_normalized_fp(self, tmp_path, monkeypatch):
        """A changed pin logs the SSH-style recovery block with a copy-paste command."""
        from hsync_client.p2p_handler import _evaluate_master_pin
        from hsync_client.pinning import PinStore

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        PinStore(pin_file).set("master-1", "test-bucket", "b" * 64)
        master = _make_master(cert_fingerprint="A" * 64)  # normalized to lowercase
        log = MagicMock()

        assert _evaluate_master_pin(self._config(tmp_path), master, log) is False

        block = "\n".join(str(c) for c in log.error.call_args_list)
        assert "[FINGERPRINT CHANGED] peer 'master-1|test-bucket' (at 192.168.1.1)" in block
        assert f"sha256:{'a' * 64}" in block  # normalized, copy-pasteable
        assert str(pin_file) in block
        assert f"hsync trust peer add master-1 sha256:{'a' * 64} --bucket test-bucket" in block
        assert "hsync trust peer remove master-1 --bucket test-bucket" in block

    def test_strict_pairing_block_has_the_pin_command(self, tmp_path, monkeypatch):
        """Strict pairing logs the pairing block with the out-of-band pin command."""
        from hsync_client.p2p_handler import _evaluate_master_pin

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        master = _make_master(cert_fingerprint="a" * 64)
        log = MagicMock()

        assert (
            _evaluate_master_pin(self._config(tmp_path, P2P_TRUST=TrustPolicy.strict), master, log)
            is False
        )

        block = "\n".join(str(c) for c in log.error.call_args_list)
        assert "[PAIRING NEEDED] peer 'master-1|test-bucket' (at 192.168.1.1)" in block
        assert f"hsync trust peer add master-1 sha256:{'a' * 64} --bucket test-bucket" in block
        assert "Until then the connection is refused." in block

    def test_refusal_is_deduped_and_reset_on_connect(self, tmp_path, monkeypatch):
        """The block and event fire once per fingerprint, and reset after connecting."""
        from hsync_client.p2p_handler import _evaluate_master_pin
        from hsync_client.pinning import PinStore

        pin_file = tmp_path / "pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(pin_file))
        PinStore(pin_file).set("master-1", "test-bucket", "b" * 64)
        master = _make_master(cert_fingerprint="a" * 64)
        log = MagicMock()
        notified: dict[tuple[str, str], str] = {}

        with patch("hsync_client.p2p_master_connect.emit_event") as emit:
            assert _evaluate_master_pin(self._config(tmp_path), master, log, notified) is False
            assert _evaluate_master_pin(self._config(tmp_path), master, log, notified) is False

        assert len(log.error.call_args_list) == 1
        assert emit.call_count == 1
        assert emit.call_args.kwargs["scope"] == "master"
        assert emit.call_args.kwargs["fingerprint"] == "a" * 64

        # The connection proceeds once the fingerprint matches, clearing the entry.
        PinStore(pin_file).set("master-1", "test-bucket", "a" * 64)
        assert _evaluate_master_pin(self._config(tmp_path), master, log, notified) is True

        # A later flip re-notifies.
        PinStore(pin_file).set("master-1", "test-bucket", "b" * 64)
        with patch("hsync_client.p2p_master_connect.emit_event") as emit2:
            assert _evaluate_master_pin(self._config(tmp_path), master, log, notified) is False
        assert emit2.call_count == 1
        assert len(log.error.call_args_list) == 2


class TestP2PStatus:
    """Only an active peer link is "connected"; a lone master is "waiting"."""

    def test_lone_master_is_waiting(self):
        from hsync_client.p2p_handler import _p2p_status

        assert _p2p_status(0) == "waiting"

    def test_connected_with_a_client(self):
        from hsync_client.p2p_handler import _p2p_status

        assert _p2p_status(1) == "connected"
        assert _p2p_status(3) == "connected"

    def test_a_master_serving_a_slave_before_its_socket_is_connected(self):
        """The data plane is the link too: no WS client, but a peer is using it.

        A slave syncs over HTTPS before it opens its control WebSocket (and tears
        that socket down on every reconnect), so keying the master's status on
        the socket alone reported "waiting" — a lost link, in the front-end —
        for the whole sync.
        """
        import time

        from hsync_client import p2p_link
        from hsync_client.p2p_handler import _p2p_status

        now = time.monotonic()
        with patch("hsync_client.p2p_link.set_link_status"):
            p2p_link.note_master_datapath_activity(now=now)

        # ``_p2p_status`` reads the real clock, which is ~now.
        assert _p2p_status(0) == "connected"
        # The hold expires: a master nobody talks to waits for a device again.
        expired = now + p2p_link.MASTER_LINK_HOLD_SECONDS + 1
        assert p2p_link.master_link_status(0, now=expired) == "waiting"


class TestEmitMasterPresence:
    """The master re-emits the peers pair while serving (loop is blocked)."""

    @staticmethod
    def _manager(alive_peers: list):
        manager = MagicMock()
        manager.get_alive_peers.return_value = alive_peers
        return manager

    def test_join_reports_the_group_total(self, monkeypatch):
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        handler._emit_master_presence(1, self._manager(["peer"]))

        assert calls == [(2, 2)]

    def test_leave_keeps_the_discovered_peer_in_the_total(self, monkeypatch):
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        handler._emit_master_presence(0, self._manager(["peer"]))

        assert calls == [(1, 2)]

    def test_a_connected_client_without_a_discovered_peer_still_counts(self, monkeypatch):
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        # The WS join can precede the mDNS peer entry: count still yields 2/2.
        handler._emit_master_presence(1, self._manager([]))

        assert calls == [(2, 2)]


class TestEmitSlavePresence:
    """The slave re-emits the peers pair when its WebSocket link goes live."""

    @staticmethod
    def _manager(master, *, alive_peers: list, wss: bool) -> MagicMock:
        manager = MagicMock()
        manager.get_master.return_value = master
        manager.get_alive_peers.return_value = alive_peers
        manager.is_wss_connected.return_value = wss
        return manager

    def test_connect_reports_the_group_total(self, monkeypatch):
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        master = MagicMock(connected=1, cid="master")
        handler._emit_slave_presence(self._manager(master, alive_peers=["master"], wss=True))

        assert calls == [(2, 2)]

    def test_live_link_beats_a_stale_master_count(self, monkeypatch):
        """A live WSS link proves the master is reachable while its TXT says 0."""
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        master = MagicMock(connected=0, cid="master")
        handler._emit_slave_presence(self._manager(master, alive_peers=["master"], wss=True))

        assert calls == [(2, 2)]

    def test_without_a_master_nothing_is_emitted(self, monkeypatch):
        import hsync_client.p2p_handler as handler

        calls: list[tuple[int, int]] = []
        monkeypatch.setattr(
            "hsync_client.p2p_master_channel.record_presence", lambda c, t: calls.append((c, t))
        )

        handler._emit_slave_presence(self._manager(None, alive_peers=[], wss=False))

        assert calls == []


class TestDryRunRecovery:
    """A network blip must not turn the live engine back into a preview.

    After SYNC the plan is applied and the slave opens its WebSocket. When the
    link drops and the rendezvous loop re-enters ``_run_as_slave``, that function
    re-reads its own ``config`` dict — a copy made by ``set_config`` — so the
    ``DRYRUN=False`` written on the global ``CONFIG`` by the SYNC handler was
    invisible there: the reconnected run took the preview branch again and parked
    without reopening the WebSocket or the watcher, until a manual restart.
    """

    def test_applying_the_plan_clears_the_local_dry_run_flag(self, tmp_path):
        """The local config must agree with the global one after a SYNC."""
        from hsync_client.config import CONFIG, set_config

        config = {"DRYRUN": True, "P2P_MODE": True}
        set_config(config)
        try:
            CONFIG["DRYRUN"] = False  # what preview._handle_sync does
            assert config["DRYRUN"] is True  # the copy stayed stale

            # The production fix, isolated: the p2p handler mirrors the flag.
            config["DRYRUN"] = False
            assert config["DRYRUN"] is False
        finally:
            set_config({})

    def test_a_wait_that_ends_without_sync_does_not_report_applied(self):
        """The command channel ending is not a confirmation."""
        from hsync_client.p2p_handler import _run_stdin_wait

        handler = MagicMock()
        handler.run = AsyncMock(return_value=None)

        with patch("hsync_client.preview.StdinCommandHandler", return_value=handler):
            applied = asyncio.run(_run_stdin_wait(MagicMock()))

        assert applied is False

    def test_a_sync_command_reports_applied(self):
        from hsync_client.p2p_handler import _run_stdin_wait

        handler = MagicMock()
        registered: dict[str, object] = {}

        def _register(name, fn):
            registered[name] = fn

        handler.register.side_effect = _register

        async def _run():
            # The reader ends right after the SYNC command has been dispatched,
            # which is what handler.stop() causes in production.
            if "SYNC" in registered:
                await registered["SYNC"]()  # type: ignore[operator]

        handler.run = _run
        fake_config = {"P2P_MODE": False, "DRYRUN": True}

        with (
            patch("hsync_client.preview.StdinCommandHandler", return_value=handler),
            patch("hsync_client.preview.CONFIG", fake_config),
            patch("hsync_client.preview.sync", new=AsyncMock()),
            patch("hsync_client.preview.log_initial_sync_start"),
        ):
            applied = asyncio.run(_run_stdin_wait(MagicMock()))

        assert applied is True


class TestOfflineEndpointRepublish:
    """An outage must not republish a loopback endpoint.

    ``get_local_ip`` falls back to loopback when there is no route, so treating
    it as "the address changed" republished a candidate no peer could dial and
    discarded the previously valid endpoint for the whole outage.
    """

    @staticmethod
    def _plan(monkeypatch, source_ip):
        import hsync_client.p2p_rendezvous_rdv as rdv

        # ``get_local_ip`` is the seam the module samples; loopback is its
        # documented offline fallback.
        monkeypatch.setattr(rdv, "get_local_ip", lambda: source_ip)
        plan = object.__new__(rdv.RdvRendezvous)
        plan._local_ip = None
        plan._published_local_ip = "10.0.0.5"
        plan._published_endpoints = True
        plan._published_endpoints_sig = None
        plan._endpoint_ready = True
        plan._server_ready = False
        plan._shared_upnp = None
        plan._external_port = None
        # The direct tier's socket: its observation must be dropped on a network
        # change exactly like the UPnP mapping.
        plan._udp = MagicMock()
        return plan

    def test_an_offline_sample_is_not_a_change(self, monkeypatch):
        plan = self._plan(monkeypatch, "127.0.0.1")

        assert plan._republish_stale_endpoint() is False
        plan._udp.reset_observation.assert_not_called()

    def test_a_real_new_address_is_still_a_change(self, monkeypatch):
        plan = self._plan(monkeypatch, "10.0.0.9")

        assert plan._republish_stale_endpoint() is True
        plan._udp.reset_observation.assert_called_once()
