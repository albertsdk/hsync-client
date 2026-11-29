# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box end-to-end: the slave reaches the master over the punched udp path.

The sibling ``hsync-rendezvous`` runs on loopback **without ``--relay``** and both
clients point at it (``--no-mdns``): the only path that can carry the data plane
is therefore the direct tier. The master is made to advertise *only* its udp data
socket (the test seam ``HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS_FILE`` with the
``udp:`` prefix), so every TCP probe on the slave fails and it must punch, attach
and bridge through the tunnel. The observable proof is the ``[P2P QUIC]`` pair
(the published candidate, then the selected direct path) plus a real file landing
on the slave — with no ``[RELAY]`` line anywhere, because the node has no relay.

Requires ``HSYNC_BB_P2P=1`` and the sibling rendezvous built; exercises the path
that ``tests/test_p2p_direct.py`` promises at the unit level.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from hsync_client.net_utils import get_local_ip

from .p2p_helpers import (
    _p2p_start,
    _rendezvous_start,
    _reserve_udp_port,
    _stderr_text,
    _stop_rendezvous,
    _terminate,
    _wait_for_file,
    _wait_for_rendezvous,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "direct-tier e2e needs the sibling rendezvous + two live clients; set HSYNC_BB_P2P=1 to enable"
)
# Test-only seams (see hsync_client/p2p_rendezvous_rdv.py): a file the master
# re-reads on every publish, so the test can advertise the udp port it just bound.
_SEAM_FILE_ENV = "HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS_FILE"
_PUBLISHED = re.compile(r"\[P2P QUIC\] publishing udp candidate \S+:(\d+)")

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


def _published_udp_port(proc) -> int | None:
    """The udp data-socket port the master logged when it published it."""
    match = _PUBLISHED.search(_stderr_text(proc))
    return int(match.group(1)) if match else None


def _diagnostics(proc) -> str:
    """The lines a failing assertion needs: the tier's own evidence."""
    interesting = ("[P2P QUIC]", "[RELAY]", "No reachable endpoint", "MASTER", "Traceback")
    lines = [
        line for line in _stderr_text(proc).splitlines() if any(t in line for t in interesting)
    ]
    return "\n".join(lines[-25:]) or "(no tier line in the log)"


def _rendezvous_args(port: int) -> tuple[str, ...]:
    """Client arguments that leave the node as the only discovery channel."""
    return ("--rendezvous-server", f"127.0.0.1:{port}", "--insecure", "--no-mdns")


class TestDirectTier:
    def test_the_slave_reaches_the_master_over_a_punched_udp_path(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """No relay on the node and no dialable tcp candidate: direct tier or nothing."""
        # Given a host with a routable LAN address (a loopback candidate cannot be punched)
        local_ip = get_local_ip()
        if local_ip.startswith("127."):
            pytest.skip("the test seam refuses a loopback candidate; this host has no LAN route")
        rendezvous_port = _reserve_udp_port()
        ready_file = tmp_path / "rendezvous.ready"
        seam = tmp_path / "advertised.txt"
        # Until the master's data socket exists, publish a dead candidate: the
        # slave must never reach it over TCP in the meantime.
        seam.write_text("tcp:198.51.100.7:8443\n", encoding="utf-8")
        # Given a rendezvous node with the relay disabled, so only the direct tier can carry data
        try:
            # ``--no-relay`` is the point: the direct tier is the only cross-network
            # path (the daemon enables its data relay by default).
            rendezvous = _rendezvous_start(
                rendezvous_port,
                ready_file,
                relay=False,
                extra_args=("--no-rate-limit", "--no-relay"),
            )
        except FileNotFoundError:
            pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
        try:
            # Given a ready rendezvous-only discovery plan
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            args = _rendezvous_args(rendezvous_port)
            # When the master starts on the rendezvous-only plan
            master = _p2p_start(
                p2p_master_dir,
                p2p_bucket,
                prefer_master=True,
                extra_args=args,
                extra_env={_SEAM_FILE_ENV: str(seam)},
            )
            try:
                assert _wait_for_text_in_stderr(
                    master, "Discovery: discovery server(s)", timeout=15
                ), "the master did not select the rendezvous-only plan"
                assert _wait_for_text_in_stderr(
                    master, "[P2P QUIC] publishing udp candidate", timeout=60
                ), "the master never published its udp candidate"
                udp_port = _published_udp_port(master)
                assert udp_port is not None, "the published udp candidate carries no port"
                # Now advertise exactly that socket, and nothing else.
                seam.write_text(f"udp:{local_ip}:{udp_port}\n", encoding="utf-8")
                assert _wait_for_text_in_stderr(
                    master, "republishing the rendezvous endpoint", timeout=60
                ), "the master never republished the udp-only candidate list"
                assert _wait_for_text_in_stderr(
                    master, "[P2P QUIC] direct data plane listening", timeout=60
                ), "the master never started the direct listener"

                # When the slave starts on the rendezvous-only plan
                slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True, extra_args=args)
                try:
                    assert _wait_for_text_in_stderr(
                        slave, "Discovery: discovery server(s)", timeout=15
                    )
                    became_master = _wait_for_text_in_stderr(
                        master, "MASTER", timeout=60
                    ) or _wait_for_text_in_stderr(slave, "MASTER", timeout=10)
                    assert became_master, "Neither peer became master"
                    # Then the slave punches the udp path and opens the direct tunnel
                    assert _wait_for_text_in_stderr(
                        slave, "reached over the direct path", timeout=120
                    ), f"the slave did not open the direct tier:\n{_diagnostics(slave)}"
                    assert _wait_for_text_in_stderr(
                        slave, "[P2P QUIC] direct tunnel established", timeout=60
                    ), "the slave never reported the direct tunnel"
                    assert _wait_for_slave_events(slave, timeout=60), (
                        "the slave never reported [READY] through the direct tunnel"
                    )

                    # When a file is written on the master
                    content = b"through-the-punched-udp-path\n"
                    (Path(p2p_master_dir) / "notes.txt").write_bytes(content)
                    # Then it reaches the slave over the direct tier, with no relay line
                    assert _wait_for_file(str(Path(p2p_slave_dir) / "notes.txt"), timeout=120), (
                        "File did not sync from master to slave over the direct tier"
                    )
                    assert (Path(p2p_slave_dir) / "notes.txt").read_bytes() == content
                    assert master.poll() is None, "the master exited while serving"
                    # The node has no relay: a ``[RELAY]`` line would mean the test
                    # proved the wrong path.
                    assert "[RELAY]" not in _stderr_text(slave)
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)

    def test_the_kill_switch_keeps_the_tcp_tier_only(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """``HSYNC_P2P_QUIC=0`` publishes no udp candidate and never probes."""
        # Given a rendezvous node and the direct tier disabled on both clients
        rendezvous_port = _reserve_udp_port()
        ready_file = tmp_path / "rendezvous.ready"
        try:
            rendezvous = _rendezvous_start(
                rendezvous_port, ready_file, relay=True, extra_args=("--no-rate-limit",)
            )
        except FileNotFoundError:
            pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
        try:
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            args = _rendezvous_args(rendezvous_port)
            off = {"HSYNC_P2P_QUIC": "0"}
            # When the master starts with HSYNC_P2P_QUIC=0
            master = _p2p_start(
                p2p_master_dir,
                p2p_bucket,
                prefer_master=True,
                extra_args=args,
                extra_env=off,
            )
            try:
                assert _wait_for_text_in_stderr(master, "MASTER", timeout=60), (
                    "the master never took the role"
                )
                # And a slave starts with the direct tier disabled too
                slave = _p2p_start(
                    p2p_slave_dir,
                    p2p_bucket,
                    never_master=True,
                    extra_args=args,
                    extra_env=off,
                )
                try:
                    # Then it links over the tcp tier alone and syncs the file
                    assert _wait_for_slave_events(slave, timeout=120), (
                        "the slave never reported [READY] with the direct tier off"
                    )
                    content = b"tcp-tier-only\n"
                    (Path(p2p_master_dir) / "notes.txt").write_bytes(content)
                    assert _wait_for_file(str(Path(p2p_slave_dir) / "notes.txt"), timeout=120), (
                        "File did not sync with the direct tier disabled"
                    )
                    combined = _stderr_text(master) + _stderr_text(slave)
                    assert "[P2P QUIC]" not in combined, (
                        "the kill-switch must not publish or attempt the direct tier"
                    )
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)
