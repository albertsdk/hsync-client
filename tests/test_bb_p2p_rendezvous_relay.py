# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box end-to-end: two real clients exchange files through the rendezvous relay.

The sibling ``hsync-rendezvous`` runs on loopback **with the relay enabled**
(the default; ``--relay`` is explicit); both clients
point at it instead of mDNS. The master advertises only undialable candidates
(TEST-NET-2 addresses injected through the test seam
``HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS``), so every direct-candidate probe on the
slave fails and it must open a relayed tunnel: the node pairs the two peers, the
master bridges the relayed session to its own data plane (``[RELAY] listening``),
and the slave's HTTPS/WSS flow rides the tunnel (``[RELAY] master … relaying the
data plane``). The observable proof is both ``[RELAY]`` lines plus a real file
landing on the slave from the master — the same two-leg path a CGNAT deployment
uses.

Requires ``HSYNC_BB_P2P=1`` and the sibling rendezvous built; exercises the path
that ``tests/test_p2p_relay.py`` promises at the unit level.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .p2p_helpers import (
    _P2P_KEY,
    _p2p_start,
    _rendezvous_start,
    _reserve_udp_port,
    _stop_rendezvous,
    _terminate,
    _wait_for_file,
    _wait_for_rendezvous,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = "rendezvous relay e2e needs the sibling rendezvous + two live clients; set HSYNC_BB_P2P=1 to enable"
# Test-only seam that makes the master publish undialable candidates (see
# hsync_client/p2p/rendezvous/rdv.py::_TEST_ADVERTISED_ENDPOINTS_ENV).
_ADV_ENV = "HSYNC_P2P_TEST_ADVERTISED_ENDPOINTS"

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


def _start_relay_node(tmp_path: Path, port: int, bucket: str, *, gated: bool, extra=()):
    """Spawn a relaying node: on its defaults for a gated bucket, else opened to all.

    ``--no-rate-limit`` (which also disables the per-IP connection guard) keeps
    admission policy out of tests that verify the relay path.
    """
    args: tuple[str, ...] = ("--no-rate-limit", *extra)
    if gated:
        keys_file = tmp_path / "group-keys"
        keys_file.write_text(f"{bucket}={_P2P_KEY}\n", encoding="utf-8")
        keys_file.chmod(0o600)
        args += ("--protected-bucket", bucket, "--keys-file", str(keys_file))
    ready_file = tmp_path / "rendezvous.ready"
    try:
        node = _rendezvous_start(
            port, ready_file, relay=True, relay_open_buckets=not gated, extra_args=args
        )
    except FileNotFoundError:
        pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
    return node, ready_file


class TestRendezvousRelay:
    @pytest.mark.parametrize("gated", [True, False], ids=["gated", "open"])
    def test_master_with_no_dialable_candidate_syncs_through_the_relay(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path, gated
    ):
        """Two peers on \"different networks\" exchange a file via the node.

        The master's real listener stays up on loopback (where the relay
        acceptor bridges it), but its published candidates are TEST-NET-2
        addresses — dead for the slave, exactly like the server-reflexive
        guesses of a CGNAT master. All probes fail, so the slave's data plane is
        forced through the rendezvous.
        """
        # Given a loopback rendezvous relaying this bucket
        rendezvous_port = _reserve_udp_port()
        rendezvous, ready_file = _start_relay_node(
            tmp_path, rendezvous_port, p2p_bucket, gated=gated
        )
        try:
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            # When both peers start with mDNS disabled and the master advertises
            # only undialable candidates
            # ``--no-mdns`` is what makes the scenario real: without it, two
            # clients on the same host find each other over mDNS and the relay
            # is never exercised. The local network is excluded so the only
            # discovery channel is the rendezvous node.
            rendezvous_args = (
                "--rendezvous-server",
                f"127.0.0.1:{rendezvous_port}",
                "--insecure",
                "--no-mdns",
            )

            master = _p2p_start(
                p2p_master_dir,
                p2p_bucket,
                prefer_master=True,
                extra_args=rendezvous_args,
                extra_env={
                    _ADV_ENV: "198.51.100.7:8443,198.51.100.8:8443",
                },
            )
            try:
                # Then the master selects the rendezvous-only plan
                assert _wait_for_text_in_stderr(
                    master,
                    "Discovery: discovery server(s)",
                    timeout=15,
                ), "the master did not select the rendezvous-only plan"
                # And it registers a relay listener with the node
                # The serving role registers a relay listener with the node: this
                # is the master side of the tunnel.
                assert _wait_for_text_in_stderr(
                    master, "[RELAY] listening on the rendezvous", timeout=60
                ), "the master did not register a relay listener with the rendezvous"

                slave = _p2p_start(
                    p2p_slave_dir, p2p_bucket, never_master=True, extra_args=rendezvous_args
                )
                try:
                    assert _wait_for_text_in_stderr(
                        slave,
                        "Discovery: discovery server(s)",
                        timeout=15,
                    )
                    became_master = _wait_for_text_in_stderr(
                        master, "MASTER", timeout=60
                    ) or _wait_for_text_in_stderr(slave, "MASTER", timeout=10)
                    assert became_master, "Neither peer became master"

                    # Then the slave falls back to the relayed tunnel
                    # The slave probes the dead candidates, fails them all, and
                    # opens the relayed tunnel: the two-leg path line is the
                    # observable proof that the data plane rides the node.
                    assert _wait_for_text_in_stderr(
                        slave, "relaying the data plane through the rendezvous", timeout=120
                    ), "the slave did not fall back to the relayed tunnel"

                    # Wait for the slave's watcher + handshake threshold before
                    # mutating the master: a write between the initial-sync
                    # listing and [READY] is in neither the served listing nor
                    # the realtime stream, and only the periodic resync (300 s)
                    # would recover it.
                    assert _wait_for_slave_events(slave, timeout=60), (
                        "the slave never reported [READY] through the relayed tunnel"
                    )

                    # When a file is written on the master
                    content = b"relayed-through-the-rendezvous\n"
                    (Path(p2p_master_dir) / "notes.txt").write_bytes(content)

                    # Then it lands on the slave through the relay
                    assert _wait_for_file(str(Path(p2p_slave_dir) / "notes.txt"), timeout=120), (
                        "File did not sync from master to slave through the rendezvous relay"
                    )
                    assert (Path(p2p_slave_dir) / "notes.txt").read_bytes() == content
                    assert master.poll() is None, "the master exited while relaying"
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)

    def test_a_transfer_longer_than_a_relay_session_completes(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """The node caps every relay session: the tunnel pairs again and resumes."""
        # Given a node closing each relay session after 6 MiB
        rendezvous_port = _reserve_udp_port()
        rendezvous, ready_file = _start_relay_node(
            tmp_path,
            rendezvous_port,
            p2p_bucket,
            gated=True,
            extra=("--relay-session-bytes", str(6 * 1024 * 1024)),
        )
        # and a master holding more than one session can carry
        content = os.urandom(16 * 1024 * 1024)
        (Path(p2p_master_dir) / "big.bin").write_bytes(content)
        try:
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            args = (
                "--rendezvous-server",
                f"127.0.0.1:{rendezvous_port}",
                "--insecure",
                "--no-mdns",
            )
            master = _p2p_start(
                p2p_master_dir,
                p2p_bucket,
                prefer_master=True,
                extra_args=args,
                extra_env={_ADV_ENV: "198.51.100.7:8443"},
            )
            try:
                assert _wait_for_text_in_stderr(
                    master, "[RELAY] listening on the rendezvous", timeout=60
                )
                # When a slave downloads it through the relay
                slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True, extra_args=args)
                try:
                    target = Path(p2p_slave_dir) / "big.bin"
                    # Then the whole file lands, across several relay sessions
                    assert _wait_for_file(str(target), timeout=240), (
                        "the transfer did not survive the relay session cap"
                    )
                    assert target.read_bytes() == content
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)
