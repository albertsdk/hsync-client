# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box end-to-end: two clients discover and sync **through a rendezvous**.

The sibling ``hsync-rendezvous`` runs on loopback; both clients point at it
(``RENDEZVOUS 127.0.0.1 --port <p> --insecure``) instead of mDNS, so
this exercises the whole rdv rendezvous plan: register/lease, query, peer
feed, endpoint publication and the readiness gate. Requires ``HSYNC_BB_P2P=1``
and skips when the sibling rendezvous is not built.
"""

import os
import time
from pathlib import Path

import pytest

from .p2p_helpers import (
    _P2P_KEY,
    _device_id,
    _p2p_start,
    _rendezvous_start,
    _reserve_udp_port,
    _stderr_text,
    _stop_rendezvous,
    _terminate,
    _wait_for_file,
    _wait_for_rendezvous,
    _wait_for_text_in_stderr,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = "rendezvous e2e needs the sibling rendezvous + two live clients; set HSYNC_BB_P2P=1"

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


class TestRdvRendezvous:
    @pytest.mark.flaky(reruns=3, reruns_delay=5)
    def test_peers_discover_and_sync_through_rendezvous(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """A prefer-master and a never-master peer find each other via the rendezvous."""
        # Given a loopback rendezvous started for this test
        rendezvous_port = _reserve_udp_port()
        ready_file = tmp_path / "rendezvous.ready"
        try:
            rendezvous = _rendezvous_start(rendezvous_port, ready_file)
        except FileNotFoundError:
            pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
        try:
            # When both peers start pointed at the rendezvous instead of mDNS
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            rendezvous_args = (
                "--rendezvous-server",
                f"127.0.0.1:{rendezvous_port}",
                "--insecure",
            )

            master = _p2p_start(
                p2p_master_dir, p2p_bucket, prefer_master=True, extra_args=rendezvous_args
            )
            try:
                # Then the master selects the rendezvous discovery plan
                # The banner proves the rendezvous plan is the active one.
                assert _wait_for_text_in_stderr(
                    master,
                    "Discovery: mDNS on the local network + discovery server(s)",
                    timeout=15,
                ), "the master did not select the rendezvous plan"
                slave = _p2p_start(
                    p2p_slave_dir, p2p_bucket, never_master=True, extra_args=rendezvous_args
                )
                try:
                    assert _wait_for_text_in_stderr(
                        slave,
                        "Discovery: mDNS on the local network + discovery server(s)",
                        timeout=15,
                    )
                    # And one of the two peers wins the election
                    became_master = _wait_for_text_in_stderr(
                        master, "MASTER", timeout=60
                    ) or _wait_for_text_in_stderr(slave, "MASTER", timeout=10)
                    assert became_master, "Neither peer became master"

                    # When a file is written on the master
                    content = b"rendezvous-origin\n"
                    (Path(p2p_master_dir) / "boot.txt").write_bytes(content)

                    # Then it syncs to the slave through the rendezvous
                    # The rendezvous plan paces register/refresh/query on the
                    # spec's 30 s window (``rdv-1.md``): each peer spends its
                    # first lease cycle publishing its endpoint, so mutual
                    # rendezvous lands in the *next* window (~40 s after the
                    # peers start). 30 s was a one-window budget and lost that
                    # race systematically; two windows plus the sync itself
                    # keep the assertion about the wire path, not the clock.
                    assert _wait_for_file(str(Path(p2p_slave_dir) / "boot.txt"), timeout=90), (
                        "File did not sync from master to slave through the rendezvous"
                    )
                    assert (Path(p2p_slave_dir) / "boot.txt").read_bytes() == content
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)

    @pytest.mark.parametrize("protected", [False, True], ids=["open", "protected"])
    def test_master_lists_a_joining_peer_without_waiting_for_the_cadence(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path, protected
    ):
        """Admitting a WebSocket pulls a sample: the peer list is never 30 s stale.

        ``--no-mdns`` keeps mDNS out, so a peer can only arrive as a rendezvous
        sample. Once the master serves, its lease cadence is the refresh
        interval (30 s); the admission-triggered pull is what makes the joiner
        visible within a second or two instead of up to half a minute.

        The node runs with ``--no-rate-limit``: both peers reach it from the same
        loopback source IP, so they share the per-``(IP, bucket)`` query budget
        and the refusal policy (not the pull) would decide the timing. The budget
        is a node-side anti-abuse bound, not part of the client contract.

        On a node protecting the bucket with the peers' group key the same
        configuration works unchanged: the peers present the bucket token the
        node asks for.
        """
        # Given a loopback rendezvous started with the rate limit disabled
        rendezvous_port = _reserve_udp_port()
        ready_file = tmp_path / "rendezvous.ready"
        node_args: tuple[str, ...] = ("--no-rate-limit",)
        if protected:
            keys_file = tmp_path / "group-keys"
            keys_file.write_text(f"{p2p_bucket}={_P2P_KEY}\n", encoding="utf-8")
            keys_file.chmod(0o600)
            node_args += ("--protected-bucket", p2p_bucket, "--keys-file", str(keys_file))
        try:
            rendezvous = _rendezvous_start(rendezvous_port, ready_file, extra_args=node_args)
        except FileNotFoundError:
            pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
        try:
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            common_args = (
                "--no-mdns",
                "--rendezvous-server",
                f"127.0.0.1:{rendezvous_port}",
                "--rendezvous-server-trust",
                "accept-new",
                "--group",
                "admission-pull",
            )
            # When a master serves and a joiner admits to it
            master = _p2p_start(
                p2p_master_dir, p2p_bucket, prefer_master=True, extra_args=common_args
            )
            try:
                assert _wait_for_text_in_stderr(master, "[READY] Master ready", timeout=90), (
                    "master never became ready"
                )
                joiner = _p2p_start(
                    p2p_slave_dir, p2p_bucket, never_master=True, extra_args=common_args
                )
                try:
                    assert _wait_for_text_in_stderr(
                        joiner, "WebSocket authenticated with master", timeout=60
                    ), "the joiner never reached the master"
                    joiner_cid = _device_id(joiner)
                    assert joiner_cid, "the joiner never logged its device ID"
                    # Then the master lists the joiner at once, not after the cadence
                    # Well inside the 30 s refresh interval: only the
                    # admission-triggered pull can make the joiner visible here.
                    assert _wait_for_text_in_stderr(
                        master, f"Discovered new peer: {joiner_cid}", timeout=10
                    ), "the master did not list the joiner it had just admitted"
                finally:
                    _terminate(joiner)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)


_NAT_ENABLED = os.environ.get("HSYNC_BB_P2P_NAT") == "1"


class TestRdvRendezvousNat:
    """Opt-in real-NAT checks (``HSYNC_BB_P2P_NAT=1``; skipped in CI/loopback)."""

    @pytest.mark.skipif(
        not _NAT_ENABLED,
        reason="real-NAT check needs a live UPnP/IGD; set HSYNC_BB_P2P_NAT=1",
    )
    @pytest.mark.flaky(reruns=2, reruns_delay=5)
    def test_upnp_mapper_installs_and_removes_a_tcp_mapping(self):
        """A live IGD maps the master's TCP port and the mapping is torn down."""
        import socket

        from hsync_client.net.upnp import UpnpMapper

        # Given a free local TCP port
        with socket.socket() as probe:
            probe.bind(("", 0))
            port = int(probe.getsockname()[1])

        # When the mapper maps that port on the IGD
        mapper = UpnpMapper()
        external = mapper.map_port(port)
        try:
            if external is None:
                pytest.skip("no UPnP/IGD reachable on this network")
            # Then the external mapping uses the same port and is active
            assert external == port
            assert mapper.active is True
        finally:
            # When the mapping is torn down
            mapper.unmap()
        # Then the mapper is no longer active
        assert mapper.active is False


class TestMovedMasterEndpoint:
    """A master that restarts on a new port must be re-dialed, not spun on."""

    @staticmethod
    def _tail(proc, offset: int) -> str:
        return _stderr_text(proc)[offset:]

    @classmethod
    def _wait_for_tail_text(cls, proc, text: str, offset: int, timeout: float = 120.0) -> bool:
        """Wait for *text* to appear **after** *offset* (a fresh occurrence)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if text in cls._tail(proc, offset):
                return True
            if proc.poll() is not None:
                return False
            time.sleep(0.5)
        return False

    def test_a_dead_endpoint_does_not_spin_the_loop_and_the_move_is_followed(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """The reported "stuck on waiting" case, at the layer that caused it.

        The master restarts (a desktop Stop/Start) and comes back on a new
        ephemeral port. The slave's peer record still holds the dead one, so
        every dial is refused: the loop must request a fresh sample and pause
        between attempts (``RECONNECT_DELAY``) instead of iterating at CPU
        speed, and it must follow the moved endpoint.
        """
        # Given a loopback rendezvous and two peers with mDNS disabled
        rendezvous_port = _reserve_udp_port()
        ready_file = tmp_path / "rendezvous.ready"
        try:
            rendezvous = _rendezvous_start(rendezvous_port, ready_file)
        except FileNotFoundError:
            pytest.skip("hsync-rendezvous is not built (sibling repo venv missing)")
        args = (
            "--no-mdns",
            "--rendezvous-server",
            f"127.0.0.1:{rendezvous_port}",
            "--insecure",
        )
        try:
            assert _wait_for_rendezvous(rendezvous, ready_file), "rendezvous did not become ready"
            # When a master and a slave link through the rendezvous
            master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True, extra_args=args)
            try:
                slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True, extra_args=args)
                try:
                    assert _wait_for_text_in_stderr(slave, "[READY]", timeout=120), (
                        "the slave never linked to the first master\n" + _stderr_text(slave)
                    )
                    offset = len(_stderr_text(slave))

                    # When the master restarts and comes back on a new port
                    _terminate(master)
                    time.sleep(2)
                    master = _p2p_start(
                        p2p_master_dir, p2p_bucket, prefer_master=True, extra_args=args
                    )

                    # Then the dead-endpoint retry loop does not spin
                    # A handful of refusals is expected; one every ~10 ms is the
                    # busy loop this test exists for.
                    time.sleep(10)
                    refusals = self._tail(slave, offset).count("No reachable endpoint for master")
                    assert refusals <= 12, (
                        f"the retry loop spun: {refusals} refusals in 10 s\n"
                        + self._tail(slave, offset)[:4000]
                    )

                    # And the slave re-dials the moved master
                    assert self._wait_for_tail_text(slave, "Connecting to master", offset, 120), (
                        "the slave never re-dialed the moved master\n"
                        + self._tail(slave, offset)[-4000:]
                    )
                finally:
                    _terminate(slave)
            finally:
                _terminate(master)
        finally:
            _stop_rendezvous(rendezvous)
