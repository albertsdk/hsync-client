# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: P2P authentication through ``HSYNC_P2P_PASSPHRASE``.

The passphrase is the documented default for end users: the client derives the
group key from it, so two peers that share the passphrase authenticate and sync
while a mismatched passphrase is rejected at the handshake. Only the public CLI
and the observable file outcome are used.

Requires HSYNC_BB_P2P=1 to run.
"""

import os
from pathlib import Path

import pytest

from .p2p_helpers import (
    _p2p_start,
    _terminate,
    _wait_for_file,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "P2P e2e needs loopback mDNS + two live client instances; set HSYNC_BB_P2P=1 to enable"
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)

# Passphrases satisfy the client's 12-char floor; the two differ so the derived
# group keys (and therefore the handshake tokens) cannot match.
_PASSPHRASE = "correct horse battery staple"
_OTHER_PASSPHRASE = "wrong horse battery staple!!"
_PASSPHRASE_ENV = {"HSYNC_P2P_KEY": None, "HSYNC_P2P_PASSPHRASE": _PASSPHRASE}


class TestP2PPassphraseAuth:
    def test_peers_sharing_a_passphrase_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """Two peers configured only with the same passphrase discover and sync."""
        # Given a master and a slave authenticated by the same shared passphrase
        master = _p2p_start(
            p2p_master_dir, p2p_bucket, prefer_master=True, extra_env=_PASSPHRASE_ENV
        )
        try:
            slave = _p2p_start(
                p2p_slave_dir, p2p_bucket, never_master=True, extra_env=_PASSPHRASE_ENV
            )
            try:
                # When the master serves and the slave completes the handshake
                assert _wait_for_text_in_stderr(master, "This client is the MASTER", timeout=60), (
                    "the passphrase master did not start serving"
                )
                assert _wait_for_slave_events(slave, timeout=60), (
                    "the passphrase slave never became ready"
                )

                # Then a master file replicates to the slave
                payload = b"passphrase-authenticated\n" * 64
                (Path(p2p_master_dir) / "passphrase.txt").write_bytes(payload)
                slave_file = Path(p2p_slave_dir) / "passphrase.txt"
                assert _wait_for_file(str(slave_file), timeout=30), (
                    "the file did not replicate over passphrase authentication"
                )
                assert slave_file.read_bytes() == payload
            finally:
                _terminate(slave)
        finally:
            _terminate(master)

    def test_mismatched_passphrases_are_rejected(
        self, p2p_master_dir, p2p_slave_dir, tmp_path, p2p_bucket
    ):
        """A slave with a different passphrase is rejected and syncs nothing."""
        # Given a passphrase master kept serving by a matching companion peer
        master = _p2p_start(
            p2p_master_dir, p2p_bucket, prefer_master=True, extra_env=_PASSPHRASE_ENV
        )
        companion = None
        try:
            companion_dir = tmp_path / "companion"
            companion_dir.mkdir()
            companion = _p2p_start(
                str(companion_dir), p2p_bucket, never_master=True, extra_env=_PASSPHRASE_ENV
            )
            assert _wait_for_text_in_stderr(master, "This client is the MASTER", timeout=60), (
                "the passphrase master did not start serving"
            )

            # When a slave presents a different passphrase
            slave = _p2p_start(
                p2p_slave_dir,
                p2p_bucket,
                never_master=True,
                extra_env={
                    "HSYNC_P2P_KEY": None,
                    "HSYNC_P2P_PASSPHRASE": _OTHER_PASSPHRASE,
                },
            )
            try:
                # Then the handshake is refused and nothing replicates
                assert _wait_for_text_in_stderr(slave, "failed authentication", timeout=30), (
                    "the mismatched passphrase was not rejected at the handshake"
                )
                (Path(p2p_master_dir) / "mismatch.txt").write_bytes(b"must not arrive\n")
                assert not _wait_for_file(str(Path(p2p_slave_dir) / "mismatch.txt"), timeout=8), (
                    "a mismatched-passphrase peer received data"
                )
            finally:
                _terminate(slave)
        finally:
            if companion is not None:
                _terminate(companion)
            _terminate(master)
