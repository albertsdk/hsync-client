# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests for temporary sharing (creator + participant).

Requires HSYNC_BB_P2P=1: two live clients on loopback mDNS. The tests use only
public CLI behaviour and the published event stream (no client internals).
"""

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from .p2p_helpers import (
    _events,
    _p2p_env,
    _p2p_start,
    _terminate,
    _wait_for_file,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "Temporary-share e2e needs loopback mDNS + two live clients; set HSYNC_BB_P2P=1 to enable"
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


def _wait_for_host_ready(events_path: str, timeout: float = 30.0) -> tuple[str, str]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for event in _events(events_path):
            if event.get("event") == "temporary_host_ready":
                cid = event.get("cid")
                fingerprint = event.get("fingerprint")
                if cid and fingerprint:
                    return str(cid), str(fingerprint)
        time.sleep(0.2)
    raise AssertionError("creator never published temporary_host_ready")


def _pin_creator(local_path: str, bucket: str, cid: str, fingerprint: str) -> None:
    """Pin the invite coordinates through the public trust subcommand."""
    env = _p2p_env(local_path)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "hsync_client",
            "trust",
            "peer",
            "add",
            "-b",
            bucket,
            cid,
            fingerprint,
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout


def _host(
    local_path: str,
    bucket: str,
    events_path: str,
    direction: str,
):
    return _p2p_start(
        local_path,
        bucket,
        allow_deletions=False,
        events_path=events_path,
        extra_args=(
            "--temporary-host",
            "--sync-direction",
            direction,
            "--deletion-policy",
            "keep",
        ),
    )


def _joiner(local_path: str, bucket: str, cid: str, direction: str):
    return _p2p_start(
        local_path,
        bucket,
        never_master=True,
        allow_deletions=False,
        extra_args=(
            "--temporary-creator-cid",
            cid,
            "--p2p-trust",
            "strict",
            "--sync-direction",
            direction,
            "--deletion-policy",
            "keep",
        ),
    )


class TestTemporaryShareBlackBox:
    def test_send_only_serves_downloads_and_refuses_mutations(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        events = str(tmp_path / "host-events.jsonl")
        host = _host(p2p_master_dir, p2p_bucket, events, "upload-only")
        try:
            cid, fingerprint = _wait_for_host_ready(events)
            _pin_creator(p2p_slave_dir, p2p_bucket, cid, fingerprint)
            slave = _joiner(p2p_slave_dir, p2p_bucket, cid, "download-only")
            try:
                (Path(p2p_master_dir) / "shared.txt").write_bytes(b"from creator\n")
                assert _wait_for_file(str(Path(p2p_slave_dir) / "shared.txt"), timeout=30), (
                    "the participant did not receive the creator file"
                )

                (Path(p2p_slave_dir) / "participant.txt").write_bytes(b"nope\n")
                time.sleep(5)
                assert not (Path(p2p_master_dir) / "participant.txt").exists(), (
                    "a send-only creator accepted a participant mutation"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(host)

    def test_receive_only_accepts_new_files_without_replacing(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        (Path(p2p_master_dir) / "kept.txt").write_bytes(b"creator version\n")
        events = str(tmp_path / "host-events.jsonl")
        host = _host(p2p_master_dir, p2p_bucket, events, "download-only")
        try:
            cid, fingerprint = _wait_for_host_ready(events)
            _pin_creator(p2p_slave_dir, p2p_bucket, cid, fingerprint)
            slave = _joiner(p2p_slave_dir, p2p_bucket, cid, "upload-only")
            try:
                (Path(p2p_slave_dir) / "new.txt").write_bytes(b"new file\n")
                assert _wait_for_file(str(Path(p2p_master_dir) / "new.txt"), timeout=30), (
                    "the creator did not receive a new participant file"
                )

                (Path(p2p_slave_dir) / "kept.txt").write_bytes(b"different\n")
                time.sleep(5)
                assert (Path(p2p_master_dir) / "kept.txt").read_bytes() == (b"creator version\n"), (
                    "receive-only replaced an existing creator file"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(host)

    def test_exchange_does_not_propagate_deletes(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        events = str(tmp_path / "host-events.jsonl")
        host = _host(p2p_master_dir, p2p_bucket, events, "bidirectional")
        try:
            cid, fingerprint = _wait_for_host_ready(events)
            _pin_creator(p2p_slave_dir, p2p_bucket, cid, fingerprint)
            slave = _joiner(p2p_slave_dir, p2p_bucket, cid, "bidirectional")
            try:
                source = Path(p2p_master_dir) / "keep.txt"
                source.write_bytes(b"keep\n")
                assert _wait_for_file(str(Path(p2p_slave_dir) / "keep.txt"), timeout=30), (
                    "exchange did not deliver the file"
                )
                (Path(p2p_slave_dir) / "keep.txt").unlink()
                time.sleep(5)
                assert source.exists(), "Exchange propagated a delete despite deletion-policy keep"
            finally:
                _terminate(slave)
        finally:
            _terminate(host)
