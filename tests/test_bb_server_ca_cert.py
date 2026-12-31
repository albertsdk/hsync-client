# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests of ``--ca-cert`` against a real self-signed hsync-server.

Requires HSYNC_BB_SERVER=1 to run.
"""

import ipaddress
import os
import subprocess
import sys
import time

import pytest
import requests
from cryptography import x509
from cryptography.x509.oid import NameOID
from hsync_common.ssl_utils import create_service_identity

from tests.conftest import (
    BB_API_KEY,
    _start_server_proc,
    _stop_proc,
    _wait_for_server_ready_https,
    run_client_cli,
)
from tests.ports import get_free_port

pytestmark = pytest.mark.skipif(
    os.environ.get("HSYNC_BB_SERVER") != "1",
    reason="Black-box server-mode tests require HSYNC_BB_SERVER=1",
)

BUCKET = "ca-bucket"


@pytest.fixture(scope="module")
def private_server(tmp_path_factory):
    """A server whose certificate only ``--ca-cert`` can vouch for."""
    root = tmp_path_factory.mktemp("ca")
    cert, key = root / "server.crt", root / "server.key"
    create_service_identity(
        cert,
        key,
        subject_attrs=[x509.NameAttribute(NameOID.COMMON_NAME, "hsync-test")],
        san_list=[x509.IPAddress(ipaddress.ip_address("127.0.0.1"))],
    )
    for name in ("buckets", "state"):
        (root / name).mkdir()
    port = get_free_port()
    base = f"https://127.0.0.1:{port}"
    proc = _start_server_proc(port, str(root / "buckets"), str(root / "state"), str(cert), str(key))
    try:
        _wait_for_server_ready_https(base, proc)
        requests.post(
            f"{base}/api/v1/buckets",
            params={"bucket": BUCKET},
            headers={"Authorization": f"Bearer {BB_API_KEY}"},
            timeout=15,
            verify=str(cert),
        ).raise_for_status()
        yield base, str(cert), root / "buckets" / BUCKET
    finally:
        _stop_proc(proc)


def _args(base, folder, *extra):
    connection = ["server", "-b", BUCKET, "--server-url", base, "-p", str(folder)]
    return [*connection, "--min-free-disk-space", "0", *extra]


def _env():
    return os.environ | {
        "HSYNC_API_KEY": BB_API_KEY,
        "HSYNC_CONNECTIVITY_RETRY_ATTEMPTS": "2",
        "HSYNC_CONNECTIVITY_RETRY_MIN_WAIT": "1",
        "HSYNC_CONNECTIVITY_RETRY_MAX_WAIT": "1",
    }


def test_once_syncs_with_a_private_ca(private_server, tmp_path):
    base, cert, server_dir = private_server
    (tmp_path / "once.txt").write_text("once")
    result = run_client_cli(
        _args(base, tmp_path, "--ca-cert", cert, "--once"), env=_env(), timeout=60
    )
    assert result.exit_code == 0, result.output
    assert (server_dir / "once.txt").read_text() == "once"


def test_once_refuses_the_server_without_the_ca(private_server, tmp_path):
    base, _cert, server_dir = private_server
    (tmp_path / "refused.txt").write_text("refused")
    result = run_client_cli(_args(base, tmp_path, "--once"), env=_env(), timeout=60)
    assert result.exit_code == 1, result.output
    assert not (server_dir / "refused.txt").exists()


def test_continuous_mode_starts_without_failed_checks(private_server, tmp_path):
    base, cert, server_dir = private_server
    folder, output = tmp_path / "sync", tmp_path / "output"
    folder.mkdir()
    with output.open("w") as stream:
        client = subprocess.Popen(
            [sys.executable, "-m", "hsync_client", *_args(base, folder, "--ca-cert", cert)],
            env=_env(),
            stdin=subprocess.DEVNULL,
            stdout=stream,
            stderr=subprocess.STDOUT,
        )
    try:
        _wait_until(lambda: "Client ready for sync" in output.read_text(), output)
        (folder / "live.txt").write_text("live")
        _wait_until((server_dir / "live.txt").exists, output)
    finally:
        _stop_proc(client)
    assert "connectivity check attempt" not in output.read_text()


def test_a_missing_ca_file_is_one_clear_error(private_server, tmp_path):
    base, _cert, _server_dir = private_server
    missing = str(tmp_path / "missing.crt")
    result = run_client_cli(
        _args(base, tmp_path, "--ca-cert", missing, "--once"), env=_env(), timeout=60
    )
    assert result.exit_code == 1
    assert "Cannot load --ca-cert" in result.output
    assert "Traceback" not in result.output


def _wait_until(condition, output, timeout=30.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, output.read_text()
        time.sleep(0.1)
