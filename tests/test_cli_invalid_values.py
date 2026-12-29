# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An unusable option value is a usage error, never a traceback or a silent default."""

import os
from unittest.mock import patch

import pytest
from click.testing import Result
from typer.testing import CliRunner

from hsync_client.cli.app import app

SERVER = ("server", "-b", "test", "--server-url", "test.example.com")
P2P = ("p2p", "-b", "test")


@pytest.fixture
def run_sync():
    with patch("hsync_client.main_logic.run_sync") as mock:
        yield mock


def _invoke(*args: str) -> Result:
    # A wide terminal keeps the usage-error box on one line.
    return CliRunner().invoke(app, args, env={"COLUMNS": "400"})


@pytest.mark.parametrize(
    ("args", "message"),
    [
        ((*SERVER, "--server-trust", "bogus"), "invalid --server-trust"),
        ((*P2P, "--rendezvous-server-trust", "bogus"), "invalid --rendezvous-server-trust"),
        # ``chain`` never pins, so it would disable the check without saying so.
        ((*P2P, "--rendezvous-server-trust", "chain"), "invalid --rendezvous-server-trust"),
        ((*P2P, "--listen-port", "65536"), "--listen-port must be between"),
        ((*P2P, "--listen-port", "-1"), "--listen-port must be between"),
        ((*SERVER, "--subdir", "../other"), "invalid --subdir"),
        ((*P2P, "--subdir", "docs/../../other"), "invalid --subdir"),
        ((*P2P, "--subdir", "/etc"), "invalid --subdir"),
        ((*P2P, "--subdir", "C:\\docs"), "invalid --subdir"),
    ],
)
def test_value_is_refused(run_sync, args, message):
    result = _invoke(*args)

    assert result.exit_code == 2, result.output
    assert message in result.output
    run_sync.assert_not_called()


@pytest.mark.parametrize("policy", ["auto", "chain", "ask", "accept-new", "strict", "none"])
def test_server_trust_accepts_the_documented_policies(run_sync, policy):
    assert _invoke(*SERVER, "--server-trust", policy).exit_code == 0
    assert run_sync.call_args.args[0].safety.server_trust == policy


@pytest.mark.parametrize("policy", ["auto", "ask", "accept-new", "strict", "none"])
def test_rendezvous_trust_accepts_the_documented_policies(run_sync, policy):
    assert _invoke(*P2P, "--rendezvous-server-trust", policy).exit_code == 0
    assert run_sync.call_args.args[0].p2p.rendezvous_server_trust == policy


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Documents/", "Documents"),
        ("./a//b/", "a/b"),
        ("a\\b", "a/b"),
        (".", None),
        ("/", None),
        ("", None),
    ],
)
def test_subdir_is_normalized(run_sync, raw, expected):
    assert _invoke(*SERVER, "--subdir", raw).exit_code == 0
    assert run_sync.call_args.args[0].sync.filter_path == expected


@pytest.mark.parametrize("command", [SERVER, P2P])
def test_env_file_directory_is_refused(run_sync, tmp_path, command):
    result = _invoke(*command, "--env-file", str(tmp_path))

    assert result.exit_code == 1
    assert "Environment file is a directory" in result.output
    run_sync.assert_not_called()


@pytest.mark.parametrize("command", [SERVER, P2P])
def test_env_file_is_loaded_before_the_checks(run_sync, monkeypatch, tmp_path, command):
    """A trash store inside the folder is refused wherever its path comes from."""
    folder = tmp_path / "shared"
    folder.mkdir()
    env_file = tmp_path / "hsync.env"
    env_file.write_text(f"HSYNC_TRASH_DIR={folder / 'trash'}\n", encoding="utf-8")
    # Registers the variable for removal: loading the file writes os.environ.
    monkeypatch.setenv("HSYNC_TRASH_DIR", "")
    monkeypatch.delenv("HSYNC_TRASH_DIR")

    result = _invoke(*command, "-p", str(folder), "--env-file", str(env_file))

    assert result.exit_code == 2, result.output
    assert "trash store must not live inside" in result.output
    run_sync.assert_not_called()


def test_derive_group_key_reports_an_unreadable_descriptor():
    read_end, write_end = os.pipe()
    os.close(read_end)
    os.close(write_end)

    result = _invoke("derive-group-key", "--bucket", "demo", "--passphrase-fd", str(read_end))

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "cannot read --passphrase-fd" in result.output
