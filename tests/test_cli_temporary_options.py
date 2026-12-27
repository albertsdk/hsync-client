# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""CLI contract for the temporary-sharing options and their validation."""

from __future__ import annotations

from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from hsync_client.cli.app import app

runner = CliRunner()
_CREATOR = "TestClientA1234567890"


@pytest.fixture(autouse=True)
def _no_inherited_rendezvous(monkeypatch):
    """A developer shell may export env endpoints; temporary runs read them."""
    monkeypatch.delenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", raising=False)
    monkeypatch.delenv("HSYNC_RENDEZVOUS_SERVER_TRUST", raising=False)


def _p2p(*extra: str):
    return runner.invoke(app, ["p2p", "-b", "share", "--group", "share", *extra])


class TestTemporaryHost:
    @patch("hsync_client.main_logic.run_sync")
    def test_host_is_a_p2p_run(self, mock_run_sync):
        result = _p2p("--temporary-host", "--sync-direction", "download-only")
        assert result.exit_code == 0, result.output
        options = mock_run_sync.call_args.args[0]
        assert options.p2p.temporary_host is True
        assert options.p2p.temporary_creator_cid is None
        assert options.p2p.never_master is False

    @patch("hsync_client.main_logic.run_sync")
    def test_host_rejects_never_master(self, mock_run_sync):
        result = _p2p("--temporary-host", "--never-master")
        assert result.exit_code != 0
        assert "incompatible" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_host_rejects_one_shot(self, mock_run_sync):
        result = _p2p("--temporary-host", "--once")
        assert result.exit_code != 0
        assert "continuous" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_host_rejects_rendezvous(self, mock_run_sync):
        result = _p2p("--temporary-host", "--rendezvous-server", "rdv.example.net")
        assert result.exit_code != 0
        assert "mDNS" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_host_rejects_rendezvous_trust_without_opt_in(self, mock_run_sync):
        result = _p2p("--temporary-host", "--rendezvous-server-trust", "auto")
        assert result.exit_code != 0
        assert "--temporary-rendezvous" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_host_accepts_rendezvous_with_opt_in(self, mock_run_sync):
        result = _p2p(
            "--temporary-host",
            "--temporary-rendezvous",
            "--rendezvous-server",
            "rdv.example.net",
            "--rendezvous-server-trust",
            "auto",
            "--sync-direction",
            "download-only",
        )
        assert result.exit_code == 0, result.output
        options = mock_run_sync.call_args.args[0]
        assert options.p2p.temporary_rendezvous is True
        assert options.endpoints.rendezvous_server_endpoints

    @patch("hsync_client.main_logic.run_sync")
    @pytest.mark.parametrize(
        "flags", [("--no-publish-inventory",), ("--peer-role", "leech"), ("--peer-role", "off")]
    )
    def test_host_rejects_disabled_inventory(self, mock_run_sync, flags):
        result = _p2p("--temporary-host", *flags)
        assert result.exit_code != 0
        assert "inventory" in result.output
        mock_run_sync.assert_not_called()


class TestTemporaryJoiner:
    @patch("hsync_client.main_logic.run_sync")
    def test_creator_cid_implies_never_master(self, mock_run_sync):
        result = _p2p("--temporary-creator-cid", _CREATOR, "--sync-direction", "upload-only")
        assert result.exit_code == 0, result.output
        options = mock_run_sync.call_args.args[0]
        assert options.p2p.temporary_creator_cid == _CREATOR
        assert options.p2p.temporary_host is False
        assert options.p2p.never_master is True

    @patch("hsync_client.main_logic.run_sync")
    def test_invalid_creator_cid_is_rejected(self, mock_run_sync):
        result = _p2p("--temporary-creator-cid", "not a cid")
        assert result.exit_code != 0
        assert "invalid --temporary-creator-cid" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_joiner_rejects_prefer_master(self, mock_run_sync):
        result = _p2p("--temporary-creator-cid", _CREATOR, "--prefer-master")
        assert result.exit_code != 0
        assert "--prefer-master" in result.output
        mock_run_sync.assert_not_called()

    @patch("hsync_client.main_logic.run_sync")
    def test_joiner_defaults_to_mdns_only(self, mock_run_sync):
        result = _p2p("--temporary-creator-cid", _CREATOR, "--sync-direction", "upload-only")
        assert result.exit_code == 0, result.output
        options = mock_run_sync.call_args.args[0]
        assert options.p2p.temporary_rendezvous is False

    @patch("hsync_client.main_logic.run_sync")
    def test_joiner_accepts_rendezvous_with_opt_in(self, mock_run_sync):
        result = _p2p(
            "--temporary-creator-cid",
            _CREATOR,
            "--temporary-rendezvous",
            "--rendezvous-server",
            "rdv.example.net",
            "--sync-direction",
            "upload-only",
        )
        assert result.exit_code == 0, result.output
        options = mock_run_sync.call_args.args[0]
        assert options.p2p.temporary_rendezvous is True
        assert options.endpoints.rendezvous_server_endpoints

    @patch("hsync_client.main_logic.run_sync")
    def test_host_and_joiner_are_mutually_exclusive(self, mock_run_sync):
        result = _p2p("--temporary-host", "--temporary-creator-cid", _CREATOR)
        assert result.exit_code != 0
        assert "mutually" in result.output
        mock_run_sync.assert_not_called()
