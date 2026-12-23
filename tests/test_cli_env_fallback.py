# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An option left off the command line leaves the decision to its variable."""

import pytest
from typer.testing import CliRunner

from hsync_client import main_logic
from hsync_client.cli.app import app
from hsync_client.config.model import get_env_settings

_COMMANDS = [
    ["p2p", "-b", "x"],
    ["server", "-b", "x", "--server-url", "https://127.0.0.1:9"],
]


@pytest.fixture
def effective(monkeypatch, tmp_path):
    """Run a command up to the built configuration and yield the runner."""
    share = tmp_path / "share"
    share.mkdir()
    monkeypatch.setenv("HSYNC_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HSYNC_API_KEY", "k7Qp2mZx9Lr4Vn8Tb3Wc6Yd1Hf5Js0Ga-XyZ")
    monkeypatch.setenv("HSYNC_P2P_KEY", "k7Qp2mZx9Lr4Vn8Tb3Wc6Yd1Hf5Js0Ga-XyZ")
    captured: dict = {}

    def _capture(_options, config, *_args):
        captured.update(config)
        raise SystemExit(0)

    monkeypatch.setattr(main_logic, "_finish_startup", _capture)

    def _run(command, *args):
        get_env_settings.cache_clear()
        result = CliRunner().invoke(app, [*command, "-p", str(share), "--no-autotune", "-q", *args])
        assert captured, result.output
        return captured

    yield _run
    get_env_settings.cache_clear()


@pytest.mark.parametrize("command", _COMMANDS, ids=["p2p", "server"])
def test_the_environment_applies_without_the_flags(monkeypatch, effective, command):
    monkeypatch.setenv("HSYNC_MASS_DELETE_GUARD", "false")
    monkeypatch.setenv("HSYNC_IGNORE_PATTERNS", "*.secret, cache/")
    config = effective(command)
    assert config["MASS_DELETE_GUARD"] is False
    assert config["IGNORE_PATTERNS"] == ["*.secret", "cache/"]


@pytest.mark.parametrize("command", _COMMANDS, ids=["p2p", "server"])
def test_the_flags_win_over_the_environment(monkeypatch, effective, command):
    monkeypatch.setenv("HSYNC_MASS_DELETE_GUARD", "false")
    monkeypatch.setenv("HSYNC_IGNORE_PATTERNS", "*.secret")
    config = effective(command, "--mass-delete-guard", "--ignore-pattern", "*.log")
    assert config["MASS_DELETE_GUARD"] is True
    assert config["IGNORE_PATTERNS"] == ["*.log"]


@pytest.mark.parametrize("command", _COMMANDS, ids=["p2p", "server"])
def test_the_guard_is_on_by_default(monkeypatch, effective, command):
    monkeypatch.delenv("HSYNC_MASS_DELETE_GUARD", raising=False)
    assert effective(command)["MASS_DELETE_GUARD"] is True
