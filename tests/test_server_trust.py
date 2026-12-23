# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the sync-server trust store, probe, policy and messages (ADR-0036)."""

from __future__ import annotations

import re
from types import SimpleNamespace

import pytest
from hsync_common.protocol.tls_trust import TrustPolicy

from hsync_client.config.model import EnvSettings
from hsync_client.trust import server as server_trust
from hsync_client.trust import server_resolution as trust_mod
from hsync_client.trust.messages import (
    mismatch_guidance,
    server_mismatch_guidance,
    server_pairing_needed_guidance,
)
from hsync_client.trust.server import (
    SERVER_TRUST_FILE_ENV,
    ServerTrustStore,
    default_server_trust_path,
    fetch_server_fingerprint,
)

_FP_A = "a" * 64
_FP_B = "b" * 64


class TestServerTrustStore:
    def test_set_get_entries_roundtrip(self, tmp_path):
        store = ServerTrustStore(tmp_path / "servers.json")
        store.set("server.example.com", 443, _FP_A, source="cli")
        store.set("server.example.com", 9753, _FP_B, source="tofu")

        assert store.get("server.example.com", 443) == _FP_A
        assert store.entries() == [
            {
                "host": "server.example.com",
                "port": 443,
                "fingerprint": _FP_A,
                "updated_at": store.entries()[0]["updated_at"],
                "first_seen": store.entries()[0]["first_seen"],
                "source": "cli",
            },
            {
                "host": "server.example.com",
                "port": 9753,
                "fingerprint": _FP_B,
                "updated_at": store.entries()[1]["updated_at"],
                "first_seen": store.entries()[1]["first_seen"],
                "source": "tofu",
            },
        ]

    def test_repin_preserves_first_seen(self, tmp_path):
        store = ServerTrustStore(tmp_path / "servers.json")
        store.set("h", 443, _FP_A, source="tofu")
        first = store.entries()[0]["first_seen"]
        store.set("h", 443, _FP_B, source="cli")
        entry = store.entries()[0]
        assert entry["fingerprint"] == _FP_B
        assert entry["source"] == "cli"
        assert entry["first_seen"] == first

    def test_remove_reports_whether_an_entry_existed(self, tmp_path):
        store = ServerTrustStore(tmp_path / "servers.json")
        store.set("h", 443, _FP_A, source="cli")
        assert store.remove("h", 443) is True
        assert store.remove("h", 443) is False

    def test_rejects_invalid_fingerprint_and_source(self, tmp_path):
        store = ServerTrustStore(tmp_path / "servers.json")
        with pytest.raises(ValueError):
            store.set("h", 443, "not-a-fingerprint", source="cli")
        with pytest.raises(ValueError):
            store.set("h", 443, _FP_A, source="bogus")

    def test_default_path_uses_env_override(self, tmp_path, monkeypatch):
        target = tmp_path / "custom.json"
        monkeypatch.setenv(SERVER_TRUST_FILE_ENV, str(target))
        assert default_server_trust_path() == target


def _set_env_trust(monkeypatch, value: str | None) -> None:
    """Make both ``HSYNC_*_TRUST`` env settings read as ``value``."""
    settings = SimpleNamespace(server_trust=value, rendezvous_server_trust=value)
    monkeypatch.setattr(trust_mod, "get_env_settings", lambda: settings)


class TestResolveServerTrust:
    @pytest.mark.parametrize(
        ("policy", "fingerprints", "tofu", "verify_ssl", "expected"),
        [
            ("chain", (), False, True, TrustPolicy.chain),
            (None, (), False, True, TrustPolicy.chain),
            (None, (), False, False, TrustPolicy.none),
            (None, (_FP_A,), False, True, TrustPolicy.strict),
            (None, (), True, True, TrustPolicy.accept_new),
            ("ask", (), False, True, TrustPolicy.ask),
        ],
    )
    def test_precedence(self, monkeypatch, policy, fingerprints, tofu, verify_ssl, expected):
        _set_env_trust(monkeypatch, None)
        assert trust_mod._resolve_server_trust(policy, fingerprints, tofu, verify_ssl) is expected

    def test_env_default_is_used_when_no_flag(self, monkeypatch):
        _set_env_trust(monkeypatch, "accept-new")
        assert trust_mod._resolve_server_trust(None, (), False, True) is TrustPolicy.accept_new


class TestTrustPolicyResolutionParity:
    """Both pinned transports must share one flag/env precedence.

    Regression: the rendezvous and the sync server used to carry two hand-copied
    implementations of the same precedence, so a new rule (or a typo in one)
    silently changed one transport only. Only the fallback may differ.
    """

    @pytest.mark.parametrize(
        ("policy", "fingerprints", "tofu", "verify_ssl", "env_default"),
        [
            (None, (), False, True, None),
            (None, (), False, True, "accept-new"),
            (None, (), False, True, "strict"),
            ("ask", (), False, True, "accept-new"),
            (None, (), True, True, "strict"),
            ("ask", (), True, True, None),
            (None, (_FP_A,), False, True, "ask"),
            ("strict", (_FP_A,), True, True, None),
            ("chain", (), False, False, "ask"),
        ],
    )
    def test_transports_agree(
        self, monkeypatch, policy, fingerprints, tofu, verify_ssl, env_default
    ):
        _set_env_trust(monkeypatch, env_default)

        rendezvous = trust_mod._resolve_rendezvous_server_trust(
            policy, fingerprints, tofu, verify_ssl
        )
        server = trust_mod._resolve_server_trust(policy, fingerprints, tofu, verify_ssl)

        if env_default is None and policy is None and not fingerprints and not tofu:
            # No signal at all: only the documented default differs.
            assert verify_ssl is True
            assert rendezvous is TrustPolicy.ask
            assert server is TrustPolicy.chain
            return
        assert rendezvous is server


class TestFetchServerFingerprint:
    def test_returns_none_when_unreachable(self, monkeypatch):
        def boom(*args, **kwargs):
            raise OSError("connection refused")

        monkeypatch.setattr(server_trust, "fetch_peer_certificate", boom)
        assert fetch_server_fingerprint("h", 443) is None

    def test_reads_the_presented_certificate(self, monkeypatch):
        der = b"\x30\x82\x01\x00fake-der"
        monkeypatch.setattr(server_trust, "fetch_peer_certificate", lambda *a, **k: der)
        called: list[bytes] = []

        def fake_compute(cert: bytes) -> str:
            called.append(cert)
            return _FP_A

        monkeypatch.setattr("hsync_common.ssl_utils.fingerprint_from_der", fake_compute)
        assert fetch_server_fingerprint("h", 443) == _FP_A
        assert called == [der]

    def test_returns_none_when_no_certificate(self, monkeypatch):
        monkeypatch.setattr(server_trust, "fetch_peer_certificate", lambda *a, **k: None)
        assert fetch_server_fingerprint("h", 443) is None


class TestServerTrustMessages:
    def test_pairing_needed_names_the_pin_command(self):
        block = server_pairing_needed_guidance("server.example.com", 443, _FP_A)
        assert "server 'server.example.com:443'" in block
        assert f"hsync trust server add server.example.com:443 sha256:{_FP_A}" in block

    def test_changed_pin_names_store_and_commands(self):
        block = server_mismatch_guidance(
            "server.example.com",
            443,
            _FP_B,
            stored=_FP_A,
            store_path="/state/server_known_hosts.json",
            explicit_pins=False,
        )
        assert "/state/server_known_hosts.json" in block
        assert f"hsync trust server add server.example.com:443 sha256:{_FP_B}" in block
        assert "hsync trust server remove server.example.com:443" in block

    def test_explicit_mismatch_points_at_the_flag(self):
        block = server_mismatch_guidance(
            "h", 443, _FP_B, stored=None, store_path="/p.json", explicit_pins=True
        )
        assert "--server-fingerprint" in block
        assert "hsync trust server fingerprint h:443" in block

    @pytest.mark.parametrize("guidance", [server_mismatch_guidance, mismatch_guidance])
    def test_explicit_mismatch_names_an_env_var_the_client_reads(self, guidance):
        block = guidance("h", 443, _FP_B, stored=None, store_path="/p.json", explicit_pins=True)
        named = set(re.findall(r"\bHSYNC_[A-Z0-9_]+\b", block))
        read = {f"HSYNC_{field.upper()}" for field in EnvSettings.model_fields}
        assert named, block
        assert named <= read, named - read
