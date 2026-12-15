"""
Tests for hsync_client.config.model module.

Tests configuration management: set/get config, debug mode, env getters, load_env_file.
"""

import os
import tempfile

import pytest

from hsync_client.config.model import (
    CONFIG,
    EnvSettings,
    get_api_key,
    get_env_settings,
    get_resync,
    get_server_url,
    is_debug,
    load_env_file,
    set_debug,
)


class TestDeletionPolicy:
    """The policy names the outcome: propagate by default, keep for a backup."""

    def test_defaults_to_propagate(self, monkeypatch):
        from hsync_client.config.model import get_deletion_policy

        monkeypatch.delenv("HSYNC_DELETION_POLICY", raising=False)
        get_env_settings.cache_clear()
        try:
            assert get_deletion_policy() == "propagate"
        finally:
            get_env_settings.cache_clear()

    def test_keep_is_read_from_the_environment(self, monkeypatch):
        from hsync_client.config.model import get_deletion_policy

        monkeypatch.setenv("HSYNC_DELETION_POLICY", "keep")
        get_env_settings.cache_clear()
        try:
            assert get_deletion_policy() == "keep"
        finally:
            get_env_settings.cache_clear()

    def test_an_unknown_policy_is_rejected(self, monkeypatch):
        from pydantic import ValidationError

        monkeypatch.setenv("HSYNC_DELETION_POLICY", "nope")
        with pytest.raises(ValidationError):
            EnvSettings()

    def test_deletions_are_kept_reads_the_given_config(self):
        from hsync_client.config.model import deletions_are_kept

        assert deletions_are_kept({"DELETION_POLICY": "keep"}) is True
        assert deletions_are_kept({"DELETION_POLICY": "propagate"}) is False
        assert deletions_are_kept({}) is False


class TestSetDebug:
    """Tests for set_debug and is_debug."""

    def test_set_debug_true(self):
        """set_debug(True) enables debug mode."""
        original = is_debug()
        try:
            set_debug(True)
            assert is_debug() is True
        finally:
            set_debug(original)

    def test_set_debug_false(self):
        """set_debug(False) disables debug mode."""
        original = is_debug()
        try:
            set_debug(False)
            assert is_debug() is False
        finally:
            set_debug(original)


class TestLoadEnvFile:
    """Tests for load_env_file."""

    def test_file_not_found_raises(self):
        """Loading non-existent file raises FileNotFoundError."""
        with pytest.raises(FileNotFoundError):
            load_env_file("/nonexistent/path/to/.env")

    def test_loads_env_vars(self):
        """Environment variables are loaded from file."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".env", delete=False) as f:
            f.write("HSYNC_TEST_VAR_12345=hello\n")
            f.flush()
            temp_path = f.name

        try:
            # Clear any cached settings
            get_env_settings.cache_clear()
            load_env_file(temp_path)
            # The variable should now be in the environment
            # (load_dotenv with override=False won't overwrite existing)
            val = os.environ.get("HSYNC_TEST_VAR_12345")
            assert val == "hello"
        finally:
            os.unlink(temp_path)
            os.environ.pop("HSYNC_TEST_VAR_12345", None)
            get_env_settings.cache_clear()


class TestEnvSettings:
    """Tests for EnvSettings pydantic model."""

    def test_defaults(self):
        """Default values are correct."""
        get_env_settings.cache_clear()
        settings = EnvSettings()
        assert settings.server_url is None
        assert settings.api_key.get_secret_value() == ""
        assert settings.stability_delay is None
        assert settings.p2p_key is None
        assert settings.p2p_group is None
        assert settings.p2p_listen_port is None
        assert settings.peer_rendezvous_timeout is None
        assert settings.deletion_policy == "propagate"
        assert settings.compression_enabled is True
        assert settings.p2p_serve_blocks is True
        assert settings.p2p_fetch_from_peers is True
        assert settings.p2p_publish_inventory is True
        assert settings.p2p_peer_read_cap == 2
        assert settings.p2p_allow_unauthenticated_writes is False
        assert settings.p2p_allow_unauthenticated is False
        assert settings.allow_deletions is False

    def test_no_persistent_setting_exists(self):
        """There is no persistence knob: continuous is the default, --once opts out."""
        get_env_settings.cache_clear()
        settings = EnvSettings()
        assert not hasattr(settings, "p2p_persistent")

    def test_rendezvous_default_none(self):
        """Unset HSYNC_RENDEZVOUS_SERVER_ENDPOINTS means the mDNS rendezvous plan."""
        get_env_settings.cache_clear()
        assert EnvSettings().rendezvous_server_endpoints is None

    def test_rendezvous_accepts_bare_host(self, monkeypatch):
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "rdv.example.net")
        get_env_settings.cache_clear()
        assert EnvSettings().rendezvous_server_endpoints == "rdv.example.net"

    def test_rendezvous_rejects_scheme_and_path(self, monkeypatch):
        """The rendezvous channel is QUIC/UDP: no scheme, no path."""
        for bad in (
            "https://rdv.example.net",
            "rdv.example.net/path",
        ):
            monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", bad)
            get_env_settings.cache_clear()
            with pytest.raises(ValueError):
                EnvSettings()

    def test_rendezvous_accepts_host_port(self, monkeypatch):
        """``HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`` accepts ``HOST[:PORT]``; the host is unbracketed."""
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "rdv.example.net:8443")
        get_env_settings.cache_clear()
        assert EnvSettings().rendezvous_server_endpoints == "rdv.example.net:8443"

    def test_rendezvous_ipv6_bracketed_with_port(self, monkeypatch):
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "[::1]:8443")
        get_env_settings.cache_clear()
        assert EnvSettings().rendezvous_server_endpoints == "[::1]:8443"

    def test_rendezvous_bare_ipv6_is_normalized_unbracketed(self, monkeypatch):
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "[::1]")
        get_env_settings.cache_clear()
        assert EnvSettings().rendezvous_server_endpoints == "::1"

    def test_rendezvous_ports_parsed_ordered_and_validated(self, monkeypatch):
        """``HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`` is an ordered extra-port set; bad/dupes dropped."""
        from hsync_client.config.model import get_rendezvous_server_extra_ports

        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS", "53, 8443, 53, nope, 0, 70000")
        get_env_settings.cache_clear()
        assert get_rendezvous_server_extra_ports() == (53, 8443)

    def test_rendezvous_ports_unset_is_empty(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_extra_ports

        monkeypatch.delenv("HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS", raising=False)
        get_env_settings.cache_clear()
        assert get_rendezvous_server_extra_ports() == ()

    def test_rendezvous_server_pins_are_keyed_by_endpoint(self, monkeypatch):
        """A pin belongs to one endpoint; two servers keep their own identity."""
        from hsync_client.config.model import get_rendezvous_server_pins

        hex64 = "0" * 64
        other = "f" * 64
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "a.example:443,b.example")
        monkeypatch.setenv(
            "HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS",
            f"a.example:443={hex64}|{other},b.example=sha256:{hex64}",
        )
        get_env_settings.cache_clear()
        # Keys are the dialed endpoints (the default port is applied), so a pin
        # and the endpoint it belongs to always compare equal.
        assert get_rendezvous_server_pins() == {
            "a.example:443": (hex64, other),
            "b.example:443": (hex64,),
        }

    def test_pins_without_endpoints_fail_at_startup(self, monkeypatch):
        """A pin with nothing to pin is a configuration error, not a traceback."""
        from hsync_common.protocol.pairing import parse_fingerprint

        monkeypatch.delenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", raising=False)
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS", "0" * 64)
        get_env_settings.cache_clear()
        with pytest.raises(ValueError, match="at least one"):
            EnvSettings()
        assert parse_fingerprint("0" * 64) is not None  # sanity: the pin itself is valid

    def test_pins_for_unknown_endpoints_fail_at_startup(self, monkeypatch):
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "a.example")
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS", f"b.example={'0' * 64}")
        get_env_settings.cache_clear()
        with pytest.raises(ValueError, match="not a configured"):
            EnvSettings()

    def test_a_pin_for_an_unconfigured_server_is_refused(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_pins

        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "a.example")
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS", f"other.example={'0' * 64}")
        get_env_settings.cache_clear()
        with pytest.raises(ValueError):
            get_rendezvous_server_pins()

    def test_rendezvous_fingerprint_rejects_invalid(self, monkeypatch):
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS", "not-a-pin")
        get_env_settings.cache_clear()
        with pytest.raises(ValueError):
            EnvSettings()

    def test_rendezvous_fingerprint_rejects_more_than_two(self, monkeypatch):
        monkeypatch.setenv(
            "HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS", ",".join("0" * 64 for _ in range(3))
        )
        get_env_settings.cache_clear()
        with pytest.raises(ValueError):
            EnvSettings()

    def test_rendezvous_tofu_default_and_override(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_tofu

        get_env_settings.cache_clear()
        assert get_rendezvous_server_tofu() is False
        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_TOFU", "1")
        get_env_settings.cache_clear()
        assert get_rendezvous_server_tofu() is True

    def test_upnp_enabled_default_off_and_override(self, monkeypatch):
        """Off by default; an explicit value opts in."""
        get_env_settings.cache_clear()
        assert EnvSettings().map_data_port is False
        monkeypatch.setenv("HSYNC_MAP_DATA_PORT", "true")
        get_env_settings.cache_clear()
        assert EnvSettings().map_data_port is True
        monkeypatch.setenv("HSYNC_MAP_DATA_PORT", "false")
        get_env_settings.cache_clear()
        assert EnvSettings().map_data_port is False

    def test_rendezvous_timeout_zero_is_valid(self):
        """HSYNC_PEER_RENDEZVOUS_TIMEOUT=0 means wait indefinitely and is valid."""
        get_env_settings.cache_clear()
        old = os.environ.get("HSYNC_PEER_RENDEZVOUS_TIMEOUT")
        os.environ["HSYNC_PEER_RENDEZVOUS_TIMEOUT"] = "0"
        try:
            settings = EnvSettings()
            assert settings.peer_rendezvous_timeout == 0
        finally:
            if old is not None:
                os.environ["HSYNC_PEER_RENDEZVOUS_TIMEOUT"] = old
            else:
                os.environ.pop("HSYNC_PEER_RENDEZVOUS_TIMEOUT", None)
            get_env_settings.cache_clear()

    def test_reads_from_env(self):
        """Settings are read from HSYNC_ prefixed env vars."""
        get_env_settings.cache_clear()
        os.environ["HSYNC_SERVER_URL"] = "https://test.example.com:8000"
        try:
            settings = EnvSettings()
            assert settings.server_url == "https://test.example.com:8000"
        finally:
            del os.environ["HSYNC_SERVER_URL"]
            get_env_settings.cache_clear()

    def test_server_url_normalizes_bare_host(self):
        """A bare host (Option A) normalizes to the canonical HTTPS URL."""
        get_env_settings.cache_clear()
        os.environ["HSYNC_SERVER_URL"] = "test.example.com"
        try:
            assert EnvSettings().server_url == "https://test.example.com:9753"
        finally:
            del os.environ["HSYNC_SERVER_URL"]
            get_env_settings.cache_clear()

    def test_server_url_ipv6_bracketed_with_port(self):
        get_env_settings.cache_clear()
        os.environ["HSYNC_SERVER_URL"] = "[::1]:8443"
        try:
            assert EnvSettings().server_url == "https://[::1]:8443"
        finally:
            del os.environ["HSYNC_SERVER_URL"]
            get_env_settings.cache_clear()

    def test_server_url_rejects_http(self):
        get_env_settings.cache_clear()
        os.environ["HSYNC_SERVER_URL"] = "http://test.example.com"
        try:
            with pytest.raises(ValueError):
                EnvSettings()
        finally:
            del os.environ["HSYNC_SERVER_URL"]
            get_env_settings.cache_clear()

    def test_p2p_key_is_preserved(self):
        """p2p_key is always preserved (the P2P transport is HTTPS-only)."""
        get_env_settings.cache_clear()
        os.environ["HSYNC_P2P_KEY"] = "shared-secret"
        try:
            settings = EnvSettings()
            assert settings.p2p_key is not None
            assert settings.p2p_key.get_secret_value() == "shared-secret"
        finally:
            del os.environ["HSYNC_P2P_KEY"]
            get_env_settings.cache_clear()

    def test_peer_role_and_unauthenticated_write_env_settings(self, monkeypatch):
        """Peer-role policy knobs use the HSYNC_ environment contract."""
        monkeypatch.setenv("HSYNC_P2P_SERVE_BLOCKS", "false")
        monkeypatch.setenv("HSYNC_P2P_PUBLISH_INVENTORY", "false")
        monkeypatch.setenv("HSYNC_P2P_PEER_READ_CAP", "7")
        monkeypatch.setenv("HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES", "true")
        monkeypatch.setenv("HSYNC_P2P_ALLOW_UNAUTHENTICATED", "true")
        monkeypatch.setenv("HSYNC_ALLOW_DELETIONS", "true")
        get_env_settings.cache_clear()
        try:
            settings = EnvSettings()
            assert settings.p2p_serve_blocks is False
            assert settings.p2p_fetch_from_peers is True
            assert settings.p2p_publish_inventory is False
            assert settings.p2p_peer_read_cap == 7
            assert settings.p2p_allow_unauthenticated_writes is True
            assert settings.p2p_allow_unauthenticated is True
            assert settings.allow_deletions is True
        finally:
            get_env_settings.cache_clear()

    def test_peer_timeout_below_twice_heartbeat_is_rejected(self):
        """HSYNC_PEER_TIMEOUT below 2x the heartbeat would flap live peers."""
        from pydantic import ValidationError

        os.environ["HSYNC_HEARTBEAT_INTERVAL"] = "5"
        os.environ["HSYNC_PEER_TIMEOUT"] = "9"
        try:
            with pytest.raises(ValidationError):
                EnvSettings()
        finally:
            os.environ.pop("HSYNC_HEARTBEAT_INTERVAL", None)
            os.environ.pop("HSYNC_PEER_TIMEOUT", None)
            get_env_settings.cache_clear()

    def test_peer_timeout_relationship_accepts_valid_values(self):
        """A peer timeout >= 2x the heartbeat is accepted."""
        os.environ["HSYNC_HEARTBEAT_INTERVAL"] = "5"
        os.environ["HSYNC_PEER_TIMEOUT"] = "10"
        try:
            settings = EnvSettings()
            assert settings.heartbeat_interval == 5
            assert settings.peer_timeout == 10
        finally:
            os.environ.pop("HSYNC_HEARTBEAT_INTERVAL", None)
            os.environ.pop("HSYNC_PEER_TIMEOUT", None)
            get_env_settings.cache_clear()


class TestEnvGetters:
    """Tests for individual env getter functions."""

    def test_get_server_url_default(self):
        """get_server_url returns None when not set."""
        get_env_settings.cache_clear()
        # Ensure HSYNC_SERVER_URL is not set
        old = os.environ.pop("HSYNC_SERVER_URL", None)
        try:
            get_env_settings.cache_clear()
            assert get_server_url() is None
        finally:
            if old is not None:
                os.environ["HSYNC_SERVER_URL"] = old
            get_env_settings.cache_clear()

    def test_get_api_key_default(self):
        """get_api_key returns empty string when not set."""
        get_env_settings.cache_clear()
        old = os.environ.pop("HSYNC_API_KEY", None)
        try:
            get_env_settings.cache_clear()
            assert get_api_key() == ""
        finally:
            if old is not None:
                os.environ["HSYNC_API_KEY"] = old
            get_env_settings.cache_clear()


class TestGetResync:
    """Tests for get_resync env getter (periodic resync)."""

    def test_returns_none_when_unset(self):
        """Unset HSYNC_RESYNC yields None so the caller applies the default."""
        get_env_settings.cache_clear()
        old = os.environ.pop("HSYNC_RESYNC", None)
        try:
            get_env_settings.cache_clear()
            assert get_resync() is None
        finally:
            if old is not None:
                os.environ["HSYNC_RESYNC"] = old
            get_env_settings.cache_clear()

    def test_returns_configured_interval(self):
        """A positive HSYNC_RESYNC is returned as an int."""
        get_env_settings.cache_clear()
        old = os.environ.get("HSYNC_RESYNC")
        os.environ["HSYNC_RESYNC"] = "120"
        try:
            get_env_settings.cache_clear()
            assert get_resync() == 120
        finally:
            if old is not None:
                os.environ["HSYNC_RESYNC"] = old
            else:
                os.environ.pop("HSYNC_RESYNC", None)
            get_env_settings.cache_clear()

    def test_zero_is_preserved_as_disabled(self):
        """HSYNC_RESYNC=0 is preserved (0 explicitly disables periodic resync)."""
        get_env_settings.cache_clear()
        old = os.environ.get("HSYNC_RESYNC")
        os.environ["HSYNC_RESYNC"] = "0"
        try:
            get_env_settings.cache_clear()
            assert get_resync() == 0
        finally:
            if old is not None:
                os.environ["HSYNC_RESYNC"] = old
            else:
                os.environ.pop("HSYNC_RESYNC", None)
            get_env_settings.cache_clear()


class TestP2PGroup:
    """HSYNC_P2P_GROUP follows the shared group-name rule (desktop parity)."""

    def test_a_valid_group_is_accepted(self, monkeypatch):
        from hsync_client.config.model import get_p2p_group

        monkeypatch.setenv("HSYNC_P2P_GROUP", "home-1.eu")
        get_env_settings.cache_clear()
        try:
            assert get_p2p_group() == "home-1.eu"
        finally:
            get_env_settings.cache_clear()

    def test_an_invalid_group_fails_at_startup(self, monkeypatch):
        from pydantic import ValidationError

        monkeypatch.setenv("HSYNC_P2P_GROUP", "bad group/1")
        get_env_settings.cache_clear()
        try:
            with pytest.raises(ValidationError):
                get_env_settings()
        finally:
            get_env_settings.cache_clear()

    def test_an_empty_group_means_no_filter(self, monkeypatch):
        from hsync_client.config.model import get_p2p_group

        monkeypatch.setenv("HSYNC_P2P_GROUP", "  ")
        get_env_settings.cache_clear()
        try:
            assert get_p2p_group() is None
        finally:
            get_env_settings.cache_clear()


class TestTemporaryRendezvousInvariant:
    """A temporary run is mDNS-only unless the desktop opted in per session."""

    def test_temporary_run_without_opt_in_ignores_the_env(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_endpoints

        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "rdv.example.net")
        get_env_settings.cache_clear()
        try:
            monkeypatch.setitem(CONFIG, "TEMPORARY_ACTIVE", True)
            monkeypatch.setitem(CONFIG, "TEMPORARY_RENDEZVOUS", False)
            assert get_rendezvous_server_endpoints() == ()
        finally:
            get_env_settings.cache_clear()

    def test_temporary_run_with_opt_in_uses_the_env(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_endpoints

        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "rdv.example.net")
        get_env_settings.cache_clear()
        try:
            monkeypatch.setitem(CONFIG, "TEMPORARY_ACTIVE", True)
            monkeypatch.setitem(CONFIG, "TEMPORARY_RENDEZVOUS", True)
            endpoints = get_rendezvous_server_endpoints()
            assert [ep.host for ep in endpoints] == ["rdv.example.net"]
        finally:
            get_env_settings.cache_clear()

    def test_normal_run_is_unaffected(self, monkeypatch):
        from hsync_client.config.model import get_rendezvous_server_endpoints

        monkeypatch.setenv("HSYNC_RENDEZVOUS_SERVER_ENDPOINTS", "rdv.example.net")
        get_env_settings.cache_clear()
        try:
            monkeypatch.setitem(CONFIG, "TEMPORARY_ACTIVE", False)
            monkeypatch.setitem(CONFIG, "TEMPORARY_RENDEZVOUS", False)
            assert len(get_rendezvous_server_endpoints()) == 1
        finally:
            get_env_settings.cache_clear()
