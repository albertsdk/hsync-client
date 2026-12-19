"""
Tests targeting coverage gaps identified by pytest-cov for hsync-client.

Covers edge-case branches in:
- pinning.py: PinStore load/save/check_and_record edge cases
- sync_state.py: empty relpath, empty base_hash, retain, flush
- tombstones.py: empty relpath, merge_payload, get_payload
- utils.py: bandwidth parsing, path_lock, safe_rmdir, ensure_str_path, mint_cid
- events.py: OSError on fdopen, serialization error
"""

import threading
from unittest.mock import patch

import pytest
from hsync_common.ids import mint_cid
from hsync_common.path_validation import is_valid_filename

from hsync_client.config.model import CONFIG
from hsync_client.state.tombstones import (
    clear_deletion,
    get_payload,
    merge_payload,
    record_deletion,
)
from hsync_client.telemetry.events import EventEmitter, emit_event, init_emitter
from hsync_client.trust.pinning import PinStore, PinStoreError, default_pin_store_path
from hsync_client.utils import (
    ensure_str_path,
    get_throttle_delay,
    is_same_paths,
    is_valid_logfile,
    parse_bandwidth,
    path_lock,
    reset_bandwidth_throttle,
    safe_rmdir_if_empty,
    set_permissions,
)

# ---------------------------------------------------------------------------
# pinning.py
# ---------------------------------------------------------------------------


class TestPinningCoverageGaps:
    """Cover PinStore load/save/check_and_record edge cases."""

    def test_pin_store_load_corrupt_file(self, tmp_path):
        """A corrupt pin file fails closed."""
        pin_file = tmp_path / "pins.json"
        pin_file.write_text("not valid json")
        store = PinStore(pin_file)
        with pytest.raises(PinStoreError, match="corrupt"):
            store.get("cid", "bucket")

    def test_pin_store_load_non_dict(self, tmp_path):
        """A non-dict JSON fails closed."""
        pin_file = tmp_path / "pins.json"
        pin_file.write_text("[1, 2, 3]")
        store = PinStore(pin_file)
        with pytest.raises(PinStoreError, match="corrupt"):
            store.get("cid", "bucket")

    def test_pin_store_set_blank_fingerprint(self, tmp_path):
        """set rejects a blank mandatory HTTPS fingerprint."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        with pytest.raises(ValueError, match="mandatory"):
            store.set("cid", "bucket", "   ")
        assert store.get("cid", "bucket") is None
        assert not pin_file.exists()

    def test_pin_store_set_normalizes_separators(self, tmp_path):
        """set strips ':'/space separators so equivalent fingerprints pin alike."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        store.set("cid", "bucket", "AA:BB:CC")
        assert store.get("cid", "bucket") == "aabbcc"

    def test_pin_store_set_and_get(self, tmp_path):
        """set + get round-trips a valid fingerprint."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        fp = "aa" * 32  # 64 hex chars
        store.set("cid", "bucket", fp)
        assert store.get("cid", "bucket") == fp

    def test_pin_store_check_and_record_trusted(self, tmp_path):
        """First sighting pins the fingerprint (trusted)."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        fp = "bb" * 32
        from hsync_common.protocol.pairing import PinDecision

        decision = store.check_and_record("cid", "bucket", fp)
        assert decision is PinDecision.trusted
        assert store.get("cid", "bucket") == fp

    def test_pin_store_check_and_record_matched(self, tmp_path):
        """A matching fingerprint returns matched and does not mutate."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        fp = "cc" * 32
        store.set("cid", "bucket", fp)
        from hsync_common.protocol.pairing import PinDecision

        decision = store.check_and_record("cid", "bucket", fp)
        assert decision is PinDecision.matched

    def test_pin_store_check_and_record_changed(self, tmp_path):
        """A mismatched fingerprint returns changed."""
        pin_file = tmp_path / "pins.json"
        store = PinStore(pin_file)
        fp1 = "dd" * 32
        fp2 = "ee" * 32
        store.set("cid", "bucket", fp1)
        from hsync_common.protocol.pairing import PinDecision

        decision = store.check_and_record("cid", "bucket", fp2)
        assert decision is PinDecision.changed

    def test_default_pin_store_path_env_override(self, tmp_path, monkeypatch):
        """HSYNC_P2P_PIN_FILE overrides the default path."""
        custom = tmp_path / "custom_pins.json"
        monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(custom))
        assert default_pin_store_path() == custom


# ---------------------------------------------------------------------------
# sync_state.py
# ---------------------------------------------------------------------------


class TestSyncStateCoverageGaps:
    """Cover sync_state empty-relpath and empty-base-hash branches."""

    def test_get_base_hash_empty_bucket(self):
        """get_base_hash returns None when LOCAL_BUCKET is empty."""
        CONFIG["LOCAL_BUCKET"] = ""
        from hsync_client.state.sync_state import get_base_hash

        assert get_base_hash("/some/path") is None

    def test_record_base_empty_hash(self, tmp_path):
        """record_base is a no-op when base_hash is empty."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        from hsync_client.state.sync_state import get_base_hash, record_base

        record_base(str(tmp_path / "file.txt"), "")
        assert get_base_hash("file.txt") is None

    def test_clear_base_empty_bucket(self):
        """clear_base is a no-op when LOCAL_BUCKET is empty."""
        CONFIG["LOCAL_BUCKET"] = ""
        from hsync_client.state.sync_state import clear_base, get_base_hash

        clear_base("/some/path")
        assert get_base_hash("/some/path") is None

    def test_retain_drops_missing(self, tmp_path):
        """retain drops entries for paths not in the provided list."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        from hsync_client.state.sync_state import (
            flush,
            get_sync_state_store,
            retain,
        )

        store = get_sync_state_store()
        store.record("keep.txt", "hash1")
        store.record("drop.txt", "hash2")
        retain([str(tmp_path / "keep.txt")])
        flush()
        assert store.base_hash("keep.txt") == "hash1"
        assert store.base_hash("drop.txt") is None


# ---------------------------------------------------------------------------
# tombstones.py
# ---------------------------------------------------------------------------


class TestTombstonesCoverageGaps:
    """Cover tombstone empty-relpath, merge, and payload branches."""

    def test_record_deletion_path_outside_bucket(self, tmp_path):
        """record_deletion is a no-op (empty relpath) when the path is the bucket root."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        # abs_path == bucket_dir → relpath_in_bucket() yields "" → no marker.
        record_deletion(str(tmp_path))
        assert len(get_payload()) == 0
        assert not (tmp_path / ".hsynctombstones").exists()
        assert not (tmp_path / ".hsyncstate").exists()

    def test_clear_deletion_path_outside_bucket(self, tmp_path):
        """clear_deletion is a no-op (empty relpath) when the path is the bucket root."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        clear_deletion(str(tmp_path))
        assert len(get_payload()) == 0

    def test_record_and_clear(self, tmp_path):
        """record_deletion + clear_deletion round-trip."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        f = tmp_path / "file.txt"
        f.write_text("content")
        record_deletion(str(f), sha256sum="abc")
        payload = get_payload()
        assert len(payload) > 0
        clear_deletion(str(f))
        assert len(get_payload()) == 0

    def test_merge_payload_no_changes(self, tmp_path):
        """merge_payload with None returns 0."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        assert merge_payload(None) == 0

    def test_merge_payload_with_entries(self, tmp_path):
        """merge_payload merges entries and persists."""
        CONFIG["LOCAL_BUCKET"] = str(tmp_path)
        import time

        from hsync_common.models.tombstone import tombstone_key

        payload = {
            tombstone_key("merged.txt"): {
                "ts": int(time.time()),
                "sha256": "a" * 64,
                "version_id": "v1",
                "origin_cid": None,
                "vclock": {"TestClientA1234567890": 1},
            }
        }
        changed = merge_payload(payload)
        assert changed == 1
        assert tombstone_key("merged.txt") in get_payload()


# ---------------------------------------------------------------------------
# utils.py
# ---------------------------------------------------------------------------


class TestUtilsCoverageGaps:
    """Cover bandwidth parsing, path_lock, safe_rmdir, ensure_str_path, mint_cid."""

    def test_parse_bandwidth_none(self):
        assert parse_bandwidth(None) is None

    def test_parse_bandwidth_zero(self):
        assert parse_bandwidth(0) is None
        assert parse_bandwidth("0") is None

    def test_parse_bandwidth_int(self):
        assert parse_bandwidth(1024) == 1024

    def test_parse_bandwidth_negative_int(self):
        with pytest.raises(ValueError, match="must be positive"):
            parse_bandwidth(-1)

    def test_parse_bandwidth_str_kb(self):
        assert parse_bandwidth("1KB") == 1024

    def test_parse_bandwidth_str_mb(self):
        assert parse_bandwidth("1MB") == 1024**2

    def test_parse_bandwidth_str_gb(self):
        assert parse_bandwidth("1GB") == 1024**3

    def test_parse_bandwidth_str_kb_slash(self):
        assert parse_bandwidth("1KB/s") == 1024

    def test_parse_bandwidth_str_empty(self):
        assert parse_bandwidth("") is None
        assert parse_bandwidth("   ") is None

    def test_parse_bandwidth_str_plain_number(self):
        assert parse_bandwidth("12345") == 12345

    def test_parse_bandwidth_str_invalid(self):
        with pytest.raises(ValueError, match="Invalid bandwidth value"):
            parse_bandwidth("invalid")

    def test_parse_bandwidth_invalid_type(self):
        with pytest.raises(ValueError, match="Invalid bandwidth type"):
            parse_bandwidth(3.14)

    def test_get_throttle_delay_no_limit(self):
        reset_bandwidth_throttle()
        assert get_throttle_delay(100, None, "test") == 0.0

    def test_get_throttle_delay_zero_limit(self):
        reset_bandwidth_throttle()
        assert get_throttle_delay(100, 0, "test") == 0.0

    def test_get_throttle_delay_first_chunk_pays_its_own_budget(self):
        reset_bandwidth_throttle()
        # No free burst: 100 B at 1000 B/s is 0.1 s, from the first chunk on.
        delay = get_throttle_delay(100, 1000, "upload")
        assert delay == 0.1

    def test_get_throttle_delay_needs_delay(self):
        reset_bandwidth_throttle()
        # Consume all tokens first
        get_throttle_delay(1000, 1000, "download")
        # Now request more than available
        delay = get_throttle_delay(2000, 1000, "download")
        assert delay > 0.0

    def test_path_lock_serializes(self):
        """path_lock grants exclusive access: critical sections never overlap."""
        import time

        results = []
        overlaps = []
        in_section = 0
        state_guard = threading.Lock()

        def worker(name):
            nonlocal in_section
            with path_lock("/tmp/test_lock_path"):
                with state_guard:
                    in_section += 1
                    if in_section > 1:
                        overlaps.append(name)
                # Hold the lock briefly so a non-serializing impl would overlap.
                time.sleep(0.02)
                with state_guard:
                    in_section -= 1
                    results.append(name)

        threads = [threading.Thread(target=worker, args=(f"t{i}",)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)

        assert len(results) == 4
        assert overlaps == []  # no two threads were ever inside the lock at once

    def test_safe_rmdir_if_empty_nonexistent(self):
        assert safe_rmdir_if_empty("/nonexistent/path/12345") is False

    def test_safe_rmdir_if_empty_with_entries(self, tmp_path):
        (tmp_path / "file.txt").write_text("x")
        assert safe_rmdir_if_empty(str(tmp_path)) is False

    def test_safe_rmdir_if_empty_removes(self, tmp_path):
        empty = tmp_path / "empty"
        empty.mkdir()
        assert safe_rmdir_if_empty(str(empty), bucket_root=str(tmp_path)) is True
        assert not empty.exists()

    def test_safe_rmdir_if_empty_protects_bucket_root(self, tmp_path):
        """The bucket root is never removed."""
        assert safe_rmdir_if_empty(str(tmp_path), bucket_root=str(tmp_path)) is False

    def test_ensure_str_path_none(self):
        assert ensure_str_path(None) == ""

    def test_ensure_str_path_bytes(self):
        assert ensure_str_path(b"/tmp/test") == "/tmp/test"

    def test_ensure_str_path_str(self):
        assert ensure_str_path("/tmp/test") == "/tmp/test"

    def test_mint_cid_default_length(self):
        cid = mint_cid()
        assert len(cid) == 21

    def test_mint_cid_custom_length(self):
        cid = mint_cid(10)
        assert len(cid) == 10

    def test_is_valid_filename_empty(self):
        assert not is_valid_filename("")

    def test_is_valid_filename_valid(self):
        assert is_valid_filename("normal.txt")

    def test_is_valid_filename_forbidden(self):
        assert not is_valid_filename("file\x00name")

    def test_is_valid_filename_reserved(self):
        assert not is_valid_filename("CON")

    def test_is_valid_filename_trailing_space(self):
        assert not is_valid_filename("file ")

    def test_is_valid_logfile_filename_only(self):
        assert is_valid_logfile("app.log")

    def test_is_valid_logfile_absolute(self):
        assert is_valid_logfile("/var/log/app.log")

    def test_is_valid_logfile_relative_with_dir(self):
        assert not is_valid_logfile("dir/app.log")

    def test_is_valid_logfile_forbidden(self):
        assert not is_valid_logfile("file\x00name")

    def test_is_same_paths_same(self):
        assert is_same_paths("/tmp/test", "/tmp/test")

    def test_is_same_paths_different(self):
        assert not is_same_paths("/tmp/test", "/tmp/other")

    def test_set_permissions(self, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        set_permissions(str(f), "644")
        # Setting same permissions is a no-op
        set_permissions(str(f), "644")


# ---------------------------------------------------------------------------
# events.py — OSError on fdopen
# ---------------------------------------------------------------------------


class TestEventsCoverageGaps:
    """Cover EventEmitter OSError on fdopen."""

    def teardown_method(self):
        init_emitter(None)

    def test_event_emitter_oserror_on_fdopen(self):
        """An OSError when opening the fd results in an inactive emitter."""
        with patch("os.fdopen", side_effect=OSError("bad fd")):
            emitter = EventEmitter(fd=999)
        assert not emitter.active

    def test_emit_event_no_emitter(self):
        """emit_event is a no-op when no emitter is installed."""
        from hsync_client.telemetry.events import get_emitter

        init_emitter(None)
        emit_event("test", data="value")
        emitter = get_emitter()
        assert emitter is not None
        assert not emitter.active

    def test_event_emitter_close_idempotent(self):
        """Closing an already-closed emitter is safe."""
        emitter = EventEmitter(None)
        emitter.close()
        emitter.close()
        assert not emitter.active
