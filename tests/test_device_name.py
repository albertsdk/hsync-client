# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The device name: resolution, persistence, CLI surface and the names of peers."""

import json
import os

import pytest
from hsync_common.device_name import default_device_name
from hsync_common.ids import mint_cid, short_cid
from hsync_common.protocol.events import UiEventName, parse_event_line
from typer.testing import CliRunner

from hsync_client.cli.app import app
from hsync_client.config.model import EnvSettings, get_env_settings
from hsync_client.p2p.presence import GroupPresenceCoordinator
from hsync_client.runtime import known_devices
from hsync_client.runtime.identity import (
    default_device_dir,
    load_or_create_device_identity,
    read_device_id,
    resolve_device_name,
    save_device_name,
)
from hsync_client.runtime.known_devices import (
    KnownDeviceStore,
    known_device_name,
    remember_device,
    remember_devices,
)
from hsync_client.telemetry import events
from hsync_client.telemetry.events import EventEmitter, emit_event
from hsync_client.trust.pinning import PinStore
from hsync_client.utils.cid import cid_suffix

runner = CliRunner()
CID = "aB3dE9xZaB3dE9xZaB3dE"


@pytest.fixture(autouse=True)
def _fresh_env_settings():
    get_env_settings.cache_clear()
    yield
    get_env_settings.cache_clear()


def _forget_cache(monkeypatch):
    monkeypatch.setattr(known_devices, "_cache", None)


class TestOwnName:
    def test_defaults_to_the_host_name(self):
        assert resolve_device_name() == default_device_name()

    def test_a_saved_name_wins_over_the_host_name(self):
        assert save_device_name("  Office   NAS ") == "Office NAS"
        assert resolve_device_name() == "Office NAS"

    def test_a_configured_name_wins_over_the_saved_one(self):
        save_device_name("Office NAS")
        assert resolve_device_name("Laptop") == "Laptop"

    @pytest.mark.parametrize("content", [b"\n", b"bad\x07name\n", b"\xff\xfe", b"x" * 65])
    def test_an_unusable_file_falls_back_to_the_host_name(self, content):
        save_device_name("Office NAS")
        (default_device_dir() / "device_name").write_bytes(content)
        assert resolve_device_name() == default_device_name()

    def test_renaming_keeps_the_device_id(self):
        device_id = load_or_create_device_identity().device_id
        save_device_name("Office NAS")
        assert read_device_id() == device_id

    def test_blank_environment_value_means_unset(self, monkeypatch):
        monkeypatch.setenv("HSYNC_DEVICE_NAME", "  ")
        assert EnvSettings().device_name is None

    def test_environment_value_is_validated(self, monkeypatch):
        monkeypatch.setenv("HSYNC_DEVICE_NAME", "x" * 65)
        with pytest.raises(ValueError, match="device_name"):
            EnvSettings()


class TestDeviceCommands:
    def test_show_before_the_identity_exists_creates_nothing(self):
        result = runner.invoke(app, ["device", "show", "--json"])
        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == {"device_id": None, "name": default_device_name()}
        assert not default_device_dir().exists()

    def test_rename_then_show(self):
        device_id = load_or_create_device_identity().device_id
        assert runner.invoke(app, ["device", "rename", "Office NAS"]).exit_code == 0
        shown = runner.invoke(app, ["device", "show", "--json"])
        assert json.loads(shown.output) == {"device_id": device_id, "name": "Office NAS"}
        plain = runner.invoke(app, ["device", "show"]).output
        assert "Office NAS" in plain and device_id in plain

    def test_show_reports_the_environment_name(self, monkeypatch):
        save_device_name("Office NAS")
        monkeypatch.setenv("HSYNC_DEVICE_NAME", "Laptop")
        shown = runner.invoke(app, ["device", "show", "--json"])
        assert json.loads(shown.output)["name"] == "Laptop"

    @pytest.mark.parametrize("name", ["", "   ", "x" * 65])
    def test_rename_refuses_an_invalid_name(self, name):
        result = runner.invoke(app, ["device", "rename", name])
        assert result.exit_code == 1
        assert resolve_device_name() == default_device_name()

    def test_an_invalid_option_is_a_usage_error(self):
        result = runner.invoke(app, ["p2p", "-b", "photos", "--device-name", "x" * 65])
        assert result.exit_code == 2

    def test_trust_list_names_known_peers(self):
        PinStore().set(CID, "photos", "a" * 64)
        remember_device(CID, "Office NAS")
        assert "(Office NAS)" in runner.invoke(app, ["trust", "peer", "list"]).output
        entries = json.loads(runner.invoke(app, ["trust", "peer", "list", "--json"]).output)
        assert entries[0]["name"] == "Office NAS"


class TestKnownDevices:
    def test_names_survive_a_restart(self, monkeypatch):
        remember_device(CID, "Office NAS")
        _forget_cache(monkeypatch)
        assert known_device_name(CID) == "Office NAS"

    def test_a_new_name_replaces_the_previous_one(self):
        remember_device(CID, "Office NAS")
        remember_device(CID, "Attic NAS")
        assert KnownDeviceStore().names() == {CID: "Attic NAS"}

    @pytest.mark.parametrize("name", [None, 7, "", "x" * 65, "bad\nname", short_cid(CID)])
    def test_unusable_names_are_not_recorded(self, name):
        remember_device(CID, name)
        assert known_device_name(CID) is None

    def test_the_store_is_bounded_and_keeps_the_newest(self, monkeypatch):
        monkeypatch.setattr(known_devices, "MAX_KNOWN_DEVICES", 2)
        cids = [mint_cid() for _ in range(3)]
        ticks = iter(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"])
        monkeypatch.setattr(known_devices, "utc_now_iso", lambda: next(ticks))
        for index, cid in enumerate(cids):
            remember_device(cid, f"device {index}")
        assert set(KnownDeviceStore().names()) == set(cids[1:])
        assert known_device_name(cids[0]) is None

    def test_an_unchanged_roster_larger_than_the_store_is_written_once(self, monkeypatch):
        monkeypatch.setattr(known_devices, "MAX_KNOWN_DEVICES", 2)
        writes = []
        update = KnownDeviceStore.update
        monkeypatch.setattr(
            KnownDeviceStore, "update", lambda self, names: (writes.append(1), update(self, names))
        )
        roster = {mint_cid(): f"device {index}" for index in range(4)}
        remember_device(mint_cid(), "earlier peer")
        for _ in range(3):
            remember_devices(roster)
        assert len(writes) == 2
        assert KnownDeviceStore().names() == dict(list(roster.items())[:2])

    def test_a_corrupt_store_never_raises(self, monkeypatch):
        path = KnownDeviceStore().path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{not json", encoding="utf-8")
        _forget_cache(monkeypatch)
        assert known_device_name(CID) is None
        remember_device(CID, "Office NAS")
        assert known_device_name(CID) == "Office NAS"


class TestWhereNamesAppear:
    def test_log_suffix(self):
        assert cid_suffix(CID) == f" (CID: {CID})"
        remember_device(CID, "Office NAS")
        assert cid_suffix(CID) == f' (CID: {CID}, "Office NAS")'
        assert cid_suffix(None) == ""

    def test_event_about_a_known_peer_carries_its_name(self, monkeypatch):
        remember_device(CID, "Office NAS")
        read_fd, write_fd = os.pipe()
        emitter = EventEmitter(write_fd)
        monkeypatch.setattr(events, "_emitter", emitter)
        emit_event(UiEventName.duplicate_identity, peer_cid=CID)
        emit_event(UiEventName.duplicate_identity, peer_cid=mint_cid())
        emitter.close()
        with os.fdopen(read_fd, encoding="utf-8") as stream:
            named, unnamed = (parse_event_line(line) for line in stream)
        assert named is not None and named["peer_name"] == "Office NAS"
        assert unnamed is not None and "peer_name" not in unnamed

    def test_roster_labels(self):
        master, other = mint_cid(), mint_cid()
        coordinator = GroupPresenceCoordinator(self_cid=master, self_name="Hub", role="master")
        assert coordinator.note_data_activity(CID, label="Office NAS")
        assert coordinator.note_data_activity(other)
        labels = {device.cid: device.label for device in coordinator.snapshot().devices}
        assert labels == {master: "Hub", CID: "Office NAS", other: short_cid(other)}

    def test_a_refused_request_does_not_rename_a_device(self):
        coordinator = GroupPresenceCoordinator(self_cid=CID, self_name="Hub", role="master")
        assert not coordinator.note_data_activity(CID, label="Impostor")
        assert known_device_name(CID) is None

    def test_a_replica_remembers_the_roster(self):
        master = mint_cid()
        source = GroupPresenceCoordinator(self_cid=master, self_name="Hub", role="master")
        replica = GroupPresenceCoordinator(self_cid=CID, self_name="Laptop")
        replica.apply_snapshot(source.snapshot().to_payload(), expected_authority_cid=master)
        assert known_device_name(master) == "Hub"
