# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The temporary-sharing host policy is a closed, direction-aware table."""

from __future__ import annotations

import pytest

from hsync_client.sync import temporary


class TestPolicyTable:
    def test_unknown_operations_are_denied(self):
        for direction in ("upload-only", "download-only", "bidirectional"):
            assert not temporary.temporary_operation_allowed(direction, "made-up")

    def test_mesh_delta_and_symlinks_are_always_denied(self):
        for direction in ("upload-only", "download-only", "bidirectional"):
            for operation in ("symlink", "delta", "sources"):
                assert not temporary.temporary_operation_allowed(direction, operation)

    def test_send_only_serves_downloads_but_no_mutations(self):
        for allowed in ("metadata", "inventory", "download", "tombstones_get"):
            assert temporary.temporary_operation_allowed("upload-only", allowed)
        for denied in (
            "upload",
            "create_dir",
            "rename",
            "delete",
            "permissions",
            "tombstones_merge",
        ):
            assert not temporary.temporary_operation_allowed("upload-only", denied)

    def test_receive_only_accepts_new_files_only(self):
        for allowed in ("metadata", "inventory", "upload", "create_dir", "tombstones_get"):
            assert temporary.temporary_operation_allowed("download-only", allowed)
        for denied in (
            "download",
            "rename",
            "delete",
            "permissions",
            "tombstones_merge",
        ):
            assert not temporary.temporary_operation_allowed("download-only", denied)

    def test_exchange_is_add_and_modify_only(self):
        for allowed in (
            "metadata",
            "inventory",
            "download",
            "upload",
            "create_dir",
            "tombstones_get",
        ):
            assert temporary.temporary_operation_allowed("bidirectional", allowed)
        for denied in (
            "rename",
            "delete",
            "permissions",
            "tombstones_merge",
            "symlink",
            "delta",
            "sources",
        ):
            assert not temporary.temporary_operation_allowed("bidirectional", denied)


class TestConfigHelpers:
    def test_host_direction_requires_both_flags(self, monkeypatch):
        monkeypatch.setattr(temporary, "CONFIG", {"TEMPORARY_ACTIVE": False})
        assert temporary.temporary_host_direction() is None

        monkeypatch.setattr(
            temporary,
            "CONFIG",
            {"TEMPORARY_ACTIVE": True, "TEMPORARY_HOST": False, "SYNC_DIRECTION": "upload-only"},
        )
        assert temporary.temporary_host_direction() is None

        monkeypatch.setattr(
            temporary,
            "CONFIG",
            {
                "TEMPORARY_ACTIVE": True,
                "TEMPORARY_HOST": True,
                "SYNC_DIRECTION": "download-only",
            },
        )
        assert temporary.temporary_host_direction() == "download-only"

    @pytest.mark.parametrize("direction", ["", "weird"])
    def test_unknown_direction_denies_everything(self, direction):
        assert not temporary.temporary_operation_allowed(direction, "metadata")
