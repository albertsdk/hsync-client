# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Unit tests for the pure ``p2p`` subcommand validators."""

from __future__ import annotations

import pytest
import typer

from hsync_client.cli.p2p_validation import normalize_group, validate_role_flags

_VALID_CID = "A" * 21


def _roles(**overrides: object) -> bool:
    values: dict[str, object] = {
        "peer_rendezvous_timeout": None,
        "sync_direction": "bidirectional",
        "prefer_master": False,
        "never_master": False,
        "temporary_host": False,
        "temporary_creator_cid": None,
        "subdir": None,
    }
    values.update(overrides)
    return validate_role_flags(**values)  # type: ignore[arg-type]


class TestValidateRoleFlags:
    def test_plain_run_keeps_never_master(self) -> None:
        assert _roles() is False
        assert _roles(never_master=True) is True

    def test_participant_is_forced_out_of_the_election(self) -> None:
        assert _roles(temporary_creator_cid=_VALID_CID) is True

    def test_a_subdir_run_is_forced_out_of_the_election(self) -> None:
        """The master serves its whole folder, so a scoped device never is one."""
        assert _roles(subdir="docs") is True

    @pytest.mark.parametrize(
        "overrides",
        [
            {"peer_rendezvous_timeout": -1},
            {"prefer_master": True, "sync_direction": "upload-only"},
            {"prefer_master": True, "never_master": True},
            {"temporary_host": True, "temporary_creator_cid": _VALID_CID},
            {"temporary_creator_cid": "not-a-cid"},
            {"temporary_creator_cid": _VALID_CID, "prefer_master": True},
            {"temporary_host": True, "never_master": True},
            {"subdir": "docs", "prefer_master": True},
            {"subdir": "docs", "temporary_host": True},
        ],
    )
    def test_contradictory_flags_are_refused(self, overrides: dict[str, object]) -> None:
        with pytest.raises(typer.BadParameter):
            _roles(**overrides)


class TestNormalizeGroup:
    def test_strips_a_valid_name(self) -> None:
        assert normalize_group("  team-a ") == "team-a"
        assert normalize_group(None) is None

    @pytest.mark.parametrize("raw", ["", "  ", "-team", "a b"])
    def test_refuses_an_invalid_name(self, raw: str) -> None:
        with pytest.raises(typer.BadParameter):
            normalize_group(raw)
