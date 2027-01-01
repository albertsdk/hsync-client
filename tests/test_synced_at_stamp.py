# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The per-file "last synced" stamp published as ``file_status.synced_at``.

The merge base already records *when* this device agreed on a path's shared
version, so the stamp is a read of the causal state — never a second store and
never the consumer's own clock.
"""

from __future__ import annotations

from collections.abc import Generator

import pytest
from hsync_common.models.tombstone import tombstone_key

from hsync_client.config.model import CONFIG


@pytest.fixture()
def share(tmp_path, monkeypatch) -> Generator[str]:
    """A share with its own state store, isolated from the developer's host."""
    from hsync_client.state import sync_state

    monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
    sync_state._registry.clear()
    yield str(tmp_path)
    sync_state._registry.clear()


def _record(relpath: str, timestamp: int) -> None:
    from hsync_client.state.sync_state import get_sync_state_store

    get_sync_state_store().record(relpath, "a" * 64, timestamp=timestamp)


class TestSyncedAtStamp:
    def test_a_path_without_an_agreement_has_no_stamp(self, share):
        from hsync_client.state.sync_state import synced_at_for_relpath

        assert synced_at_for_relpath("never-seen.txt") == 0

    def test_an_empty_path_has_no_stamp(self, share):
        from hsync_client.state.sync_state import synced_at_for_relpath

        assert synced_at_for_relpath("") == 0

    def test_the_recorded_agreement_is_the_stamp(self, share):
        from hsync_client.state.sync_state import synced_at_for_relpath

        _record("docs/a.txt", 1_700_000_000)

        assert synced_at_for_relpath("docs/a.txt") == 1_700_000_000

    def test_an_unconfirmed_local_edit_is_not_an_agreement(self, share):
        from hsync_client.state.sync_state import get_sync_state_store, synced_at_for_relpath

        _record("docs/a.txt", 1_700_000_000)
        get_sync_state_store()._data[tombstone_key("docs/a.txt")]["synced_hash"] = "b" * 64

        assert synced_at_for_relpath("docs/a.txt") == 0

    def test_dropping_the_agreement_drops_the_stamp(self, share):
        from hsync_client.state.sync_state import clear_base, synced_at_for_relpath

        _record("docs/a.txt", 1_700_000_000)
        clear_base(f"{share}/docs/a.txt")

        assert synced_at_for_relpath("docs/a.txt") == 0
