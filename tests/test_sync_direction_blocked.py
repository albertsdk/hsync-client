# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A one-way sync reports the transfers it refuses, never as pending work.

The executor must never apply a direction-excluded transfer, and the preview
must surface it as a distinct diagnostic state (``to_download_blocked`` /
``to_upload_blocked``) so a front-end does not show it as "to sync".
"""

from unittest.mock import patch

from hsync_common.models.sync_action import SyncActionName

_DIGEST = "R" * 64


def _remote(path: str, digest: str = _DIGEST, size: int = 10) -> dict:
    return {"filepath": path, "sha256sum": digest, "size": size, "mtime": 1}


def _local(path: str, digest: str = _DIGEST, size: int = 10) -> dict:
    return {"filepath": path, "sha256sum": digest, "size": size}


class TestGetSyncActionsBlockedOut:
    def _run(self, direction, remote, local, bucket="/share"):
        from hsync_client import sync as sync_mod

        blocked = []
        with patch.object(
            sync_mod, "CONFIG", {"SYNC_DIRECTION": direction, "LOCAL_BUCKET": bucket}
        ):
            actions = sync_mod.get_sync_actions(
                remote_files=remote,
                local_files=local,
                persist_state=False,
                blocked_out=blocked,
            )
        return actions, blocked

    def test_upload_only_refuses_download_and_reports_it(self):
        actions, blocked = self._run("upload-only", [_remote("peer-only.bin")], [])

        assert not [a for a in actions if a.name == SyncActionName.download]
        assert [a.name for a in blocked] == [SyncActionName.download]

    def test_bidirectional_reports_nothing_blocked(self):
        actions, blocked = self._run("bidirectional", [_remote("peer-only.bin")], [])

        assert [a for a in actions if a.name == SyncActionName.download]
        assert blocked == []


class TestClassifyBlocked:
    def _classify(self, direction, held, local, bucket="/share"):
        from hsync_client.master_status import classify

        states, _ = classify(held, local, bucket, None, direction)
        return {path: state for state, path, _size, _c in states}

    def test_upload_only_peer_only_is_to_download_blocked(self):
        states = self._classify("upload-only", {("peer-only.bin", _DIGEST): 10}, [])
        assert states["/share/peer-only.bin"] == "to_download_blocked"

    def test_download_only_local_only_is_to_upload_blocked(self):
        states = self._classify("download-only", {}, [_local("/share/local-only.bin", "L" * 64)])
        assert states["/share/local-only.bin"] == "to_upload_blocked"

    def test_bidirectional_keeps_plain_states(self):
        states = self._classify(
            "bidirectional",
            {("peer-only.bin", _DIGEST): 10},
            [_local("/share/local-only.bin", "L" * 64)],
        )
        assert states["/share/local-only.bin"] == "to_upload"
        assert states["/share/peer-only.bin"] == "to_download"
