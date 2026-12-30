# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A one-way sync reports the transfers it refuses, never as pending work.

The executor must never apply a direction-excluded transfer, and the preview
must surface it as a distinct diagnostic state (``to_download_blocked`` /
``to_upload_blocked``) so a front-end does not show it as "to sync".
"""

from hsync_common.models.sync_action import SyncActionName
from hsync_common.models.tombstone import tombstone_key

from tests.sync_owner import patch_sync

_DIGEST = "R" * 64
_CID_LOCAL = "PeerL1234567890ABCDEF"
_CID_REMOTE = "PeerR1234567890ABCDEF"


def _remote(path: str, digest: str = _DIGEST, size: int = 10, *, vclock=None) -> dict:
    entry = {"filepath": path, "sha256sum": digest, "size": size, "mtime": 1}
    if vclock is not None:
        entry["version"] = {
            "vclock": vclock,
            "version_id": "v1",
            "origin_cid": _CID_REMOTE,
            "ts": 1,
        }
    return entry


def _local(path: str, digest: str = _DIGEST, size: int = 10) -> dict:
    return {"filepath": path, "sha256sum": digest, "size": size}


def _dominating_tombstone(relpath: str, digest: str = _DIGEST) -> dict[str, dict]:
    """A marker whose clock dominates the remote copy advertised below."""
    return {
        tombstone_key(relpath): {
            "sha256": digest,
            "version_id": "v2",
            "origin_cid": _CID_LOCAL,
            "ts": 2,
            "vclock": {_CID_LOCAL: 2, _CID_REMOTE: 1},
        }
    }


class TestGetSyncActionsBlockedOut:
    def _run(self, direction, remote, local, bucket="/share"):
        from hsync_client.sync.reconcile import get_sync_actions as sync_mod_get_sync_actions

        blocked = []
        with patch_sync(
            "CONFIG",
            {"SYNC_DIRECTION": direction, "LOCAL_BUCKET": bucket},
        ):
            actions = sync_mod_get_sync_actions(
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


class TestUploadOnlyPropagatesDeletions:
    """A local removal is outbound traffic, so upload-only still sends it.

    The live watcher already propagates a deletion under upload-only; the
    reconcile path must agree. Remote deletions are inbound and stay refused.
    """

    def _run(self, direction, remote, local, *, tombstones, config=None, bucket="/share"):
        from hsync_client.sync.reconcile import get_sync_actions as sync_mod_get_sync_actions

        blocked = []
        cfg = {
            "SYNC_DIRECTION": direction,
            "LOCAL_BUCKET": bucket,
            **(config or {}),
        }
        with patch_sync("CONFIG", cfg):
            actions = sync_mod_get_sync_actions(
                remote_files=remote,
                local_files=local,
                tombstones=tombstones,
                persist_state=True,
                blocked_out=blocked,
            )
        return actions, blocked

    def _remote_gone(self):
        return _remote("gone.txt", vclock={_CID_REMOTE: 1})

    def test_upload_only_sends_a_proven_remote_deletion(self):
        actions, blocked = self._run(
            "upload-only",
            [self._remote_gone()],
            [],
            tombstones=_dominating_tombstone("gone.txt"),
        )

        assert [a.name for a in actions] == [SyncActionName.delete_remote]
        assert blocked == []

    def test_download_only_restores_the_copy_instead(self):
        actions, blocked = self._run(
            "download-only",
            [self._remote_gone()],
            [],
            tombstones=_dominating_tombstone("gone.txt"),
        )

        assert [a.name for a in actions] == [SyncActionName.download]
        assert blocked == []

    def test_upload_only_with_keep_reports_the_refused_download(self):
        actions, blocked = self._run(
            "upload-only",
            [self._remote_gone()],
            [],
            tombstones=_dominating_tombstone("gone.txt"),
            config={"DELETION_POLICY": "keep"},
        )

        assert not [a for a in actions if a.name == SyncActionName.delete_remote]
        assert [a.name for a in blocked] == [SyncActionName.download]

    def test_upload_only_pairs_an_offline_rename(self, tmp_path):
        # The old path is deleted on the remote, the new one is uploaded: both
        # halves survive, so the offline-rename pairing can turn them into one move.
        (tmp_path / "new.txt").write_bytes(b"renamed content")
        actions, blocked = self._run(
            "upload-only",
            [self._remote_gone()],
            [_local(str(tmp_path / "new.txt"), size=15)],
            tombstones=_dominating_tombstone("gone.txt"),
            bucket=str(tmp_path),
        )

        names = {a.name for a in actions}
        assert names == {SyncActionName.delete_remote, SyncActionName.upload}
        assert blocked == []


class TestClassifyBlocked:
    def _classify(self, direction, held, local, bucket="/share"):
        from hsync_client.p2p.master_status import classify, local_identities

        states, _ = classify(held, local_identities(local, bucket), bucket, None, direction)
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
