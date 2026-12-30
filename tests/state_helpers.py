# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Path-level access to the causal state for tests.

The stores are keyed by bucket-relative path (sync state) or its hash
(tombstones); tests set up and inspect them by absolute path.
"""

from hsync_common.models.tombstone import relpath_in_bucket, tombstone_key

from hsync_client.state import sync_state, tombstones
from hsync_client.state.backend import bucket_dir


def record_deletion(
    abs_path: str,
    sha256sum: str | None = None,
    origin_cid: str | None = None,
    prev_vclock: dict[str, int] | None = None,
    timestamp: int | float | None = None,
) -> None:
    """Record and persist a deletion marker for a path inside the bucket."""
    tombstones.record_deletion_by_key(
        tombstone_key(relpath_in_bucket(abs_path, bucket_dir())),
        sha256sum=sha256sum,
        origin_cid=origin_cid,
        prev_vclock=prev_vclock,
        timestamp=timestamp,
    )


def stored_vclock(abs_path: str) -> dict[str, int] | None:
    """Return the recorded vector clock of a path, or None if unrecorded."""
    entry = sync_state.get_sync_state_store().get(relpath_in_bucket(abs_path, bucket_dir()))
    return entry["vclock"] if entry else None
