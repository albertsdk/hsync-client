# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Case-insensitive path collision resolution."""

import os

from hsync_common.clock import (
    clamp_incoming_raw_mtime,
    parse_incoming_corrected_mtime,
    uncorrect_mtime,
)
from hsync_common.constants import (
    PARTIAL_DOWNLOAD_SUFFIX,
)
from hsync_common.models.tombstone import relpath_in_bucket
from hsync_common.models.version import (
    VClockOrder,
    compare_vclocks,
    parse_version_info,
)
from hsync_common.permissions import (
    has_owner_write,
    local_permissions_are_lossy,
)
from loguru import logger as log

from hsync_client.config.model import CONFIG
from hsync_client.runtime.errors import (
    AuthenticationError,
)
from hsync_client.state import sync_state
from hsync_client.state.backend import local_cid


def _in_subdir_rel(rel: str, filter_path: str) -> bool:
    """Return whether a bucket-relative path sits inside the ``--subdir`` scope.

    ``filter_path`` is a bucket-relative prefix; a path matches when it is the
    subdirectory itself or a descendant (component-aware, so ``media`` never
    matches ``media2``). An empty prefix keeps every path.
    """
    prefix = str(filter_path).replace(os.sep, "/").strip("/")
    if not prefix:
        return True
    normalized = str(rel).replace(os.sep, "/").lstrip("/")
    return normalized == prefix or normalized.startswith(prefix + "/")


def _in_subdir(abs_path: str, filter_path: str) -> bool:
    """Return whether the absolute ``abs_path`` sits inside the ``--subdir`` scope."""
    rel = relpath_in_bucket(abs_path, CONFIG["LOCAL_BUCKET"])
    if rel is None:
        return False
    return _in_subdir_rel(rel, filter_path)


def _permissions_diverge(local_permissions: str | None, remote_permissions: str | None) -> bool:
    """Whether a local/remote permission pair needs to be applied at all.

    A lossy host (NTFS carries only the owner-write bit) — or a pair where the
    peer advertised ``readonly_permissions`` — can represent nothing beyond that
    bit, so a difference confined to the other bits is not a divergence:
    applying it would ping-pong a POSIX ``600`` against its canonical ``644`` on
    every cycle. The single definition of "permissions diverge" for the
    reconciliation, the directory converge and the event appliers.
    """
    if not local_permissions or not remote_permissions:
        return False
    if local_permissions == remote_permissions:
        return False
    if local_permissions_are_lossy() or CONFIG.get("REMOTE_READONLY_PERMISSIONS", False):
        return has_owner_write(local_permissions) != has_owner_write(remote_permissions)
    return True


def _directory_permissions_diverge(
    local_permissions: str | None, remote_permissions: str | None
) -> bool:
    """Whether a directory permission difference needs to be applied.

    A lossy host (or a pair with a lossy peer) cannot represent a non-writable
    directory — it always keeps its tree traversable — so converging any
    directory mode would ping-pong 555/755 on every cycle.
    """
    if local_permissions == remote_permissions:
        return False
    if local_permissions_are_lossy() or CONFIG.get("REMOTE_READONLY_PERMISSIONS", False):
        return False
    return bool(local_permissions and remote_permissions)


# =============================================================================
# Sync Action Determination
# =============================================================================


def _check_auth_status(status_code: int) -> None:
    """Raise AuthenticationError on 401/403, shared by all HTTP call sites."""
    if status_code == 401:
        raise AuthenticationError(message="Invalid API key")
    if status_code == 403:
        raise AuthenticationError(message="API key required")


def _local_cid_or_none() -> str | None:
    """Return this node's cid if configured, else None.

    Used as the author of deletion markers minted by the sync engine when the
    only known identity for a path is its merge-base key (ADR-0003).
    """
    return local_cid() or None


def _apply_local_mtime(abs_path: str, corrected_mtime: int) -> None:
    """Adopt a peer's corrected mtime on the local file (metadata-only).

    The value is an ADR-0023 *corrected* time, so it is converted back to this
    node's raw clock before ``utime`` (otherwise the next ``correct_mtime``
    re-adds the offset and the file stays divergent). Content is untouched; the
    merge-base refresh that follows records the adopted mtime as the agreed
    version.
    """
    try:
        raw = uncorrect_mtime(corrected_mtime)
        os.utime(abs_path, (raw, raw))
        # INFO (not DEBUG): the operator must see the replicated mtime change,
        # mirroring the sender's ``[TOUCH]`` line. Log the raw value actually
        # written, so the on-disk mtime can be compared with the peer's.
        log.info(f'[TOUCH] metadata converge (mtime): "{abs_path}" ({raw})')
    except OSError as exc:
        log.debug(f'Could not apply mtime to "{abs_path}": {exc}')


def _apply_local_raw_mtime(abs_path: str, raw_mtime: int) -> None:
    """Mirror a peer's *raw* mtime locally (metadata-only, no clock conversion).

    Used when no reference measured the clocks (``corrected_mtime`` is 0): the
    replica adopts the source's advertised raw mtime verbatim, exactly as the
    download path already does with ``utime(file.mtime)`` — never a wall-clock
    ordering. The value is clamped to a sane upper bound
    (``clamp_incoming_raw_mtime``, ADR-0023) so a far-future or absurd peer
    value cannot win every later tie-break nor overflow ``os.utime``.
    """
    try:
        raw = int(clamp_incoming_raw_mtime(raw_mtime))
        os.utime(abs_path, (raw, raw))
        log.info(f'[TOUCH] metadata converge (raw mtime): "{abs_path}" ({raw})')
    except (OSError, ValueError, OverflowError) as exc:
        log.debug(f'Could not apply raw mtime to "{abs_path}": {exc}')


def _raw_local_mtime_diverges(abs_path: str, remote_raw_mtime: int) -> bool:
    """Whether the on-disk raw mtime differs from the advertised raw mtime."""
    local_raw = _raw_local_mtime(abs_path)
    if local_raw is None:
        return False
    return sync_state.mtime_diverges(local_raw, int(remote_raw_mtime))


def _raw_local_mtime(abs_path: str) -> int | None:
    """On-disk raw mtime, or ``None`` when the path cannot be stat'd."""
    try:
        return int(os.stat(abs_path).st_mtime)
    except OSError:
        return None


def _remote_metadata_wins(
    *,
    abs_path: str,
    remote_raw_mtime: int,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
) -> bool:
    """Whether a content-identical remote *touch* is adopted (degraded clock).

    The remote wins causally when its vector clock dominates the local one.
    Otherwise — with no measured clock every replica advertises
    ``corrected_mtime = 0`` (ADR-0054) and a bare ``touch`` mints no new version
    (``sync_state.note_local_edit``), so both sides carry the *same* vclock —
    the advertised raw mtime decides: the greater value wins. That choice is
    deterministic and symmetric (both replicas pick the same winner from the
    same pair of claims), so a touch converges with no ping-pong. Content
    identity is already proven upstream (the hashes match), so this picks a
    scalar among identical bytes, never a file's name (ADR-0023 is unchanged for
    real content divergence).
    """
    order = compare_vclocks(remote_vclock, local_vclock)
    if order is VClockOrder.dominates:
        return True
    if order is VClockOrder.dominated:
        return False
    local_raw = _raw_local_mtime(abs_path)
    if local_raw is None:
        return False
    return int(remote_raw_mtime) > local_raw


# =============================================================================
# Main Sync Function
# =============================================================================


# Case-only renames hop through this marker: it ends with the partial suffix so
# a stranded one is never synchronised, but the startup sweep recognises it and
# moves the file back instead of deleting the user's content (see
# ``_cleanup_partial_files``).


def _tombstone_clock_dominates(entry: dict, other_vclock: dict[str, int] | None) -> bool:
    """True when the tombstone clock causally dominates ``other_vclock``.

    Dominance is positive proof that the deletion descends from the version
    ``other_vclock`` describes, i.e. that version is a stale ancestor of the
    deletion (ADR-0003). A marker without a structurally valid causal clock
    carries no proof at all and never dominates. The wall clock is never
    consulted.
    """
    tomb_vclock = entry.get("vclock")
    if not isinstance(tomb_vclock, dict):
        # A marker without a valid causal clock carries no proof of deletion
        # ancestry — never delete data on its say-so.
        return False
    return compare_vclocks(tomb_vclock, other_vclock) is VClockOrder.dominates


def _tombstone_deletes_local(entry: dict, local_vclock: dict[str, int] | None) -> bool:
    """Decide whether a tombstone causally justifies deleting a solo-local file.

    A local file that exists only on this peer is removed only when the
    tombstone's vector clock **dominates** the local version clock: the
    deletion provably descends from the common history (the local copy is a
    stale ancestor). A local edit concurrent with (not dominated by) the
    deletion is an intentional re-creation and the file is kept (uploaded).
    The wall clock is never consulted (ADR-0003).
    """
    return _tombstone_clock_dominates(entry, local_vclock)


def _parse_advertised_version(
    remote_version: object,
) -> tuple[dict[str, int] | None, int]:
    """Parse a wire ``version`` payload into ``(vclock, corrected_mtime)``.

    Absent or malformed metadata degrades to an empty clock and corrected
    mtime 0 (no error): the causal matrix handles the empty clock natively
    and the divergence tie-break falls back to the deterministic content
    hash (ADR-0022/ADR-0023).
    """
    if not isinstance(remote_version, dict):
        return None, 0
    parsed = parse_version_info(remote_version)
    if not parsed:
        return None, 0
    return parsed["vclock"], parse_incoming_corrected_mtime(parsed["corrected_mtime"])


_RENAME_TEMP_SUFFIX = f".hsync-rename{PARTIAL_DOWNLOAD_SUFFIX}"
