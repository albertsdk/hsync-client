# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Action planning and metadata comparison."""

from os.path import basename
from pathlib import Path
from typing import Any

from hsync_common.clock import (
    clamp_incoming_raw_mtime,
)
from hsync_common.constants import (
    CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS,
)
from hsync_common.models.file import (
    File,
)
from hsync_common.models.symlink import Symlink
from hsync_common.models.sync_action import SyncAction, SyncActionName
from hsync_common.models.tombstone import tombstone_key
from hsync_common.models.version import (
    SyncDecision,
    VClockOrder,
    compare_vclocks,
    resolve_three_way,
)
from hsync_common.path_validation import (
    validate_remote_relpath,
)
from loguru import logger as log

from hsync_client.config.constants import (
    HSYNCKEEP_FILENAME,
    ActionLabel,
)
from hsync_client.config.model import deletions_are_kept
from hsync_client.state import sync_state
from hsync_client.state.local_plan import plan_local_content
from hsync_client.sync import paths
from hsync_client.sync.collisions import _raw_entry_relpath
from hsync_client.sync.paths import (
    _apply_local_mtime,
    _apply_local_raw_mtime,
    _local_cid_or_none,
    _parse_advertised_version,
    _permissions_diverge,
    _raw_local_mtime_diverges,
    _remote_metadata_wins,
    _tombstone_clock_dominates,
)
from hsync_client.utils.permissions import set_permissions

# ── Direction-filter exclusion sets (module-level, pre-computed once) ─────
# A one-way direction refuses only the traffic that travels against it: a local
# removal backed by a tombstone still removes the remote copy (the same outcome
# the live watcher already produces), unless the deletion policy keeps it.
_UPLOAD_ONLY_EXCLUDE: frozenset[SyncActionName] = frozenset(
    {
        SyncActionName.download,
        SyncActionName.download_symlink,
        SyncActionName.delete,
    }
)
_DOWNLOAD_ONLY_EXCLUDE: frozenset[SyncActionName] = frozenset(
    {
        SyncActionName.upload,
        SyncActionName.upload_symlink,
        SyncActionName.delete_remote,
    }
)
# Excluded actions per SYNC_DIRECTION. Bidirectional has no entry (nothing is
# excluded), so an unknown direction degrades to "no filter" like the default.
_EXCLUDED_BY_DIRECTION: dict[str, frozenset[SyncActionName]] = {
    "upload-only": _UPLOAD_ONLY_EXCLUDE,
    "download-only": _DOWNLOAD_ONLY_EXCLUDE,
}
# Transfers a one-way direction refuses are reported (blocked_out) as "not
# applied"; the deletion exclusions are not — the deletion policy owns that view.
_BLOCKED_REPORTABLE: frozenset[SyncActionName] = frozenset(
    {
        SyncActionName.download,
        SyncActionName.download_symlink,
        SyncActionName.upload,
        SyncActionName.upload_symlink,
    }
)


def _metadata_only_decision(
    *,
    direction: str,
    adopt_on_tie: bool,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
    local_corrected: int,
    remote_corrected: int,
    abs_path: str,
    remote_raw_mtime: int,
) -> tuple[bool | None, bool]:
    """Single source of the content-identical metadata-only (``touch``) policy.

    Shared by the reconcile (``_actions_from_remote``) and the realtime event
    path (``update_file``) so the composition, divergence test and direction
    handling can never drift apart. Returns ``(adopt_remote, apply_corrected)``:
    ``(True, True)`` adopt the peer's corrected mtime, ``(True, False)`` adopt
    its raw mtime, ``(False, _)`` keep local, ``(None, _)`` no divergence.

    ``adopt_on_tie`` resolves a content-identical divergence with *trusted*
    clocks whose versions are concurrent/equal (neither dominates). It is a
    property of the caller's role, not a preference: ``update_file`` (the peer
    just announced a change) adopts the peer's value (True), while the reconcile
    — where this replica is the local writer — keeps its own and pushes it
    (False). With an unknown clock (``corrected_mtime = 0``) the winner is
    causal dominance, else the newer advertised *raw* mtime
    (``_remote_metadata_wins``), which is already symmetric and needs no flag.
    """
    if int(remote_corrected) > 0 and int(local_corrected) > 0:
        if not sync_state.mtime_diverges(int(local_corrected), int(remote_corrected)):
            return None, False
        if direction == "download-only":
            return True, True
        if direction == "upload-only":
            return False, True
        order = compare_vclocks(local_vclock, remote_vclock)
        if order is VClockOrder.dominated:
            return True, True
        if order is VClockOrder.dominates:
            return False, True
        return adopt_on_tie, True
    remote_raw = int(remote_raw_mtime)
    # A far-future advertised value is *rejected*, never adopted clamped: the
    # bound is relative to a moving ``now``, so the clamped value would differ
    # from the value the peer keeps re-advertising and re-diverge every cycle.
    if remote_raw > 0 and remote_raw > int(clamp_incoming_raw_mtime(remote_raw)):
        return None, False
    if _raw_local_mtime_diverges(abs_path, remote_raw):
        if direction == "download-only":
            return True, False
        if direction == "upload-only":
            return False, False
        return (
            _remote_metadata_wins(
                abs_path=abs_path,
                remote_raw_mtime=remote_raw,
                local_vclock=local_vclock,
                remote_vclock=remote_vclock,
            ),
            False,
        )
    return None, False


def _apply_decided_metadata(
    abs_path: str, *, apply_corrected: bool, corrected_mtime: int, raw_mtime: int
) -> None:
    """Apply the metadata winner chosen by ``_metadata_only_decision``.

    Shared by the reconcile and the realtime event path so the
    ``apply_corrected`` flag is interpreted in one place only.
    """
    if apply_corrected:
        _apply_local_mtime(abs_path, corrected_mtime)
    else:
        _apply_local_raw_mtime(abs_path, raw_mtime)


def _link_is_leftover(link: Symlink, bucket_root: str, tombstones: dict[str, dict]) -> bool:
    """Whether a peer deleted the path of *link* after the link was put there.

    A link has no content and no recorded version, so a marker's clock has nothing
    to be compared with and the times decide (ADR-0003). Moving a directory leaves
    the change time of the links in it alone, so the directories count too: when in
    doubt the link stays. A tie is a link deleted within a second of its creation.
    """
    entry = tombstones.get(tombstone_key(str(link.filepath)))
    if entry is None:
        return False
    placed_at = link.ctime or 0
    root = Path(bucket_root)
    for parent in (root / str(link.filepath)).parents:
        if parent == root:
            break
        try:
            placed_at = max(placed_at, int(parent.lstat().st_ctime))
        except OSError:
            return False
    return int(entry["ts"]) >= placed_at


def _actions_from_local(
    local_files: list[dict],
    remote_filepaths: set[str],
    *,
    tombstones: dict[str, dict],
    p2p_mode: bool,
    direction: str,
) -> list[SyncAction]:
    """Classify local entries that never appeared in the remote listing.

    The second half of reconciliation: a local-only path is uploaded, unless a
    P2P download-only slave must mirror the master (delete) or a causally
    dominant tombstone proves the local copy is a stale ancestor of a remote
    deletion (ADR-0003, causal delete-vs-recreate).
    """
    bucket_root = paths.CONFIG["LOCAL_BUCKET"]
    actions: list[SyncAction] = []
    for local_file_dict in local_files:
        # .hsynckeep is a per-peer local sentinel: never propagate to remote.
        if basename(str(local_file_dict.get("filepath", ""))) == HSYNCKEEP_FILENAME:
            continue
        # Symlink entry: replicate the LINK (pair path+target), never the bytes
        # of its target. Escaping targets were already skipped by
        # get_files_local; the upload path re-validates the target anyway.
        if local_file_dict.get("type") == "symlink":
            link = Symlink.from_dict(local_file_dict, bucket_root)
            if link.filepath and str(link.filepath) not in remote_filepaths:
                if _link_is_leftover(link, bucket_root, tombstones):
                    actions.append(
                        SyncAction(link, SyncActionName.delete, tombstone_confirmed=True)
                    )
                else:
                    actions.append(SyncAction(link, SyncActionName.upload_symlink))
            continue
        local_file_info = File.from_dict(local_file_dict, bucket_root)
        if local_file_info.filepath and local_file_info.filepath not in remote_filepaths:
            file = File.get(local_file_dict["filepath"])
            if file:
                if p2p_mode and direction == "download-only":
                    # P2P download-only slave mirrors master - delete local-only files
                    actions.append(SyncAction(file, SyncActionName.delete))
                elif entry := tombstones.get(tombstone_key(local_file_info.filepath)):
                    # Causal delete-vs-recreate (ADR-0003): compare the tombstone
                    # clock against the *effective* local clock — ticked when the
                    # current content differs from the recorded base, so a local
                    # edit concurrent with the deletion is never mistaken for a
                    # stale ancestor. The wall clock is never consulted.
                    local_eff = sync_state.local_version_for_compare(
                        file.filepath or "", file.sha256sum
                    )
                    if _tombstone_clock_dominates(
                        entry, local_eff["vclock"] if local_eff else None
                    ):
                        # The deletion provably descends from the common history:
                        # remove the local copy instead of resurrecting it.
                        log.info(
                            f'{ActionLabel.TOMBSTONE} "{file.filepath}" deleted remotely while offline; '
                            "removing local copy"
                        )
                        actions.append(
                            SyncAction(file, SyncActionName.delete, tombstone_confirmed=True)
                        )
                    else:
                        actions.append(SyncAction(file, SyncActionName.upload))
                else:
                    # Default: upload local-only files (server mode and P2P
                    # bidirectional/upload-only converge toward shared state)
                    actions.append(SyncAction(file, SyncActionName.upload))
    return actions


def _local_hash_index(local_files: list[dict], bucket_root: str) -> dict[str, str]:
    """``{bucket-relative path: content hash}`` for the cycle's local listing.

    The listing is the witness of what this device held a moment ago: a file it
    names and the disk no longer has was removed while this pass ran.
    """
    index: dict[str, str] = {}
    for info in local_files:
        rel = _raw_entry_relpath(info, bucket_root)
        sha = str(info.get("sha256sum") or "")
        if rel and sha:
            index[rel] = sha
    return index


def _precheck_remote_entry(
    remote_file_info: dict, bucket_root: str, remote_filepaths: set[str], actions: list[SyncAction]
) -> bool:
    """Validate/route one remote entry before comparison; True when handled here.

    Returns True when the entry was consumed (skipped, or a symlink action added),
    so the caller must continue to the next entry.
    """
    remote_path = str(remote_file_info.get("filepath", ""))
    # .hsynckeep is a per-peer local sentinel: never exchange it across peers.
    if basename(remote_path) == HSYNCKEEP_FILENAME:
        return True
    # The remote listing is untrusted input (hostile server or P2P master): drop
    # entries whose path is unsafe or names an internal engine artifact.
    if validate_remote_relpath(remote_path) is None:
        log.warning(
            f"{ActionLabel.SECURITY} Ignoring unsafe remote listing entry: "
            f'"{remote_file_info.get("filepath")}"'
        )
        return True
    # Symlink entry: replicate STRUCTURALLY (the link, never the target content).
    if remote_file_info.get("type") == "symlink":
        link = Symlink.from_dict(remote_file_info, bucket_root)
        if link.filepath:
            remote_filepaths.add(str(link.filepath))
        actions.append(SyncAction(link, SyncActionName.download_symlink))
        return True
    return False


def _resolve_permissions_only(
    action, local_file, remote_file, direction: str, persist_state: bool
) -> tuple[Any, bool]:
    """Converge a permission-only (chmod) divergence; return ``(action, permissions_only)``.

    The causal matrix compares content hashes, so an identical content with
    different permissions resolves to ``nothing``; permissions then propagate as an
    ordinary ``modified`` change. Gated on *persist_state* so a dry-run/preview
    never mutates the local filesystem.
    """
    if action != SyncActionName.nothing or not persist_state:
        return action, False
    local_perms = local_file.permissions
    remote_perms = remote_file.permissions
    if not _permissions_diverge(local_perms, remote_perms):
        return action, False
    if direction != "download-only":
        return SyncActionName.upload, True
    if local_file.filepath:
        set_permissions(local_file.filepath, remote_perms)
        log.debug('Permission-only converge (remote): "{}" ({})', local_file.filepath, remote_perms)
    return action, False


def _actions_from_remote(
    remote_files: list[dict],
    local_files: list[dict],
    *,
    tombstones: dict[str, dict],
    persist_state: bool,
    direction: str,
) -> tuple[list[SyncAction], set[str]]:
    """Classify the remote listing against local state.

    Returns the actions for entries the remote still has, plus the set of remote
    paths (bucket-relative) so the local pass can tell which local entries are
    local-only. The listing is untrusted input: unsafe or malformed entries are
    logged and skipped, never acted on.

    ``local_files`` is this cycle's local listing. A remote entry the disk no
    longer holds is re-read once (:func:`File.get`) to see its current content,
    and the listing supplies the content the device held when the pass started:
    equal hashes prove the copy was the one the peer advertises, so its removal
    is a deletion that descends from that version (ADR-0003).
    """
    bucket_root = paths.CONFIG["LOCAL_BUCKET"]
    actions: list[SyncAction] = []
    remote_filepaths: set[str] = set()
    # Built on the first remote-only entry: a cycle where the two listings agree
    # has none, and the index costs one pass over the local listing.
    observed_local: dict[str, str] | None = None

    # Process remote files
    for remote_file_info in remote_files:
        if _precheck_remote_entry(remote_file_info, bucket_root, remote_filepaths, actions):
            continue
        # One malformed entry (bogus types for size/mtime, unreadable local
        # stat) must not stall the whole reconciliation cycle.
        try:
            remote_file = File.from_dict(remote_file_info, bucket_root)
            local_file = File.get(remote_file_info["filepath"], bucket_root)
        except (ValueError, TypeError, OverflowError, AttributeError, OSError) as e:
            log.warning(
                f"{ActionLabel.SECURITY} Ignoring malformed remote listing entry "
                f'"{remote_file_info.get("filepath")}": {e}'
            )
            # The entry IS on the remote (the listing says so) even though it
            # cannot be compared: skipping it as "absent" would queue the
            # local copy for deletion in download-only mode (or a spurious
            # re-upload otherwise). Count it as remotely present instead.
            remote_filepaths.add(str(remote_file_info["filepath"]))
            continue
        plan_local_content(remote_file, local_file.sha256sum if local_file else None)

        # Track remote paths for later comparison
        if remote_file.filepath:
            remote_filepaths.add(remote_file.filepath)

        if local_file:
            abs_local = local_file.filepath or ""
            # Compute the effective version for comparison (pure: no store
            # mutation). The tick is applied in-memory when the local content
            # differs from the stored base, so the advertised version is
            # causally honest without destroying the recorded common ancestor.
            # Persistence happens only after a successful sync (merge_and_record).
            # The remote advertised version comes first (absent ⇒ empty clock):
            # its clock tells whether the peer holds an unconfirmed local edit.
            remote_vclock, remote_corrected = _parse_advertised_version(
                remote_file_info.get("version")
            )
            eff, base_hash = sync_state.local_version_and_base(
                abs_local, local_file.sha256sum, remote_vclock
            )
            local_vclock = eff["vclock"] if eff else None
            local_corrected = eff.get("corrected_mtime", 0) if eff else 0
            action, timedelta = _compare_files(
                remote_file,
                local_file,
                local_vclock,
                remote_vclock,
                base_hash,
                local_corrected_mtime=int(local_corrected),
                remote_corrected_mtime=int(remote_corrected),
            )

            # Permission-only divergence (chmod): the causal matrix above
            # compares content hashes, so an identical content with different
            # permissions resolves to ``nothing``. Permissions still propagate
            # as a normal `modified` change (no special policy):
            # - bidirectional / upload-only: the local mode wins → upload the
            #   file (the server/master same-SHA branch applies only the
            #   permissions and notifies the other clients);
            # - download-only: the remote mode wins → converge locally.
            # Gated on persist_state so a dry-run/preview never mutates the
            # local filesystem (same purity contract as merge_and_record).
            action, permissions_only = _resolve_permissions_only(
                action, local_file, remote_file, direction, persist_state
            )

            # mtime-only divergence: the content hashes match (the causal
            # matrix resolved to ``nothing``) but the mtimes differ. A ``touch``
            # is metadata that must converge by *logical version*, never by the
            # wall clock (ADR-0054): the winning version pushes the value
            # (metadata-only upload, no bytes) and the other adopts it. The
            # winner comes from ``_metadata_only_decision``, shared with the
            # realtime event path so both always agree.
            if action == SyncActionName.nothing and persist_state and abs_local:
                adopt_remote, apply_corrected = _metadata_only_decision(
                    direction=direction,
                    adopt_on_tie=False,
                    local_vclock=local_vclock,
                    remote_vclock=remote_vclock,
                    local_corrected=int(sync_state._corrected_mtime_of(abs_local)),
                    remote_corrected=int(remote_corrected),
                    abs_path=abs_local,
                    remote_raw_mtime=int(remote_file.mtime or 0),
                )
                if adopt_remote:
                    _apply_decided_metadata(
                        abs_local,
                        apply_corrected=apply_corrected,
                        corrected_mtime=int(remote_corrected),
                        raw_mtime=int(remote_file.mtime or 0),
                    )
                elif adopt_remote is False:
                    # Local wins: push it as a metadata-only upload. It carries
                    # the corrected value when a clock was measured, else the raw
                    # on-disk mtime (``_patch_permissions_only``), so a clock-free
                    # touch converges too.
                    action = SyncActionName.upload
                    permissions_only = True

            # A download with timedelta == 0 is a conflict_download: the remote
            # won the tie-break, so the local copy must be preserved before
            # being overwritten.
            is_conflict = action == SyncActionName.download and timedelta == 0

            # Content identity is the agreement proof: whenever both sides hold
            # the same bytes the merge base is recorded with a merged clock, also
            # when this cycle still has metadata to converge (the permissions-only
            # upload/download above). A base written only on a ``nothing`` action
            # leaves every path whose metadata still differs — a fresh device's
            # ``664`` against the share's ``644`` — without one, and a later
            # one-sided edit then cannot resolve causally (ADR-0022 §5) nor can a
            # deletion prove it descends from the version the peer advertises
            # (ADR-0003), so the peer's copy would be downloaded back.
            # Skipped in preview mode (persist_state=False) so a dry-run never
            # mutates the persisted installation store.
            if (
                local_file.sha256sum
                and local_file.sha256sum == remote_file.sha256sum
                and persist_state
            ):
                sync_state.merge_and_record(abs_local, local_file.sha256sum, remote_vclock)

            actions.append(
                SyncAction(
                    remote_file if action == SyncActionName.download else local_file,
                    action,
                    timedelta,
                    conflict=is_conflict,
                    permissions_only=permissions_only,
                )
            )
        else:
            # File exists only on remote. Before downloading it, check the
            # deletion markers: the marker is a tombstone recorded by THIS peer
            # when it deleted the path (live, with the master unreachable, or
            # offline between sync cycles). The remote copy is deleted only on
            # positive causal proof — the tombstone clock dominating the
            # remote's advertised version clock (ADR-0003) — which proves the
            # remote copy is a stale ancestor of the deletion.
            #
            # Content equality is deliberately NOT a delete proof. A file
            # re-created byte-for-byte identically (an empty file being the
            # trivial case) carries a hash equal to the tombstone's, but it is
            # an intentional re-creation, so it must be downloaded, not
            # deleted (add-wins semantics, mirroring Syncthing's
            # modification-beats-deletion policy). A marker without a valid
            # causal clock carries no proof of ancestry and never deletes.
            rel = str(remote_file_info.get("filepath", "")).lstrip("/")
            entry = tombstones.get(tombstone_key(rel))
            remote_vclock, _remote_corrected = _parse_advertised_version(
                remote_file_info.get("version")
            )
            causal_match = bool(entry and _tombstone_clock_dominates(entry, remote_vclock))
            # ``keep`` never deletes, on either side: a marker (possibly minted
            # before the policy was switched) must not remove the copy that
            # still exists remotely. The additive fallback downloads it here
            # instead, so the backup converges upward. ``download-only`` is a
            # mirror of the peer: the same rule restores the file.
            deletions_allowed = direction != "download-only" and not deletions_are_kept(
                paths.CONFIG
            )
            if persist_state and deletions_allowed and not causal_match:
                # The removal happened while this pass ran: the listing named the
                # path with the peer's exact content and the disk no longer has
                # it. Content identity proves the deleted copy is the version the
                # peer advertises, so the marker may inherit that clock and the
                # remote copy is its stale ancestor — the outcome the watcher
                # produces for a deletion it observes, recorded here because the
                # watcher did not exist yet when the user removed the file.
                if observed_local is None:
                    observed_local = _local_hash_index(local_files, bucket_root)
                removed_hash = observed_local.get(rel)
                if removed_hash is not None and removed_hash == str(remote_file.sha256sum or ""):
                    log.info(
                        f'{ActionLabel.TOMBSTONE} "{rel}" was removed after this cycle '
                        "listed it; deleting the stale copy on remote"
                    )
                    from hsync_client.state.tombstones import record_deletion_by_key

                    record_deletion_by_key(
                        tombstone_key(rel),
                        sha256sum=removed_hash,
                        origin_cid=_local_cid_or_none(),
                        prev_vclock=remote_vclock or None,
                    )
                    causal_match = True
            if causal_match and deletions_allowed:
                log.info(
                    f'{ActionLabel.TOMBSTONE} "{rel}" was deleted locally while offline; '
                    "deleting stale copy on remote"
                )
                actions.append(SyncAction(remote_file, SyncActionName.delete_remote))
            else:
                # File exists only on remote - download it
                actions.append(SyncAction(remote_file, SyncActionName.download))

    return actions, remote_filepaths


def get_sync_actions(
    remote_files: list[dict] | None = None,
    local_files: list[dict] | None = None,
    p2p_mode: bool = False,
    tombstones: dict[str, dict] | None = None,
    persist_state: bool = True,
    *,
    blocked_out: list[SyncAction] | None = None,
) -> list[SyncAction]:
    """
    Determine sync actions by comparing local and remote file lists.

    Uses the causal vector-clock matrix (ADR-0022): content identity is
    checked first (hash), then causal dominance via the vector clocks, then
    the corrected-mtime tie-break on true divergence (ADR-0023) with the
    deterministic SHA-256 fallback. The raw wall clock is never consulted,
    so clock skew cannot cause an incorrect direction.

    Args:
        remote_files: List of file metadata from server.
        local_files: List of file metadata from local filesystem.
        p2p_mode: If True, sync targets a P2P master peer. Local-only files
            are uploaded in bidirectional/upload-only modes and deleted only
            when SYNC_DIRECTION is "download-only".
        tombstones: Optional deletion-marker payload from the server, keyed by
            hashed bucket-relative path. When a file exists only locally and a
            matching tombstone shows it was deleted elsewhere, the local copy
            is removed instead of being re-uploaded (resurrection guard).
        persist_state: When False (preview/dry-run), the store is never
            mutated — ``merge_and_record`` on in-sync files is skipped so the
            installation ``state DB`` stays unchanged. Comparison is always pure
            via ``local_version_for_compare``.

    Returns:
        List of SyncAction objects describing required operations.
    """
    if remote_files is None:
        remote_files = []
    if local_files is None:
        local_files = []
    if tombstones is None:
        tombstones = {}

    # Pre-compute the direction filter: excluded actions never enter the list.
    _direction = paths.CONFIG.get("SYNC_DIRECTION", "bidirectional")
    _excluded = _EXCLUDED_BY_DIRECTION.get(_direction, frozenset())

    # Process remote files, then local-only entries; each pass owns one
    # half of the reconciliation and is unit-testable on its own.
    sync_actions, remote_filepaths = _actions_from_remote(
        remote_files,
        local_files,
        tombstones=tombstones,
        persist_state=persist_state,
        direction=_direction,
    )

    # Find local files not present on remote
    sync_actions.extend(
        _actions_from_local(
            local_files,
            remote_filepaths,
            tombstones=tombstones,
            p2p_mode=p2p_mode,
            direction=_direction,
        )
    )

    # ── Filter actions based on sync direction (pre-computed frozenset) ────
    if _excluded:
        # Snapshot before the filter so blocked_out can report what the direction
        # refuses, not just what survives.
        before = list(sync_actions)
        sync_actions[:] = [a for a in before if a.name not in _excluded]
        if blocked_out is not None:
            # Only transfers the direction actually refused are "not applied";
            # reporting every reportable action would also flag the ones that
            # survive (download-only reporting its own downloads). Direction-
            # excluded deletions are not reported: the deletion policy owns them.
            blocked_out.extend(
                a for a in before if a.name in _excluded and a.name in _BLOCKED_REPORTABLE
            )

    return sync_actions


def _chronological_inputs(
    local_corrected_mtime: int, remote_corrected_mtime: int
) -> tuple[int, int, int]:
    """Return the corrected mtimes the tie-break may use, and the shared bound.

    A pure comparator: neither side's producer trust is re-evaluated here. The
    local corrected mtime is already 0 when this host could not vouch for its
    clock (``sync_state._corrected_mtime_of``), and a peer's wire value is 0 when
    *it* could not, so an unknown side simply fails the ``> 0`` matrix. The bound
    is the same fixed guard every replica uses, so two nodes order the same pair
    identically and converge (ADR-0054); content identity decides within it
    (ADR-0023).
    """
    return (
        local_corrected_mtime,
        remote_corrected_mtime,
        CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS,
    )


def _compare_files(
    remote_file: File,
    local_file: File,
    local_vclock: dict[str, int] | None,
    remote_vclock: dict[str, int] | None,
    base_hash: str | None = None,
    local_corrected_mtime: int = 0,
    remote_corrected_mtime: int = 0,
) -> tuple[SyncActionName, int]:
    """
    Compare two files using the causal vector-clock matrix (ADR-0022).

    Content identity is checked first (hash), then causal dominance, then the
    corrected-mtime tie-break on true divergence (ADR-0023), with the
    deterministic SHA-256 fallback when either corrected mtime is unknown or
    the two tie. The raw wall clock is never consulted.

    Args:
        remote_file: File metadata from remote/server.
        local_file: File metadata from local filesystem.
        local_vclock: Stored local clock (honest via self-record, ADR-0022 §6).
        remote_vclock: Advertised remote clock (None ⇒ empty).
        base_hash: Last-synced common-ancestor content hash, if known.
        local_corrected_mtime: Corrected mtime of the local version (0 ⇒ unknown).
        remote_corrected_mtime: Corrected mtime of the remote version (0 ⇒ unknown).

    Returns:
        Tuple of (action, timedelta). ``timedelta == 0`` flags a conflict
        (``conflict_download``: preserve local + download remote).
    """
    local_corrected_mtime, remote_corrected_mtime, mtime_uncertainty = _chronological_inputs(
        local_corrected_mtime, remote_corrected_mtime
    )
    decision = resolve_three_way(
        local_file.sha256sum or None,
        local_vclock,
        remote_file.sha256sum or None,
        remote_vclock,
        base_hash,
        local_corrected_mtime=local_corrected_mtime,
        remote_corrected_mtime=remote_corrected_mtime,
        mtime_uncertainty=mtime_uncertainty,
    )
    if decision is SyncDecision.in_sync:
        return SyncActionName.nothing, 0
    if decision is SyncDecision.download:
        return SyncActionName.download, 1
    if decision is SyncDecision.upload:
        return SyncActionName.upload, 1
    if decision is SyncDecision.conflict_upload:
        # Local wins tie-break: upload; the receiver preserves its losing copy.
        return SyncActionName.upload, 1
    # conflict_download: remote wins tie-break, preserve local + download.
    log.debug(
        'Causal conflict for "{}": both local and remote changed since the '
        "last sync (tie-break: remote wins)",
        remote_file.filepath,
    )
    return SyncActionName.download, 0
