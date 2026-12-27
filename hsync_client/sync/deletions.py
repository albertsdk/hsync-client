# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Offline deletion planning and application."""

import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from hsync_common.models.file import (
    File,
)
from hsync_common.models.symlink import Symlink
from hsync_common.models.sync_action import SyncAction, SyncActionName
from hsync_common.models.tombstone import TombstoneEntry, relpath_in_bucket, tombstone_key
from hsync_common.models.version import (
    merge_vclocks,
)
from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)
from hsync_client.config.model import deletions_are_kept
from hsync_client.p2p.inventory import InventoryObserver
from hsync_client.runtime.errors import ConflictCopyError
from hsync_client.state import sync_state
from hsync_client.sync import paths
from hsync_client.sync.collisions import _raw_entry_relpath
from hsync_client.sync.failures import should_skip_download
from hsync_client.sync.listings import (
    DiskSnapshot,
    _existing_file_paths,
    get_tombstones_remote,
    push_tombstones_remote,
)
from hsync_client.sync.paths import _local_cid_or_none, _parse_advertised_version
from hsync_client.sync.tombstones import (
    _apply_local_rename,
    _apply_remote_rename,
    split_rename_pairs,
)
from hsync_client.sync.trash import TrashStore, delete_local_file, store_for_local_bucket
from hsync_client.sync.update import _save_conflict_copy
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)

# One-shot lift of the outgoing emptied-folder rule (ADR-0015). The guard cannot
# derive the one fact it needs — an unmounted drive and an intentional wipe look
# identical on disk — so the operator supplies it: `--no-mass-delete-guard`
# disables the whole guard for the run, this lifts the always-suspect rule once.
# Armed by the desktop confirmation (stdin ``ALLOW_EMPTY_FOLDER_DELETION``) and
# consumed by the pass that would otherwise be blocked, so a second incident asks
# again instead of inheriting the first answer.
_emptied_deletion_override_lock = threading.Lock()
_emptied_deletion_override_armed = False


def allow_empty_folder_deletion_once() -> None:
    """Lift the outgoing emptied-folder guard for the next pass that trips it.

    Consumers: the stdin command handler in
    ``hsync_client.sync.preview._with_stdin_commands`` (the desktop's explicit
    confirmation) and the tests of :func:`mint_missing_base_deletions`. A CLI
    run without a command channel uses ``--no-mass-delete-guard`` instead.
    """
    global _emptied_deletion_override_armed
    with _emptied_deletion_override_lock:
        _emptied_deletion_override_armed = True


def _consume_emptied_deletion_override() -> bool:
    """Take the armed override: True exactly once per confirmation."""
    global _emptied_deletion_override_armed
    with _emptied_deletion_override_lock:
        armed = _emptied_deletion_override_armed
        _emptied_deletion_override_armed = False
    return armed


def _mass_deletion_blocked(
    delete_count: int,
    population: int,
    observed: int,
    *,
    side: str,
    emptied_only: bool = False,
) -> tuple[bool, str]:
    """
    Decide whether a batch of deletions looks like an accidental mass wipe.

    A master that transiently exposes an empty or wrong bucket must not be able
    to delete valid local data in a single reconciliation cycle; symmetrically, a
    folder whose own content vanished (an unmounted drive, a revoked permission)
    must not push that loss to the other devices. The guard trips when the side
    driving the deletions exposes 0 files while the population still has some
    (always suspect), or when the deletions exceed the configured absolute count
    or percentage. When disabled via config the guard never trips.

    Args:
        delete_count: Number of deletions this batch would apply.
        population: The files being reconciled (local files before deletion, or
            the files the folder tracks for the outgoing side).
        observed: The files the deleting side exposes (the master's listing, or
            the folder's on-disk snapshot).
        side: ``"local"`` (deletions on this device) or ``"remote"`` (deletions
            this device sends to the others); changes the empty-side reason only.
        emptied_only: Judge only the always-suspect emptied side, ignoring the
            count and percentage limits. The outgoing side uses it because an
            offline removal cannot be told from an offline edit (see
            :func:`mint_missing_base_deletions`).

    Returns:
        A ``(blocked, reason)`` tuple; ``reason`` is empty when not blocked.
    """
    if not paths.CONFIG.get("MASS_DELETE_GUARD", True) or delete_count == 0:
        return False, ""

    if observed == 0 and population > 0:
        if side == "remote":
            return True, "the local folder is empty while it still tracks files"
        return True, "master exposes an empty bucket"

    if emptied_only:
        return False, ""

    threshold = paths.CONFIG.get("MASS_DELETE_THRESHOLD", 0)
    if threshold and delete_count >= threshold:
        return True, f"{delete_count} deletions reach the absolute threshold ({threshold})"

    percent = paths.CONFIG.get("MASS_DELETE_PERCENT", 0)
    if percent and population > 0 and (delete_count / population) * 100 >= percent:
        where = "tracked files" if side == "remote" else "local files"
        return True, f"{delete_count}/{population} deletions reach {percent}% of {where}"

    return False, ""


@dataclass(frozen=True)
class OfflineDeletionPlan:
    """The deletion markers a pass would mint for tracked paths the disk lacks.

    ``disk`` is the ignore-agnostic on-disk snapshot (the caller's merge-base
    retention input). ``tracked`` counts the merge bases examined and
    ``present`` the ones still on disk; the outgoing guard uses both. ``entries``
    is ``(key, base_hash, inherited_vclock)`` for every path to delete, so the
    preview can simulate the very markers the run would record (ADR-0043).
    """

    disk: DiskSnapshot
    tracked: int
    present: int
    entries: list[tuple[str, str, dict[str, int]]]

    @property
    def has_deletions(self) -> bool:
        """Whether the pass would record at least one marker."""
        return bool(self.entries)


def plan_offline_deletions(remote_files: list[dict] | None = None) -> OfflineDeletionPlan:
    """Collect the markers a pass would mint for tracked paths the disk lacks.

    A tracked path whose disk entry is gone was deleted by a writer that recorded
    no marker of its own: the watcher was inactive (a one-shot run), the event was
    lost, or the peer that deleted it was offline. The marker is keyed by the
    last-known content hash so the server can distinguish a true deletion from a
    path that was merely renamed or moved.

    ``remote_files`` is the cycle's remote listing. A deletion whose remote copy is
    byte-identical to the merge base is provably the version it descends from, so
    the marker inherits that copy's clock and dominates it (ADR-0003). This only
    applies to a base that records **no foreign component** (the base was written
    before the peer's clock was known); a base that already knows the peer is never
    re-interpreted, and a remote copy that changed keeps the marker's own clock —
    the peer's newer content wins (add-wins), so a fresh edit is never deleted by a
    stale marker. The serving role passes ``None``: it holds the reference copy, so
    its own clock is the authority.

    A tracked path that may sit in a directory the disk would not list is no
    deletion. The store keeps no readable path, so while such a directory exists
    only the paths *remote_files* names elsewhere are judged. A ``--subdir`` run
    is in the same position with the paths outside its scope, which are not its to
    delete: it judges only what the scoped *remote_files* names.

    Pure and read-only: the run records the plan through
    :func:`mint_missing_base_deletions`, and the preview simulates it (ADR-0043).
    """
    # get_files_local() yields *absolute* filepaths while the store keys hash
    # *bucket-relative* paths: normalize through relpath_in_bucket (a raw path
    # hash would never match, mistaking every visible file for a deletion).
    disk = _existing_file_paths(paths.CONFIG["LOCAL_BUCKET"])
    existing_keys = {
        tombstone_key(rp)
        for p in disk.paths
        if (rp := relpath_in_bucket(p, paths.CONFIG["LOCAL_BUCKET"]))
    }
    # The existence check uses the ignore-agnostic ``existing_keys`` snapshot
    # only: it is a superset of the syncable ``local_keys`` for on-disk files, so
    # dropping ``local_keys`` is behaviour-preserving in the steady state. It also
    # fixes a mid-scan race where the cycle's early listing snapshots a file that
    # is then deleted while the remote listing retries bridge a transiently
    # unreachable master: the stale listing would block minting and the file would
    # be resurrected. ``existing_keys`` is computed immediately before the loop,
    # so it reflects the live filesystem at mint time.
    remote_clock_by_key: dict[str, dict[str, int]] = {}
    remote_hash_by_key: dict[str, str] = {}
    hidden_keys: set[str] = set()
    listed_keys: set[str] = set()
    for info in remote_files or []:
        rel = _raw_entry_relpath(info, paths.CONFIG["LOCAL_BUCKET"])
        sha = str(info.get("sha256sum") or "")
        if rel:
            listed_keys.add(tombstone_key(rel))
        if not rel or not sha:
            continue
        remote_hash_by_key[tombstone_key(rel)] = sha
        if disk.hides(rel):
            hidden_keys.add(tombstone_key(rel))
        clock, _corrected = _parse_advertised_version(info.get("version"))
        if clock:
            remote_clock_by_key[tombstone_key(rel)] = clock
    # Collect only the deletions first (usually a handful): materialising every
    # merge base as an extra list would cost O(N) memory on top of the store's own
    # snapshot.
    local_cid = str(paths.CONFIG.get("CID") or "")
    scoped = remote_files is not None and bool(paths.CONFIG.get("FILTER_PATH"))
    entries: list[tuple[str, str, dict[str, int]]] = []
    tracked = 0
    present = 0
    for key, base_hash, vclock in sync_state.iter_merge_bases():
        if not key:
            continue
        tracked += 1
        if key in existing_keys:
            present += 1
            continue
        if disk.unreadable and (key in hidden_keys or key not in remote_hash_by_key):
            continue
        if scoped and key not in listed_keys:
            continue
        inherited = vclock
        if (
            base_hash
            and remote_hash_by_key.get(key) == base_hash
            and (not local_cid or set(vclock) <= {local_cid})
        ):
            inherited = merge_vclocks(inherited, remote_clock_by_key.get(key))
        entries.append((key, base_hash or "", inherited))
    return OfflineDeletionPlan(
        disk=disk,
        tracked=tracked,
        present=present,
        entries=entries,
    )


def mint_missing_base_deletions(
    remote_files: list[dict] | None = None,
) -> tuple[DiskSnapshot, bool, bool]:
    """Record the plan's markers, unless the deletion policy or a guard forbids it.

    ``keep`` never records a deletion: a file the user removed on this device
    must not become a marker that makes the peers delete their copy (the live
    watcher already returns before recording one).

    The outgoing side of the mass-deletion guard (ADR-0015) stops a folder that
    emptied itself. A trip aborts the caller's cycle and keeps the merge bases, so
    the next one re-evaluates instead of downloading the copies back. The one
    signal the disk cannot provide — "I removed this content on purpose" — arrives
    as the one-shot override armed by :func:`allow_empty_folder_deletion_once`.

    Returns:
        ``(disk, minted, guard_tripped)``: the ignore-agnostic on-disk
        snapshot (the caller's merge-base retention input), whether anything was
        recorded, and whether the outgoing guard stopped the recording.

    Consumers: ``hsync_client.sync.deletions._reconcile_tombstones`` (sync cycle) and
    ``hsync_client.p2p.master_maintenance.local_reconcile`` (serving-role pass).
    """
    plan = plan_offline_deletions(remote_files)
    if not plan.has_deletions or deletions_are_kept(paths.CONFIG):
        return plan.disk, False, False

    # The offline-detected removals pass only the guard's always-suspect rule
    # (ADR-0015): a folder that still tracks files while its disk holds none is an
    # unmounted drive, never a user intent. The count and percentage limits are
    # left to the incoming side, where a deletion cannot be told from a
    # modification: offline, an edited file looks exactly like a removed one, and
    # in a small folder one edit would otherwise read as "50% deleted" and stall
    # every cycle.
    # Population and observed are both about *tracked* files (merge bases): they
    # exist even when an unmounted drive's mount point also holds something else
    # (a lost+found, a marker), so "this folder's tracked files are all gone" is
    # judged against what the folder knows, not against whatever the mount point
    # happens to contain.
    blocked, reason = _mass_deletion_blocked(
        len(plan.entries), plan.tracked, plan.present, side="remote", emptied_only=True
    )
    if blocked and _consume_emptied_deletion_override():
        # The operator confirmed the wipe. The rule exists to catch a folder that
        # emptied itself, and this is exactly that case — the markers now travel
        # as the deletion that was asked for, once.
        log.warning(
            f"{ActionLabel.GUARD} Applying {len(plan.entries)} offline deletion(s) "
            f"despite the emptied-folder guard ({reason}): confirmed by the operator"
        )
        blocked = False
    if blocked:
        log.warning(
            f"{ActionLabel.GUARD} Mass-deletion guard tripped ({reason}); "
            f"not sending {len(plan.entries)} offline deletion(s) to the other devices. "
            "Nothing was changed: restore the folder (remount the drive) or, if the "
            "removal was intentional, confirm it in the hsync-desktop window (problems "
            "badge) or rerun with --no-mass-delete-guard"
        )
        emit_event(
            UiEventName.sync_paused,
            reason=reason,
            deletes=len(plan.entries),
            local=plan.tracked,
            side="remote",
        )
        return plan.disk, False, True

    from hsync_client.state.tombstones import flush as flush_tombstones
    from hsync_client.state.tombstones import record_deletions_by_key

    origin_cid = _local_cid_or_none()
    record_deletions_by_key(
        (
            (key, base_hash or None, origin_cid, vclock, None)
            for key, base_hash, vclock in plan.entries
        ),
        persist=False,
    )
    # One store resolution, one counter write and one SQLite transaction for the
    # whole bulk mint instead of one per marker.
    flush_tombstones()
    return plan.disk, True, False


def simulate_cycle_tombstones(
    remote_tombstones: dict[str, dict],
    plan: OfflineDeletionPlan,
    *,
    guard_tripped: bool,
) -> dict[str, dict]:
    """Return the marker view a cycle would reach before planning its actions.

    The preview plans with the remote markers alone, which shows a file that was
    deleted while the engine was stopped as a *download* while the run would
    delete its remote copy. This builds the same union the run converges to — the
    local markers, the remote ones, and the markers the run would mint — in a
    memory-only store (no backend, so no clock-floor write and nothing persisted),
    so a confirmation describes the plan the run executes (ADR-0043).

    Consumer: ``hsync_client.sync.preview._run_preview``.
    """
    from hsync_common.models.tombstone_store import TombstoneStore

    from hsync_client.config.model import get_env_settings
    from hsync_client.state.tombstones import get_payload

    store = TombstoneStore(ttl_days=get_env_settings().tombstone_ttl_days)
    store.merge(get_payload())
    store.merge(cast("dict[str, TombstoneEntry]", remote_tombstones))
    if plan.entries and not guard_tripped and not deletions_are_kept(paths.CONFIG):
        origin_cid = _local_cid_or_none()
        store.record_many_by_key(
            (key, base_hash or None, origin_cid, vclock, None)
            for key, base_hash, vclock in plan.entries
        )
    return cast("dict[str, dict]", store.to_payload())


def _reconcile_tombstones(
    remote_files: list[dict] | None = None,
) -> tuple[DiskSnapshot, dict[str, dict], bool]:
    """Merge remote deletion markers, mint offline-deletion markers, push the union.

    Returns the ignore-agnostic on-disk snapshot (used by merge-base
    retention), the merged marker payload the reconciliation consumes, and
    whether the outgoing mass-deletion guard stopped the mint.

    The mint itself lives in :func:`mint_missing_base_deletions`, which the
    serving role's local pass calls without a remote listing. ``remote_files``
    feeds it the cycle's listing so a deletion whose remote copy is byte-identical
    to the merge base inherits that copy's clock (ADR-0003).
    """
    tombstones = get_tombstones_remote()

    # Merge the remote markers into our persistent local store and push the
    # accumulated union back so the server / master converges to every known
    # deletion.  In P2P mode the master can change (elected), making gossip
    # mandatory; in remote mode the server is the single authority, but
    # pushing our local tombstones is necessary when this peer deleted files
    # while offline and is now reconnecting — otherwise those files would be
    # resurrected from the server.
    from hsync_client.state.tombstones import get_payload, merge_payload

    merge_payload(cast("dict[str, TombstoneEntry]", tombstones))
    union = get_payload()
    push_tombstones_remote(union)
    tombstones = cast("dict[str, dict]", union)

    disk, minted, guard_tripped = mint_missing_base_deletions(remote_files)
    if minted:
        # Push the union once after the bulk mint: the master only ever consumes
        # the final union, and each push is a full HTTP round-trip.
        union = get_payload()
        push_tombstones_remote(union)
        tombstones = cast("dict[str, dict]", union)
    return disk, tombstones, guard_tripped


@dataclass(slots=True)
class _SyncPartition:
    """One-pass buckets of the sync actions, ready for execution."""

    downloads: list = field(default_factory=list)
    uploads: list = field(default_factory=list)
    permission_uploads: list = field(default_factory=list)
    nothing: list = field(default_factory=list)
    symlink_uploads: list = field(default_factory=list)
    symlink_downloads: list = field(default_factory=list)
    symlink_deletes: list = field(default_factory=list)
    tombstone_deletes: list = field(default_factory=list)
    guarded_deletes: list = field(default_factory=list)
    delete_remotes: list = field(default_factory=list)


def _partition_sync_actions(sync_actions: list[SyncAction]) -> _SyncPartition:
    """Bucket actions by type in a single pass; drop permanently-failed downloads."""
    # No raw ``deletes`` bucket: the value execution consumes is rebuilt after
    # the mass-deletion guard as ``tombstone_deletes + guarded_deletes``.
    part = _SyncPartition()
    for a in sync_actions:
        match a.name:
            case SyncActionName.download:
                part.downloads.append(a.file)
            case SyncActionName.upload:
                (part.permission_uploads if a.permissions_only else part.uploads).append(a.file)
            case SyncActionName.delete if isinstance(a.file, Symlink):
                part.symlink_deletes.append(a.file)
            case SyncActionName.delete:
                (part.tombstone_deletes if a.tombstone_confirmed else part.guarded_deletes).append(
                    a.file
                )
            case SyncActionName.delete_remote:
                part.delete_remotes.append(a.file)
            case SyncActionName.nothing:
                part.nothing.append(a.file)
            case SyncActionName.upload_symlink:
                part.symlink_uploads.append(a.file)
            case SyncActionName.download_symlink:
                part.symlink_downloads.append(a.file)

    # Drop downloads that already failed permanently earlier in this same
    # cycle (e.g. two sync_actions entries for the same file, or a real-time
    # event re-queuing it while the full sync is running).
    part.downloads = [f for f in part.downloads if not should_skip_download(f)]
    return part


def _apply_renames(
    new_entries: list[File],
    old_entries: list[File],
    apply: Callable[[File, File], bool],
) -> tuple[list[File], list[File], int]:
    """Pair identical-content new/old entries and move them with *apply*.

    A failed move puts both halves back on the ordinary path. Returns the
    remaining ``(new_entries, old_entries)`` and the number of moves applied.
    """
    pairs, new_entries, old_entries = split_rename_pairs(new_entries, old_entries)
    renamed = 0
    for old_file, new_file in pairs:
        if apply(old_file, new_file):
            renamed += 1
        else:
            old_entries.append(old_file)
            new_entries.append(new_file)
    return new_entries, old_entries, renamed


def _apply_offline_renames(
    downloads: list[File],
    tombstone_deletes: list[File],
    uploads: list[File],
    delete_remotes: list[File],
) -> tuple[list[File], list[File], list[File], list[File], int]:
    """Move tombstone-confirmed renames on both sides; return the mutated lists + count."""
    # A rename performed elsewhere arrives as a tombstone-confirmed delete
    # of the old path plus a download of the new one: move the file instead
    # of deleting and re-transferring identical bytes.
    downloads, tombstone_deletes, renamed = _apply_renames(
        downloads, tombstone_deletes, _apply_local_rename
    )

    # The mirror case: a rename performed HERE while this peer was offline
    # arrives as a tombstone-confirmed delete of the stale remote old path
    # plus an upload of the new one. Both entries advertise the same
    # content, so moving the remote copy converges without re-sending the
    # bytes.
    uploads, delete_remotes, remote_renamed = _apply_renames(
        uploads, delete_remotes, _apply_remote_rename
    )
    return downloads, tombstone_deletes, uploads, delete_remotes, renamed + remote_renamed


def _trash_store_for_current_folder() -> TrashStore | None:
    """Return the trash store of this run's folder, or None when it has none.

    Built once per cycle, not per file; the store — and its refusal of a root
    inside the shared tree — is shared with the realtime handlers through
    ``hsync_client/sync/trash.py::store_for_folder``.
    """
    return store_for_local_bucket(paths.CONFIG)


def _apply_deletions(
    tombstone_deletes: list[File],
    guarded_deletes: list[File],
    delete_remotes: list[File],
    local_files: list[dict],
    remote_files: list[dict],
    inventory_observer: InventoryObserver,
) -> tuple[int, bool]:
    """Apply the keep-policy, the mass-deletion guard and the delete executions."""
    # ``keep`` drops every local deletion **before** the guard runs: with
    # the policy on, no deletion is even a candidate, so the guard must
    # neither pause the cycle, nor report a batch, nor turn a clean run into
    # the deletion-guard exit code.
    kept_deletes = len(tombstone_deletes) + len(guarded_deletes)
    if kept_deletes and deletions_are_kept(paths.CONFIG):
        log.info(
            f"{ActionLabel.GUARD} Keeping {kept_deletes} local deletion(s) (deletion policy: keep)"
        )
        tombstone_deletes = []
        guarded_deletes = []

    # Deletions were already split into tombstone-confirmed (backed by a
    # deletion marker proving the file was removed elsewhere) and
    # unconfirmed in the single partition pass above. The mass-deletion
    # guard must never block a tombstone-confirmed deletion: a tombstone
    # is positive proof the removal is intentional, so an empty master
    # bucket is the expected outcome, not a suspect transient state.
    # Only unconfirmed deletions are subject to the guard.
    blocked, reason = _mass_deletion_blocked(
        len(guarded_deletes), len(local_files), len(remote_files), side="local"
    )
    guard_tripped = blocked
    if blocked:
        log.warning(
            f"{ActionLabel.GUARD} Mass-deletion guard tripped ({reason}); "
            f"skipping {len(guarded_deletes)} unconfirmed deletion(s) this cycle "
            f"({len(tombstone_deletes)} tombstone-confirmed deletion(s) still applied)"
        )
        emit_event(
            UiEventName.sync_paused,
            reason=reason,
            deletes=len(guarded_deletes),
            local=len(local_files),
            side="local",
        )
        guarded_deletes = []

    # Merge the surviving deletions back for execution
    deletes = tombstone_deletes + guarded_deletes

    # Handle deletions (files that exist only locally in P2P mode). Each file is
    # parked in the device-local trash first (ADR-0056), so a confirmation is no
    # longer the only way back. The store is built once for the cycle; the
    # realtime delete handlers use the same pair of helpers.
    deleted = 0
    trash = _trash_store_for_current_folder()
    if trash is not None:
        trash.prune_if_due()
    for file in deletes:
        if file.filepath and Path(file.filepath).exists():
            current = File.get(file.filepath) if file.sha256sum else None
            if current is not None and current.sha256sum != file.sha256sum:
                # The deletion was decided for the scanned content, not this edit.
                log.info(f'Not deleting "{file.filepath}": it changed since the scan')
                continue
            try:
                delete_local_file(trash, file.filepath)
                deleted += 1
                inventory_observer.remove_file(file.filepath)
                sync_state.clear_base(file.filepath)
                log.info(f'{ActionLabel.DELETE} "{file.filepath}" (not on master)')
                emit_event(UiEventName.transfer, op="delete", file=file.filepath)
            except OSError as e:
                log.error(f'Error deleting "{file.filepath}": {e}')

    # Handle remote deletions: files that exist only on the server but carry
    # a matching local tombstone (deleted here while offline). The stale
    # server copy must be removed, not downloaded back. Rename pairs were
    # already executed above and their halves removed from this list.
    from hsync_client.transfer.upload import delete_file_remote

    for file in delete_remotes:
        try:
            delete_file_remote(file)
        except Exception as e:
            # Best-effort: the tombstone stays in the local store, so
            # the next cycle will retry the remote deletion.
            log.error(f'Error deleting "{file.filepath}" on server: {e}')
    return deleted, guard_tripped


def _preserve_conflicts(
    sync_actions: list[SyncAction],
    inventory_observer: InventoryObserver,
    *,
    unsaved_out: list[File] | None = None,
) -> int:
    """Save local copies of files a conflicting download is about to overwrite.

    Returns the conflicts found. A file whose copy could not be stored is
    appended to *unsaved_out*: the caller must not download over it.
    """
    # Preserve locally-modified files before a conflicting download
    # overwrites them (concurrent clocks lost the causal tie-break —
    # there is never a wall-clock winner).
    conflicts = 0
    for action in sync_actions:
        if action.name == SyncActionName.download and action.conflict:
            conflicts += 1
            if not isinstance(action.file, File):
                continue
            try:
                conflict_path = _save_conflict_copy(action.file)
            except ConflictCopyError as e:
                log.error(f'Not downloading "{action.file.filepath}": {e}')
                if unsaved_out is not None:
                    unsaved_out.append(action.file)
                continue
            if conflict_path:
                conflict_file = File.get(conflict_path)
                if conflict_file is not None:
                    inventory_observer.upsert(conflict_file)
    return conflicts
