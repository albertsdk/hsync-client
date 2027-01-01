# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""The sync cycle entry point and finalisation."""

import asyncio
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from sys import exc_info
from time import monotonic
from traceback import print_tb
from urllib.parse import urlsplit

from hsync_common.clock import (
    offset_store,
)
from hsync_common.models.file import (
    File,
)
from hsync_common.protocol.events import ConnectionErrorCode
from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)
from hsync_client.config.model import deletions_are_kept, is_debug
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p.sources import P2PSourceResolver
from hsync_client.runtime.errors import (
    AuthenticationError,
    BucketMissingError,
    NetworkError,
    ServerError,
)
from hsync_client.state import sync_state
from hsync_client.state.backend import FolderAvailability
from hsync_client.sync import cycle_state, paths
from hsync_client.sync.collisions import _drop_case_collisions
from hsync_client.sync.cycle_state import (
    _SAFETY_NET_STALL_FACTOR,
    _cycle_bookkeeping_lock,
    _sync_cycle_active,
    is_sync_cycle_active,
    sync_cycle_age,
)
from hsync_client.sync.deletions import (
    _apply_deletions,
    _apply_offline_renames,
    _partition_sync_actions,
    _preserve_conflicts,
    _reconcile_tombstones,
    without_held_copies,
)
from hsync_client.sync.directories import (
    _dir_converge_enabled,
    converge_directory_permissions,
    reconcile_directories,
    sweep_empty_local_dirs,
)
from hsync_client.sync.failures import _reset_permanent_failures
from hsync_client.sync.listings import (
    _collect_listings,
    _outside_unreadable,
    _retain_merge_bases,
    get_dirs_remote,
)
from hsync_client.sync.maintenance import (
    _cleanup_partial_files,
    _warn_disk_reserve,
    bucket_availability,
)
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.sync.sentinels import ensure_hsynckeep_files
from hsync_client.sync.transfers import _execute_parallel_transfers
from hsync_client.telemetry.events import (
    UiEventName,
    WarningReason,
    WarningSource,
    begin_activity,
    emit_event,
    emit_warning,
    emit_warning_cleared,
    end_activity,
)
from hsync_client.telemetry.plan_events import emit_sync_plan
from hsync_client.utils.http import classify_connection_error


async def periodic_resync(
    *,
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """Run full sync cycles at ``CONFIG["RESYNC"]`` until cancelled.

    Shared by remote continuous mode and the P2P slave. ``CancelledError`` is
    re-raised so task cancellation actually stops the loop. A non-positive
    interval means "disabled" and returns immediately: the p2p caller starts this
    loop unconditionally, so the off switch has to live here.

    A skipped cycle is DEBUG while the running one is still within one interval
    and **WARNING** once it has swallowed two, i.e. once a whole extra period
    passed with no full check: at that point this loop is no longer recovering
    anything and the operator had no signal at all — a DEBUG line made a
    permanently disabled safety net invisible. One overlap is normal on a big
    share or a slow link and must not raise a permanent banner.
    """
    label = "P2P force resync" if p2p_mode else "Force sync"
    skip_msg = (
        "P2P force resync skipped: sync already in progress"
        if p2p_mode
        else "Force sync skipped: a sync cycle is already in progress"
    )
    stop_msg = "P2P resync task stopped" if p2p_mode else "Resync task stopped"
    interval = paths.CONFIG["RESYNC"] or 0
    if interval <= 0:
        log.debug(f"{label} disabled (periodic resync off)")
        return
    try:
        while True:
            await asyncio.sleep(interval)
            if is_sync_cycle_active():
                age = sync_cycle_age()
                # A cycle that outlives ONE interval is normal on a big share or a
                # slow link: it just means this tick has nothing to recover. The
                # safety net is genuinely not running only once a cycle has
                # swallowed a whole extra interval — the point where two periods
                # passed with no full check — so that is where the warning (and
                # the front-end banner) belongs.
                if age is not None and age > interval * _SAFETY_NET_STALL_FACTOR:
                    log.warning(
                        f"{skip_msg} for {age:.0f}s (interval {interval}s): the periodic "
                        "safety net is NOT running, so file-system events missed in the "
                        "meantime are not being recovered"
                    )
                    # A stuck cycle disables the only recovery for missed watcher
                    # events, and nothing else in the UI says so. The age stays in
                    # the log line: the event message is stable so the client-side
                    # dedup collapses a long stall into one notification.
                    emit_warning(
                        "A sync cycle is still running after the periodic resync "
                        "interval: changes the file watcher missed are not being "
                        "recovered until it finishes.",
                        source=WarningSource.sync,
                        reason=WarningReason.safety_net_stalled,
                    )
                else:
                    log.debug(skip_msg)
                    # The running cycle is still within its interval: a stall
                    # reported earlier is over.
                    emit_warning_cleared("sync")
                continue
            log.info(f"{label} ({paths.CONFIG['RESYNC']} sec.)")
            try:
                await sync(
                    p2p_mode=p2p_mode,
                    inventory_observer=inventory_observer,
                    source_resolver=source_resolver,
                )
            except Exception as e:
                # The event channel can outlive a failed REST round, so nothing
                # else would restart this loop: the next tick must still run.
                log.warning(f"{label} failed, retrying in {interval}s: {e}")
                continue
            # A cycle completed: the safety net is running again.
            emit_warning_cleared("sync")
    except asyncio.CancelledError:
        log.debug(stop_msg)
        raise


async def catchup_sync(
    *,
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """One reconcile cycle right after the event channel is up.

    The cycle that precedes the channel compares listings taken before the
    channel existed: a change made in between is neither in them nor carried by
    an event, so it would wait for the periodic safety net. Shared by remote
    continuous mode and the P2P slave, once per link. It yields to a cycle
    already in progress (the flag is advisory): two concurrent cycles would
    fight over the same paths.
    """
    if is_sync_cycle_active():
        log.debug("Catch-up sync skipped: a sync cycle is already running")
        return
    await sync(
        p2p_mode=p2p_mode,
        inventory_observer=inventory_observer,
        source_resolver=source_resolver,
    )


@dataclass(frozen=True)
class SyncCycleResult:
    """Outcome of a single sync cycle — the single source of truth for it.

    Populated by :func:`sync` and mapped to a process exit code by
    :func:`hsync_common.exit_codes.exit_code_for_result`; the same counters
    travel on the ``sync_complete`` UI event so a front-end reports what the
    engine did instead of reconstructing it from the event stream (which never
    sees deletes, renames or metadata-only actions).
    """

    completed: bool
    downloaded: int
    uploaded: int
    deleted: int
    renamed: int
    skipped: int
    failed: int
    conflicts: int
    guard_tripped: bool
    #: The bucket root or its ``.hsyncfolder`` marker was unavailable, so no
    #: verdict could be produced (a distinct, script-visible condition).
    folder_unavailable: bool = False

    @property
    def applied(self) -> int:
        """Actions applied this cycle: transfers, renames and deletions."""
        return self.downloaded + self.uploaded + self.deleted + self.renamed


def _replicate_symlinks(
    symlink_uploads: list,
    symlink_downloads: list,
    symlink_deletes: list,
    inventory_observer: InventoryObserver,
) -> None:
    """Inline structural symlink replication (sequential, best-effort)."""
    # Uploads and downloads of symlinks run inline (they carry no payload:
    # a single POST /symlinks or a local os.symlink each), so no thread
    # pool is needed. Execution is sequential and best-effort: a failure
    # leaves the action for the next cycle.
    if symlink_uploads or symlink_downloads or symlink_deletes:
        from hsync_client.transfer.symlink import (
            delete_symlink_local,
            download_symlink,
            upload_symlink,
        )

        if not deletions_are_kept(paths.CONFIG):
            for link in symlink_deletes:
                try:
                    delete_symlink_local(link, inventory_observer=inventory_observer)
                except Exception as e:
                    log.error(f'Error deleting symlink "{link.filepath}": {e}')

        for link in symlink_uploads:
            try:
                upload_symlink(link)
            except Exception as e:  # pragma: no cover - best-effort
                log.error(f'Error uploading symlink "{link.filepath}": {e}')
        for link in symlink_downloads:
            try:
                download_symlink(link, inventory_observer=inventory_observer)
            except Exception as e:  # pragma: no cover - best-effort
                log.error(f'Error downloading symlink "{link.filepath}": {e}')


def _finalize_cycle(
    transfer_counters: dict[str, int],
    deleted: int,
    renamed: int,
    nothing: list,
    conflicts: int,
    guard_tripped: bool,
    peer_direction_provider: Callable[[], Iterable[tuple[str, str]]] | None = None,
) -> SyncCycleResult:
    """Flush the version store, report the outcome and build the cycle result."""
    # Persist refreshed merge bases (in-sync refresh, retain, clear-on-delete,
    # and every _record_synced_base() from completed transfers) in a single
    # atomic write at the end of the cycle, avoiding redundant per-file
    # rewrites of the entire version map.
    sync_state.flush()

    # Reclaim freed pages from state DB (throttled; lightweight no-op
    # when nothing was pruned this cycle or the interval has not elapsed).
    from hsync_client.state.maintenance import incremental_vacuum_if_due

    incremental_vacuum_if_due()

    failed = transfer_counters["failed"]
    if failed:
        log.warning(f"Sync completed with {failed} failed transfer(s)")
    else:
        log.info("Sync completed successfully")
    skipped = len(nothing)
    # An upload-only run can be a plain no-op for the other devices: the file
    # reaches the master (the hub) and any peer that takes incoming files, while
    # a peer that is itself upload-only ignores it. Reporting the split is what
    # stops "sent" from meaning "everyone got it".
    send_report: dict[str, int] = {}
    if peer_direction_provider is not None and paths.CONFIG.get("SYNC_DIRECTION") == "upload-only":
        others = list(peer_direction_provider())
        ignored = sum(1 for _cid, direction in others if direction == "upload-only")
        # The master always stores an upload, whatever its own direction.
        accepted = 1 + sum(1 for _cid, direction in others if direction != "upload-only")
        send_report = {"send_accepted": accepted, "send_ignored": ignored}
        if ignored:
            log.info(
                f"Upload-only run: {accepted} device(s) receive the files, "
                f"{ignored} ignore them (upload-only)"
            )
    emit_event(
        UiEventName.sync_complete,
        downloaded=transfer_counters["downloaded"],
        uploaded=transfer_counters["uploaded"],
        deleted=deleted,
        renamed=renamed,
        skipped=skipped,
        failed=failed,
        conflicts=conflicts,
        guard_tripped=guard_tripped,
        **send_report,
    )
    from hsync_client.utils.ready import _write_ready_file as _signal_ready

    _signal_ready()
    return SyncCycleResult(
        completed=True,
        downloaded=transfer_counters["downloaded"],
        uploaded=transfer_counters["uploaded"],
        deleted=deleted,
        renamed=renamed,
        skipped=skipped,
        failed=failed,
        conflicts=conflicts,
        guard_tripped=guard_tripped,
    )


def _cycle_preflight() -> None:
    """Probe the disk reserve and clear leftover transfer artifacts."""
    # Pre-emptive storage guard: a per-file space check (transfer.py) can only
    # skip that file, and it reports nothing the user can act on until the
    # transfer fails. One probe per cycle is a statvfs call, and it is the
    # only place where "free some space" can reach the user before a batch of
    # downloads quietly skips.
    _warn_disk_reserve(paths.CONFIG["LOCAL_BUCKET"])
    # The SHA-256 cache is intentionally NOT cleared per cycle: entries are keyed
    # on the change identity from ``hsync_common.fs_identity.content_identity``
    # (see ``hsync_common.fs_profile`` for the fields each filesystem uses),
    # validated on every hit, and watchers invalidate single entries on observed
    # mutations — so an unchanged file is never re-hashed by a later cycle
    # (continuous-mode force resyncs become metadata-only), while any real write
    # evicts the stale digest.

    # Clean up any leftover partial downloads from previous sessions
    _cleanup_partial_files()

    # Reconcile the empty-directory markers: create one where a directory has no
    # syncable entry and drop the stale one a momentary emptiness left behind.
    ensure_hsynckeep_files()


def _primary_gone(e: Exception) -> bool:
    """True when a p2p cycle ended because the primary device is not there.

    A peer is another person's machine: closing the app or stopping the sync is
    a normal way for it to vanish, and the rendezvous loop re-elects. Only a
    **refused** connection says "nothing is listening any more" (the process is
    gone from that port); a timeout, a DNS failure, a TLS error or a truncated
    body stay errors, because those are things the user or the network has to
    fix. Server mode keeps its own error path: a server is a service, and its
    absence is worth surfacing.
    """
    if not paths.CONFIG.get("P2P_MODE") or not isinstance(e, NetworkError):
        return False
    return classify_connection_error(e) == ConnectionErrorCode.refused.value


def _report_sync_failure(e: Exception) -> None:
    """Log and surface a failed sync cycle (auth vs connection vs generic)."""
    if isinstance(e, NetworkError) and _primary_gone(e):
        # The cycle ends here and the rendezvous loop looks for a live primary.
        # The user-facing signal already exists and is owned by the front-end
        # (its link-loss message, and the ``no_master`` event once the election
        # gives up), so this must not become a second one — and a routine
        # departure is not an error, nor a bug with a stack trace.
        details = e.details if isinstance(e.details, dict) else {}
        # The origin only: the endpoint path is noise in a log line, while which
        # device went away is the actionable part.
        origin = urlsplit(str(details.get("url", ""))).netloc if details.get("url") else ""
        target = f" at {origin}" if origin else ""
        log.warning(
            f"{ActionLabel.MASTER_UNREACHABLE} the primary device{target} is no longer "
            "reachable (connection refused)"
        )
        return
    # Before the error itself: a front-end that stops the run on it must already
    # know that the attempt failed.
    emit_event(UiEventName.sync_failed)
    if isinstance(e, BucketMissingError):
        # The bucket is missing (or unreachable for this account) and the cycle
        # cannot start: the GUI localizes this reason and offers to create it.
        log.error(f"Sync failed: {e}")
        emit_event(UiEventName.error, message=f"Sync failed: {e}", reason="share_missing")
    elif isinstance(e, AuthenticationError):
        # Authentication failures get a dedicated event so the GUI prompts
        # for the shared password instead of only logging a generic error.
        log.error(f"Sync failed: {e}")
        emit_event(UiEventName.auth_error, message=f"Sync failed: {e}")
    elif isinstance(e, (NetworkError, ServerError)):
        log.error(f"Sync failed: {e}")
        # Tag a connection-level failure so the GUI can say "could not reach the
        # server" instead of a generic error, and attach the stable cause so it
        # can show a localized reason instead of the raw exception.
        if isinstance(e, NetworkError) and not isinstance(e, ServerError):
            emit_event(
                UiEventName.error,
                message=f"Sync failed: {e}",
                reason="connection",
                code=classify_connection_error(e),
            )
        else:
            emit_event(UiEventName.error, message=f"Sync failed: {e}", reason="")
    else:
        log.error(f"Unexpected error during sync: {e}")
        emit_event(UiEventName.error, message=f"Unexpected error during sync: {e}")
    if is_debug():
        exc_tb = exc_info()[2]
        if exc_tb:
            print_tb(exc_tb)


async def sync(
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
    reconcile_dirs: bool = False,
    peer_direction_provider: Callable[[], Iterable[tuple[str, str]]] | None = None,
) -> SyncCycleResult:
    """
    Perform a full synchronization between local and remote files.

    Compares local and remote file lists, determines required actions,
    and executes them in parallel (download, upload, delete, or skip).

    Uses a thread pool executor with semaphore to limit concurrent
    transfers and avoid overwhelming the server.

    Args:
        p2p_mode: If True, sync is coordinated against a P2P master peer.
            Local-only files are uploaded to the master in bidirectional and
            upload-only modes; they are deleted only in download-only mode
            (slave mirrors the master).
        reconcile_dirs: On the first cycle of a process, also create the
            directories that exist on only one side (see
            ``reconcile_directories``). Create-only; later changes travel as
            live events.
        peer_direction_provider: P2P only, upload-only only. Returns the
            ``(cid, sync_direction)`` of every other device currently in the
            group; the cycle then reports on ``sync_complete`` how many of them
            will receive the files and how many ignore them (a device that is
            itself upload-only takes nothing). ``None`` leaves the report out.

    Returns:
        The cycle outcome. Fatal failures (authentication, network, server
        or unexpected errors) are raised, not returned, so the caller can
        map them to a distinct exit status.
    """
    # Import here to avoid circular import
    from hsync_client.transfer.common import nothing_to_do

    inventory_observer = inventory_observer or NOOP_INVENTORY_OBSERVER

    # Check the bucket root and its marker before anything touches the state
    # store: a missing root and a tracked folder that lost its marker are both
    # "nothing can run", and the latter must never be re-anchored (ADR-0025).
    if bucket_availability() is not FolderAvailability.available:
        log.error(
            f"Local directory '{paths.CONFIG['LOCAL_BUCKET']}' is not available. Sync aborted."
        )
        emit_event(UiEventName.sync_failed)
        return SyncCycleResult(
            completed=False,
            downloaded=0,
            uploaded=0,
            deleted=0,
            renamed=0,
            skipped=0,
            failed=0,
            conflicts=0,
            guard_tripped=False,
            folder_unavailable=True,
        )

    # The folder is reachable: whatever the missing-folder warning reported is over.
    emit_warning_cleared("path")

    with _cycle_bookkeeping_lock:
        cycle_state._sync_cycle_started_at = monotonic()
    _sync_cycle_active.set()
    begin_activity()
    try:
        # Re-anchor an expired measurement before the cycle freezes the offset
        # (ADR-0055: a long-lived process must not silently degrade). Skipped
        # when nothing was ever measured, so a caller without a configured
        # authority (and unit tests) never pays a network round-trip here; the
        # startup/master/rendezvous probes set it in a real run.
        if offset_store.get() is not None:
            from hsync_client.net.timesync import refresh_authority_clock_offset

            stepped = offset_store.observe()
            if stepped:
                emit_warning(
                    "The system clock changed during the run; timestamps are "
                    "re-anchored to the time authority.",
                    source=WarningSource.clock,
                    reason=WarningReason.clock_skew,
                )
            refresh_authority_clock_offset(log, force=stepped)
        offset_store.begin_epoch()
        _cycle_preflight()

        local_files, remote_files = _collect_listings(inventory_observer)
        local_files, remote_files = _drop_case_collisions(local_files, remote_files)

        disk, tombstones, outgoing_verdict = _reconcile_tombstones(remote_files)
        remote_files = without_held_copies(_outside_unreadable(remote_files, disk))

        if outgoing_verdict == "emptied":
            # The offline-detected deletions on this folder tripped the guard: the
            # content vanished for a reason that is not a user intent, so nothing
            # is planned, transferred or retained. Keeping the merge bases is what
            # lets the next cycle re-evaluate the same condition; dropping them
            # would turn every remote copy into a fresh download (ADR-0015).
            # The cycle still closes like any other: the remote/lan loops and the
            # harness wait for its end signal (readiness, completion event), and a
            # run that never ends would look like a stall.
            log.warning(
                "Sync stopped: the outgoing deletion guard tripped; nothing was changed. "
                "Restore the folder, or confirm the removal in the hsync-desktop window "
                "(problems badge) or rerun with --no-mass-delete-guard"
            )
            return _finalize_cycle(
                {"downloaded": 0, "uploaded": 0, "failed": 0},
                deleted=0,
                renamed=0,
                nothing=[],
                conflicts=0,
                guard_tripped=True,
                peer_direction_provider=peer_direction_provider,
            )

        # Determine what actions need to be taken
        sync_actions = get_sync_actions(
            remote_files, local_files, p2p_mode=p2p_mode, tombstones=tombstones
        )

        # A fresh sync cycle starts — clear the per-cycle skip-set of
        # permanently-failed downloads so a file that failed last tick is
        # retried once (it may have been fixed on the remote).
        _reset_permanent_failures()

        log.info(f"Sync actions: {len(sync_actions)} files to process")

        # A held deletion is only known through its merge base.
        if not outgoing_verdict:
            _retain_merge_bases(local_files, disk)

        partition = _partition_sync_actions(sync_actions)

        # Before the renames: a move can land on the very path whose local
        # version lost the tie-break.
        unsaved: list[File] = []
        conflicts = _preserve_conflicts(sync_actions, inventory_observer, unsaved_out=unsaved)
        partition.downloads = [
            f for f in partition.downloads if not any(f is lost for lost in unsaved)
        ]
        permission_uploads = partition.permission_uploads
        nothing = partition.nothing

        downloads, tombstone_deletes, uploads, delete_remotes, renamed = _apply_offline_renames(
            partition.downloads,
            partition.tombstone_deletes,
            partition.uploads,
            partition.delete_remotes,
        )

        # Log files that are already in sync (no I/O needed)
        for file in nothing:
            nothing_to_do(file)

        # Announce the transfer queue before anything moves, so a front-end lists
        # every row at plan time instead of one by one at the first progress
        # sample (ADR 0041). Renames are already applied above; deletes are
        # applied below with their own immediate events.
        emit_sync_plan(downloads, uploads + permission_uploads)

        deleted, guard_tripped = _apply_deletions(
            tombstone_deletes,
            partition.guarded_deletes,
            delete_remotes,
            local_files,
            remote_files,
            inventory_observer,
        )
        guard_tripped = guard_tripped or bool(outgoing_verdict)

        _replicate_symlinks(
            partition.symlink_uploads,
            partition.symlink_downloads,
            partition.symlink_deletes,
            inventory_observer,
        )

        # Execute transfers in parallel using thread pool
        transfer_counters: dict[str, int] = {
            "failed": len(unsaved),
            "downloaded": 0,
            "uploaded": 0,
        }
        if downloads or uploads or permission_uploads:
            # Re-derive concurrency from the live transfer queue profile
            _refresh_concurrency_from_queue(downloads, uploads + permission_uploads)
            source_candidates = (
                source_resolver.resolve(downloads) if source_resolver is not None else None
            )
            await _execute_parallel_transfers(
                downloads,
                uploads,
                transfer_counters,
                permission_uploads,
                inventory_observer,
                source_resolver,
                source_candidates,
            )

        # Directory permission convergence: the authoritative peer's mode
        # wins wherever this node accepts remote content (see
        # ``_dir_converge_enabled``). Directories never appear in the /files
        # listing, so the dedicated /dirs listing is fetched on demand
        # (best-effort: an older peer without the endpoint simply skips the
        # converge). It runs *after* the transfers because the download path
        # creates missing parents with ``mkdir`` defaults: only at this point
        # does the whole replicated tree exist, so a single reconcile repairs
        # the current cycle's creations as well as any earlier divergence —
        # including the modes of directories whose live event was dropped
        # while the WSS was down during a burst.
        if _dir_converge_enabled(p2p_mode):
            remote_dirs = get_dirs_remote()
            if remote_dirs is not None:
                # Sweep *before* the reconcile: the listing predates this
                # cycle's local→remote pushes, so a shell removed here must not
                # be published to the peer first (and a directory the peer no
                # longer has must not be re-created on it).
                sweep_empty_local_dirs(
                    remote_dirs,
                    local_files=local_files,
                    p2p_mode=p2p_mode,
                    inventory_observer=inventory_observer,
                )
                if reconcile_dirs:
                    reconcile_directories(remote_dirs, p2p_mode=p2p_mode)
            converge_directory_permissions(remote_dirs or [])

        return _finalize_cycle(
            transfer_counters,
            deleted,
            renamed,
            nothing,
            conflicts,
            guard_tripped,
            peer_direction_provider,
        )

    except Exception as e:
        _report_sync_failure(e)
        raise
    finally:
        offset_store.end_epoch()
        with _cycle_bookkeeping_lock:
            cycle_state._sync_cycle_started_at = None
        _sync_cycle_active.clear()
        end_activity()


def _refresh_concurrency_from_queue(downloads: list[File], uploads: list[File]) -> None:
    """Re-derive concurrency from the live transfer queue profile (per cycle, zero I/O).

    No-op unless autotune is enabled **and** ``MAX_CONCURRENT_TRANSFERS`` is an
    autotune-managed key (i.e. resolved from autotune/default, not a CLI/env
    override): an explicit ``--max-concurrent-transfers`` / ``HSYNC_MAX_*`` must
    survive the per-cycle refresh, preserving the CLI > env > autotune > default
    precedence encoded in ``AUTOTUNE_MANAGED_KEYS``.
    """
    import hsync_client.net.autotune as autotune_mod
    from hsync_client.config.constants import (
        MAX_CONCURRENT_TRANSFERS_MAX,
        MAX_CONCURRENT_TRANSFERS_MIN,
    )
    from hsync_client.net.autotune import (
        StorageType,
        classify_bandwidth,
        derive_concurrency,
        profile_transfer_queue,
    )

    if not paths.CONFIG.get("AUTOTUNE_ENABLED"):
        return
    if "MAX_CONCURRENT_TRANSFERS" not in paths.CONFIG.get("AUTOTUNE_MANAGED_KEYS", []):
        return

    all_files = downloads + uploads
    if not all_files:
        return

    queue_profile = profile_transfer_queue(all_files)
    # AUTOTUNE_STORAGE_TYPE is "" when autotune is disabled (main_logic),
    # which is not a valid StorageType — map it to UNKNOWN.
    storage_type = StorageType(str(paths.CONFIG.get("AUTOTUNE_STORAGE_TYPE") or "unknown"))
    bw_class = classify_bandwidth(autotune_mod._bw_ema)

    concurrency = derive_concurrency(
        storage_type,
        bw_class,
        queue_profile,
        MAX_CONCURRENT_TRANSFERS_MIN,
        MAX_CONCURRENT_TRANSFERS_MAX,
    )

    current = paths.CONFIG.get("MAX_CONCURRENT_TRANSFERS")
    if current != concurrency:
        log.debug(f"autotune: queue={queue_profile.value} -> concurrency={concurrency}")
        paths.CONFIG["MAX_CONCURRENT_TRANSFERS"] = concurrency
