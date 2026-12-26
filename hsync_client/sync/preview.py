# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Preview and stdin-command helpers shared across server and P2P modes.

Extracted from ``main_logic.py`` and ``p2p_handler.py`` to break a circular
import between the two modules and eliminate duplicated code.
"""

import contextlib
import uuid
from collections.abc import Callable, Coroutine
from typing import Any, Literal

from hsync_common.format import format_bytes
from hsync_common.models.file import File, clear_sha256_cache
from hsync_common.models.sync_action import SyncAction, SyncActionName
from hsync_common.protocol.pairing import SYNC_DIRECTIONS, p2p_write_requires_key

from hsync_client.config.constants import ActionLabel
from hsync_client.config.model import CONFIG, deletions_are_kept
from hsync_client.p2p.inventory import InventoryObserver
from hsync_client.p2p.sources import P2PSourceResolver
from hsync_client.runtime.errors import (
    AuthenticationError,
    BucketMissingError,
    NetworkError,
    ServerError,
)
from hsync_client.state.backend import FolderAvailability
from hsync_client.sync.empty_dirs import empty_dir_states, file_identities
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.telemetry.plan_events import emit_file_verdict, transfer_size
from hsync_client.telemetry.presence import reemit_presence

_ACTIVE_PREVIEW_COMPARISON_ID: str | None = None
from hsync_client.cli.stdin import StdinCommandHandler
from hsync_client.sync.cycle import sync
from hsync_client.sync.cycle_state import log_initial_sync_start
from hsync_client.sync.deletions import (
    _mass_deletion_blocked,
    allow_empty_folder_deletion_once,
    plan_offline_deletions,
    simulate_cycle_tombstones,
)
from hsync_client.sync.folder_size import emit_folder_size
from hsync_client.sync.listings import (
    DiskSnapshot,
    _outside_unreadable,
    get_files_local,
    get_files_remote,
    get_tombstones_remote,
)
from hsync_client.sync.maintenance import bucket_availability
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.sync.sentinels import ensure_hsynckeep_files
from hsync_client.sync.tombstones import split_rename_pairs
from hsync_client.utils.throttle import reset_bandwidth_throttle

_BANDWIDTH_KEY = Literal["MAX_BANDWIDTH_UPLOAD", "MAX_BANDWIDTH_DOWNLOAD"]

# The summary of the last comparison failure reported at ERROR level, so the
# retry loop does not repeat it (see ``_log_preview_failure``).
_preview_failure_seen: str | None = None


class PreviewFolderUnavailableError(RuntimeError):
    """The bucket root or its ``.hsyncfolder`` marker is unavailable (ADR-0025).

    The cycle aborts in the same condition; the preview raises so it ends through
    the failed-preview path (no plan, existing rows untouched) and a one-shot
    dry-run can map it to the folder-unavailable exit code.
    """

    def __init__(self, bucket: str, state: FolderAvailability) -> None:
        super().__init__(f"Local directory '{bucket}' is not available ({state.value})")
        self.state = state


def _p2p_write_blocked(direction: str, allow_unauthenticated_writes: bool, log, hint: str) -> bool:
    """Return True (and report) when a P2P write requires auth that is missing.

    The policy predicate lives in ``hsync_common.protocol.pairing.p2p_write_requires_key``;
    this helper only applies the user-facing consequence (log + ``auth_required``
    event). Shared by :func:`_p2p_write_allowed` (runtime-triggered) and
    ``main_logic._check_p2p_write_policy`` (CLI-triggered), which differ only in
    the remediation wording (env vars vs CLI flags).
    """
    if not p2p_write_requires_key(
        direction,
        allow_unauthenticated_writes=allow_unauthenticated_writes,
    ):
        return False
    log.error(f"{ActionLabel.AUTH_REQUIRED} P2P writes require authentication. {hint}")
    emit_event(
        UiEventName.auth_required,
        message="A shared P2P key or explicit unauthenticated-write opt-in is required",
    )
    return True


def _p2p_write_allowed(direction: str, log) -> bool:
    """Enforce the no-key write policy for runtime-triggered P2P syncs."""
    if not CONFIG.get("P2P_MODE", False) or CONFIG.get("P2P_KEY"):
        return True
    return not _p2p_write_blocked(
        direction,
        allow_unauthenticated_writes=CONFIG.get("P2P_ALLOW_UNAUTHENTICATED_WRITES", False),
        log=log,
        hint=(
            "Set a shared password (HSYNC_P2P_PASSPHRASE) or raw key "
            "(HSYNC_P2P_KEY), use download-only, or explicitly allow "
            "unauthenticated writes."
        ),
    )


def _apply_bandwidth(value: object, key: _BANDWIDTH_KEY, name: str, log) -> bool:
    """Parse *value* (``0``/``"0"``/int/str) into ``CONFIG[key]``.

    Returns False (after logging) when the value is not a valid bandwidth.
    """
    if value in {0, "0"}:
        CONFIG[key] = None
    elif isinstance(value, int):
        CONFIG[key] = value
    elif isinstance(value, str):
        try:
            CONFIG[key] = int(value)
        except (ValueError, TypeError):
            log.warning(f"Invalid {name} bandwidth value: {value!r}")
            return False
    else:
        log.warning(f"Invalid {name} bandwidth value: {value!r}")
        return False
    return True


async def _handle_set_bandwidth(log, **kw: object) -> None:
    """Apply runtime upload/download limits from a ``SET_BANDWIDTH`` command."""
    upload = kw.get("upload")
    download = kw.get("download")

    if upload is not None and not _apply_bandwidth(upload, "MAX_BANDWIDTH_UPLOAD", "upload", log):
        return
    if download is not None and not _apply_bandwidth(
        download, "MAX_BANDWIDTH_DOWNLOAD", "download", log
    ):
        return

    upload_str = (
        format_bytes(CONFIG["MAX_BANDWIDTH_UPLOAD"]) + "/s"
        if CONFIG["MAX_BANDWIDTH_UPLOAD"]
        else "unlimited"
    )
    download_str = (
        format_bytes(CONFIG["MAX_BANDWIDTH_DOWNLOAD"]) + "/s"
        if CONFIG["MAX_BANDWIDTH_DOWNLOAD"]
        else "unlimited"
    )
    log.info(f"Bandwidth limits updated: upload={upload_str}, download={download_str}")
    # Reset throttle state to apply new limits.
    reset_bandwidth_throttle()


def _log_preview_failure(log, exc: Exception) -> None:
    """Report a failed comparison once per episode, then drop to DEBUG.

    The comparison is retried until the link is back, so the same failure repeats
    every cycle: only the first occurrence is an ERROR, the repeats are kept at
    DEBUG level (they are still in the file for a diagnosis) and the next
    successful comparison starts a new episode.
    """
    global _preview_failure_seen
    summary = f"{type(exc).__name__}: {exc}"
    if summary == _preview_failure_seen:
        log.debug(f"Preview failed again: {exc}")
        return
    _preview_failure_seen = summary
    log.error(f"Preview failed: {exc}")


def _note_preview_success() -> None:
    """A comparison answered: the next failure is a new episode."""
    global _preview_failure_seen
    _preview_failure_seen = None


def _emit_blocked_transfers(blocked: list[SyncAction], log) -> None:
    """Report transfers the sync direction refuses as a distinct state.

    Diagnostic only: the run never applies them, so a front-end lists them as
    "not applied" rather than pending. Deletions are reported elsewhere
    (``preview_skipped``); only downloads/uploads reach here.
    """
    for action in blocked:
        size = transfer_size(action.file)
        if action.name in (SyncActionName.download, SyncActionName.download_symlink):
            state, label = "to_download_blocked", "not applied (upload-only)"
        else:
            state, label = "to_upload_blocked", "not applied (download-only)"
        log.info(f'{ActionLabel.NOT_APPLIED} "{action.file.filepath}" {label}')
        emit_event(
            UiEventName.file_status,
            state=state,
            file=action.file.filepath,
            size=size,
            comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
        )


def _plan_preview_tombstones(
    remote_files: list[dict],
) -> tuple[dict[str, dict], DiskSnapshot]:
    """Return the marker view and the disk snapshot the run would plan against.

    Combines the local markers, the remote ones and the markers the run would
    mint for offline-detected deletions (in memory, never persisted), so the
    preview plans exactly what the run would execute (ADR-0043). Reports each
    guard side the run would hit, before the per-file rows.

    Consumer: ``hsync_client.sync.preview._run_preview``.
    """
    offline_plan = plan_offline_deletions(remote_files)
    outgoing_blocked, _outgoing_reason = _mass_deletion_blocked(
        len(offline_plan.entries),
        offline_plan.tracked,
        offline_plan.present,
        side="remote",
        emptied_only=True,
    )
    if outgoing_blocked:
        emit_event(
            UiEventName.preview_warning,
            comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            reason="mass_delete_guard",
            deletes=len(offline_plan.entries),
            local=offline_plan.tracked,
            side="remote",
        )
    markers = simulate_cycle_tombstones(
        get_tombstones_remote(), offline_plan, guard_tripped=outgoing_blocked
    )
    return markers, offline_plan.disk


def _report_preview_deletions(
    deletes: list[SyncAction],
    local_files: list[dict],
    remote_files: list[dict],
) -> list[SyncAction]:
    """Report the policy and guard facts for the plan's local deletions.

    Returns the local deletions that survive the policy (a rename still arrives
    under ``keep``: it is a move, the content survives). A plain deletion never
    does: the preview must not promise a removal the run is configured to skip.
    The count is reported rather than dropped, because "nothing to delete" and
    "deletions kept" are two different answers for the confirmation a front-end
    shows. Outgoing deletions need no reporting here: the outgoing guard already
    decided them upstream (the run aborts instead of skipping them).

    Consumer: ``hsync_client.sync.preview._run_preview``.
    """
    if not deletes:
        return deletes
    if deletions_are_kept(CONFIG):
        emit_event(
            UiEventName.preview_skipped,
            comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            reason="deletion_policy",
            count=len(deletes),
            size=sum(transfer_size(action.file) for action in deletes),
        )
        return []
    # The guard pauses only *unconfirmed* deletions (a tombstone proves the
    # removal is intentional), exactly like sync(): the preview reports the
    # pause the run would apply instead of letting the confirmation promise a
    # wipe that will be blocked.
    unconfirmed = [action for action in deletes if not action.tombstone_confirmed]
    blocked, _reason = _mass_deletion_blocked(
        len(unconfirmed), len(local_files), len(remote_files), side="local"
    )
    if blocked:
        emit_event(
            UiEventName.preview_warning,
            comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            reason="mass_delete_guard",
            deletes=len(unconfirmed),
            local=len(local_files),
            side="local",
        )
    return deletes


def _run_preview(log) -> bool:
    """
    Run a preview (dry-run) showing pending sync actions.

    This is triggered by a ``PREVIEW`` command on stdin and shows what
    would be synced without actually performing any transfers.

    Emits structured log messages for each file with prefixes:
    - [SYNCED] - file is in sync (no action needed)
    - [TO DOWNLOAD] - file needs to be downloaded
    - [TO UPLOAD] - file needs to be uploaded
    - [TO DELETE] - the file is deleted on this device, or (suffixed "on other
      device") the run removes the copy on the other side

    Returns:
        Whether the bucket was available when the preview ran. A caller that maps
        a process exit code turns ``False`` into the folder-unavailable code.
    """
    global _ACTIVE_PREVIEW_COMPARISON_ID
    _ACTIVE_PREVIEW_COMPARISON_ID = uuid.uuid4().hex
    log.info("--- Preview (dry-run) ---")
    emit_event(
        UiEventName.comparison_start,
        comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
        producer="preview",
    )
    available = True
    succeeded = True
    try:
        # The availability probe reports the condition once; the preview must not
        # write the empty-directory sentinels below into an unavailable folder
        # (ADR-0025). It ends through the failed-preview path so the GUI keeps the
        # rows it already has.
        availability = bucket_availability()
        if availability is not FolderAvailability.available:
            available = False
            raise PreviewFolderUnavailableError(str(CONFIG.get("LOCAL_BUCKET") or ""), availability)

        # Clear SHA-256 cache so every file is re-hashed with fresh content
        clear_sha256_cache()

        # Ensure empty directories have sentinel files
        ensure_hsynckeep_files()

        local_files = get_files_local()
        remote_files = get_files_remote()
        emit_folder_size(local_files, remote_files)
        # Plan with the markers the run would converge to, not only the remote
        # ones: a file deleted while the engine was stopped becomes a remote
        # deletion in the run, and the confirmation must not promise a download.
        tombstones, disk = _plan_preview_tombstones(remote_files)
        remote_files = _outside_unreadable(remote_files, disk)
        p2p_mode = CONFIG.get("P2P_MODE", False)
        not_applied: list[SyncAction] = []
        sync_actions = get_sync_actions(
            remote_files,
            local_files,
            p2p_mode=p2p_mode,
            tombstones=tombstones,
            persist_state=False,
            blocked_out=not_applied,
        )

        downloads = [a for a in sync_actions if a.name == SyncActionName.download]
        uploads = [a for a in sync_actions if a.name == SyncActionName.upload]
        deletes = [a for a in sync_actions if a.name == SyncActionName.delete]
        delete_remotes = [a for a in sync_actions if a.name == SyncActionName.delete_remote]
        synced = [a for a in sync_actions if a.name == SyncActionName.nothing]

        # An empty directory travels as its internal ``.hsynckeep`` sentinel,
        # which the plan drops (it is not user content). The directory itself is
        # user content, so its verdict comes from the sentinel identity the
        # peer's listing holds: it is what settles a folder row on every device.
        # The whole listing feeds the rule, not only its sentinels, so a marker a
        # peer left behind in a populated directory is not read as emptiness.
        bucket_dir = str(CONFIG.get("LOCAL_BUCKET") or "")
        held = file_identities(remote_files, bucket_dir)
        direction = str(CONFIG.get("SYNC_DIRECTION", "bidirectional"))
        for dir_state, directory in empty_dir_states(held, local_files, bucket_dir, direction):
            emit_event(
                UiEventName.dir_status,
                path=directory,
                state=dir_state,
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            )

        # Detect renames in both directions through the helper the run itself
        # uses, so the plan a confirmation shows and the plan that executes
        # cannot disagree: a move arrives either as delete + download (renamed
        # elsewhere) or as delete_remote + upload (renamed here while offline),
        # and both halves share the content hash and size.
        renames: list[tuple] = []
        for new_actions, old_actions in ((downloads, deletes), (uploads, delete_remotes)):
            pairs, remaining_new, remaining_old = split_rename_pairs(
                # Only content transfers pair up as renames; links never do.
                [action.file for action in new_actions if isinstance(action.file, File)],
                [action.file for action in old_actions if isinstance(action.file, File)],
            )
            renames.extend(pairs)
            keep_new = {id(file) for file in remaining_new}
            keep_old = {id(file) for file in remaining_old}
            new_actions[:] = [
                a for a in new_actions if not isinstance(a.file, File) or id(a.file) in keep_new
            ]
            old_actions[:] = [
                a for a in old_actions if not isinstance(a.file, File) or id(a.file) in keep_old
            ]

        deletes = _report_preview_deletions(deletes, local_files, remote_files)

        # Emit structured messages for each file status (text log + event channel).
        # A file already in sync is the steady-state majority: its per-file line is
        # DEBUG detail (`-v`) and is built lazily, so the default run pays neither
        # the formatting nor the sink for it. The actionable states stay at INFO.
        # The event is emitted at every level: a front-end renders a row per file
        # from it, never from the text log.
        for action in synced:
            size = transfer_size(action.file)
            log.opt(lazy=True).debug(
                "{}",
                lambda a=action, s=size: (
                    f'{ActionLabel.SYNCED} "{a.file.filepath}" ({format_bytes(s)})'
                ),
            )
            emit_file_verdict(
                action.file,
                "synced",
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            )
        action_rows: list[tuple[list[SyncAction], str, str]] = [
            (downloads, ActionLabel.TO_DOWNLOAD, "to_download"),
            (uploads, ActionLabel.TO_UPLOAD, "to_upload"),
            (deletes, ActionLabel.TO_DELETE, "to_delete"),
        ]
        for actions, label, verdict in action_rows:
            for action in actions:
                size = transfer_size(action.file)
                log.info(f'{label} "{action.file.filepath}" ({format_bytes(size)})')
                emit_file_verdict(
                    action.file,
                    verdict,
                    comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
                )
        # A remote removal is a different outcome from a local one: the copy that
        # disappears is on the other side, and this device's trash cannot restore
        # it. The state tells a front-end where to say the removal happens.
        for action in delete_remotes:
            size = transfer_size(action.file)
            log.info(
                f'{ActionLabel.TO_DELETE} "{action.file.filepath}" '
                f"on other device ({format_bytes(size)})"
            )
            emit_file_verdict(
                action.file,
                "to_delete_remote",
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            )
        for old_file, new_file in renames:
            size = new_file.size or 0
            log.info(
                f'{ActionLabel.TO_RENAME} "{old_file.filepath}" -> '
                f'"{new_file.filepath}" ({format_bytes(size)})'
            )
            emit_event(
                UiEventName.rename_status,
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
                src=old_file.filepath,
                dst=new_file.filepath,
                size=size,
            )

        # Transfers the direction refuses are not pending work: report them as a
        # distinct diagnostic state so a front-end never shows a direction this
        # device will not apply as "to sync".
        _emit_blocked_transfers(not_applied, log)

        log.info(
            f"Preview: {len(synced)} synced, {len(downloads)} downloads, "
            f"{len(uploads)} uploads, {len(deletes) + len(delete_remotes)} deletes, "
            f"{len(renames)} renames, {len(not_applied)} not applied"
        )
        _note_preview_success()
    except Exception as e:
        succeeded = False
        _log_preview_failure(log, e)
        if isinstance(e, AuthenticationError):
            # An authentication failure is not a generic preview error: surface
            # it as ``auth_error`` so the GUI can prompt for the shared password.
            emit_event(
                UiEventName.auth_error,
                message=f"Preview failed: {e}",
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            )
        else:
            # A connection-level failure (not a server 5xx, not auth) is tagged
            # so the GUI can say "could not reach the server" instead of a
            # generic error. A missing bucket keeps its own reason: the GUI
            # localizes it and offers to create the share. An unavailable folder
            # (root or marker missing) has its own reason too, so the GUI shows
            # the reconnect / reset remedy instead of a generic failure.
            if isinstance(e, PreviewFolderUnavailableError):
                reason = "folder_unavailable"
            elif isinstance(e, BucketMissingError):
                reason = "share_missing"
            elif isinstance(e, NetworkError) and not isinstance(e, ServerError):
                reason = "connection"
            else:
                reason = ""
            emit_event(
                UiEventName.error,
                message=f"Preview failed: {e}",
                reason=reason,
                comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
            )
    log.info("--- End Preview ---")
    emit_event(
        UiEventName.comparison_end,
        comparison_id=_ACTIVE_PREVIEW_COMPARISON_ID,
        producer="preview",
        outcome="complete" if succeeded else "failed",
    )
    _ACTIVE_PREVIEW_COMPARISON_ID = None
    return available


def _install_stdin_commands(handler: StdinCommandHandler, log) -> None:
    """Register the commands shared by every preview entry point.

    PREVIEW/PEERS/SET_BANDWIDTH are identical in the LAN and server flows; only
    each caller's SYNC handler differs (one-shot vs preview-confirm), so it is
    registered separately by the caller.
    """
    handler.register("PREVIEW", lambda **_kw: _run_preview(log))
    handler.register("PEERS", lambda **_kw: reemit_presence())

    async def _on_set_bandwidth(**kw: object) -> None:
        await _handle_set_bandwidth(log, **kw)

    handler.register("SET_BANDWIDTH", _on_set_bandwidth)


async def _with_stdin_commands[T](
    log,
    coro: Coroutine[Any, Any, T],
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
) -> T:
    """Run *coro* with a background stdin command reader and return its result.

    The reader listens for JSON commands on stdin (one per line) and
    dispatches them to the appropriate handler.  ``PREVIEW`` triggers
    a dry-run preview, ``SYNC`` runs a full synchronisation and
    ``ALLOW_EMPTY_FOLDER_DELETION`` lifts the emptied-folder guard for the
    cycle it then runs (ADR-0015).

    When *coro* finishes (or raises), the reader is cancelled.
    """
    import asyncio

    handler = StdinCommandHandler(log)
    _install_stdin_commands(handler, log)

    async def _handle_sync(**_kw: object) -> None:
        lan = CONFIG.get("P2P_MODE", False)
        if not _p2p_write_allowed(CONFIG.get("SYNC_DIRECTION", "bidirectional"), log):
            return
        await sync(
            p2p_mode=lan,
            inventory_observer=inventory_observer,
            source_resolver=source_resolver,
        )

    handler.register("SYNC", _handle_sync)

    async def _handle_set_sync_direction(**kw: object) -> None:
        direction = str(kw.get("direction", "bidirectional"))
        if direction not in SYNC_DIRECTIONS:
            log.warning(f"Invalid sync direction: {direction!r}. Must be one of {SYNC_DIRECTIONS}.")
            return
        old = CONFIG.get("SYNC_DIRECTION", "bidirectional")
        if direction == old:
            log.debug(f"Sync direction already set to {direction!r}, no change.")
            return
        if not _p2p_write_allowed(direction, log):
            return
        CONFIG["SYNC_DIRECTION"] = direction
        log.info(f"Sync direction changed: {old!r} → {direction!r}")
        # Trigger an immediate resync with the new direction
        lan = CONFIG.get("P2P_MODE", False)
        await sync(
            p2p_mode=lan,
            inventory_observer=inventory_observer,
            source_resolver=source_resolver,
        )

    handler.register("SET_SYNC_DIRECTION", _handle_set_sync_direction)

    async def _handle_allow_empty_folder_deletion(**_kw: object) -> None:
        """``ALLOW_EMPTY_FOLDER_DELETION``: the operator confirmed the wipe.

        The confirmation is the one fact the guard cannot derive from the disk —
        an unmounted drive and an intentional wipe look identical (ADR-0015) — so
        it lifts that rule for one pass. The pass runs immediately: the user just
        answered a question about the folder in front of them, and waiting for the
        next resync interval would leave the confirmation looking ignored.
        """
        allow_empty_folder_deletion_once()
        log.info(
            "Empty-folder deletion confirmed by the operator: applying the offline deletion(s) now"
        )
        await _handle_sync()

    handler.register("ALLOW_EMPTY_FOLDER_DELETION", _handle_allow_empty_folder_deletion)

    stdin_task = asyncio.create_task(handler.run())

    try:
        return await coro
    finally:
        stdin_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stdin_task


async def _run_stdin_wait(
    log,
    inventory_observer: InventoryObserver | None = None,
    source_resolver: P2PSourceResolver | None = None,
    on_sync_start: Callable[[], None] | None = None,
    on_sync_error: Callable[[], None] | None = None,
) -> bool:
    """Block reading stdin commands until EOF or SYNC.

    Used in continuous dry-run mode (P2P or server) where there is no
    WebSocket connection yet.  When a ``SYNC`` command arrives the
    handler performs the full sync, then stops the reader so the caller
    can proceed to the next phase (e.g. WebSocket connection).

    Returns whether a plan was applied. ``False`` means the command channel
    ended without one (EOF, a stdin that is not a pipe or terminal, or a
    refused direction): the caller must **not** promote a preview to a live
    session, because a dry run never applied anything and the live event path
    is not gated on ``DRYRUN``.

    ``on_sync_start`` / ``on_sync_error`` let the P2P caller credit the master
    for presence (and clear it on failure) on this preview-confirm transition,
    which is the real initial sync of the desktop flow.
    """
    handler = StdinCommandHandler(log)
    _install_stdin_commands(handler, log)
    applied = False

    async def _handle_sync(**_kw: object) -> None:
        nonlocal applied
        if not _p2p_write_allowed(CONFIG.get("SYNC_DIRECTION", "bidirectional"), log):
            return
        CONFIG["DRYRUN"] = False
        # The preview-confirm flow's first real sync: mark the phase (status
        # bar) and reconcile the directories like the direct initial sync.
        log_initial_sync_start()
        if on_sync_start is not None:
            on_sync_start()
        lan = CONFIG.get("P2P_MODE", False)
        try:
            await sync(
                p2p_mode=lan,
                inventory_observer=inventory_observer,
                source_resolver=source_resolver,
                reconcile_dirs=True,
            )
        except Exception:
            if on_sync_error is not None:
                on_sync_error()
            raise
        applied = True
        handler.stop()

    handler.register("SYNC", _handle_sync)
    await handler.run()
    return applied
