# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Permanent download failures and scheduled deferrals."""

from time import monotonic

from hsync_common.models.file import (
    File,
)
from loguru import logger as log

from hsync_client.runtime.errors import (
    PermanentDownloadError,
    RemoteVersionChangedError,
)
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.telemetry.progress import emit_deferred_transfer

# =============================================================================
# Permanent failure skip-set
# =============================================================================

# Filepaths that hit a permanent download failure (e.g. declared size exceeds
# the configured cap) within the current sync cycle. Keyed by
# ``filepath|sha256sum`` so a file that legitimately changes on the remote
# (new content hash) is retried, while the identical hostile entry is not
# re-downloaded on every resync tick. Cleared at the start of each cycle.
_permanent_download_failures: set[str] = set()


def _permanent_skip_key(file: File) -> str:
    """Stable key for a permanently-failed download (path + content hash)."""
    return f"{file.filepath}|{file.sha256sum or ''}"


def _reset_permanent_failures() -> None:
    """Clear the skip-set at the beginning of each sync cycle."""
    _permanent_download_failures.clear()


def _is_permanently_failed(file: File) -> bool:
    """True if this exact file (path + hash) already failed permanently."""
    return _permanent_skip_key(file) in _permanent_download_failures


def _fail_download(file: File, e: Exception, *, warning: str, message: str) -> None:
    """Skip *file* for the rest of the cycle and surface it as ``transfer_failed``.

    The path enters the per-cycle skip-set, so neither the rest of the cycle nor
    a realtime event re-attempts it, and the outcome reaches the UI — the event
    an operator has to see.
    """
    _permanent_download_failures.add(_permanent_skip_key(file))
    log.warning(warning)
    emit_event(
        UiEventName.transfer_failed,
        op="download",
        file=file.filepath,
        message=message,
        transfer_id=getattr(e, "transfer_id", None),
    )


def should_skip_download(file: File) -> bool:
    """True when *file* already failed permanently this cycle or is deferred.

    Consulted both by the full-sync pre-filter and by the transfer workers,
    because a realtime event can enqueue a file after the pre-filter ran.
    """
    return _is_permanently_failed(file) or _download_deferred(file)


def _record_permanent_download_failure(file: File, e: PermanentDownloadError) -> None:
    """Record a download failure that retrying within this cycle cannot fix."""
    _fail_download(
        file,
        e,
        warning=f'Permanent download failure for "{file.filepath}" (skipped for this cycle): {e}',
        message=str(e),
    )


def _record_download_deferral(file: File, e: RemoteVersionChangedError) -> bool:
    """Park a path whose remote copy is not the version its listing described.

    The condition heals itself once the writer settles, so the path never enters
    the skip-set: it is parked for a doubling window (:func:`_defer_download`),
    which coalesces the ``modified`` burst an appending writer emits instead of
    failing once per write. The UI is told what happened — the row is closed and
    the wait published — without being turned into an error.

    A streak that has spent the whole retry budget is escalated instead: the
    window can no longer grow, so waiting further would only hide a remote copy
    that never settles (a stale listing, a writer that keeps appending). The
    path then takes the failure path for the rest of the cycle.

    Returns:
        True when this deferral escalated to a failure.
    """
    attempts, delay = _defer_download(file)
    if delay >= _DEFER_MAX_S:
        _fail_download(
            file,
            e,
            warning=(
                f'Download of "{file.filepath}" is still not settling after {attempts} '
                f"attempts (skipped for this cycle): {e}"
            ),
            message=f"{e} (still not settling after {attempts} attempts)",
        )
        return True
    log.info(
        f'Download of "{file.filepath}" deferred (attempt {attempts}, retry in '
        f"{delay:g}s): the remote copy changed while transferring"
    )
    emit_deferred_transfer(
        "download",
        file.filepath,
        attempts=attempts,
        retry_in=delay,
        transfer_id=getattr(e, "transfer_id", None),
    )
    return False


def record_download_error(
    file: File, e: RemoteVersionChangedError | PermanentDownloadError
) -> bool:
    """Record a download failure from the taxonomy in this module.

    A :class:`RemoteVersionChangedError` parks the path (:func:`_record_download_deferral`),
    a :class:`PermanentDownloadError` skips it for the cycle.

    Returns:
        True when the outcome counts as a failed transfer: a permanent failure,
        or a deferral that escalated. A plain deferral is not a failure.
    """
    if isinstance(e, RemoteVersionChangedError):
        return _record_download_deferral(file, e)
    _record_permanent_download_failure(file, e)
    return True


# =============================================================================
# Deferred downloads (the remote copy is still being written)
# =============================================================================

# A deferral means "try again later", so the retry is *scheduled* rather than
# driven by event arrival: a continuously appended file emits a ``modified``
# event per write, and each attempt against it fails again. The window doubles
# per consecutive deferral (1s, 2s, 4s … capped) and a successful download
# forgets the path. Keyed by path — not path+hash — because a growing file
# changes its hash on every append and the wait is about the writer settling.
_DEFER_BASE_S = 1.0
_DEFER_MAX_S = 60.0
# Bounded like the other per-path sets: a hostile listing cannot grow it without
# limit. Expired entries are pruned on insert before evicting the oldest.
_DEFERRED_PATHS_CAP = 4096

# filepath -> (monotonic deadline, consecutive deferrals)
_deferred_downloads: dict[str, tuple[float, int]] = {}


def _reset_download_deferrals() -> None:
    """Drop every deferral window (an explicit state reset, and tests)."""
    _deferred_downloads.clear()


def _defer_download(file: File) -> tuple[int, float]:
    """Park *file*'s path for the next exponentially growing window.

    Returns:
        The streak this deferral belongs to and the window (seconds) it was
        parked for. A window that stopped growing is a spent retry budget: the
        caller escalates instead of waiting for a delay that can no longer
        increase.
    """
    if not file.filepath:
        return 0, 0.0
    now = monotonic()
    deadline, failures = _deferred_downloads.get(file.filepath, (0.0, 0))
    if deadline <= now:
        # The previous window lapsed without a failure, so the streak is over:
        # the next one starts again from the base delay instead of doubling a
        # backoff nobody was waiting on.
        failures = 0
    failures += 1
    delay = min(_DEFER_MAX_S, _DEFER_BASE_S * (2 ** min(failures - 1, 6)))
    if file.filepath not in _deferred_downloads and len(_deferred_downloads) >= _DEFERRED_PATHS_CAP:
        for path in [p for p, (until, _) in _deferred_downloads.items() if until <= now]:
            del _deferred_downloads[path]
        if len(_deferred_downloads) >= _DEFERRED_PATHS_CAP:
            del _deferred_downloads[next(iter(_deferred_downloads))]
    _deferred_downloads[file.filepath] = (now + delay, failures)
    return failures, delay


def _download_deferred(file: File) -> bool:
    """True while *file*'s path is inside its deferral window."""
    entry = _deferred_downloads.get(file.filepath or "")
    if entry is None:
        return False
    if entry[0] <= monotonic():
        del _deferred_downloads[file.filepath]
        return False
    return True


def _clear_download_deferral(file: File) -> None:
    """Forget a path's window: the download that follows it succeeded."""
    if file.filepath:
        _deferred_downloads.pop(file.filepath, None)
