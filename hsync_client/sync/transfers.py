# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Bounded transfer executor and parallel execution."""

import asyncio
import sys
from collections.abc import Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from time import monotonic
from typing import Any

from hsync_common.models.file import (
    File,
)
from loguru import logger as log

from hsync_client.net.autotune import update_bw_ema
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p.sources import P2PCandidateMap, P2PSourceResolver
from hsync_client.runtime.errors import (
    PermanentDownloadError,
    RemoteVersionChangedError,
)
from hsync_client.sync import paths
from hsync_client.sync.failures import (
    _clear_download_deferral,
    _download_deferred,
    _is_permanently_failed,
    _record_download_deferral,
    _record_permanent_download_failure,
)


def _count_transfer_failure(counters: dict[str, int] | None) -> None:
    """Record one failed transfer in *counters* when statistics are collected."""
    if counters is not None:
        counters["failed"] = counters.get("failed", 0) + 1


# Process-wide transfer executor (see _get_transfer_executor). Kept across
# sync cycles so worker threads — and their per-thread requests.Session
# keep-alive connections — are not torn down at the end of every cycle.
# The lazy-singleton machinery is shared by every hsync pool:
# ``hsync_client.runtime.pools`` (the reference stays a module attribute so the
# test-suite isolation fixture can reset it).
_transfer_executor: ThreadPoolExecutor | None = None


def _get_transfer_executor(max_workers: int) -> ThreadPoolExecutor:
    """Return the process-wide transfer executor, resizing it if needed.

    A persistent pool keeps its worker threads (and therefore their
    per-thread ``requests.Session`` keep-alive connections) alive across sync
    cycles: recreating the pool per cycle discarded every warm TLS session
    and forced a fresh handshake for each worker's first transfer. The pool
    is resized (old instance shut down without waiting) when the requested
    worker count changes, e.g. after an autotune concurrency refresh.
    """
    from hsync_client.runtime.pools import get_singleton_executor

    return get_singleton_executor(
        sys.modules[__name__],
        "_transfer_executor",
        max_workers=max_workers,
        thread_name_prefix="hsync-transfer",
        resizable=True,
    )


async def _execute_parallel_transfers(
    downloads: list[File],
    uploads: list[File],
    counters: dict[str, int] | None = None,
    permission_uploads: list[File] | None = None,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    source_resolver: P2PSourceResolver | None = None,
    source_candidates: P2PCandidateMap | None = None,
) -> None:
    """
    Execute file transfers in parallel using a thread pool.

    Uses asyncio.Semaphore to limit concurrent transfers and
    run_in_executor to run synchronous transfer functions in threads.

    Args:
        downloads: List of files to download from remote.
        uploads: List of files to upload to remote.
        counters: Optional mutable mapping collecting per-cycle stats. When
            provided, the ``"failed"`` key is incremented for every transfer
            that raises (permanent or transient). Callers that do not need
            the stats (continuous loops) can omit it.
    """
    from hsync_client.config.constants import MAX_CONCURRENT_TRANSFERS_DEFAULT
    from hsync_client.transfer.download import download_file
    from hsync_client.transfer.upload import upload_file

    # Success counters live in a non-optional view (callers that only track
    # failures pass ``None``).
    stats: dict[str, int] = counters if counters is not None else {}

    max_concurrent = paths.CONFIG.get("MAX_CONCURRENT_TRANSFERS", MAX_CONCURRENT_TRANSFERS_DEFAULT)

    # Semaphore to limit concurrent transfers
    semaphore = asyncio.Semaphore(max_concurrent)

    # Get the current event loop
    loop = asyncio.get_running_loop()

    # Persistent process-wide thread pool for I/O-bound operations: keeping
    # the workers alive across cycles keeps their per-thread keep-alive
    # sessions warm instead of paying a fresh TLS handshake per worker at
    # the start of every sync cycle.
    executor = _get_transfer_executor(max_concurrent)

    async def transfer_with_semaphore(
        func: Callable[[File], bool], file: File, *, is_download: bool = False
    ) -> None:
        """Execute a transfer function with semaphore limiting."""
        async with semaphore:
            # Skip downloads that already failed permanently in this cycle or
            # that are inside a deferral window (the skip-set is consulted here
            # too because a realtime event can enqueue a file after the
            # full-sync pre-filter ran).
            if is_download and (_is_permanently_failed(file) or _download_deferred(file)):
                return
            t0 = monotonic()
            try:
                # Run synchronous function in thread pool
                transferred = await loop.run_in_executor(executor, func, file)
            except RemoteVersionChangedError as e:
                # Not a failure while the source is still writing the file: the
                # path is parked and the cycle keeps its counters clean. Only a
                # deferral that spent the whole retry budget escalates, and it
                # counts as a failure then.
                if _record_download_deferral(file, e):
                    _count_transfer_failure(counters)
            except PermanentDownloadError as e:
                # Permanent failure (e.g. over the size cap): record it so
                # the file is not retried on every resync tick, and notify
                # the UI. The partial file is already dropped in transfer.py.
                _count_transfer_failure(counters)
                _record_permanent_download_failure(file, e)
            except Exception as e:
                _count_transfer_failure(counters)
                log.error(f"Transfer error for {file.filepath}: {e}")
            else:
                if transferred is False:
                    # The transfer swallowed a permanent failure (it already
                    # logged it and emitted ``transfer_failed``): count it so
                    # the cycle does not report "completed successfully".
                    _count_transfer_failure(counters)
                    return
                counters_key = "downloaded" if is_download else "uploaded"
                stats[counters_key] = stats.get(counters_key, 0) + 1
                if is_download:
                    # The path converged: a later deferral must start over.
                    _clear_download_deferral(file)
                file_size = file.size or 0
                if file_size > 0:
                    elapsed = monotonic() - t0
                    if elapsed > 0:
                        update_bw_ema(file_size, elapsed)

    # Create tasks for all transfers
    tasks: list[Coroutine[Any, Any, None]] = []

    # Add download tasks
    from functools import partial

    observed_download: Callable[[File], bool] = partial(
        download_file,
        candidates=source_candidates,
        source_resolver=source_resolver,
        inventory_observer=inventory_observer,
    )
    tasks.extend(
        transfer_with_semaphore(observed_download, file, is_download=True) for file in downloads
    )

    # Add upload tasks
    observed_upload = partial(upload_file, inventory_observer=inventory_observer)
    tasks.extend(transfer_with_semaphore(observed_upload, file) for file in uploads)

    # Permission-only uploads skip the content dedup on the peer (same-SHA
    # branch applies the new mode); they re-use the same upload machinery.
    if permission_uploads:
        perm_upload = partial(
            upload_file,
            permissions_only=True,
            inventory_observer=inventory_observer,
        )
        tasks.extend(transfer_with_semaphore(perm_upload, file) for file in permission_uploads)

    # Execute all transfers concurrently
    if tasks:
        log.info(
            f"Starting parallel transfers: {len(downloads)} downloads, "
            f"{len(uploads)} uploads ({len(permission_uploads or [])} permission-only), "
            f"max {max_concurrent} concurrent"
        )
        await asyncio.gather(*tasks, return_exceptions=True)
