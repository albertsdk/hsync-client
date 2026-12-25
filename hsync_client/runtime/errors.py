# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Custom exceptions for HSYNC Client.

This module defines a hierarchy of exceptions for better error handling
and more informative error messages. Each exception includes an error
code for debugging purposes.

Error Code Format: HSYNC-CXXXX (C = Client)
- C2XXX: Network/Connection errors
- C3XXX: Sync operation errors
- C4XXX: File operation errors
"""

from typing import Any

from hsync_common.exceptions import HSyncError


class HSyncClientError(HSyncError):
    """
    Base exception for all HSYNC Client errors.

    Inherits the common construction contract (``message``, ``error_code``,
    ``details``, ``to_dict()``) from ``hsync_common.exceptions.HSyncError``
    and uses the client-specific default error code (``HSYNC-C5000``).
    """

    error_code: str = "HSYNC-C5000"
    default_message: str = "An unexpected error occurred"


# =============================================================================
# Network/Connection Errors (C2XXX)
# =============================================================================


class NetworkError(HSyncClientError):
    """Network operation failed."""

    error_code = "HSYNC-C2000"
    default_message = "Network error"


class AuthenticationError(NetworkError):
    """Authentication with server failed."""

    error_code = "HSYNC-C2002"
    default_message = "Authentication failed"


class ServerError(NetworkError):
    """Server returned an error response."""

    error_code = "HSYNC-C2004"
    default_message = "Server error"


class ServerBusyError(ServerError):
    """The server shed this request and named when to come back (5xx + ``Retry-After``).

    ``retry_after_s`` carries the server's ``Retry-After`` delay. A refusal that
    carries one is load shedding, not a failure: the transfer retry policy waits
    that long and re-attempts without spending the per-file attempt budget
    (bounded in time by ``TRANSFER_BUSY_BUDGET_S``).
    """

    error_code = "HSYNC-C2008"
    default_message = "Server busy"

    def __init__(
        self,
        message: str | None = None,
        details: dict[str, Any] | None = None,
        *,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(message, details)
        self.retry_after_s = retry_after_s


class RateLimitedError(ServerBusyError):
    """The server rate-limited this request (HTTP 429).

    Transient by definition — the limit window refills — so the transfer retry
    policy retries it instead of treating the file as permanently rejected. With
    a ``Retry-After`` it is a deferral like any :class:`ServerBusyError`; without
    one it spends an attempt on the blind exponential backoff.
    """

    error_code = "HSYNC-C2007"
    default_message = "Server rate limit exceeded"


class BucketMissingError(ServerError):
    """The server has no such bucket, or the account has no access to it.

    The server answers 404 for both cases on purpose (it never reveals whether a
    bucket exists), so the client cannot tell them apart either. Permanent: the
    retry decorators exclude it, and the first upload never runs, so the bucket
    is not created implicitly.
    """

    error_code = "HSYNC-C2005"
    default_message = "The bucket does not exist on the server, or the account has no access to it"


class WebSocketHandshakeError(NetworkError):
    """The server refused the WebSocket handshake.

    Raised when the event channel cannot be established: a pinned certificate
    fingerprint that no longer matches, an authentication refusal, or a wire
    protocol version the client does not speak. The channel is unusable, so the
    caller retries the connection after a backoff instead of treating the
    attempt as a completed session.
    """

    error_code = "HSYNC-C2006"
    default_message = "WebSocket handshake refused"


# =============================================================================
# Sync Operation Errors (C3XXX)
# =============================================================================


class SyncError(HSyncClientError):
    """Synchronization operation failed."""

    error_code = "HSYNC-C3000"
    default_message = "Sync error"


class DownloadError(SyncError):
    """File download failed."""

    error_code = "HSYNC-C3002"
    default_message = "Download failed"


class PermanentDownloadError(DownloadError):
    """Permanent download failure (e.g. file exceeds the size cap).

    Raised instead of returning silently so the caller can add the filepath
    to a skip-set and stop retrying it on every resync cycle.
    """

    error_code = "HSYNC-C3004"
    default_message = "Download permanently failed"


class DownloadNotCommittedError(DownloadError):
    """The attempt ended without the file and retrying now cannot help.

    Raised once the cause was logged, so ``download_file`` reports ``False``
    instead of a success; the next cycle plans the path again.
    """

    error_code = "HSYNC-C3007"
    default_message = "Download not committed"


class DownloadPostponedError(DownloadError):
    """The file is still being transferred to the source (ADR-0071).

    Not a failure: this device already copies it, and the event that follows the
    commit starts the download again.
    """

    error_code = "HSYNC-C3008"
    default_message = "Download postponed"


class RemoteVersionChangedError(DownloadError):
    """The copy a response carries is not the version the listing described.

    A listing is a snapshot: between the moment it was taken and the GET that
    follows, the source may still be writing the file. The response says so
    itself — an ``X-Checksum-SHA256`` naming another digest, or a body that
    contradicts its own framing — so the attempt ends instead of committing a
    version nobody listed.

    Callers treat it as a **deferral**: the path is parked for a doubling window
    and retried once the writer settles, and only a streak that outlives the
    whole retry budget becomes a user-visible failure
    (`hsync_client/sync/failures.py::_record_download_deferral`). Nothing about it is
    permanent, so it is a sibling of ``PermanentDownloadError`` rather than a
    subclass: the caller classifies it by the exception it catches.
    """

    error_code = "HSYNC-C3006"
    default_message = "The remote copy is not the version the listing describes"


class UploadError(SyncError):
    """File upload failed."""

    error_code = "HSYNC-C3003"
    default_message = "Upload failed"


class PermanentUploadError(UploadError):
    """Permanent upload failure (e.g. server rejected the payload with 4xx).

    Raised instead of ``HTTPError`` so the retry decorator does not retry a
    deterministic client-side rejection, and so the response body (which
    carries the server's diagnostic message) is preserved in the exception
    text for logging.
    """

    error_code = "HSYNC-C3005"
    default_message = "Upload permanently failed"


# =============================================================================
# File Operation Errors (C4XXX)
# =============================================================================


class FileOperationError(HSyncClientError):
    """Local file operation failed."""

    error_code = "HSYNC-C4000"
    default_message = "File operation failed"


class InsufficientDiskSpaceError(FileOperationError):
    """Insufficient disk space for sync operation."""

    error_code = "HSYNC-C4004"
    default_message = "Insufficient disk space"


class ConflictCopyError(FileOperationError):
    """The losing local version could not be saved, so it must not be replaced."""

    error_code = "HSYNC-C4005"
    default_message = "Could not save the conflict copy"


class WatcherStartError(FileOperationError):
    """The local file watcher (watchdog) could not start.

    Raised by :class:`hsync_client.sync.watcher.WatcherManager` when both the inotify
    backend AND the :class:`PollingObserver` fallback failed (an inotify limit —
    ``Errno 24`` instance / ``Errno 28`` watch — or descriptor exhaustion). The
    message is the human-readable remediation hint and ``original`` keeps the
    raw :class:`OSError` raised by watchdog, so callers can special-case the
    retry policy (a kernel limit cannot clear by retrying fast) without
    re-parsing the kernel error string.
    """

    error_code = "HSYNC-C4100"
    default_message = "File watcher could not start"

    def __init__(self, message: str = "", original: "OSError | None" = None) -> None:
        super().__init__(message or self.default_message)
        self.original = original
