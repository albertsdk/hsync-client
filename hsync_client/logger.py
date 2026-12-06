# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Logging configuration for HSYNC Client using Loguru.

This module provides a standardized logging setup with enterprise-grade features:
- ISO 8601 timestamps with milliseconds
- Client ID (CID) for session correlation and distributed tracing
- Colored console output following best practices:
  - DEBUG: dim/gray for low-priority messages
  - INFO: default color for normal operations
  - WARNING: yellow for attention-needed situations
  - ERROR: red for failures
  - CRITICAL: bold red for severe issues
- Action symbol highlighting (↓↑→✕+⚙·)
- File output support with log rotation
- Quiet mode
- Automatic color detection (disabled for non-TTY or when NO_COLOR is set)

Log rotation configuration (via environment variables):
- HSYNC_LOG_ROTATION: When to rotate (e.g., "10 MB", "1 day", "00:00")
- HSYNC_LOG_RETENTION: How long to keep old logs (e.g., "7 days", "5")
- HSYNC_LOG_COMPRESSION: Compression format (default "xz"; also "gz", "zip", "bz2")

Log format: 2024-01-15T10:30:45.123Z - [12345] [<cid>] INFO: message
"""

import logging
from contextvars import ContextVar
from typing import TYPE_CHECKING

from hsync_common.logger import (
    BaseInterceptHandler,
    build_message_transform,
    build_record_formatter,
    configure_handlers,
)
from hsync_common.runtime import ColorMode, color_output_enabled
from loguru import logger

if TYPE_CHECKING:
    from loguru import Logger, Record


# =============================================================================
# Intercept Handler for stdlib logging
# =============================================================================

# aioquic's third-party loggers. ``setup_logging`` pins them (WARNING at INFO,
# DEBUG with ``--debug``); the bridge also demotes their INFO to DEBUG so the
# transport chatter never reads as a client event.
_AIOQUIC_LOGGERS = ("quic", "http3", "aioquic")


class InterceptHandler(BaseInterceptHandler):
    """
    Handler that intercepts standard logging and redirects to loguru.

    Escapes loguru markup in messages so braces (e.g. JSON logged by the
    websockets library) and angle brackets (e.g. ``<locals>`` in tenacity
    retry messages) are rendered verbatim instead of being parsed.
    """

    def __init__(self) -> None:
        super().__init__(escape_markup=True)

    def emit(self, record: logging.LogRecord) -> None:
        """Redirect a stdlib record, presenting aioquic's INFO as DEBUG.

        aioquic logs each QUIC/TLS stage ("Retrying with token", "Negotiated
        protocol version", ...) at INFO. That is transport chatter, not a client
        event: it must never read as ``INFO``. With ``--debug`` the level is
        DEBUG, so these records reach the bridge; demote them here to keep them
        visible only as DEBUG. ``WARNING``/``ERROR`` (real transport problems)
        keep their level.
        """
        if record.levelno == logging.INFO and any(
            record.name == name or record.name.startswith(f"{name}.") for name in _AIOQUIC_LOGGERS
        ):
            record.levelno = logging.DEBUG
            record.levelname = "DEBUG"
        super().emit(record)


# Context variable for client ID - thread-safe storage for per-session data
# ContextVar is used for async/thread-local context, but we also need a global
# fallback for threads that don't inherit the context (watchdog, HTTP server, etc.)
client_id_var: ContextVar[str | None] = ContextVar("client_id", default=None)

# Global fallback for threads that don't inherit ContextVar
# This is safe because HSYNC client is a single-client application (one CID per process)
_global_client_id: str | None = None


def set_client_id(client_id: str | None) -> None:
    """
    Set the client ID for the current session.

    Sets both the ContextVar (for async context) and the global
    variable (for child threads like watchdog, HTTP server, etc.).
    """
    global _global_client_id
    client_id_var.set(client_id)
    _global_client_id = client_id


def get_client_id() -> str | None:
    """Return the current client ID (ContextVar first, global fallback)."""
    return client_id_var.get() or _global_client_id


def _patch_client_id(record: "Record") -> None:
    """Inject the current CID into every record's ``extra`` for formatting."""
    record["extra"]["client_id"] = get_client_id() or "N/A"


# =============================================================================
# Action Label Color Configuration
# =============================================================================
#
# LEVEL_STYLES is shared via hsync_common.logger. Action symbols use
# semantic colors:
# - Download (↓): cyan - incoming data
# - Upload (↑): green - outgoing data (success-like)
# - Move (→): blue - neutral operation
# - Remove (✕): red - destructive action
# - Create (+): green - additive action
# - Permission (⚙): magenta - system/config change
# - Skip (·): gray - no action taken
#
# The label -> color mapping lives in hsync_common.labels (shared with
# hsync-server) so both projects colorize the same operations identically.
# =============================================================================


_format_record_colored = build_record_formatter(
    colored=True,
    extra_fields=("client_id",),
    message_transform=build_message_transform(colors=True),
)
_format_record_plain = build_record_formatter(
    colored=False,
    extra_fields=("client_id",),
    message_transform=build_message_transform(colors=False),
)


def setup_logging(
    debug: bool = False,
    quiet: bool = False,
    logfile: str | None = None,
    color: ColorMode = ColorMode.AUTO,
) -> "Logger":
    """
    Configure and return the HSYNC client logger.

    Sets up logging with enterprise-grade features including client ID
    correlation for session tracing and log rotation for file output.

    Log rotation is configured via environment variables:
    - HSYNC_LOG_ROTATION: When to rotate (default: "10 MB")
      Examples: "10 MB", "1 day", "00:00" (midnight), "1 week"
    - HSYNC_LOG_RETENTION: How long to keep old logs (default: "7 days")
      Examples: "7 days", "1 month", "5" (keep 5 files)
    - HSYNC_LOG_COMPRESSION: Compression format (default: "xz")
      Options: "xz", "gz", "bz2", "lzma", "tar", "tar.gz", "tar.bz2", "tar.xz", "zip"

    Args:
        debug: Enable DEBUG level logging.
        quiet: Suppress all output.
        logfile: Optional path to log file (enables rotation). The log is
            mirrored there; stdout keeps receiving the same records.
        color: How to colorize stdout: auto (TTY only, honouring NO_COLOR),
            always (forced, e.g. when the Desktop captures the pipe) or never.

    Returns:
        Configured loguru logger instance.

    The sink recipe itself is the shared ``hsync_common.logger.configure_handlers``;
    what stays local is only what is genuinely the client's: the CID patcher, the
    asynchronous sinks, the resolved stdlib level and the aioquic chatter pin.
    """
    level = "DEBUG" if debug else "INFO"

    if quiet:
        # No handlers for quiet mode (``-q`` is the only suppressor).
        logger.remove()
        logger.configure(patcher=_patch_client_id)
        return logger

    # Console colors follow --color (auto = TTY + NO_COLOR rules). The console
    # sink is installed even when a log file is configured: ``--log-file`` mirrors
    # the log, it does not replace it. A parent process that drives the client has
    # no other way to read the log (hsync-desktop renders exactly these lines in
    # its log panel), so dropping the console sink would leave that parent blind
    # as soon as a log file is set.
    use_colors = color_output_enabled(color)

    configure_handlers(
        level=level,
        console_format=_format_record_colored if use_colors else _format_record_plain,
        colorize=use_colors,
        intercept_factory=InterceptHandler,
        intercept_logger_names=(
            "hsync",
            "hsync_client",
            "hsync.p2p",
            "hsync.p2p_server",
            "hsync.p2p_websocket",
        ),
        logfile=logfile,
        file_format=_format_record_plain,
        # Async sinks: formatting and the write syscall move to loguru's dedicated
        # thread, so high-frequency lines (one [LOCAL CREATE] per file during a
        # burst — measured ~2.5x on the watcher thread when synchronous) never
        # throttle the engine.
        enqueue=True,
        patcher=_patch_client_id,
        # The resolved level, not loguru's usual ``level=0``: a NOTSET root logger
        # answers True to ``isEnabledFor(DEBUG)``, so every DEBUG line a library
        # emits would build a LogRecord and walk the stack in ``findCaller``
        # before crossing into loguru — which then drops it. Measured on the P2P
        # burst: 14-26 such records per transferred file, 6.5 us each.
        stdlib_level=level,
    )

    # aioquic logs every QUIC connection lifecycle at INFO ("Retrying with
    # token", "Negotiated protocol version", "ALPN negotiated protocol",
    # "Connection close sent") — several lines per rdv/1 exchange. The rendezvous
    # client already logs one concise line per exchange, so keep the library at
    # WARNING (still surfaced) unless the user asked for the full detail with
    # ``--debug``, where its diagnostics remain useful.
    aioquic_level = logging.DEBUG if debug else logging.WARNING
    for noisy_logger in ("quic", "http3", "aioquic"):
        logging.getLogger(noisy_logger).setLevel(aioquic_level)

    return logger


def flush_logs() -> None:
    """Block until every enqueued log record has been written (best-effort).

    Both sinks are asynchronous (``enqueue=True``), so a process that logs and
    then terminates immediately can lose the last records: the writer thread
    races the exit and the stream may already be closed when it flushes
    (observed as ``ValueError: I/O operation on closed file`` from loguru's
    queued writer, with the message — typically the *reason* for a fatal exit —
    silently missing from the user's output).

    Every fatal exit path must therefore flush before leaving. Best-effort by
    contract: a failure here must never replace the error being reported.

    Consumers: ``main_logic`` (instance-lock refusal and the run's exit paths)
    and ``cli.run`` (the process entry point, which drains only when the logging
    stack was actually imported, so the ``--version`` / ``--help`` fast paths
    keep their minimal import surface).
    """
    try:
        logger.complete()
    except Exception:  # pragma: no cover - flushing must never break the exit path
        pass


def shutdown_logging() -> None:
    """Drain the asynchronous sinks, then close them.

    ``enqueue=True`` gives every sink a multiprocessing queue, and the stdlib
    resource tracker owns the semaphores behind it: a single ``--log-file`` sink
    accounts for eight of them. A process that exits with the handlers still
    installed makes the tracker report ``There appear to be N leaked semaphore
    objects`` at shutdown, which is exactly what a service stop used to print
    (the desktop's Stop button sends ``SIGTERM``). Closing the handlers
    unregisters them, so this is the last logging call of a run: nothing is
    written anywhere afterwards.

    Consumers: ``cli.run`` (the process entry point, in its ``finally``).
    """
    flush_logs()
    try:
        logger.remove()
    except Exception:  # pragma: no cover - closing must never break the exit path
        pass
