# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Stdin command handler for hsync-client.

Reads JSON commands from stdin line-by-line and dispatches them to
registered handlers.  This provides a cross-platform, extensible
command channel between the desktop GUI (or any parent process)
and the running hsync-client.

Protocol
--------
Each command is a single JSON object terminated by a newline::

    {"cmd": "PREVIEW"}
    {"cmd": "RESYNC", "filter": "docs/"}

``STOP`` is built in on every reader and shuts the client down like ``SIGTERM``.

The ``cmd`` field is mandatory; additional fields are passed as
keyword arguments to the handler.
"""

from __future__ import annotations

import _thread
import asyncio
import contextlib
import inspect
import json
import os
import queue
import select
import signal
import stat
import sys
import threading
from collections.abc import Callable
from typing import Any

# Windows cannot poll a pipe with ``select`` and the Proactor event loop can only
# read *overlapped* pipes; a parent's standard-input pipe is synchronous, so both
# paths need a blocking reader thread there (see ``run`` / ``run_in_thread``).
_IS_WINDOWS = sys.platform == "win32"

# Maximum stdin line length (1 MiB). A JSON command line is a compact
# structured message (typically < 1 KB); this cap prevents an OOM DoS from
# a single unbounded readline() when the parent process sends a giant frame.
_MAX_STDIN_LINE_BYTES = 1 * 1024 * 1024


def _is_command_pipe(fd: int) -> bool:
    """Whether *fd* is the parent pipe or a terminal the reader can poll."""
    mode = os.fstat(fd).st_mode
    return stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode) or (stat.S_ISCHR(mode) and os.isatty(fd))


# How long a run orphaned by its parent has to stop gracefully.
_PARENT_LOSS_GRACE_SECONDS = 10.0


def exit_when_parent_is_gone() -> bool:
    """Stop this process when the parent closes the standard-input pipe.

    Enabled by ``--exit-on-stdin-eof``, which a parent that owns the run (the
    desktop app) passes: a run whose parent disappeared has nobody left to
    control it. Without the option, end of input only ends the command channel.

    Standard input becomes a relay of the parent's pipe, so the command readers
    are unaffected and the end of the pipe is seen even while none of them runs.
    Call before any reader duplicates fd 0. Returns False, watching nothing,
    when standard input is not a pipe or socket (``/dev/null``, a file, a
    terminal).
    """
    source = os.dup(0)
    mode = os.fstat(source).st_mode
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        os.close(source)
        return False
    read_end, write_end = os.pipe()
    os.dup2(read_end, 0)
    os.close(read_end)
    chunks: queue.Queue[bytes | None] = queue.Queue()

    def _watch() -> None:
        with contextlib.suppress(OSError):
            while chunk := os.read(source, _BoundedLineReader._READ_CHUNK):
                chunks.put(chunk)
        chunks.put(None)
        _stop_orphaned_run()

    def _relay() -> None:
        with contextlib.suppress(OSError):
            while (chunk := chunks.get()) is not None:
                view = memoryview(chunk)
                while view:
                    view = view[os.write(write_end, view) :]
        os.close(write_end)

    threading.Thread(target=_watch, name="hsync-parent-watch", daemon=True).start()
    threading.Thread(target=_relay, name="hsync-stdin-relay", daemon=True).start()
    return True


def _stop_orphaned_run() -> None:
    """Shut down as for ``SIGTERM``, and force the exit if that stalls."""
    deadline = threading.Timer(_PARENT_LOSS_GRACE_SECONDS, os._exit, args=(1,))
    deadline.daemon = True
    deadline.start()
    main = threading.main_thread().ident
    if _IS_WINDOWS or main is None:
        _thread.interrupt_main()
    else:
        signal.pthread_kill(main, signal.SIGTERM)


# Built-in command, registered on every reader: graceful process shutdown.
# Consumer: hsync-desktop (engine/process.py, Windows stop).
STOP_COMMAND = "STOP"


class _BoundedLineReader:
    """Chunked, capped stdin line reader.

    - returns the line **including** the trailing newline;
    - a line whose total length (newline included) is exactly *max_bytes*
      is accepted; anything longer is rejected and drained;
    - on EOF, a partial line without a trailing newline is returned as-is,
      and a clean EOF yields ``b""``;
    - after a rejected over-cap line the reader is drained up to the next
      newline and ``b""`` is returned, so subsequent reads are not poisoned.
    """

    _READ_CHUNK = 64 * 1024

    def __init__(self) -> None:
        self._buf = bytearray()

    def _take_line(self, max_bytes: int) -> bytes | None:
        """Pop one complete line within *max_bytes*, if the buffer holds it."""
        nl = self._buf.find(b"\n")
        if nl == -1 or nl >= max_bytes:
            return None
        line = bytes(self._buf[: nl + 1])
        del self._buf[: nl + 1]
        return line

    def _over_cap(self, max_bytes: int) -> bool:
        """Drop an over-cap line and report that the reader must drain it."""
        if len(self._buf) < max_bytes:
            return False
        self._buf.clear()
        return True

    def _accept_drain_chunk(self, chunk: bytes) -> bytes | None:
        """Keep bytes after the newline that ends an over-cap line."""
        nl = chunk.find(b"\n")
        if nl == -1:
            return None
        self._buf.extend(chunk[nl + 1 :])
        return b""

    def _take_eof(self) -> bytes:
        """Return the buffered tail at EOF (``b""`` when nothing is pending)."""
        line = bytes(self._buf)
        self._buf.clear()
        return line

    async def readline(self, reader: asyncio.StreamReader, max_bytes: int) -> bytes:
        while True:
            if (line := self._take_line(max_bytes)) is not None:
                return line
            if self._over_cap(max_bytes):
                # Over-cap line without a newline inside the cap: drain up
                # to (and including) the next newline, keeping any trailing
                # bytes that belong to the following line.
                while True:
                    chunk = await reader.read(self._READ_CHUNK)
                    if not chunk:
                        return b""
                    if (drained := self._accept_drain_chunk(chunk)) is not None:
                        return drained
            chunk = await reader.read(self._READ_CHUNK)
            if not chunk:
                return self._take_eof()
            self._buf.extend(chunk)

    def readline_blocking(self, fd: int, max_bytes: int) -> bytes:
        """Synchronous ``readline`` over a blocking fd, same wire contract.

        Used by the Windows reader: a blocking ``os.read`` works with a
        synchronous parent pipe, which neither ``select`` nor the Proactor
        ``connect_read_pipe`` can handle.
        """
        while True:
            if (line := self._take_line(max_bytes)) is not None:
                return line
            if self._over_cap(max_bytes):
                while True:
                    chunk = os.read(fd, self._READ_CHUNK)
                    if not chunk:
                        return b""
                    if (drained := self._accept_drain_chunk(chunk)) is not None:
                        return drained
            chunk = os.read(fd, self._READ_CHUNK)
            if not chunk:
                return self._take_eof()
            self._buf.extend(chunk)


class StdinCommandHandler:
    """Async reader that dispatches JSON commands received on stdin."""

    def __init__(self, log: Any) -> None:
        self._log = log
        self._handlers: dict[str, Callable[..., Any]] = {}
        self._should_stop = False
        # Duplicate of stdin owned by the thread reader (see run_in_thread) and
        # the wake pipe that unblocks its pending read on stop.
        self._thread_fd: int | None = None
        self._wake_w: int | None = None
        self._thread_lock = threading.Lock()
        self.register(STOP_COMMAND, self._request_shutdown)

    # ── public API ────────────────────────────────────────────────────

    def stop(self) -> None:
        """Signal the run loop to exit after the current handler returns."""
        self._should_stop = True

    def _request_shutdown(self, **_kw: object) -> None:
        """``STOP``: shut the whole client down the way ``SIGINT``/``SIGTERM`` do.

        Raises ``KeyboardInterrupt`` in the main thread (the path every mode
        already handles: stop the servers, flush the logs). It is the only
        graceful stop available on Windows, where the parent cannot deliver a
        console control event to this process.
        """
        self._log.info("Stop requested on stdin")
        self._should_stop = True
        _thread.interrupt_main()

    def register(self, cmd: str, handler: Callable[..., Any]) -> None:
        """Register *handler* for *cmd*.

        The handler is called with all JSON fields **except** ``cmd``
        as keyword arguments.  It may be a regular function or a
        coroutine.
        """
        self._handlers[cmd] = handler

    # ── line contract (shared by both readers) ────────────────────────

    def _parse(self, line: bytes) -> tuple[str, dict] | None:
        """Decode and validate one command line; ``None`` when it is unusable."""
        text = line.decode("utf-8", errors="replace").strip()
        if not text:
            return None
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            self._log.warning(f"Invalid JSON on stdin: {exc}")
            return None
        if not isinstance(data, dict):
            self._log.warning("stdin command must be a JSON object")
            return None
        cmd = data.pop("cmd", None)
        if cmd is None:
            self._log.warning("stdin command missing 'cmd' field")
            return None
        return str(cmd), data

    def _resolve(self, line: bytes) -> tuple[str, dict, Callable[..., Any]] | None:
        """Parse a line and look up its handler; ``None`` when not dispatchable."""
        parsed = self._parse(line)
        if parsed is None:
            return None
        cmd, data = parsed
        handler = self._handlers.get(cmd)
        if handler is None:
            self._log.warning(f"Unknown stdin command: {cmd}")
            return None
        return cmd, data, handler

    async def _handle_line(self, line: bytes) -> None:
        """Parse one command line and run its handler on the current loop."""
        resolved = self._resolve(line)
        if resolved is None:
            return
        cmd, data, handler = resolved
        try:
            if inspect.iscoroutinefunction(handler):
                await handler(**data)
            else:
                handler(**data)
        except Exception as exc:
            self._log.error(f"stdin command '{cmd}' failed: {exc}")

    def _pump_stdin_lines(self, dup_fd: int, wake_r: int, stop: threading.Event) -> None:
        """Read newline-framed commands until stop/EOF and dispatch each line."""
        buf = bytearray()
        while not stop.is_set():
            try:
                ready, _, _ = select.select([dup_fd, wake_r], [], [])
            except (OSError, ValueError):
                break  # a descriptor was closed under us
            if wake_r in ready:
                break  # stop_thread
            try:
                chunk = os.read(dup_fd, _BoundedLineReader._READ_CHUNK)
            except OSError:
                break  # stdin closed by the parent
            if not chunk:
                break  # EOF: the parent process closed the pipe
            buf.extend(chunk)
            while True:
                newline = buf.find(b"\n")
                if newline == -1:
                    if len(buf) > _MAX_STDIN_LINE_BYTES:
                        buf.clear()  # drop an over-cap line, keep reading
                    break
                line = bytes(buf[: newline + 1])
                del buf[: newline + 1]
                if len(line) > _MAX_STDIN_LINE_BYTES:
                    continue
                self._dispatch_in_thread(line)

    def run_in_thread(self, stop: threading.Event) -> None:
        """Blocking reader for callers that have no event loop.

        The p2p serving role runs outside any asyncio loop for most of its life,
        so it needs the same command channel as the slave paths. The loop waits on
        stdin **and** on a wake pipe, because closing stdin does not interrupt a
        pending ``os.read`` (the syscall keeps the open file description alive):
        :meth:`stop_thread` writes a byte to the wake pipe instead. Without it,
        ``_MasterChannel.stop`` always burned its whole 5 s join timeout — the same
        budget the desktop allows between ``SIGTERM`` and ``SIGKILL``.
        """
        try:
            dup_fd = os.dup(0)
        except OSError as exc:
            self._log.debug(f"stdin command reader unavailable: {exc}")
            return
        # Same fd-type guard as ``run``: epoll cannot register /dev/null or a
        # regular file, and the channel contract is a parent pipe or a terminal.
        if not _is_command_pipe(dup_fd):
            self._log.debug("stdin command reader unavailable: stdin is not a pipe or terminal")
            os.close(dup_fd)
            return
        if _IS_WINDOWS:
            self._run_blocking_thread(dup_fd, stop)
            return
        wake_r, wake_w = os.pipe()
        os.set_blocking(wake_w, False)
        with self._thread_lock:
            if self._thread_fd is not None:
                for fd in (dup_fd, wake_r, wake_w):
                    os.close(fd)
                raise RuntimeError("a stdin thread reader is already active")
            self._thread_fd = dup_fd
            self._wake_w = wake_w
        self._log.debug("stdin command reader started (thread)")
        try:
            self._pump_stdin_lines(dup_fd, wake_r, stop)
        finally:
            with self._thread_lock:
                self._thread_fd = None
                self._wake_w = None
                # Closed under the lock: a concurrent ``stop_thread`` writes to
                # the pipe from inside it, so the byte can never reach a
                # descriptor number the process has already reused.
                for fd in (wake_r, wake_w):
                    with contextlib.suppress(OSError):
                        os.close(fd)
            with contextlib.suppress(OSError):
                os.close(dup_fd)
            self._log.debug("stdin command reader stopped")

    def _run_blocking_thread(self, dup_fd: int, stop: threading.Event) -> None:
        """Windows thread reader: block on stdin until EOF.

        ``select`` cannot wait on a Windows pipe, so the loop blocks on the read
        and ends at EOF (the parent closes stdin when it stops the run). There is
        no wake pipe, so ``stop_thread`` is a no-op here; the caller ends the
        read by closing the process.
        """
        with self._thread_lock:
            if self._thread_fd is not None:
                os.close(dup_fd)
                raise RuntimeError("a stdin thread reader is already active")
            self._thread_fd = dup_fd
            self._wake_w = None
        reader = _BoundedLineReader()
        self._log.debug("stdin command reader started (thread)")
        try:
            while not stop.is_set():
                try:
                    line = reader.readline_blocking(dup_fd, _MAX_STDIN_LINE_BYTES)
                except OSError:
                    break
                if not line:  # EOF: the parent closed the pipe
                    break
                self._dispatch_in_thread(line)
        finally:
            with self._thread_lock:
                self._thread_fd = None
                self._wake_w = None
            with contextlib.suppress(OSError):
                os.close(dup_fd)
            self._log.debug("stdin command reader stopped")

    def stop_thread(self) -> None:
        """Unblock :meth:`run_in_thread` through its wake pipe."""
        with self._thread_lock:
            wake_w = self._wake_w
            if wake_w is None:
                return
            with contextlib.suppress(OSError):
                os.write(wake_w, b"\0")

    def _dispatch_in_thread(self, line: bytes) -> None:
        resolved = self._resolve(line)
        if resolved is None:
            return
        cmd, data, handler = resolved
        try:
            if inspect.iscoroutinefunction(handler):
                # No loop on this thread: drive the coroutine to completion.
                asyncio.run(handler(**data))
            else:
                handler(**data)
        except Exception as exc:
            self._log.error(f"stdin command '{cmd}' failed: {exc}")

    async def run(self) -> None:
        """Read lines from stdin and dispatch commands until EOF."""
        if _IS_WINDOWS:
            try:
                dup_fd = os.dup(0)
            except OSError as exc:
                self._log.debug(f"stdin command reader unavailable: {exc}")
                return
            await self._run_blocking_reader(dup_fd)
            return
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(reader)

        # connect_read_pipe needs a raw binary file object.
        # Open a *duplicate* of fd 0 so we don't interfere with
        # Python's own sys.stdin wrapper.
        try:
            dup_fd = os.dup(0)
            pipe = os.fdopen(dup_fd, "rb", 0)
        except OSError as exc:
            self._log.debug(f"stdin command reader unavailable: {exc}")
            return

        # epoll cannot register every file type: /dev/null (a character device
        # without a poll handler) and regular files fail with EPERM. Since
        # Python 3.14 the pipe transport no longer swallows that failure, so
        # it would surface as an unhandled loop callback error and leave the
        # transport half-broken. The stdin channel contract is a parent
        # process pipe (desktop GUI) or an interactive terminal, so skip the
        # reader up front when stdin is anything else (e.g. /dev/null under a
        # service manager or a test launcher).
        if not _is_command_pipe(dup_fd):
            self._log.debug("stdin command reader unavailable: stdin is not a pipe or terminal")
            pipe.close()
            return

        try:
            await loop.connect_read_pipe(lambda: protocol, pipe)
        except (OSError, ValueError) as exc:
            self._log.debug(f"stdin command reader unavailable: {exc}")
            pipe.close()
            return

        self._log.debug("stdin command reader started")

        line_reader = _BoundedLineReader()

        while True:
            try:
                line = await line_reader.readline(reader, _MAX_STDIN_LINE_BYTES)
                if not line:  # EOF
                    break
                await self._handle_line(line)
                if self._should_stop:
                    break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._log.error(f"stdin reader error: {exc}")
                break

        self._log.debug("stdin command reader stopped")

    async def _run_blocking_reader(self, fd: int) -> None:
        """Windows stdin reader: a blocking thread hands each line to the loop.

        Proactor ``connect_read_pipe`` needs an *overlapped* pipe, but a parent's
        standard-input pipe is synchronous, so the first ``ReadFile(OVERLAPPED)``
        fails with ERROR_INVALID_PARAMETER (87). A blocking ``os.read`` works with
        any pipe; the thread ends on EOF (the parent closes stdin) and is left to
        the process exit if the loop shuts down first. Takes ownership of *fd*.
        """
        loop = asyncio.get_running_loop()
        try:
            readable = _is_command_pipe(fd)
        except OSError as exc:
            self._log.debug(f"stdin command reader unavailable: {exc}")
            with contextlib.suppress(OSError):
                os.close(fd)
            return
        if not readable:
            self._log.debug("stdin command reader unavailable: stdin is not a pipe or terminal")
            with contextlib.suppress(OSError):
                os.close(fd)
            return

        queue: asyncio.Queue[bytes | None] = asyncio.Queue()

        def _pump() -> None:
            reader = _BoundedLineReader()
            try:
                while not self._should_stop:
                    line = reader.readline_blocking(fd, _MAX_STDIN_LINE_BYTES)
                    if not line:  # EOF
                        break
                    with contextlib.suppress(RuntimeError):
                        loop.call_soon_threadsafe(queue.put_nowait, line)
            except OSError:
                pass
            finally:
                with contextlib.suppress(OSError):
                    os.close(fd)
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(queue.put_nowait, None)

        threading.Thread(target=_pump, name="hsync-stdin", daemon=True).start()
        self._log.debug("stdin command reader started")
        while True:
            line = await queue.get()
            if line is None:  # the pump ended (EOF or closed descriptor)
                break
            await self._handle_line(line)
            if self._should_stop:
                break
        self._log.debug("stdin command reader stopped")
