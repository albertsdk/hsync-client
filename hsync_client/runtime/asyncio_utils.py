# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Small asyncio interop helpers shared by the client's sync/async seams.

Two situations need care:

* A synchronous caller (the rendezvous client, called from ``stop()``) must run
  a coroutine on a *private* loop. ``asyncio.run`` refuses to do that when a loop
  is already running in this thread, and it refuses **before** awaiting, leaking
  the coroutine as "never awaited". :func:`run_on_fresh_loop` closes it and
  raises a typed error instead.
* A stop signal (``SIGTERM`` -> ``KeyboardInterrupt``) can interrupt the loop
  while ``asyncio.Runner`` is tearing it down, which surfaces as one of the
  loop-state ``RuntimeError`` messages below. Those are not programming errors:
  they are the tail of an interrupted shutdown, and the caller must treat them
  as a clean stop rather than a crash.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Coroutine
from typing import Any, Protocol

from loguru import logger as log

__all__ = [
    "TEARDOWN_LOOP_ERRORS",
    "is_event_loop_teardown_error",
    "join_async_thread",
    "run_loop_thread",
    "run_on_fresh_loop",
    "signal_thread_stop",
    "sleep_or_stop",
]

# The ``RuntimeError`` messages asyncio raises when the loop is interrupted or
# already owned. Matched by text because the exception type is generic.
TEARDOWN_LOOP_ERRORS = (
    "This event loop is already running",
    "Cannot close a running event loop",
    "asyncio.run() cannot be called from a running event loop",
)


def is_event_loop_teardown_error(exc: BaseException) -> bool:
    """True when *exc* is the loop-state error of an interrupted shutdown."""
    if not isinstance(exc, RuntimeError):
        return False
    message = str(exc)
    return any(marker in message for marker in TEARDOWN_LOOP_ERRORS)


def run_on_fresh_loop[T](coro: Coroutine[Any, Any, T]) -> T:
    """Drive *coro* to completion on a private loop, or fail fast and clean.

    When another loop already runs in this thread the coroutine is closed (so it
    is never left un-awaited) and a :class:`RuntimeError` carrying the asyncio
    wording is raised, which the callers translate to their own error type.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    coro.close()
    raise RuntimeError("asyncio.run() cannot be called from a running event loop")


def signal_thread_stop(loop: asyncio.AbstractEventLoop | None, stop: asyncio.Event | None) -> None:
    """Ask a private loop to set *stop*, tolerating an already-closed loop.

    Callable from another thread; a closed loop is a no-op and a stop racing
    with teardown is swallowed.
    """
    if loop is not None and stop is not None and not loop.is_closed():
        try:
            loop.call_soon_threadsafe(stop.set)
        except RuntimeError:
            pass


def join_async_thread(
    loop: asyncio.AbstractEventLoop | None,
    stop: asyncio.Event | None,
    thread: threading.Thread | None,
    *,
    timeout: float = 5.0,
) -> bool:
    """Signal *stop* and join *thread*; False when the thread is still alive.

    The caller keeps its own references: a thread that outlasts the join is
    retried by a later stop/close instead of being orphaned silently.
    """
    signal_thread_stop(loop, stop)
    if thread is not None and thread.is_alive():
        thread.join(timeout=timeout)
    return thread is None or not thread.is_alive()


class AsyncLoopOwner(Protocol):
    """A background owner of one private loop and its stop signal."""

    _loop: asyncio.AbstractEventLoop | None
    _stop: asyncio.Event | None
    _ready: threading.Event

    async def _run(self) -> None: ...


def run_loop_thread(
    owner: AsyncLoopOwner,
    *,
    log_label: str,
    stop_early: Callable[[], bool] | None = None,
) -> None:
    """Run *owner._run* on a private loop, then publish readiness.

    The loop and stop event are installed on *owner* before ``_run`` starts, so
    a concurrent ``stop()`` can signal them. ``stop_early`` is checked once after
    installation: a stop that raced the thread creation sets the event instead
    of binding a listener nobody will close. *log_label* prefixes the debug line
    on a non-clean stop.
    """
    loop = asyncio.new_event_loop()
    stop = asyncio.Event()
    owner._loop = loop
    owner._stop = stop
    try:
        if stop_early is not None and stop_early():
            stop.set()
        loop.run_until_complete(owner._run())
    except BaseException as exc:  # reported through the log
        log.debug(f"{log_label}: {exc}")
    finally:
        owner._ready.set()
        try:
            loop.run_until_complete(_cancel_remaining_tasks())
        finally:
            loop.close()


# Longest a cancelled task may take to release what it holds.
_TASK_CLEANUP_TIMEOUT_S = 2.0


async def _cancel_remaining_tasks() -> None:
    """Let every task of the running loop end before the loop is closed.

    A task dropped with its loop never runs its ``finally``: the sockets it
    bridges would stay open until they are garbage-collected.
    """
    tasks = asyncio.all_tasks() - {asyncio.current_task()}
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.wait(tasks, timeout=_TASK_CLEANUP_TIMEOUT_S)
    # Transports close their socket on the next loop iteration.
    await asyncio.sleep(0)


async def sleep_or_stop(stop: asyncio.Event | None, seconds: float) -> None:
    """Sleep for *seconds*, waking early when *stop* is set.

    A missing stop event degrades to a plain sleep, which keeps the tunnel
    repair loops usable from tests and from a not-yet-started session.
    """
    if stop is None:
        await asyncio.sleep(seconds)
        return
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass
