# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Send large files while an application is still writing them (ADR-0070).

The watcher reports the files being written (:meth:`EarlyTransfers.observe`). One
that keeps growing gets a session on the receiver and a thread that streams its
finished blocks. The ordinary upload triggers then complete the session instead of
starting a second transfer: :meth:`~EarlyTransfers.complete` corrects the blocks
that changed and sends the tail, :meth:`~EarlyTransfers.commit` publishes. Every
failure ends the session and leaves the file to the ordinary upload.

On the p2p master there is nobody to upload to: a *local* session only lets the
other devices read the finished blocks from the file itself (ADR-0071), until
:meth:`~EarlyTransfers.publish_local` ends it when the watcher announces the file.

Consumers: ``hsync_client.transfer.upload`` (completion) and the watcher handlers
``hsync_client.sync.file_event_handler`` and ``hsync_client.p2p.ws.handlers``.
"""

from __future__ import annotations

import os
import stat as stat_module
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from hashlib import sha256
from time import monotonic, sleep
from typing import TYPE_CHECKING, Any

import zstandard as zstd
from hsync_common.compression import compression_level, should_compress
from hsync_common.fs import file_signature, open_regular
from hsync_common.models.file import File, is_hidden_file
from hsync_common.models.tombstone import relpath_in_bucket
from hsync_common.protocol.rest import REST_FILES_STREAMS_SUFFIX
from hsync_common.protocol.stream_sessions import (
    STREAM_BLOCK_SIZE,
    STREAM_LEASE_S,
    STREAM_MAX_WRITE_BYTES,
)
from hsync_common.stream_reads import StreamReads
from loguru import logger as log
from requests.exceptions import RequestException

from hsync_client.config.constants import FILE_STABILITY_INTERVAL_DEFAULT
from hsync_client.config.model import CONFIG
from hsync_client.state.sync_state import get_base_hash
from hsync_client.sync.temporary import temporary_active
from hsync_client.telemetry.progress import ProgressReporter, emit_failed_transfer
from hsync_client.utils import http
from hsync_client.utils.throttle import get_throttle_delay

if TYPE_CHECKING:
    from requests import Response

__all__ = ["EarlyTransfers", "SourceChangedError", "early_transfers"]

# Sessions run beside the ordinary uploads, so a recording that lasts hours does
# not hold a slot they need.
MAX_SESSIONS = 2
POLL_INTERVAL_S = 1.0
CANDIDATE_IDLE_S = 60.0
# How long a writer may pause before the session is given up.
MAX_IDLE_S = 30 * 60.0
# How long the watcher may take to report a rename or a deletion.
MISSING_GRACE_S = 10.0
MAX_REOPENS = 3
RETRY_DELAY_S = 5.0
# Front-ends then show the bytes without a percentage; 0 would let them fall back
# to the size the row had when it was scanned.
_UNKNOWN_TOTAL = -1
# Rewritten at random offsets: what was sent rarely stays valid.
RANDOM_WRITE_SUFFIXES = frozenset(
    [
        ".accdb",
        ".db",
        ".db3",
        ".fdb",
        ".hdd",
        ".ibd",
        ".ldf",
        ".mdb",
        ".mdf",
        ".ost",
        ".pst",
        ".qcow",
        ".qcow2",
        ".sqlite",
        ".sqlite3",
        ".vdi",
        ".vhd",
        ".vhdx",
        ".vmdk",
    ]
)

# Called with True once the file is stable, with False when the session failed and
# the ordinary upload must take over.
Resume = Callable[[bool], None]


class SourceChangedError(Exception):
    """The file changed while its session was being completed."""


class _Abort(Exception):
    """The session cannot continue; the ordinary upload handles the file."""


class _Lost(Exception):
    """The receiver no longer knows the session."""


class _Defer(Exception):
    """The receiver is busy or unreachable: repeat the request later."""

    def __init__(self, reason: str, delay: float) -> None:
        super().__init__(reason)
        self.delay = delay


@dataclass
class _Candidate:
    """A file being written that has no session yet."""

    size: int = -1
    grew: bool = False
    active: float = field(default_factory=monotonic)
    resume: Resume | None = None


@dataclass(eq=False)
class _Session:
    """One file streamed to the receiver; ``lock`` serializes its requests."""

    path: str
    transfer_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    url: str = ""
    # A local session: where the other devices read the file, and under which id.
    reads: StreamReads | None = None
    read_id: str = ""
    lease_s: float = STREAM_LEASE_S
    # SHA-256 of every whole block as it was sent.
    digests: list[bytes] = field(default_factory=list)
    # Finished bytes a local session has announced.
    ready: int = 0
    signature: Any = None
    changed: float = field(default_factory=monotonic)
    last_ok: float = field(default_factory=monotonic)
    not_before: float = 0.0
    # Since when the file is not at ``path``; 0 while it is.
    missing: float = 0.0
    reopens: int = 0
    # The digest of the closed file, when the watcher has just computed it.
    rehash: tuple[Any, tuple[File, list[bytes]]] | None = None
    resume: Resume | None = None
    finishing: bool = False
    cancelled: str = ""
    lock: threading.Lock = field(default_factory=threading.Lock)
    wake: threading.Event = field(default_factory=threading.Event)

    @property
    def sent(self) -> int:
        return len(self.digests) * STREAM_BLOCK_SIZE


def _key(path: str) -> str:
    bucket = str(CONFIG.get("LOCAL_BUCKET") or "")
    return os.path.normpath(os.path.join(bucket, path))


def _wire_path(path: str) -> str:
    relpath = relpath_in_bucket(path, str(CONFIG["LOCAL_BUCKET"])) or ""
    return relpath.replace(os.sep, "/").lstrip("/")


def _streams_url() -> str:
    return http.bucket_uri(CONFIG, REST_FILES_STREAMS_SUFFIX.lstrip("/"))


def _call(session: _Session, verb: Callable[..., Response], url: str, **kwargs: Any) -> Response:
    """Send one session request and sort its failures into the three outcomes."""
    params = {"cid": CONFIG["CID"]} | kwargs.pop("params", {})
    kwargs.setdefault("timeout", http.http_connect_timeout())
    try:
        response = verb(
            url,
            params=params,
            headers=http.request_headers(),
            verify=http.get_ssl_verify(),
            **kwargs,
        )
    except RequestException as exc:
        if monotonic() - session.last_ok > session.lease_s:
            raise _Lost(str(exc)) from exc
        raise _Defer(str(exc), RETRY_DELAY_S) from exc
    status = response.status_code
    if status in (200, 201):
        session.last_ok = monotonic()
        return response
    if status == 404:
        raise _Lost("the receiver does not know the session")
    retry_after = http.parse_retry_after(response.headers.get("Retry-After"))
    if (status >= 500 and status != 507) or status == 429 or (status == 409 and retry_after):
        if monotonic() - session.last_ok > session.lease_s:
            raise _Lost(f"the receiver keeps answering HTTP {status}")
        raise _Defer(f"HTTP {status}", retry_after or RETRY_DELAY_S)
    raise _Abort(f"the receiver answered HTTP {status}: {(response.text or '')[:200]}")


class EarlyTransfers:
    """The candidates and the open sessions of this device."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, _Session] = {}
        self._candidates: dict[str, _Candidate] = {}
        # Files left to the ordinary upload until it runs, and the activity rows
        # their sessions already created.
        self._declined: set[str] = set()
        self._rows: dict[str, str] = {}
        self._unsupported_url = ""
        self._poller: threading.Thread | None = None
        # Set while this device is the serving p2p master.
        self._reads: StreamReads | None = None

    def serve_local(self, reads: StreamReads | None) -> None:
        """Open local sessions on *reads* from now on, or stop (``None``)."""
        self.reset("this device changed role")
        self._reads = reads

    # ----- watcher side: none of these blocks -----

    def observe(self, path: str) -> None:
        """Note that *path* is being written."""
        if not CONFIG.get("EARLY_TRANSFER_ENABLED") or CONFIG.get("SYNC_DIRECTION") == (
            "download-only"
        ):
            return
        key = _key(path)
        with self._lock:
            if key in self._sessions or key in self._declined:
                return
            candidate = self._candidates.setdefault(key, _Candidate())
            candidate.active = monotonic()
            if self._poller is None:
                self._poller = threading.Thread(
                    target=self._poll, name="hsync-early-poll", daemon=True
                )
                self._poller.start()

    def owns(self, path: str | None) -> bool:
        """Whether a session is streaming *path*."""
        if not path or not self._sessions:
            return False
        with self._lock:
            session = self._sessions.get(_key(path))
            return session is not None and not session.finishing

    def defer(self, path: str, resume: Resume) -> bool:
        """Let the session of *path* handle an upload trigger of a file still changing.

        *resume* runs once the file is stable, or as soon as the session fails.
        On the serving master a file that may still get a session waits too:
        without close events its first write is a trigger, and announcing the
        partial file would make it a known one, which never gets a session.
        ``False`` when the caller must go on.
        """
        key = _key(path)
        waits = self._reads is not None and key in self._candidates and not self._ineligible(key)
        with self._lock:
            session = self._sessions.get(key)
            if session is not None and not session.finishing:
                session.resume = resume
                session.wake.set()
                return True
            candidate = self._candidates.get(key)
            if not waits or candidate is None:
                return False
            candidate.resume = resume
        return True

    def note_closed(self, path: str) -> None:
        """Hash the closed file once for both the watcher and the session.

        Fills the digest cache, so the caller's ``File.get`` reads nothing again.
        """
        with self._lock:
            session = self._sessions.get(_key(path)) if self._sessions else None
        if session is None:
            return
        signature = file_signature(path)
        result = File.get_with_blocks(path, STREAM_BLOCK_SIZE)
        if result is not None:
            session.rehash = (signature, result)

    def moved(
        self, src: str, dst: str, *, is_directory: bool, resume: Callable[[str], Resume]
    ) -> bool:
        """Follow a local rename; ``True`` when the peer must not be told of it.

        The receiver does not have the file yet, and the commit names its final
        path. A directory rename is still sent, for the other files in it. *resume*
        makes the callback of :meth:`defer` for the path a file has now.
        """
        if not self._sessions and not self._candidates:
            return False
        src_key, dst_key = _key(src), _key(dst)
        if is_directory:
            with self._lock:
                for key, session in list(self._sessions.items()):
                    if key.startswith(src_key + os.sep) and not session.finishing:
                        self._rekey_locked(session, dst_key + key[len(src_key) :])
                        if session.resume is not None:
                            session.resume = resume(session.path)
                for key in [k for k in self._candidates if k.startswith(src_key + os.sep)]:
                    self._rekey_candidate_locked(key, dst_key + key[len(src_key) :], resume)
            return False
        if is_hidden_file(dst):
            self.deleted(src, is_directory=False)
            return False
        with self._lock:
            self._rekey_candidate_locked(src_key, dst_key, resume)
            found = self._sessions.get(src_key)
            if found is None or found.finishing:
                return False
            self._rekey_locked(found, dst_key)
            found.rehash = None
            if found.reads is None:
                found.resume = resume(dst_key)
        found.wake.set()
        # A device without the option may have the partial file from a listing of
        # this master, so the rename is announced as usual.
        return found.reads is None

    def _rekey_locked(self, session: _Session, key: str) -> None:
        """Move *session* to *key*, ending the one of the file it replaces."""
        del self._sessions[session.path]
        replaced = self._sessions.pop(key, None)
        if replaced is not None:
            replaced.cancelled = "the file was replaced"
            replaced.wake.set()
        session.path = key
        self._sessions[key] = session

    def _rekey_candidate_locked(self, src: str, dst: str, resume: Callable[[str], Resume]) -> None:
        candidate = self._candidates.pop(src, None)
        if candidate is None:
            return
        if candidate.resume is not None:
            candidate.resume = resume(dst)
        self._candidates[dst] = candidate

    def deleted(self, path: str, *, is_directory: bool) -> None:
        """Discard what belongs to a deleted file or directory."""
        key = _key(path)

        def covered(other: str) -> bool:
            return other == key or (is_directory and other.startswith(key + os.sep))

        with self._lock:
            for other in [k for k in self._candidates if covered(k)]:
                del self._candidates[other]
            self._declined = {k for k in self._declined if not covered(k)}
            rows = [(k, self._rows.pop(k)) for k in list(self._rows) if covered(k)]
            ended = [self._sessions.pop(k) for k in list(self._sessions) if covered(k)]
        for other, transfer_id in rows:
            emit_failed_transfer("upload", other, "the file was deleted", transfer_id=transfer_id)
        for session in ended:
            session.cancelled = "the file was deleted"
            session.wake.set()

    def reset(self, reason: str = "this device stopped sending") -> None:
        """End every session (role change, shutdown, tests)."""
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
            self._candidates.clear()
            self._declined.clear()
            self._rows.clear()
        for session in sessions:
            session.cancelled = reason
            session.wake.set()

    # ----- upload side -----

    def take_transfer_id(self, path: str) -> str | None:
        """The activity row an upload of *path* continues, if a session made one."""
        key = _key(path)
        with self._lock:
            self._declined.discard(key)
            session = self._sessions.get(key)
            return self._rows.pop(key, None) or (session.transfer_id if session else None)

    def complete(self, file: File) -> _Session | None:
        """Bring the staged copy in line with the finished *file*.

        Returns the session to commit, or ``None`` when the ordinary upload must
        send the file. The metadata of *file* is refreshed from the bytes sent.

        Raises:
            SourceChangedError: The file is being written again.
        """
        key = _key(file.filepath)
        with self._lock:
            session = self._sessions.get(key) if self._sessions else None
            if session is None:
                return None
            session.finishing = True
        session.wake.set()
        with session.lock:
            with self._lock:
                owned = self._sessions.get(key) is session
                if owned:
                    del self._sessions[key]
            if not owned:
                if session.cancelled:
                    self._discard(session)
                return None
            try:
                if not session.url or not session.url.startswith(_streams_url()):
                    raise _Abort("the receiver changed")
                self._correct(session, file)
            except SourceChangedError:
                self._discard(session)
                raise
            except (_Abort, _Lost, _Defer, OSError) as exc:
                log.info(f'Early transfer of "{file.filepath}" not usable, sending it again: {exc}')
                self._discard(session)
                return None
            return session

    def commit(
        self, session: _Session, file: File, version: tuple[str, str, int]
    ) -> Response | None:
        """Publish a completed session; ``None`` when the ordinary upload must run."""
        vclock, version_id, corrected_mtime = version
        body = {
            "path": _wire_path(session.path),
            "size": file.size or 0,
            "sha256sum": file.sha256sum,
            "mtime": int(file.mtime or 0),
            "permissions": file.permissions or "644",
            "vclock": vclock,
            "version_id": version_id,
            "corrected_mtime": corrected_mtime,
        }
        try:
            return self._persist(
                session,
                lambda: _call(
                    session,
                    http.http_post,
                    f"{session.url}/commit",
                    json=body,
                    timeout=http.upload_timeout(file.size or 0),
                ),
            )
        except (_Abort, _Lost, _Defer) as exc:
            log.info(f'Early transfer of "{file.filepath}" not published, sending it again: {exc}')
            return None

    # ----- growth detection -----

    def _poll(self) -> None:
        while True:
            sleep(POLL_INTERVAL_S)
            with self._lock:
                if not self._candidates:
                    self._poller = None
                    return
                candidates = list(self._candidates.items())
            for path, candidate in candidates:
                try:
                    self._examine(path, candidate)
                except Exception as exc:
                    log.debug(f'Early transfer check of "{path}" failed: {exc}')
                    self._decline(path)

    def _examine(self, path: str, candidate: _Candidate) -> None:
        """Open a session for a candidate that qualifies, or drop it."""
        now = monotonic()
        try:
            status = os.lstat(path)
        except OSError:
            status = None
        if status is None or not stat_module.S_ISREG(status.st_mode) or is_hidden_file(path):
            with self._lock:
                self._candidates.pop(path, None)
            return
        if status.st_size > candidate.size >= 0:
            candidate.grew = True
            candidate.active = now
        candidate.size = status.st_size
        stable_after = CONFIG.get("STABILITY_DELAY", FILE_STABILITY_INTERVAL_DEFAULT)
        idle = now - candidate.active
        if candidate.resume and idle >= min(stable_after, CANDIDATE_IDLE_S):
            with self._lock:
                settled, candidate.resume = candidate.resume, None
            if settled is not None:
                settled(True)
            return
        if idle > CANDIDATE_IDLE_S:
            with self._lock:
                self._candidates.pop(path, None)
            return
        minimum = max(int(CONFIG.get("EARLY_TRANSFER_MIN_SIZE") or 0), 2 * STREAM_BLOCK_SIZE)
        if not candidate.grew or status.st_size < minimum:
            return
        reads = self._reads
        if reads is None and not CONFIG.get("SERVER_EARLY_TRANSFER_ENABLED"):
            self._log_unsupported()
            return
        reason = self._ineligible(path)
        if reason:
            log.info(f'"{path}" is sent once its writing has finished: {reason}')
            self._decline(path)
            return
        with self._lock:
            if len(self._sessions) >= MAX_SESSIONS or path not in self._candidates:
                return
            del self._candidates[path]
            session = _Session(path, reads=reads, resume=candidate.resume)
            self._sessions[path] = session
        threading.Thread(
            target=self._run, args=(session,), name="hsync-early-transfer", daemon=True
        ).start()

    @staticmethod
    def _ineligible(path: str) -> str:
        if temporary_active():
            return "temporary shares do not support early transfer"
        if CONFIG.get("P2P_MODE") and not CONFIG.get("P2P_KEY"):
            return "early transfer needs a p2p key"
        if os.path.splitext(path)[1].lower() in RANDOM_WRITE_SUFFIXES:
            return "this format is rewritten in place"
        if get_base_hash(path):
            return "it is a new version of a file already synchronized"
        return ""

    def _log_unsupported(self) -> None:
        """Say once per receiver that it cannot take early transfers."""
        url = _streams_url()
        if url != self._unsupported_url:
            self._unsupported_url = url
            log.info("Early transfer is enabled but the connected master or server lacks it")

    def _decline(self, path: str) -> None:
        with self._lock:
            candidate = self._candidates.pop(path, None)
            self._declined.add(path)
        if candidate is not None and candidate.resume is not None:
            candidate.resume(False)

    # ----- streaming -----

    def _run(self, session: _Session) -> None:
        while True:
            settled: Resume | None = None
            with session.lock:
                if session.finishing:
                    return None
                if session.cancelled:
                    self._discard(session)
                    if session.digests:
                        emit_failed_transfer(
                            "upload",
                            session.path,
                            session.cancelled,
                            transfer_id=session.transfer_id,
                        )
                    return None
                try:
                    delay = self._step(session)
                    session.missing = 0.0
                except FileNotFoundError as exc:
                    # Renamed or deleted: the watcher tells which in a moment.
                    session.missing = session.missing or monotonic()
                    if monotonic() - session.missing > MISSING_GRACE_S:
                        return self._abort(session, str(exc))
                    delay = POLL_INTERVAL_S
                except _Defer as exc:
                    delay = exc.delay
                    session.not_before = monotonic() + delay
                except _Lost as exc:
                    delay = 0.0
                    session.reopens += 1
                    if session.reopens > MAX_REOPENS:
                        return self._abort(session, str(exc))
                    log.debug(f'Restarting the early transfer of "{session.path}": {exc}')
                    session.url = ""
                    session.digests.clear()
                    session.last_ok = monotonic()
                except Exception as exc:
                    return self._abort(session, str(exc))
                stable_after = CONFIG.get("STABILITY_DELAY", FILE_STABILITY_INTERVAL_DEFAULT)
                if (
                    session.resume
                    and not session.missing
                    and monotonic() - session.changed >= stable_after
                ):
                    settled, session.resume = session.resume, None
            if settled is not None:
                settled(True)
            session.wake.wait(delay)
            session.wake.clear()

    def _step(self, session: _Session) -> float:
        """Send at most one body; return how long to wait before the next step."""
        now = monotonic()
        if now < session.not_before:
            return session.not_before - now
        if session.reads is not None:
            return self._step_local(session, session.reads)
        if not session.url:
            self._open(session)
        elif not session.url.startswith(_streams_url()):
            raise _Lost("the receiver changed")
        ready = self._finished_bytes(session) - session.sent
        if ready > 0:
            limited = bool(CONFIG.get("MAX_BANDWIDTH_UPLOAD"))
            length = min(ready, STREAM_BLOCK_SIZE if limited else STREAM_MAX_WRITE_BYTES)
            data = self._read(session.path, session.sent, length)
            pause = self._send(session, session.sent, data)
            session.digests += [
                sha256(data[start : start + STREAM_BLOCK_SIZE]).digest()
                for start in range(0, length, STREAM_BLOCK_SIZE)
            ]
            self._report(session, _UNKNOWN_TOTAL, session.sent)
            return pause
        if now - session.last_ok > session.lease_s / 3:
            _call(session, http.http_get, session.url)
        return POLL_INTERVAL_S

    @staticmethod
    def _finished_bytes(session: _Session) -> int:
        """Length of the blocks the writer has probably finished.

        The last whole block may still be rewritten by a buffered writer.
        """
        status = os.lstat(session.path)
        if not stat_module.S_ISREG(status.st_mode):
            raise _Abort("the file was replaced by something else")
        size = status.st_size
        if size < session.sent:
            raise _Abort("the file shrank")
        signature = file_signature(session.path)
        if signature != session.signature:
            session.signature = signature
            session.changed = monotonic()
        elif monotonic() - session.changed > MAX_IDLE_S:
            raise _Abort("the writer has been idle for too long")
        return max(0, size // STREAM_BLOCK_SIZE - 1) * STREAM_BLOCK_SIZE

    def _step_local(self, session: _Session, reads: StreamReads) -> float:
        """Tell the readers how much of a file of this master they can copy."""
        ready = self._finished_bytes(session)
        if ready < session.ready:
            raise _Abort("the file shrank")
        session.ready = ready
        if not session.read_id:
            session.read_id = reads.open(
                bucket=str(CONFIG["LOCAL_BUCKET"]),
                path=_wire_path(session.path),
                origin=str(CONFIG["CID"]),
                source=session.path,
                available=ready,
            )
            log.info(f'Sharing "{session.path}" while it is still being written')
        reads.move(session.read_id, path=_wire_path(session.path), source=session.path)
        reads.advance(session.read_id, ready)
        return POLL_INTERVAL_S

    def publish_local(self, file: File, path: str) -> None:
        """End the local session of *path*, which the caller announces next."""
        key = _key(path)
        with self._lock:
            self._declined.discard(key)
            candidate = self._candidates.get(key)
            if candidate is not None:
                candidate.resume = None
            session = self._sessions.get(key) if self._sessions else None
            if session is None or session.reads is None:
                return
            session.finishing = True
        session.wake.set()
        with session.lock, session.reads.kept_alive(session.read_id or None):
            with self._lock:
                if self._sessions.get(key) is session:
                    del self._sessions[key]
            if not session.read_id:
                return
            if session.rehash is not None and session.rehash[0] == file_signature(path):
                result: tuple[File, list[bytes]] | None = session.rehash[1]
            else:
                result = File.get_with_blocks(path, STREAM_BLOCK_SIZE)
            if result is not None and result[0].sha256sum == file.sha256sum:
                session.reads.commit(
                    session.read_id,
                    path=_wire_path(path),
                    size=result[0].size or 0,
                    sha256sum=file.sha256sum or "",
                    blocks=result[1],
                )
            session.reads.discard(session.read_id)  # without effect once committed

    def _open(self, session: _Session) -> None:
        url = _streams_url()
        response = _call(session, http.http_post, url, json={"path": _wire_path(session.path)})
        answer = response.json()
        if answer.get("block_size") != STREAM_BLOCK_SIZE:
            raise _Abort("the receiver uses another block size")
        session.url = f"{url}/{answer['stream_id']}"
        session.lease_s = float(answer.get("lease_s") or STREAM_LEASE_S)
        log.info(f'Sending "{session.path}" while it is still being written')

    @staticmethod
    def _read(path: str, offset: int, length: int) -> bytes:
        with open_regular(path) as stream:
            stream.seek(offset)
            data = stream.read(length)
        if len(data) != length:
            raise SourceChangedError("the file shrank")
        return data

    @staticmethod
    def _report(session: _Session, total: int, sent: int) -> None:
        ProgressReporter(session.path, total, "upload", transfer_id=session.transfer_id).update(
            sent
        )

    @staticmethod
    def _send(session: _Session, offset: int, data: bytes) -> float:
        """Write consecutive blocks; return the pause the bandwidth limit asks for."""
        body = data
        if (
            CONFIG.get("COMPRESSION_ENABLED")
            and CONFIG.get("SERVER_COMPRESSION_ENABLED")
            and should_compress(session.path, len(data), transfer_type="upload")
        ):
            frame = zstd.ZstdCompressor(level=compression_level(transfer_type="upload")).compress(
                data
            )
            if len(frame) < len(data):
                body = frame
        _call(
            session,
            http.http_put,
            f"{session.url}/blocks",
            params={
                "offset": offset,
                "size": len(data),
                "compressed": "true" if body is not data else "false",
            },
            data=body,
            timeout=http.upload_timeout(len(body)),
        )
        return get_throttle_delay(len(body), CONFIG.get("MAX_BANDWIDTH_UPLOAD"), "upload")

    # ----- completion -----

    def _correct(self, session: _Session, file: File) -> None:
        """Resend the blocks that changed since they were sent, then the tail."""
        if not stat_module.S_ISREG(os.lstat(session.path).st_mode):
            raise _Abort("the file was replaced by something else")
        signature = file_signature(session.path)
        if session.rehash is not None and session.rehash[0] == signature:
            result: tuple[File, list[bytes]] | None = session.rehash[1]
        else:
            result = File.get_with_blocks(session.path, STREAM_BLOCK_SIZE)
        if result is None:
            raise SourceChangedError("the file changed while it was read")
        final, blocks = result
        size = final.size or 0
        if size < session.sent:
            raise _Abort("the file shrank")
        stale = [i for i, digest in enumerate(session.digests) if blocks[i] != digest]
        if len(stale) * 2 > len(session.digests):
            raise _Abort("most of the file was rewritten")
        if stale:
            log.debug(f'Resending {len(stale)} changed block(s) of "{session.path}"')
        indexes = [*stale, *range(len(session.digests), len(blocks))]
        per_write = (
            1
            if CONFIG.get("MAX_BANDWIDTH_UPLOAD")
            else (STREAM_MAX_WRITE_BYTES // STREAM_BLOCK_SIZE)
        )
        position = 0
        while position < len(indexes):
            run = 1
            while (
                run < per_write
                and position + run < len(indexes)
                and indexes[position + run] == indexes[position] + run
            ):
                run += 1
            offset = indexes[position] * STREAM_BLOCK_SIZE
            data = self._read(session.path, offset, min(run * STREAM_BLOCK_SIZE, size - offset))
            pause = self._persist(session, partial(self._send, session, offset, data))
            sleep(pause)
            position += run
            self._report(session, size, max(session.sent, offset + len(data)))
        if file_signature(session.path) != signature:
            raise SourceChangedError("the file changed while its end was sent")
        file.sha256sum = final.sha256sum
        file.size = final.size
        file.mtime = final.mtime
        file.ctime = final.ctime
        file.permissions = final.permissions

    @staticmethod
    def _persist[Result](session: _Session, request: Callable[[], Result]) -> Result:
        """Repeat a deferred request until it passes or the lease must have ended."""
        while True:
            try:
                return request()
            except _Defer as exc:
                if monotonic() + exc.delay - session.last_ok > session.lease_s:
                    raise
                sleep(exc.delay)

    def _discard(self, session: _Session) -> None:
        """Tell the receiver to drop the session; its lease covers a failure."""
        if session.reads is not None:
            session.reads.discard(session.read_id)
        if not session.url:
            return
        try:
            _call(session, http.http_delete, session.url)
        except (_Abort, _Lost, _Defer) as exc:
            log.debug(f"Transfer session left to expire: {exc}")
        session.url = ""

    def _abort(self, session: _Session, reason: str) -> None:
        """End a session the streaming thread cannot continue (its lock held)."""
        with self._lock:
            owned = self._sessions.get(session.path) is session
            if owned and not session.finishing:
                del self._sessions[session.path]
                self._declined.add(session.path)
                if session.digests:
                    self._rows[session.path] = session.transfer_id
        log.info(f'"{session.path}" is sent once its writing has finished: {reason}')
        self._discard(session)
        if owned and session.resume is not None and not session.finishing:
            session.resume(False)


_manager = EarlyTransfers()


def early_transfers() -> EarlyTransfers:
    """The process-wide sender."""
    return _manager
