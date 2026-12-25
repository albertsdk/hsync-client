# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Copy files from the master or server before they are committed (ADR-0071).

The source announces its open transfer sessions on the WebSocket
(:meth:`EarlyDownloads.handle_frame`). Each one gets a thread that copies the
available blocks to a staging file. The ordinary download of the committed file
then calls :meth:`EarlyDownloads.take`, which compares the copy with the manifest,
fetches what is missing or was corrected and returns a staging file with the
committed bytes. Every failure deletes the copy and leaves the file to the
ordinary download.

Consumers: ``hsync_client.transfer.download`` and the event loops
``hsync_client.remote.websocket`` and ``hsync_client.p2p.ws.client``.
"""

from __future__ import annotations

import os
import threading
import uuid
from dataclasses import dataclass, field
from hashlib import sha256
from time import monotonic, sleep
from typing import IO, TYPE_CHECKING, Any

from hsync_common.constants import HEADER_CHECKSUM_SHA256
from hsync_common.disk import check_free_space
from hsync_common.format import format_bytes
from hsync_common.hashing import compute_sha256
from hsync_common.ignore import should_skip
from hsync_common.path_validation import resolve_within
from hsync_common.protocol.rest import REST_FILES_DOWNLOAD_SUFFIX, REST_FILES_STREAM_READS_SUFFIX
from hsync_common.protocol.stream_reads import (
    STREAM_FRAME_TYPES,
    STREAM_MANIFEST_RETENTION_S,
    STREAM_READ_MAX_BYTES,
    StreamClosedFrame,
    StreamManifest,
    StreamOpenFrame,
    parse_stream_frame,
)
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE, STREAM_LEASE_S
from hsync_common.stream_store import new_staging_path
from loguru import logger as log
from pydantic import ValidationError
from requests.exceptions import RequestException

from hsync_client.config.model import CONFIG
from hsync_client.runtime.errors import DownloadPostponedError, ServerBusyError, ServerError
from hsync_client.sync.temporary import temporary_active
from hsync_client.telemetry.progress import ProgressReporter, emit_failed_transfer
from hsync_client.utils import http
from hsync_client.utils.paths import (
    register_inflight_partial,
    unregister_inflight_partial,
)
from hsync_client.utils.throttle import get_throttle_delay

if TYPE_CHECKING:
    from hsync_common.models.file import File
    from requests import Response

__all__ = ["EarlyDownloads", "early_downloads", "reads_early"]

MAX_COPIES = 8
# Requests in flight at the same time, whatever the number of copies.
MAX_CONCURRENT_READS = 2
RETRY_DELAY_S = 5.0
_CHUNK_SIZE = 256 * 1024
# Front-ends show the bytes without a percentage while the size is unknown.
_UNKNOWN_TOTAL = -1


class _Unusable(Exception):
    """The copy cannot become the committed file; download it normally."""


@dataclass(eq=False)
class _Copy:
    """The staged copy of one announced session; ``lock`` guards its file."""

    read_id: str
    path: str
    dest: str
    url: str
    available: int
    staging: str
    size: int = _UNKNOWN_TOTAL
    transfer_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    # SHA-256 of every block held, by index.
    held: dict[int, bytes] = field(default_factory=dict)
    heard: float = field(default_factory=monotonic)
    committed: bool = False
    ended: bool = False
    # The staging file belongs to the ordinary download now.
    taken: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock)
    wake: threading.Event = field(default_factory=threading.Event)

    @property
    def lease_s(self) -> float:
        # After the commit only the ordinary download is awaited, and it may be
        # queued behind others.
        return STREAM_MANIFEST_RETENTION_S if self.committed else STREAM_LEASE_S


def reads_early() -> bool:
    """Whether this device copies sessions before their commit (``early_download``)."""
    return bool(
        CONFIG.get("EARLY_TRANSFER_ENABLED")
        and CONFIG.get("SYNC_DIRECTION") != "upload-only"
        and not temporary_active()
        and (CONFIG.get("P2P_KEY") or not CONFIG.get("P2P_MODE"))
    )


def _open_staging(path: str, *, create: bool = False) -> IO[bytes]:
    flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    if create:
        flags |= os.O_CREAT | os.O_EXCL
    return os.fdopen(os.open(path, flags, 0o600), "r+b")


def _get(url: str, *, headers: dict[str, str] | None = None, **kwargs: Any) -> Response:
    return http.http_get(
        url,
        headers=http.request_headers() | (headers or {}),
        verify=http.get_ssl_verify(),
        timeout=http.http_connect_timeout(),
        **kwargs,
    )


class EarlyDownloads:
    """The copies this device is making."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._copies: dict[str, _Copy] = {}
        self._slots = threading.BoundedSemaphore(MAX_CONCURRENT_READS)

    # ----- event loop side: no request and no waiting -----

    def handle_frame(self, message: Any) -> bool:
        """Apply a session frame; ``False`` when *message* is something else."""
        if not isinstance(message, dict) or message.get("type") not in STREAM_FRAME_TYPES:
            return False
        frame = parse_stream_frame(message)
        if frame is None:
            log.warning("Invalid transfer session frame dropped")
            return True
        if isinstance(frame, StreamOpenFrame):
            self._announced(frame)
            return True
        with self._lock:
            copy = self._copies.get(frame.read_id)
        if copy is None:
            return True
        copy.heard = monotonic()
        if not isinstance(frame, StreamClosedFrame):
            copy.available = frame.available
        elif frame.outcome == "committed" and frame.path is not None:
            self._relocate(copy, frame.path)
            copy.committed = True
        else:
            # Not a failure of this device: the ordinary sync still applies.
            self._forget(copy)
            copy.ended = True
        copy.wake.set()
        return True

    def _announced(self, frame: StreamOpenFrame) -> None:
        with self._lock:
            known = self._copies.get(frame.read_id)
        if known is not None:
            self._relocate(known, frame.path)
            known.available = frame.available
            known.heard = monotonic()
            known.wake.set()
            return
        dest = self._destination(frame.path)
        if dest is None or not reads_early() or frame.block_size != STREAM_BLOCK_SIZE:
            return
        reads = http.bucket_uri(CONFIG, REST_FILES_STREAM_READS_SUFFIX.lstrip("/"))
        copy = _Copy(
            read_id=frame.read_id,
            path=frame.path,
            dest=dest,
            url=f"{reads}/{frame.read_id}",
            available=frame.available,
            size=_UNKNOWN_TOTAL if frame.size is None else frame.size,
            staging=str(new_staging_path(CONFIG["LOCAL_BUCKET"])),
        )
        with self._lock:
            # A second session for the path means that the first one is over.
            replaced = [c for c in self._copies.values() if c.dest == dest]
            if len(self._copies) - len(replaced) >= MAX_COPIES:
                return
            for old in replaced:
                del self._copies[old.read_id]
            self._copies[copy.read_id] = copy
        for old in replaced:
            old.ended = True
            old.wake.set()
        threading.Thread(
            target=self._run, args=(copy,), name="hsync-early-download", daemon=True
        ).start()

    @staticmethod
    def _destination(path: str) -> str | None:
        """Where *path* would be stored, or ``None`` when it is not to be copied."""
        dest = resolve_within(CONFIG["LOCAL_BUCKET"], path)
        if dest is None or should_skip(path) or os.path.lexists(dest):
            return None
        return dest

    def _relocate(self, copy: _Copy, path: str) -> None:
        """Follow a rename of the file on its way."""
        if path == copy.path:
            return
        dest = self._destination(path)
        if dest is None:
            copy.ended = True
            self._forget(copy)
            return
        copy.path, copy.dest = path, dest

    def reset(self) -> None:
        """Delete every copy (role change, shutdown, tests)."""
        with self._lock:
            copies = list(self._copies.values())
            self._copies.clear()
        for copy in copies:
            copy.ended = True
            copy.wake.set()

    # ----- copying -----

    def _run(self, copy: _Copy) -> None:
        """Copy the available blocks until the ordinary download takes over."""
        register_inflight_partial(copy.staging)
        reason = "the source discarded the file"
        while not copy.ended:
            pause = 0.0
            try:
                with copy.lock:
                    if copy.ended:
                        break
                    if self._behind(copy):
                        pause = self._copy_blocks(copy)
            except (RequestException, ServerError) as exc:
                pause = getattr(exc, "retry_after_s", None) or RETRY_DELAY_S
                log.debug(f'Early copy of "{copy.path}" delayed: {exc}')
            except (_Unusable, OSError) as exc:
                reason = str(exc)
                break
            if monotonic() - copy.heard > copy.lease_s:
                reason = "the source stopped announcing it"
                break
            if pause > 0:
                self._pause(copy, pause)
            elif not self._behind(copy):
                copy.wake.wait(STREAM_LEASE_S / 4)
                copy.wake.clear()
        with copy.lock:
            if not copy.taken:
                self._drop(copy, reason)

    @staticmethod
    def _pause(copy: _Copy, seconds: float) -> None:
        """Wait out a limit; new blocks do not end the pause, the commit does."""
        until = monotonic() + seconds
        while not (copy.ended or copy.committed) and (left := until - monotonic()) > 0:
            copy.wake.wait(left)
            copy.wake.clear()

    def _behind(self, copy: _Copy) -> bool:
        return not copy.committed and copy.available > self._length(copy)

    @staticmethod
    def _length(copy: _Copy) -> int:
        return len(copy.held) * STREAM_BLOCK_SIZE

    def _copy_blocks(self, copy: _Copy) -> float:
        """Fetch one body of blocks; return how long to wait before the next one."""
        offset = self._length(copy)
        self._require_room(
            copy,
            max(copy.size, offset + STREAM_BLOCK_SIZE),
            max(copy.size - offset, STREAM_READ_MAX_BYTES),
        )
        with self._slots:
            response = _get(f"{copy.url}/blocks", params={"cid": CONFIG["CID"], "offset": offset})
        if response.status_code in (204, 404):
            # Nothing further yet, or the session is over: the next frame or the
            # lease decides what happens to the copy.
            copy.available = 0
            return 0.0
        self._require_ok(response, 200)
        data = response.content
        if not data or len(data) % STREAM_BLOCK_SIZE or len(data) > STREAM_READ_MAX_BYTES:
            raise _Unusable("the source sent an invalid block")
        with _open_staging(copy.staging, create=not offset) as staging:
            staging.seek(offset)
            staging.write(data)
        for start in range(0, len(data), STREAM_BLOCK_SIZE):
            index = (offset + start) // STREAM_BLOCK_SIZE
            copy.held[index] = sha256(data[start : start + STREAM_BLOCK_SIZE]).digest()
        copy.heard = monotonic()
        ProgressReporter(copy.dest, copy.size, "download", transfer_id=copy.transfer_id).update(
            self._length(copy)
        )
        return get_throttle_delay(len(data), CONFIG.get("MAX_BANDWIDTH_DOWNLOAD"), "download")

    @staticmethod
    def _require_room(copy: _Copy, size: int, incoming: int) -> None:
        ceiling = int(CONFIG.get("MAX_INBOUND_SIZE") or 0)
        if 0 < ceiling < size:
            raise _Unusable("the file exceeds the maximum download size")
        space = check_free_space(
            CONFIG["LOCAL_BUCKET"],
            reserve_bytes=int(CONFIG.get("MIN_FREE_DISK_SPACE") or 0),
            incoming_bytes=incoming,
        )
        if not space.ok:
            raise _Unusable("not enough free disk space")
        if os.path.lexists(copy.dest):
            raise _Unusable("a local file has the same name")

    @staticmethod
    def _require_ok(response: Response, expected: int) -> None:
        status = response.status_code
        if status == expected:
            return
        response.close()
        if status == 429 or status >= 500:
            retry_after = http.parse_retry_after(response.headers.get("Retry-After"))
            if retry_after is not None:
                raise ServerBusyError(f"HTTP {status}", retry_after_s=retry_after)
            raise ServerError(f"HTTP {status}")
        raise _Unusable(f"the source answered HTTP {status}")

    # ----- ordinary download side -----

    @property
    def active(self) -> bool:
        """Whether any copy exists."""
        return bool(self._copies)

    def transfer_id(self, dest: str | None) -> str | None:
        """The activity row a download to *dest* continues, if a copy made one."""
        copy = self._find(dest)
        return copy.transfer_id if copy is not None else None

    def take(self, file: File, dest: str) -> str | None:
        """Turn the copy for *dest* into the committed *file*.

        Returns the path of a staging file that holds exactly the listed content;
        the caller moves it into place and then calls :meth:`release`. ``None``
        when the file must be downloaded normally.

        Raises:
            DownloadPostponedError: The session is still open; the event that
                follows its commit starts the download again.
            RequestException: On a connection-level error; the copy is kept for the
                next attempt.
            ServerError: On a refusal worth repeating; the copy is kept too.
        """
        copy = self._find(dest)
        if copy is None:
            return None
        with copy.lock:
            if copy.ended:
                return None
            try:
                manifest = self._manifest(copy, file)
                self._repair(copy, manifest)
            except _Unusable as exc:
                log.info(f'Early copy of "{copy.path}" not usable, downloading it again: {exc}')
            except OSError as exc:
                if isinstance(exc, RequestException):  # it derives from OSError
                    raise
                log.warning(f'Early copy of "{copy.path}" not usable: {exc}')
            else:
                self._forget(copy)
                copy.taken = copy.ended = True
                copy.wake.set()
                return copy.staging
            copy.held.clear()  # the ordinary download continues the same row
            self._drop(copy, "")
            copy.wake.set()
            return None

    @staticmethod
    def release(staging: str) -> None:
        """Forget a staging file of :meth:`take`, deleting it if it is still there."""
        try:
            os.unlink(staging)
        except FileNotFoundError:
            pass
        except OSError as exc:
            log.debug(f"Staging file left to the next sweep: {exc}")
        unregister_inflight_partial(staging)

    def _manifest(self, copy: _Copy, file: File) -> StreamManifest:
        reads = http.bucket_uri(CONFIG, REST_FILES_STREAM_READS_SUFFIX.lstrip("/"))
        if copy.url != f"{reads}/{copy.read_id}":
            raise _Unusable("the source changed")
        response = _get(f"{copy.url}/manifest", params={"cid": CONFIG["CID"]})
        if response.status_code == 409:
            raise DownloadPostponedError(f'"{copy.path}" is still being transferred')
        self._require_ok(response, 200)
        try:
            manifest = StreamManifest.model_validate_json(response.content)
        except ValidationError as exc:
            raise _Unusable("invalid manifest") from exc
        if manifest.block_size != STREAM_BLOCK_SIZE or manifest.path != copy.path:
            raise _Unusable("the manifest describes another file")
        if manifest.sha256sum != (file.sha256sum or "").lower():
            raise _Unusable("the listed version is another one")
        copy.committed = True
        copy.heard = monotonic()
        return manifest

    def _repair(self, copy: _Copy, manifest: StreamManifest) -> None:
        """Fetch the blocks that are missing or were corrected, then verify."""
        wanted = [bytes.fromhex(digest) for digest in manifest.blocks]
        good = {i for i, digest in copy.held.items() if i < len(wanted) and wanted[i] == digest}
        if not good or len(good) * 2 < len(copy.held):
            raise _Unusable("most of its blocks were rewritten" if copy.held else "it is empty")
        needed = [i for i in range(len(wanted)) if i not in good]
        size = manifest.size
        self._require_room(copy, size, max(0, size - self._length(copy)))
        log.info(
            f'Completing the early copy of "{copy.path}" ({format_bytes(size)}): '
            f"{len(needed)} of {len(wanted)} block(s) to fetch"
        )
        reporter = ProgressReporter(copy.dest, size, "download", transfer_id=copy.transfer_id)
        position = 0
        while position < len(needed):
            run = 1
            while position + run < len(needed) and needed[position + run] == needed[position] + run:
                run += 1
            self._fetch_range(copy, manifest, needed[position], run, wanted, reporter)
            position += run
        with _open_staging(copy.staging) as staging:
            staging.truncate(size)
            staging.flush()
            os.fsync(staging.fileno())
        if compute_sha256(copy.staging) != manifest.sha256sum:
            raise _Unusable("the completed copy has another checksum")

    @staticmethod
    def _fetch_range(
        copy: _Copy,
        manifest: StreamManifest,
        first: int,
        count: int,
        wanted: list[bytes],
        reporter: ProgressReporter,
    ) -> None:
        """Download *count* blocks of the committed file into the copy."""
        start = first * STREAM_BLOCK_SIZE
        end = min(start + count * STREAM_BLOCK_SIZE, manifest.size)
        with _get(
            http.bucket_uri(CONFIG, REST_FILES_DOWNLOAD_SUFFIX.lstrip("/")),
            params={"filename": manifest.path, "cid": CONFIG["CID"]},
            headers={"Range": f"bytes={start}-{end - 1}", "Accept-Encoding": "identity"},
            stream=True,
        ) as response:
            EarlyDownloads._require_ok(response, 206)
            if (
                response.headers.get("Content-Range") != f"bytes {start}-{end - 1}/{manifest.size}"
                or response.headers.get(HEADER_CHECKSUM_SHA256, "").lower() != manifest.sha256sum
            ):
                raise _Unusable("the source serves another version")
            position = start
            with _open_staging(copy.staging) as staging:
                staging.seek(start)
                for chunk in response.iter_content(chunk_size=_CHUNK_SIZE):
                    if position + len(chunk) > end:
                        raise _Unusable("the source sent more than requested")
                    staging.write(chunk)
                    position += len(chunk)
                    # A retry after a lost connection starts from the last whole
                    # block; the final checksum covers what is trusted here.
                    done = position // STREAM_BLOCK_SIZE if position < end else first + count
                    while first < done:
                        copy.held[first] = wanted[first]
                        first, count = first + 1, count - 1
                    reporter.update(position)
                    sleep(
                        get_throttle_delay(
                            len(chunk), CONFIG.get("MAX_BANDWIDTH_DOWNLOAD"), "download"
                        )
                    )
        if position != end:
            raise RequestException(f"Incomplete range ({position - start}/{end - start} bytes)")

    # ----- bookkeeping -----

    def _find(self, dest: str | None) -> _Copy | None:
        if not dest or not self._copies:
            return None
        with self._lock:
            return next((c for c in self._copies.values() if c.dest == dest), None)

    def _forget(self, copy: _Copy) -> None:
        with self._lock:
            if self._copies.get(copy.read_id) is copy:
                del self._copies[copy.read_id]

    def _drop(self, copy: _Copy, reason: str) -> None:
        """Delete a copy (its lock held) and close its activity row."""
        self._forget(copy)
        copy.ended = True
        self.release(copy.staging)
        if copy.held:
            copy.held.clear()
            emit_failed_transfer("download", copy.dest, reason, transfer_id=copy.transfer_id)


_manager = EarlyDownloads()


def early_downloads() -> EarlyDownloads:
    """The process-wide reader."""
    return _manager
