# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Download, range, delta and symlink endpoint handlers."""

from __future__ import annotations

import hmac
import os
import stat as stat_module
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

import zstandard as zstd
from hsync_common.compression import compression_level
from hsync_common.constants import (
    CONTENT_TYPE_OCTET_STREAM,
    HEADER_CHECKSUM_SHA256,
    HEADER_UNCOMPRESSED_SIZE,
)
from hsync_common.fs_identity import open_file_identity
from hsync_common.hashing import (
    digest_of_descriptor,
)
from hsync_common.http_range import parse_range_header
from hsync_common.path_validation import validate_remote_relpath
from hsync_common.protocol.transfer_progress import (
    P2P_TRANSFER_ID_HEADER,
)
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.p2p.endpoints import core
from hsync_client.telemetry.progress import (
    ProgressReporter,
    current_transfer_id,
    emit_completed_transfer,
    emit_failed_transfer,
    note_serving,
    progress_reporter,
    stop_serving,
)
from hsync_client.transfer.compression import (
    CONTENT_ENCODING_ZSTD,
    should_compress,
)
from hsync_client.utils import (
    cid_suffix,
)

if TYPE_CHECKING:
    pass


# Request Handler
# =============================================================================

if TYPE_CHECKING:
    # At type-check time the mixin is treated as a BaseHTTPRequestHandler so the
    # transport surface (``wfile``/``rfile``/``send_response``/...) is known to
    # mypy; at runtime it is a plain mixin so the concrete transport (the aiohttp
    # adapter) supplies its own surface.
    from http.server import BaseHTTPRequestHandler as _HTTPTransportBase

else:  # pragma: no cover - runtime shim, never instantiated on its own
    _HTTPTransportBase = object
from hsync_client.p2p.endpoints.core import (
    _first,
    _open_regular_beneath,
    _same_open_file,
    _ServingContext,
    _throttle_upload,
)


class _ServedFileChanged(Exception):
    """The file changed under a serve whose headers were already sent."""


def _write_served_chunk(
    wfile: Any, chunk: bytes, reporter: ProgressReporter | None, sent: int
) -> int:
    """Write one served chunk and report the cumulative bytes to the peer.

    Shared by the range-resume and identity serve loops so the progress
    accounting cannot drift between them. ``sent`` starts at the
    resume offset for a partial request, so the percentage always refers to the
    whole file; ``reporter`` is ``None`` for engine sentinels and when no events
    channel is attached (the reporter itself is a no-op then).
    """
    wfile.write(chunk)
    sent += len(chunk)
    if reporter is not None:
        reporter.update(sent)
    return sent


def _note_peer_transfer(cid: str | None, *, active: bool) -> None:
    """Track a peer's coarse ``transferring`` state for one served transfer.

    Only the serving master owns the authoritative roster, so a seeder or a slave
    replica never mutates it from a data-plane request (that would invent
    membership off the election). The coordinator is looked up per call so a
    role transition does not leave a stale reference.
    """
    if not cid:
        return
    from hsync_client.p2p.presence import get_active

    coordinator = get_active()
    if coordinator is None or coordinator.role != "master":
        return
    if active:
        coordinator.begin_transfer(cid)
    else:
        coordinator.end_transfer(cid)


class _DownloadEndpointBase(_HTTPTransportBase):
    """Shared surface the download endpoint group relies on."""

    server: _ServingContext  # type: ignore[assignment]

    def _is_seeder(self) -> bool:
        raise NotImplementedError

    def _require_bucket(self) -> str | None:
        raise NotImplementedError

    def _send_error_response(
        self,
        status: int,
        message: str,
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None: ...

    def _write_chunk(self, data: bytes) -> None: ...

    def _end_chunked(self) -> None: ...


class _DownloadEndpointsMixin(_DownloadEndpointBase):
    """Download serving and range/compression framing."""

    def _send_serve_headers(self, *, checksum: str, permissions: str) -> None:
        """Send the headers every download response shares, then finish them."""
        self.send_header(HEADER_CHECKSUM_SHA256, checksum)
        self.send_header("X-Permissions", permissions)
        self.send_header(P2P_TRANSFER_ID_HEADER, current_transfer_id() or "")
        self.end_headers()

    def _abort_served_transfer(self, display_path: str, reason: str) -> None:
        """Signal a mid-stream serve failure and close the connection."""
        self.close_connection = True
        emit_failed_transfer("upload", display_path, reason)

    def _serve_range_download(
        self,
        stream: Any,
        opened: Any,
        *,
        file_size: int,
        checksum: str,
        permissions: str,
        range_tuple: tuple[int, int],
        display_path: str,
        started: list[bool],
    ) -> None:
        """Serve a resumed request (HTTP 206) for one byte range."""
        start, end = range_tuple
        stream.seek(start)
        range_len = end - start
        self.send_response(core.HTTP_PARTIAL_CONTENT)
        self.send_header("Content-Type", CONTENT_TYPE_OCTET_STREAM)
        self.send_header("Content-Length", str(range_len))
        self.send_header("Content-Range", f"bytes {start}-{end - 1}/{file_size}")
        self.send_header("Accept-Ranges", "bytes")
        self._send_serve_headers(checksum=checksum, permissions=permissions)
        started[0] = True
        remaining = range_len
        # A resumed request serves only the tail: the reporter starts at the
        # resume offset so the percentage still refers to the whole file.
        range_reporter = progress_reporter(display_path, file_size, "upload")
        sent = start
        while remaining > 0:
            chunk = stream.read(min(core._P2P_UPLOAD_CHUNK_SIZE, remaining))
            if not chunk:
                self._abort_served_transfer(display_path, "connection lost while serving")
                return
            if not _same_open_file(opened, os.fstat(stream.fileno())):
                self._abort_served_transfer(display_path, "file changed while serving")
                return
            sent = _write_served_chunk(self.wfile, chunk, range_reporter, sent)
            _throttle_upload(len(chunk))
            remaining -= len(chunk)
        emit_completed_transfer("upload", display_path, file_size)

    def _serve_compressed_download(
        self,
        stream: Any,
        opened: Any,
        *,
        file_size: int,
        checksum: str,
        permissions: str,
        display_path: str,
        started: list[bool],
    ) -> None:
        """Stream a zstd-framed, chunked body for a large compressible file.

        The body is chunked (its length is unknown up front), memory stays at one
        read chunk and nothing is written to disk, for a file of any size. A range
        request never reaches this branch (it is answered before), so a resume
        still gets byte-addressed identity bytes.
        """
        self.send_response(core.HTTP_OK)
        self.send_header("Content-Type", CONTENT_TYPE_OCTET_STREAM)
        self.send_header("Content-Encoding", CONTENT_ENCODING_ZSTD)
        self.send_header("Transfer-Encoding", "chunked")
        # The body is chunked, so this is the only length the receiver can bound
        # the decoded bytes (and its progress) with.
        self.send_header(HEADER_UNCOMPRESSED_SIZE, str(file_size))
        self._send_serve_headers(checksum=checksum, permissions=permissions)
        started[0] = True
        # The bar follows the *file*: the source bytes read so far, the same
        # quantity the receiver measures once its echo lands.
        compressed_reporter = progress_reporter(display_path, file_size, "upload")
        compressor = zstd.ZstdCompressor(level=compression_level(is_p2p=True)).compressobj()
        sent = 0
        stream.seek(0)
        try:
            while chunk := stream.read(core._P2P_UPLOAD_CHUNK_SIZE):
                if not _same_open_file(opened, os.fstat(stream.fileno())):
                    raise _ServedFileChanged
                payload = compressor.compress(chunk)
                if payload:
                    self._write_chunk(payload)
                sent += len(chunk)
                if compressed_reporter is not None:
                    compressed_reporter.update(sent)
                _throttle_upload(len(chunk))
            if sent != file_size:
                raise _ServedFileChanged
            tail = compressor.flush()
            if tail:
                self._write_chunk(tail)
            self._end_chunked()
        except (_ServedFileChanged, OSError):
            # The headers are gone, so a truncated body is the only failure signal
            # left: the receiver rejects it on the checksum and the next cycle
            # retries the file.
            self._abort_served_transfer(display_path, "file changed while serving")
            return
        emit_completed_transfer("upload", display_path, file_size)

    def _serve_identity_download(
        self,
        stream: Any,
        opened: Any,
        *,
        file_size: int,
        checksum: str,
        permissions: str,
        display_path: str,
        started: list[bool],
    ) -> None:
        """Stream the raw bytes (Content-Length) for a whole-file serve."""
        self.send_response(core.HTTP_OK)
        self.send_header("Content-Type", CONTENT_TYPE_OCTET_STREAM)
        self.send_header("Content-Length", str(file_size))
        self.send_header("Accept-Ranges", "bytes")
        self._send_serve_headers(checksum=checksum, permissions=permissions)
        started[0] = True
        identity_reporter = progress_reporter(display_path, file_size, "upload")
        sent = 0
        while True:
            chunk = stream.read(core._P2P_UPLOAD_CHUNK_SIZE)
            if not chunk:
                break
            if not _same_open_file(opened, os.fstat(stream.fileno())):
                self._abort_served_transfer(display_path, "file changed while serving")
                return
            sent = _write_served_chunk(self.wfile, chunk, identity_reporter, sent)
            _throttle_upload(len(chunk))
        if not _same_open_file(opened, os.fstat(stream.fileno())):
            self._abort_served_transfer(display_path, "file changed while serving")
        else:
            # Completed identity serve: report the outgoing transfer so the
            # serving side's Sent counter (files and bytes) updates.
            emit_completed_transfer("upload", display_path, file_size)

    def _handle_download(self, query: dict, expected_sha256: str | None = None) -> None:
        """Serve one safely-opened regular file, optionally bound to an expected hash."""
        filename = _first(query, "filename")
        if not filename:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing filename parameter")
            return
        origin_cid = _first(query, "cid")
        log.info(f'{ActionLabel.REMOTE_DOWNLOAD} "{filename}"{cid_suffix(origin_cid)}')

        local_bucket = self._require_bucket()
        if not local_bucket:
            return
        normalized = validate_remote_relpath(filename)
        if normalized is None:
            self._send_error_response(core.HTTP_FORBIDDEN, "Access denied")
            return

        from hsync_common.ignore import should_skip

        display_path = str(Path(local_bucket) / normalized)
        if should_skip(display_path):
            self._send_error_response(core.HTTP_FORBIDDEN, "Access denied")
            return

        # Register the serve so the peer's delivery echo (``file_progress``) for
        # this path is accepted while it is in flight: the receiver measures the
        # bytes it stored, the serve reporter only the bytes it handed to its
        # transport. Keyed by the requesting CID so only its own echo applies.
        serve_cid = origin_cid or ""
        note_serving(normalized, display_path, serve_cid)
        _note_peer_transfer(serve_cid or None, active=True)
        response_started = [False]
        try:
            with _open_regular_beneath(local_bucket, normalized) as (stream, opened):
                file_size = opened.st_size
                identity = open_file_identity(opened)
                checksum = core._CHECKSUM_CACHE.get(identity)
                if checksum is None:
                    checksum = digest_of_descriptor(stream)
                    core._CHECKSUM_CACHE.put(identity, checksum)
                if not _same_open_file(opened, os.fstat(stream.fileno())):
                    self._send_error_response(core.HTTP_CONFLICT, "File changed while opening")
                    return
                if expected_sha256 and not hmac.compare_digest(checksum, expected_sha256.lower()):
                    self._send_error_response(core.HTTP_CONFLICT, "File checksum no longer matches")
                    return

                range_header = self.headers.get("Range")
                range_tuple = parse_range_header(range_header, file_size)
                if range_header and range_tuple is None:
                    self.send_response(core.HTTP_RANGE_NOT_SATISFIABLE)
                    self.send_header("Content-Range", f"*/{file_size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                permissions = f"{stat_module.S_IMODE(opened.st_mode):o}"
                if range_tuple:
                    self._serve_range_download(
                        stream,
                        opened,
                        file_size=file_size,
                        checksum=checksum,
                        permissions=permissions,
                        range_tuple=range_tuple,
                        display_path=display_path,
                        started=response_started,
                    )
                    return

                accept_encoding = self.headers.get("Accept-Encoding", "").lower()
                identity_only = "identity" in accept_encoding and "zstd" not in accept_encoding
                use_compression = (
                    core.CONFIG.get("COMPRESSION_ENABLED", False)
                    and should_compress(display_path, file_size, is_p2p=True)
                    and not identity_only
                    and (not self._is_seeder() or "zstd" in accept_encoding)
                )
                serve = (
                    self._serve_compressed_download
                    if use_compression
                    else self._serve_identity_download
                )
                serve(
                    stream,
                    opened,
                    file_size=file_size,
                    checksum=checksum,
                    permissions=permissions,
                    display_path=display_path,
                    started=response_started,
                )
                return
        except FileNotFoundError:
            self._send_error_response(core.HTTP_NOT_FOUND, "File not found")
        except PermissionError as exc:
            log.warning(f'{ActionLabel.SECURITY} Refusing file serve "{display_path}": {exc}')
            self._send_error_response(core.HTTP_FORBIDDEN, "Access denied")
        except OSError as exc:
            log.error(f"Error reading file {display_path}: {exc}")
            if response_started[0]:
                self._abort_served_transfer(display_path, f"serving failed: {exc}")
            else:
                self._send_error_response(core.HTTP_INTERNAL_ERROR, "Error reading file")
        finally:
            # The serve is over on every path (completion, abort, error): stop
            # accepting echoes for it and drop the delivery marks so a later
            # serve of the same file reports again.
            stop_serving(normalized, serve_cid)
            _note_peer_transfer(serve_cid or None, active=False)
