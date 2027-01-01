# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Upload, delete, rename and permission endpoint handlers."""

from __future__ import annotations

import contextlib
import os
import stat as stat_module
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

from hsync_common.clock import (
    clamp_incoming_raw_mtime,
    parse_incoming_corrected_mtime,
)
from hsync_common.constants import (
    PARTIAL_DOWNLOAD_SUFFIX,
)
from hsync_common.deletions import covered_by_tree_delete
from hsync_common.disk import check_free_space
from hsync_common.hashing import (
    compute_block_digests,
    compute_sha256,
    content_digest_matches,
    is_sha256_hex,
    verify_sha256_digest,
)
from hsync_common.ids import is_valid_cid
from hsync_common.ignore import should_skip
from hsync_common.models.version import decode_wire_vclock
from hsync_common.path_validation import resolve_within
from hsync_common.protocol.stream_sessions import STREAM_BLOCK_SIZE
from hsync_common.protocol.transfer_progress import (
    build_p2p_file_progress,
)
from hsync_common.transfer_paths import transfer_sidecar
from hsync_common.upload_status import (
    parse_upload_byte_count,
    partial_upload_body,
    probe_resumable_upload,
    resync_upload_body,
)
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.p2p.endpoints import core
from hsync_client.p2p.endpoints.core import (
    _EndpointHost,
    _first,
)
from hsync_client.sync.arbitration import preserve_conflict_copy, record_accepted_version
from hsync_client.sync.deletion_guard import upload_is_held
from hsync_client.sync.temporary import (
    temporary_host_direction,
)
from hsync_client.telemetry.progress import (
    ProgressWriter,
    emit_completed_transfer,
    emit_failed_transfer,
    progress_reporter,
)
from hsync_client.transfer.multipart import (
    _MULTIPART_BOUNDARY_RE,
    _CappedBytesWriter,
    _StreamingMultipartParser,
)
from hsync_client.utils.fs_ops import replace_with_retry
from hsync_client.utils.paths import (
    inbound_size_cap,
    open_partial_no_follow,
    path_lock,
    register_inflight_partial,
    unregister_inflight_partial,
)


def _extract_multipart_boundary(content_type: str) -> bytes | None:
    """Return the multipart boundary bytes from a Content-Type header, or None.

    Strips the surrounding double quotes some clients add around the boundary
    value. Shared by the upload and delta-apply handlers.
    """
    match = _MULTIPART_BOUNDARY_RE.search(content_type)
    if not match:
        return None
    boundary = match.group(1).encode()
    if boundary.startswith(b'"') and boundary.endswith(b'"'):
        boundary = boundary[1:-1]
    return boundary


def _refuse_excluded_or_held(relpath: str, sha256sum: str | None) -> None:
    """Refuse an upload this device does not accept (answered as 403)."""
    if should_skip(relpath):
        raise PermissionError("Excluded by the ignore rules")
    if upload_is_held(relpath, sha256sum):
        # The peer still holds a file whose deletion awaits confirmation here.
        raise PermissionError("Deletion awaiting confirmation")


class _PathDeletingError(Exception):
    """An upload targeted a subtree an in-flight recursive delete owns (409)."""


class _InsufficientSpaceError(Exception):
    """The declared file does not fit above the free-space reserve."""


def _destination_refusal(error: Exception) -> tuple[int, str, str]:
    """``(status, message, failure reason)`` of a refused upload destination."""
    if isinstance(error, _InsufficientSpaceError):
        log.error(f"Insufficient disk space for upload: {error} MB required")
        return core.HTTP_INSUFFICIENT_STORAGE, "Insufficient disk space", "insufficient disk space"
    log.debug(f'[TREE-DELETE] Refused an upload inside an in-flight delete: "{error}"')
    return core.HTTP_CONFLICT, "Path is being deleted", "path is being deleted"


@dataclass
class _UploadContext:
    """Mutable state of one streaming upload (explicit closure over nonlocals)."""

    dest_path: str | None = None
    tmp_path: str | None = None
    raw_file: IO[bytes] | None = None
    out_file: IO[bytes] | None = None
    response_sent: bool = False
    dest_existed_at_start: bool = False
    dest_marker_snapshot: tuple[str, tuple[tuple[str, int], ...]] | None = None
    # Per-path serialization lock, held for the whole request (see
    # ``_path_lock_for``); released by ``_handle_upload``'s finally block.
    lock: threading.Lock | None = None
    # When the .hsync-part no longer matches the offset the peer probed, the body is
    # consumed and discarded and the peer is answered 202 with this true
    # offset so it re-probes and resumes (``None`` = no divergence).
    resync: int | None = None
    # The file part was opened, so a progress stream may have created the
    # receiver's row: from then on exactly one terminal event must close it.
    started: bool = False
    # Set by whatever path published the terminal ``transfer`` event.
    terminal: bool = False
    # Why the received body did not commit (``None`` = not a failure: a resync
    # answer or a committed transfer). The handler's ``finally`` publishes the
    # matching ``transfer_failed`` exactly once.
    fail_reason: str | None = None
    # The ``.hsync-part`` announced to the in-flight registry (``None`` = none open).
    # Kept apart from ``tmp_path``, which the resume answers clear to keep the
    # artifact: the registration must not outlive the writer either way.
    registered_partial: str | None = None
    # The declared total size (``0`` = undeclared), validated with the form.
    declared_size: int = 0
    # Under which the other devices read this upload while it arrives (ADR-0071).
    read_id: str | None = None
    # The bucket-relative path the sender named.
    wire_path: str = ""
    # The body can be continued by a later request (not compressed, not a
    # receive-only submission), so an interrupted one keeps its ``.hsync-part``.
    resumable: bool = False


# ``.hsync-part`` path -> declared SHA-256 of the file its bytes belong to. A sender
# whose file changed since the interruption must start over: appended to the
# bytes of another version it could only fail the final checksum. In memory
# only: the leftover sweep removes the parts of a previous process.
_partial_digests: dict[str, str] = {}
_partial_digests_guard = threading.Lock()


def _set_partial_digest(part_path: str, sha256sum: str) -> None:
    """Record which file version the bytes of *part_path* belong to."""
    with _partial_digests_guard:
        _partial_digests[part_path] = sha256sum.lower()


def _holds_other_version(part_path: str, sha256sum: str) -> bool:
    """Whether *part_path* is known to hold bytes of a different version."""
    with _partial_digests_guard:
        known = _partial_digests.get(part_path, "")
    return bool(known and sha256sum) and known != sha256sum.lower()


def _path_lock_for(dest_path: str) -> threading.Lock:
    """Return the per-destination lock for *dest_path* (created on demand).

    Two uploads of the same path (a duplicate watcher + full-sync trigger, or a
    retry racing the initial sync) must never append to the same ``.hsync-part`` at
    once: the second writer's preflight offset would go stale mid-request and
    the file would be corrupted or rejected. Entries are kept for the process
    lifetime — a bucket is bounded and eviction has a release race — so a
    long-lived master never re-enters a path it has touched.
    """
    with core._upload_path_locks_guard:
        lock = core._upload_path_locks.get(dest_path)
        if lock is None:
            lock = threading.Lock()
            core._upload_path_locks[dest_path] = lock
        return lock


class _UploadEndpointsMixin(_EndpointHost):
    """Upload, resumable-part and receive-only endpoint handlers."""

    def _handle_upload_status(self, query: dict) -> None:
        """Handle GET /api/v1/buckets/{bucket}/files/upload-status.

        Reports whether an interrupted upload can be resumed from a partial
        ``.hsync-part`` file, mirroring the central server's endpoint so the same
        client resume logic works in P2P mode.

        Query params:
            filename:  Path to the file within the bucket.
            sha256sum: Expected SHA-256 of the complete file (optional).
            size:      Expected total size in bytes (optional).
        """
        filename = _first(query, "filename", "")
        if not filename:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing 'filename' parameter")
            return

        sha256sum = _first(query, "sha256sum", "")
        try:
            size = int(_first(query, "size", "0"))
        except (TypeError, ValueError):
            size = 0

        local_bucket = self._require_bucket()
        if not local_bucket:
            return

        file_path = resolve_within(local_bucket, filename)
        if file_path is None or should_skip(filename):
            self._send_error_response(core.HTTP_FORBIDDEN, "Access denied")
            return

        self._send_json_response(
            core.HTTP_OK,
            probe_resumable_upload(
                file_path,
                sha256sum=sha256sum,
                size=size,
                hash_fn=compute_sha256,
                resume_disabled=temporary_host_direction() == "download-only"
                or _holds_other_version(
                    transfer_sidecar(file_path, PARTIAL_DOWNLOAD_SUFFIX), sha256sum
                ),
            ),
        )

    def _parse_multipart_request(self) -> tuple[int, bytes] | None:
        """Validate the streaming-multipart headers shared by upload endpoints.

        Returns ``(content_length, boundary)`` or ``None`` after sending the
        appropriate 400 response, so callers can simply return.
        """
        content_type = self.headers.get("Content-Type", "")
        if "multipart/form-data" not in content_type:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Expected multipart/form-data")
            return None
        boundary = _extract_multipart_boundary(content_type)
        if boundary is None:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing multipart boundary")
            return None
        try:
            content_length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid Content-Length")
            return None
        if content_length <= 0:
            self._send_error_response(core.HTTP_BAD_REQUEST, "No content")
            return None
        return content_length, boundary

    def _admit_upload(self, content_length: int, local_bucket: str) -> bool:
        """Reject (413) uploads the target filesystem cannot hold."""
        # Size-aware disk space guard: reject before writing if the target
        # filesystem cannot hold the incoming bytes plus the configured reserve,
        # avoiding a mid-transfer ENOSPC that leaves a .hsync-part behind. The rule is
        # shared with the client download path and the server (`check_free_space`).
        space = check_free_space(
            local_bucket or ".",
            reserve_bytes=core.CONFIG.get("MIN_FREE_DISK_SPACE", 0),
            incoming_bytes=content_length,
        )
        if space.error is not None:
            log.warning(f"Could not check disk space: {space.error}")
        elif not space.ok:
            log.error(
                f"Insufficient disk space for upload: {space.free_mb} MB available, "
                f"{space.required_mb} MB required"
            )
            self._send_error_response(core.HTTP_INSUFFICIENT_STORAGE, "Insufficient disk space")
            return False
        return True

    def _upload_progress_echo(
        self, form_fields: dict[str, str], rel_dest: str, declared_size: int
    ) -> Callable[[int], None] | None:
        """The echo of one upload's stored bytes, or ``None`` when there is none.

        Addressed to the uploading CID; the frame's ``total`` is the file size
        the peer declared, which is the scale the sender's row switches to (its
        own counter measures the wire payload, a different number).
        """
        echo = self.server.progress_echo
        cid = form_fields.get("cid", "")
        if echo is None or not cid:
            return None
        # The wire path is always "/"-separated (the frame's own contract); the
        # destination path is native.
        rel = rel_dest.replace("\\", "/")
        total = declared_size
        transfer_id = form_fields.get("transfer_id") or None
        try:
            build_p2p_file_progress(file=rel, transferred=0, total=total, transfer_id=transfer_id)
        except ValueError as exc:
            # The echo is an optimisation of what the sender displays: an
            # unaddressable path must never break the upload that carries it.
            log.debug(f"Not echoing progress for {rel!r}: {exc}")
            return None

        def report(transferred: int) -> None:
            try:
                frame = build_p2p_file_progress(
                    file=rel, transferred=transferred, total=total, transfer_id=transfer_id
                )
            except ValueError:
                return
            echo(cid, dict(frame))

        return report

    def _share_upload(
        self, ctx: _UploadContext, form_fields: dict[str, str], rel_dest: str, received: int
    ) -> Callable[[bytes], Any]:
        """Let the other devices read a new file while it arrives (ADR-0071).

        Returns the writer of the ``.hsync-part``: its bytes land in order, so whatever
        it holds can be read. Without readers it is the file's own ``write``.
        """
        from hsync_client.p2p.endpoints.streams import stream_reads

        raw = ctx.raw_file
        assert raw is not None and ctx.dest_path is not None and ctx.tmp_path is not None
        cid = form_fields.get("cid", "")
        if (
            ctx.resync is not None
            or not core.CONFIG.get("P2P_KEY")
            or temporary_host_direction() is not None
            or os.path.lexists(ctx.dest_path)
            or not is_valid_cid(cid)
            or self._claims_duplicate_cid(cid)
        ):
            return raw.write
        reads = stream_reads()
        ctx.read_id = read_id = reads.open_upload(
            bucket=str(core.CONFIG.get("LOCAL_BUCKET", "")),
            path=rel_dest,
            origin=cid,
            source=ctx.tmp_path,
            size=ctx.declared_size,
            sha256sum=form_fields.get("sha256sum", ""),
            available=received - received % STREAM_BLOCK_SIZE,
        )
        if read_id is None:
            return raw.write

        def write(data: bytes) -> int:
            nonlocal received
            written = raw.write(data)
            received += len(data)
            reads.advance(read_id, received - received % STREAM_BLOCK_SIZE)
            return written

        return write

    @staticmethod
    def _end_shared_upload(ctx: _UploadContext) -> None:
        """Close what :meth:`_share_upload` announced; without effect once committed."""
        if ctx.read_id is None:
            return
        from hsync_client.p2p.endpoints.streams import stream_reads

        if ctx.registered_partial and Path(ctx.registered_partial).exists():
            # Kept for the sender to resume: so do the readers with their copies.
            stream_reads().suspend(ctx.read_id)
        else:
            stream_reads().discard(ctx.read_id)

    def _open_upload_destination(
        self,
        ctx: _UploadContext,
        form_fields: dict[str, str],
        filename: str,
        local_bucket: str,
    ) -> Callable[[bytes], Any]:
        """Validate the upload form and open the write path for the file part."""
        offset_val = parse_upload_byte_count(form_fields.get("offset"), "offset")
        ctx.declared_size = parse_upload_byte_count(form_fields.get("size"), "size")
        path = form_fields.get("path", "")
        is_compressed_local = form_fields.get("compressed", "false").lower() == "true"

        # Peer-supplied destination is untrusted: validate the relative
        # directory and the filename (rejecting traversal, absolute
        # paths, backslashes and internal engine artifacts) and confine
        # the result to the bucket. ``resolve_within`` also resolves
        # existing symlink components, so a path crossing an escaping
        # in-bucket symlink is rejected here.
        rel_dest = f"{path.rstrip('/')}/{filename}" if path else filename
        dest_path_local = resolve_within(local_bucket, rel_dest)
        if dest_path_local is None:
            raise PermissionError("Access denied")
        _refuse_excluded_or_held(rel_dest, form_fields.get("sha256sum"))
        if covered_by_tree_delete(dest_path_local):
            # The destination's tree is being removed right now: writing the
            # file would resurrect it inside the remove (see _handle_delete).
            raise _PathDeletingError(dest_path_local)
        Path(dest_path_local).parent.mkdir(parents=True, exist_ok=True)

        ctx.dest_path = dest_path_local
        ctx.wire_path = rel_dest
        # The request size bounds only the bytes on the wire: a compressed body
        # lands larger, so the declared file size must fit too.
        landing = max(0, ctx.declared_size - offset_val)
        space = check_free_space(
            local_bucket or ".",
            reserve_bytes=core.CONFIG.get("MIN_FREE_DISK_SPACE", 0),
            incoming_bytes=landing,
        )
        if space.error is None and not space.ok:
            raise _InsufficientSpaceError(space.required_mb)
        temporary_receive_only = temporary_host_direction() == "download-only"
        if temporary_receive_only:
            # Each submission gets its own staging file (never a shared .hsync-part),
            # and resume is disabled: a receive-only share publishes a whole new
            # entry or nothing, so a second writer cannot append to the first.
            ctx.tmp_path = f"{dest_path_local}.{uuid.uuid4().hex}{PARTIAL_DOWNLOAD_SUFFIX}"
        else:
            ctx.tmp_path = transfer_sidecar(dest_path_local, PARTIAL_DOWNLOAD_SUFFIX)
        # Announced as in flight: the serving role's local pass sweeps abandoned
        # ``.hsync-part`` artifacts on the resync interval, and this stream's bytes must
        # survive until it finalizes (a resume keeps them for the peer's next
        # attempt, so the release is the request's ``finally``, not the rename).
        register_inflight_partial(ctx.tmp_path)
        ctx.registered_partial = ctx.tmp_path
        # Serialize per destination path: two concurrent uploads of the same
        # path (a duplicate watcher + full-sync trigger) must not append to the
        # same .hsync-part at once — the second writer's preflight offset would go
        # stale mid-request and the file would be corrupted or rejected. Held
        # until the whole request (write + finalize + response) finishes.
        ctx.lock = _path_lock_for(dest_path_local)
        ctx.lock.acquire()
        # Snapshot the destination when the body starts writing: a delete or
        # rename that happens while it streams must not be undone by the
        # commit below (same contract as the central server gate).
        ctx.dest_existed_at_start = Path(dest_path_local).exists()
        from hsync_client.state.tombstones import deletion_marker_snapshot

        ctx.dest_marker_snapshot = deletion_marker_snapshot(dest_path_local)

        # Resumable upload: if offset > 0, append to an existing
        # .hsync-part file whose size must match the declared offset.
        # Compressed uploads are not resumable (the resumable path
        # never decompresses, mirroring the central server).
        if temporary_receive_only:
            offset_val = 0
        is_resumable = offset_val > 0
        ctx.resumable = not (temporary_receive_only or is_compressed_local)
        incoming_sha = form_fields.get("sha256sum", "")
        if is_resumable and is_compressed_local:
            raise ValueError("Compressed uploads are not resumable")
        if is_resumable:
            tmp_exists = Path(ctx.tmp_path).exists()
            current_size = Path(ctx.tmp_path).stat().st_size if tmp_exists else 0
            if _holds_other_version(ctx.tmp_path, incoming_sha):
                # Bytes of another version: the peer must restart from zero.
                current_size = 0
            if current_size != offset_val:
                # The .hsync-part holds a different size than the offset the peer
                # probed: a duplicate writer appended bytes, or the .hsync-part is
                # gone (the peer that completed the upload already renamed
                # it). The master consumes and discards the body, keeps the
                # .hsync-part, and answers 202 with the true offset so the peer
                # re-probes and resumes (or restarts).
                ctx.resync = current_size
                raw: IO[bytes] = open(os.devnull, "wb")
            else:
                raw = open_partial_no_follow(ctx.tmp_path, "ab")
        else:
            # O_NOFOLLOW where supported: a pre-existing/raced .hsync-part symlink
            # must not redirect the streamed write outside the bucket.
            raw = open_partial_no_follow(ctx.tmp_path, "wb")
        if ctx.resync is None and ctx.resumable:
            _set_partial_digest(ctx.tmp_path, incoming_sha)
        ctx.raw_file = raw
        # Cap the bytes landing on disk (decompression bomb containment
        # on the receiving side). The peer-declared size alone is not a
        # safe bound: a hostile peer could declare an arbitrary size and
        # expand a bomb up to it before the SHA-256 check discards the
        # content. The shared inbound_size_cap policy applies
        # min(declared, MAX_INBOUND_SIZE), with MAX_INBOUND_SIZE as the
        # only bound when no size is declared at all.
        declared_size = ctx.declared_size
        cap = inbound_size_cap(
            declared_size if declared_size > 0 else None,
            core.CONFIG.get("MAX_INBOUND_SIZE", 0),
        )
        # Report the bytes landing on disk (decompressed when the peer sent
        # zstd, which is what the file ends up with). A resumed upload starts
        # from the offset already on disk, so the percentage covers the whole
        # file; an undeclared size throttles by time only. A diverged .hsync-part is
        # being discarded, so it reports nothing (the 202 resync answer tells
        # the peer where the file stands).
        resync = ctx.resync is not None
        upload_cid = form_fields.get("cid", "")
        if upload_cid:
            from hsync_client.p2p.presence import get_active

            coordinator = get_active()
            if coordinator is not None and coordinator.role == "master":
                coordinator.touch_session(
                    upload_cid,
                    lease_s=120.0,
                    client_ip=self._presence_client_ip(),
                )
        reporter = (
            None
            if resync
            else progress_reporter(
                dest_path_local,
                declared_size,
                "download",
                echo=self._upload_progress_echo(form_fields, rel_dest, declared_size),
                peer_cid=form_fields.get("cid", ""),
            )
        )
        counted = ProgressWriter(
            self._share_upload(ctx, form_fields, rel_dest, offset_val),
            reporter,
            start=0 if resync else (offset_val if is_resumable else 0),
        )
        # From here on the receiver's row may exist: its terminal event is the
        # handler's responsibility even when the commit is rejected later. A
        # discarded (resync) body reports nothing, so it owns no row.
        ctx.started = reporter is not None
        # Either sink exposes write()/close(); the union type is not IO[bytes],
        # so annotate Any for the zstd stream_writer below.
        capped: Any = _CappedBytesWriter(counted.write, cap) if cap is not None else counted
        if is_compressed_local:
            import zstandard as zstd

            if declared_size <= 0:
                raise ValueError("Missing/invalid 'size' for compressed upload")

            # closefd=False so closing the decompressor flushes the frame
            # into ``raw`` without closing it, allowing an explicit fsync.
            writer = zstd.ZstdDecompressor().stream_writer(capped, closefd=False)
            ctx.out_file = writer
            return writer.write
        ctx.out_file = capped
        return capped.write

    def _close_upload_stream(self, ctx: _UploadContext) -> None:
        """Close the writer (flushes a zstd frame if used) and fsync the raw part."""
        out_file = ctx.out_file
        raw_file = ctx.raw_file
        # Close the writer (flushes zstd frame if used), then fsync the
        # underlying file so the bytes are durable before the atomic rename.
        try:
            if out_file is not None and out_file is not raw_file:
                out_file.close()
        finally:
            if raw_file is not None:
                core._sync_and_close(raw_file)
        ctx.out_file = None
        ctx.raw_file = None

    def _keep_interrupted_partial(self, ctx: _UploadContext) -> None:
        """Keep the ``.hsync-part`` of a body whose connection dropped or stalled.

        What was received is a clean prefix of the file, so the peer's next
        attempt resumes from it. Clearing ``ctx.tmp_path`` is what keeps the
        artifact; every other case leaves it set and the caller discards it.
        """
        if ctx.tmp_path is None or not ctx.resumable:
            return
        if ctx.resync is not None:
            # The body was being discarded: the stored bytes are untouched.
            ctx.tmp_path = None
            return
        try:
            self._close_upload_stream(ctx)
            received = Path(ctx.tmp_path).stat().st_size
        except OSError as exc:
            log.debug(f"Cannot keep the interrupted upload {ctx.tmp_path}: {exc}")
            return
        if 0 < received < ctx.declared_size:
            log.info(
                f'Upload of "{ctx.dest_path}" interrupted; keeping '
                f"{received}/{ctx.declared_size} bytes to resume"
            )
            ctx.tmp_path = None

    def _maybe_partial_upload_response(self, ctx: _UploadContext) -> bool:
        """Answer 202 with the new offset when the declared size is not reached."""
        tmp_path = ctx.tmp_path
        assert tmp_path is not None
        # Resumable upload: check if the file is complete. If the
        # declared size has not been reached, keep the .hsync-part file and
        # return 202 so the client can resume from the new offset.
        declared_size = ctx.declared_size
        if declared_size > 0:
            written_bytes = Path(tmp_path).stat().st_size
            if written_bytes < declared_size:
                if temporary_host_direction() == "download-only":
                    # Receive-only never resumes.
                    self._refuse_upload(
                        ctx,
                        core.HTTP_BAD_REQUEST,
                        "Incomplete upload",
                        "incomplete upload (resume is disabled)",
                    )
                    return True
                self._send_json_response(
                    core.HTTP_ACCEPTED, partial_upload_body(written_bytes, declared_size)
                )
                ctx.response_sent = True
                # Prevent the finally block from deleting the .hsync-part
                # file (it is needed for the next resume attempt).
                ctx.tmp_path = None
                return True
        return False

    def _send_resync_response(self, ctx: _UploadContext) -> None:
        """Answer 202 with the .hsync-part's true offset after a preflight divergence.

        The .hsync-part this master holds has a different size than the offset the
        peer probed (a duplicate writer appended bytes, or the .hsync-part is gone).
        The body was consumed and discarded; the peer re-probes
        ``upload-status`` and resumes from (or restarts at) the reported
        offset.
        """
        offset = max(0, ctx.resync or 0)
        self._send_json_response(core.HTTP_ACCEPTED, resync_upload_body(offset, ctx.declared_size))
        ctx.response_sent = True
        # Keep the .hsync-part (or the absence of one) for the peer's next attempt.
        ctx.tmp_path = None

    def _refuse_upload(
        self,
        ctx: _UploadContext,
        status: int,
        message: str,
        reason: str,
        *,
        conflicted_copy: str = "",
    ) -> None:
        """Answer a refusal of a received body, its temp artifact already removed.

        *message* goes to the peer; *reason* closes the receiver's transfer row.
        *conflicted_copy* names the copy that keeps the refused bytes: it tells the
        peer that its version is safe here.
        See :meth:`_discard_temp_artifact` for why the removal comes first.
        """
        self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
        ctx.fail_reason = reason
        self._send_error_response_safe(status, message, conflicted_copy=conflicted_copy)
        ctx.response_sent = True

    def _check_upload_integrity(
        self,
        form_fields: dict[str, str],
        tmp_path: str,
        ctx: _UploadContext,
        *,
        actual_sha: str | None = None,
    ) -> str | None:
        """Verify the declared SHA-256 of the received bytes; None when refused.

        Integrity is mandatory: the bytes must hash to the declared digest before
        they are committed over the destination (a hostile or corrupt peer must
        not propagate content to slaves). The declared digest must be well-formed
        (``compare_digest`` raises on non-ASCII input). *actual_sha* is the digest of
        the file when the caller has already read it.
        """
        expected_sha = form_fields.get("sha256sum", "")
        if not expected_sha:
            self._refuse_upload(
                ctx, core.HTTP_BAD_REQUEST, "Missing 'sha256sum' field", "missing 'sha256sum' field"
            )
            return None
        if not is_sha256_hex(expected_sha):
            self._refuse_upload(
                ctx,
                core.HTTP_BAD_REQUEST,
                "Invalid 'sha256sum' format",
                "invalid 'sha256sum' format",
            )
            return None
        actual_sha = actual_sha or compute_sha256(tmp_path)
        if not verify_sha256_digest(expected_sha, actual_sha):
            log.warning(
                f'Rejected upload "{ctx.dest_path}": checksum mismatch '
                f"(declared {expected_sha}, computed {actual_sha})"
            )
            self._refuse_upload(
                ctx, core.HTTP_BAD_REQUEST, "Checksum mismatch", "checksum mismatch"
            )
            return None
        return expected_sha

    def _arbitrate_incoming_upload(
        self, *, dest_path: str, expected_sha: str, cid: str, form_fields: dict[str, str]
    ) -> tuple[Any, str | None, str]:
        """Compare the incoming version against the stored one (ADR-0022/0023).

        Returns ``(arbitration, disk_hash, incoming_version_id)``.
        """
        incoming_version_id = form_fields.get("version_id", "")
        parsed_vclock = decode_wire_vclock(form_fields.get("vclock", ""))
        # ADR-0023: the uploader's corrected mtime (0 ⇒ unknown ⇒ hash fallback).
        # The shared parser validates and clamps it against this master's clock.
        incoming_corrected = parse_incoming_corrected_mtime(form_fields.get("corrected_mtime", "0"))
        disk_hash = compute_sha256(dest_path) if Path(dest_path).exists() else None
        from hsync_client.sync.arbitration import arbitrate_upload

        arb = arbitrate_upload(
            abs_path=dest_path,
            incoming_hash=expected_sha,
            incoming_vclock_raw=parsed_vclock,
            incoming_version_id=incoming_version_id,
            incoming_origin_cid=cid if is_valid_cid(cid) else None,
            disk_hash=disk_hash,
            incoming_corrected_mtime=incoming_corrected,
        )
        return arb, disk_hash, incoming_version_id

    def _reject_upload_arbitration(
        self, arb: Any, ctx: _UploadContext, tmp_path: str, dest_path: str
    ) -> bool:
        """Answer the arbitration rejections; True when the upload was refused."""
        from hsync_client.sync.arbitration import ArbitrationOutcome

        if arb.outcome is ArbitrationOutcome.superseded:
            # Incoming is causally dominated (stale): reject, no copy.
            log.info(
                f'{ActionLabel.CONFLICT} Upload of "{dest_path}" superseded '
                f"by a newer local version"
            )
            self._refuse_upload(
                ctx, core.HTTP_CONFLICT, "superseded", "superseded by a newer local version"
            )
            return True
        if arb.outcome is ArbitrationOutcome.conflict_lost:
            # Concurrent: incoming loses the tie-break. Preserve the incoming
            # bytes as a conflicted copy, keep the local winner.
            conflict_copy = preserve_conflict_copy(
                tmp_path, dest_path, arb.loser_cid, side="incoming"
            )
            if not conflict_copy:
                # Without a copy here the peer must keep its version.
                self._refuse_upload(
                    ctx,
                    core.HTTP_INTERNAL_ERROR,
                    "Could not preserve the conflicting version",
                    "conflict: the incoming version could not be preserved",
                )
                return True
            ctx.tmp_path = None
            self._refuse_upload(
                ctx,
                core.HTTP_CONFLICT,
                "conflict_lost",
                "conflict: the incoming version lost the tie-break",
                conflicted_copy=conflict_copy,
            )
            return True
        # The destination must still be the entry the upload set out to write: a
        # deletion/rename that happened while the body streamed must neither be
        # undone by the commit nor hidden by the conflict dance.
        from hsync_client.state.tombstones import destination_mutation_since

        if destination_mutation_since(
            dest_path, ctx.dest_existed_at_start, ctx.dest_marker_snapshot
        ):
            log.info(
                f'Upload of "{dest_path}" rejected: the destination was '
                "deleted or renamed while uploading"
            )
            self._refuse_upload(
                ctx,
                core.HTTP_CONFLICT,
                "destination_changed",
                "destination deleted or renamed while uploading",
            )
            return True
        return False

    def _finalize_upload(self, ctx: _UploadContext, form_fields: dict[str, str]) -> None:
        """Arbitrate, commit and answer a completed (non-partial) upload."""
        cid = form_fields.get("cid", "")
        if self._claims_duplicate_cid(cid):
            self._refuse_upload(
                ctx, core.HTTP_CONFLICT, core.DUPLICATE_CID_ERROR, "duplicate device identity"
            )
            return

        dest_path = ctx.dest_path
        tmp_path = ctx.tmp_path
        assert dest_path is not None
        assert tmp_path is not None

        # Integrity is mandatory: the received bytes must hash to the
        # declared SHA-256 before they are committed over the destination
        # (a hostile or corrupt peer must not propagate content to slaves).
        # The declared digest must be well-formed: compare_digest raises
        # TypeError on non-ASCII input.
        actual_sha, blocks = None, None
        if ctx.read_id is not None:
            with open(tmp_path, "rb") as received:
                actual_sha, blocks = compute_block_digests(received, STREAM_BLOCK_SIZE)
        expected_sha = self._check_upload_integrity(
            form_fields, tmp_path, ctx, actual_sha=actual_sha
        )
        if expected_sha is None:
            return

        # Record the CID for accurate logging.  Only authenticated CIDs
        # are used for echo suppression (consume_inbound_origin gate).
        if cid and is_valid_cid(cid):
            from hsync_client.p2p.ws.events import mark_inbound_origin

            authenticated = bool(core.CONFIG.get("P2P_KEY"))
            mark_inbound_origin(dest_path, cid, authenticated=authenticated)

        if temporary_host_direction() == "download-only":
            # Receive only decides at the commit boundary, before any causal
            # arbitration: the destination may be a directory, and it must be
            # compared as an entry type, never hashed as a file.
            self._finalize_temporary_receive_only(
                ctx=ctx,
                form_fields=form_fields,
                expected_sha=expected_sha,
                cid=cid,
            )
            return

        # A deletion or rename of the path waits: it must see either the old
        # version or the new one with its clock. Not held while the body streams.
        with path_lock(dest_path):
            self._replace_destination(ctx, form_fields, expected_sha, blocks)

    def _replace_destination(
        self,
        ctx: _UploadContext,
        form_fields: dict[str, str],
        expected_sha: str,
        blocks: list[bytes] | None,
    ) -> None:
        """Arbitrate the verified bytes against the destination and publish them."""
        from hsync_client.sync.arbitration import ArbitrationOutcome

        dest_path, tmp_path = ctx.dest_path, ctx.tmp_path
        assert dest_path is not None
        assert tmp_path is not None
        cid = form_fields.get("cid", "")

        # Causal arbitration (ADR-0022): the master is a transport hub,
        # not an authority. Compare the incoming version against the stored
        # version for this path and decide accept / supersede / conflict.
        arb, disk_hash, incoming_version_id = self._arbitrate_incoming_upload(
            dest_path=dest_path, expected_sha=expected_sha, cid=cid, form_fields=form_fields
        )

        if self._reject_upload_arbitration(arb, ctx, tmp_path, dest_path):
            return

        # accepted / accepted_conflict_won: commit the incoming bytes.
        if arb.outcome is ArbitrationOutcome.accepted_conflict_won and disk_hash is not None:
            # Preserve the displaced local content as a conflict copy
            # before overwriting it with the incoming winner. Without that copy
            # the upload is refused: the sender still has its version.
            if not preserve_conflict_copy(
                dest_path, dest_path, arb.loser_cid, side="local", ensure_parent=True
            ):
                self._refuse_upload(
                    ctx,
                    core.HTTP_INTERNAL_ERROR,
                    "Cannot keep the replaced version as a conflicted copy",
                    "the local version could not be kept as a conflicted copy",
                )
                return

        def publish() -> None:
            replace_with_retry(tmp_path, dest_path)
            if ctx.read_id is not None and blocks is not None:
                from hsync_client.p2p.endpoints.streams import stream_reads

                # Before the watcher can announce the file.
                stream_reads().commit(
                    ctx.read_id,
                    path=ctx.wire_path,
                    size=ctx.declared_size,
                    sha256sum=expected_sha.lower(),
                    blocks=blocks,
                )

        self._commit_upload_result(
            ctx=ctx,
            form_fields=form_fields,
            expected_sha=expected_sha,
            cid=cid,
            arb=arb,
            incoming_version_id=incoming_version_id,
            commit=publish,
        )

    def _finalize_temporary_receive_only(
        self,
        *,
        ctx: _UploadContext,
        form_fields: dict[str, str],
        expected_sha: str,
        cid: str,
    ) -> None:
        """Commit a submission to a receive-only host without replacing anything.

        Receive only admits new regular files and directories. An existing
        regular file with identical bytes is an idempotent success (no metadata,
        mode or causal-state change); different bytes or a different entry type
        are a non-retryable conflict that keeps the existing entry. The commit
        boundary is :func:`publish_without_replace`, so a concurrent submission
        for the same name surfaces as ``FileExistsError`` and is evaluated again
        instead of being overwritten.
        """
        from hsync_client.utils.fs_ops import publish_without_replace

        dest_path = ctx.dest_path
        tmp_path = ctx.tmp_path
        assert dest_path is not None
        assert tmp_path is not None

        for _attempt in range(2):
            existing = self._temporary_existing_entry_response(dest_path, expected_sha, ctx)
            if existing is not None:
                return
            try:
                arb, _disk_hash, incoming_version_id = self._arbitrate_incoming_upload(
                    dest_path=dest_path,
                    expected_sha=expected_sha,
                    cid=cid,
                    form_fields=form_fields,
                )
                self._commit_upload_result(
                    ctx=ctx,
                    form_fields=form_fields,
                    expected_sha=expected_sha,
                    cid=cid,
                    arb=arb,
                    incoming_version_id=incoming_version_id,
                    commit=lambda: publish_without_replace(tmp_path, dest_path),
                )
                return
            except FileExistsError:
                # A concurrent submission won the name between the existence
                # check and the link: evaluate the committed entry, never retry
                # a replace.
                continue
            except OSError as exc:
                log.error(f'Receive-only publish of "{dest_path}" failed: {exc}')
                self._refuse_upload(
                    ctx,
                    core.HTTP_INTERNAL_ERROR,
                    "The share cannot publish without replacing an entry",
                    f"cannot publish without replacement: {exc}",
                )
                return

        self._refuse_upload(
            ctx,
            core.HTTP_CONFLICT,
            "conflict_lost",
            "conflict: the destination changed during the upload",
        )

    def _temporary_existing_entry_response(
        self, dest_path: str, expected_sha: str, ctx: _UploadContext
    ) -> bool | None:
        """Answer an existing receive-only destination; ``None`` when it is free.

        ``True`` means a response was sent (idempotent success or conflict);
        ``None`` means the path does not exist and the caller may publish.
        """

        try:
            st = os.lstat(dest_path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            log.error(f'Cannot inspect receive-only destination "{dest_path}": {exc}')
            self._refuse_upload(
                ctx,
                core.HTTP_INTERNAL_ERROR,
                "Cannot inspect the destination",
                f"cannot inspect the destination: {exc}",
            )
            return True
        if stat_module.S_ISREG(st.st_mode):
            existing_sha = compute_sha256(dest_path)
            if content_digest_matches(expected_sha, existing_sha):
                # Idempotent success: the identical bytes are already present.
                # Nothing on disk or in the causal state changes; the terminal
                # event only closes a row the progress echo may have opened.
                self._discard_temp_artifact(ctx.tmp_path)
                emit_completed_transfer("download", dest_path, st.st_size)
                ctx.terminal = True
                self._send_json_response(
                    core.HTTP_OK,
                    {
                        "info": "File already present with identical content",
                        "file": dest_path,
                    },
                )
                ctx.response_sent = True
                return True
        log.info(
            f"{ActionLabel.CONFLICT} Receive-only share kept the existing entry at "
            f'"{dest_path}"; the submitted version was not applied'
        )
        self._refuse_upload(
            ctx,
            core.HTTP_CONFLICT,
            "conflict_lost",
            "conflict: an existing entry with different content was kept",
        )
        return True

    def _commit_upload_result(
        self,
        *,
        ctx: _UploadContext,
        form_fields: dict[str, str],
        expected_sha: str,
        cid: str,
        arb: Any,
        incoming_version_id: str,
        commit: Callable[[], None],
    ) -> None:
        """Publish verified bytes via *commit* and record the committed outcome."""
        dest_path = ctx.dest_path
        assert dest_path is not None
        mtime = form_fields.get("mtime", "")
        permissions = form_fields.get("permissions", "664")

        commit()
        ctx.tmp_path = None

        record_accepted_version(
            dest_path,
            expected_sha,
            arb,
            version_id=incoming_version_id,
            origin_cid=cid if is_valid_cid(cid) else None,
        )

        if mtime:
            try:
                mtime_val = float(mtime)
                if mtime_val:
                    # Clamp far-future peer-supplied timestamps (conflict
                    # engineering would favour the newest mtime).
                    mtime_val = clamp_incoming_raw_mtime(mtime_val, time.time())
                    os.utime(dest_path, (mtime_val, mtime_val))
            except (ValueError, OSError):
                pass

        if permissions:
            from hsync_client.utils.permissions import set_permissions

            set_permissions(dest_path, permissions)

        # The incoming bytes are committed: publish the terminal transfer so
        # the Desktop closes the row and counts the file as received. Emitted
        # after the metadata is applied, so the re-stat sees the final size
        # and mtime.
        try:
            committed_size = Path(dest_path).stat().st_size
        except OSError:
            committed_size = 0
        emit_completed_transfer("download", dest_path, committed_size)
        ctx.terminal = True

        self._send_json_response(
            core.HTTP_CREATED,
            {
                "info": "File uploaded successfully",
                "file": dest_path,
                # Mirror the server's 201 body (ADR-0023): the uploader records
                # this clock as its merge base. Without it a peer's base after an
                # upload carries only its own clock, so a later deletion marker is
                # concurrent with the version stored here and the file is
                # re-downloaded instead of deleted.
                "version": {
                    "vclock": arb.record_vclock,
                    "corrected_mtime": arb.record_corrected_mtime,
                },
            },
        )
        ctx.response_sent = True

    def _handle_upload(self) -> None:
        """Handle file upload endpoint (streaming).

        The request body is parsed incrementally so files of arbitrary size
        can be received without buffering them entirely in RAM. The file part
        is written directly to a temporary ``.hsync-part`` file and atomically
        renamed on success.

        Supports resumable uploads: if the ``offset`` form field is > 0, the
        incoming data is appended to an existing ``.hsync-part`` file whose size
        must match the declared offset. Compressed uploads are not resumable.
        """

        from hsync_client.p2p.endpoints.streams import stream_reads

        parsed = self._parse_multipart_request()
        if parsed is None:
            return
        content_length, boundary = parsed

        local_bucket = core.CONFIG.get("LOCAL_BUCKET", "")
        if not self._admit_upload(content_length, local_bucket):
            return

        parser = _StreamingMultipartParser(self.rfile, content_length, boundary)
        ctx = _UploadContext()

        def _make_writer(form_fields, field_name, filename):
            """Callable the multipart parser invokes once for the file part."""
            return self._open_upload_destination(ctx, form_fields, filename, local_bucket)

        try:
            try:
                form_fields, file_meta = parser.parse(_make_writer)
            except (ConnectionError, TimeoutError):
                # Only while receiving: a connection lost later, while answering
                # a rejection, must not save the bytes that were rejected.
                self._keep_interrupted_partial(ctx)
                raise

            if file_meta is None or ctx.out_file is None:
                self._send_error_response(core.HTTP_BAD_REQUEST, "No file uploaded")
                return

            # _open_upload_destination succeeded, so the destination paths are set
            assert ctx.dest_path is not None
            assert ctx.tmp_path is not None

            self._close_upload_stream(ctx)

            if ctx.resync is not None:
                self._send_resync_response(ctx)
                return

            if self._maybe_partial_upload_response(ctx):
                return

            with stream_reads().kept_alive(ctx.read_id):
                self._finalize_upload(ctx, form_fields)

        except PermissionError:
            self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
            self._send_error_response_safe(core.HTTP_FORBIDDEN, "Access denied")
            ctx.response_sent = True
            ctx.fail_reason = "access denied"
        except (_PathDeletingError, _InsufficientSpaceError) as e:
            self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
            status, message, reason = _destination_refusal(e)
            self._send_error_response_safe(status, message)
            ctx.response_sent = True
            ctx.fail_reason = reason
        except ValueError as e:
            # Malformed upload metadata (e.g. missing size on a compressed
            # upload) or decompressed bytes beyond the declared size.
            self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
            self._send_error_response_safe(core.HTTP_BAD_REQUEST, f"Invalid upload: {e}")
            ctx.response_sent = True
            ctx.fail_reason = f"invalid upload: {e}"
        except Exception as e:
            log.error(f"Error handling upload: {e}")
            self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
            if not ctx.response_sent:
                self._send_error_response_safe(core.HTTP_INTERNAL_ERROR, f"Upload error: {e}")
            ctx.fail_reason = f"upload error: {e}"
        finally:
            # Idempotent safety net for paths that did not go through an
            # error branch (on success ctx tmp_path/raw_file/out_file are None).
            self._discard_temp_artifact(ctx.tmp_path, ctx.out_file, ctx.raw_file)
            self._end_shared_upload(ctx)
            # After the discard, so the sweep never sees the artifact as free
            # while the bytes are still being removed.
            self._release_inflight_partial(ctx)
            # Release the per-path serialization lock; the next upload of the
            # same destination may proceed (and re-probe the fresh state).
            lock = ctx.lock
            ctx.lock = None
            if lock is not None:
                lock.release()
            # Exactly one terminal event per received body: the receiver's row
            # (created by the progress samples) must never stay in flight. A
            # 202 resync/partial leaves ``fail_reason`` unset because the peer
            # continues the same transfer. Emitted after the lock is released so
            # a stalled event consumer cannot block the next writer.
            if ctx.fail_reason and not ctx.terminal and ctx.started and ctx.dest_path:
                emit_failed_transfer("download", ctx.dest_path, ctx.fail_reason)

    @staticmethod
    def _release_inflight_partial(ctx: _UploadContext) -> None:
        """Stop protecting this request's ``.hsync-part`` from the leftover sweep.

        Once, in the request's ``finally``: every path that ends the artifact's
        life (the rename, a discard, a resume answer that keeps it) returns
        through there, so a registration never outlives the writer that owns it —
        a stale entry would make the sweep skip that path for the process lifetime.
        """
        if ctx.registered_partial:
            if not Path(ctx.registered_partial).exists():
                with _partial_digests_guard:
                    _partial_digests.pop(ctx.registered_partial, None)
            unregister_inflight_partial(ctx.registered_partial)
            ctx.registered_partial = None

    @staticmethod
    def _discard_temp_artifact(path: str | None, *files) -> None:
        """Remove a failed upload's temp artifact and close its handles.

        Every upload/delta-apply error path calls this BEFORE the error
        response is sent: with a persistent connection the client can observe
        the response the moment it arrives, so the artifact must already be
        gone — a cleanup that only runs after the send would race the client
        and leave a torn artifact visible. Safe to call twice (idempotent);
        double closes are swallowed.
        """
        if path and Path(path).exists():
            with contextlib.suppress(OSError):
                os.remove(path)
        for fh in files:
            if fh is not None:
                with contextlib.suppress(Exception):
                    fh.close()
