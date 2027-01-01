# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Early-transfer sessions on the p2p master and their readers (ADR-0070, ADR-0071).

The registry (:mod:`hsync_common.stream_store`) owns addressing, lease and
staging; a commit publishes with the primitives of an ordinary upload. All
devices of a group share one key, so a session is bound to the device that
opened it by its random id and its CID. The other devices learn a second id that
only reads.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from hsync_common.constants import CONTENT_TYPE_OCTET_STREAM
from hsync_common.deletions import covered_by_tree_delete
from hsync_common.fs import sync_directory
from hsync_common.hashing import compute_block_digests
from hsync_common.ignore import should_skip
from hsync_common.models.sentinel import nearest_existing_dir, prune_empty_ancestors
from hsync_common.path_validation import resolve_within
from hsync_common.protocol.stream_sessions import (
    STREAM_BLOCK_SIZE,
    STREAM_LEASE_S,
    STREAM_MAX_JSON_BYTES,
    StreamCommitRequest,
    StreamOpenRequest,
)
from hsync_common.stream_reads import (
    StreamReadLimitError,
    StreamReadNotFoundError,
    StreamReadOpenError,
    StreamReads,
)
from hsync_common.stream_store import (
    StreamBusyError,
    StreamLimitError,
    StreamNotFoundError,
    StreamSession,
    StreamStore,
    StreamWriteError,
    seal_staging,
)
from loguru import logger as log
from pydantic import BaseModel, ValidationError

from hsync_client.p2p.endpoints import core
from hsync_client.p2p.endpoints.core import _first
from hsync_client.p2p.endpoints.upload import _path_lock_for, _UploadContext, _UploadEndpointsMixin
from hsync_client.sync.temporary import temporary_host_direction
from hsync_client.telemetry.progress import (
    ProgressReporter,
    emit_failed_transfer,
    progress_reporter,
    transfer_attempt,
)
from hsync_client.utils.fs_ops import replace_with_retry
from hsync_client.utils.paths import (
    path_lock,
    register_inflight_partial,
    unregister_inflight_partial,
)

__all__ = ["reset_stream_sessions", "set_frame_sink", "stream_reads", "stream_sessions"]

MAX_SESSIONS_PER_DEVICE = 4
MAX_SESSIONS_PER_BUCKET = 32
_LIMIT_RETRY_AFTER_S = 30
_BUSY_RETRY_AFTER_S = 1
# Apart from the downloads, which early copies must not slow down.
MAX_CONCURRENT_READS = 4

# (frame, CID of the device that sends the file)
FrameSink = Callable[[dict[str, Any], str], None]
_frame_sink: FrameSink | None = None
# CID of the sender -> whether another connected device reads early
Audience = Callable[[str], bool]
_audience: Audience | None = None


def set_frame_sink(sink: FrameSink | None, audience: Audience | None = None) -> None:
    """Install where session frames go: the control plane of the serving master."""
    global _frame_sink, _audience
    _frame_sink, _audience = sink, audience


def _has_readers(_bucket: str, origin_cid: str) -> bool:
    audience = _audience
    return audience is not None and audience(origin_cid)


def _publish(_bucket: str, frame: dict[str, Any], origin_cid: str) -> None:
    sink = _frame_sink
    if sink is not None:
        sink(frame, origin_cid)


@dataclass
class _StreamContext:
    """What the master remembers from the open until the commit."""

    dest_path: str
    marker: Any
    transfer_id: str
    reporter: ProgressReporter | None
    started: bool = False


def _on_open(session: StreamSession) -> None:
    # The local pass sweeps abandoned ``.hsync-part`` files: a live session is not one.
    register_inflight_partial(session.staging)


def _on_end(session: StreamSession, reason: str) -> None:
    unregister_inflight_partial(session.staging)
    log.debug(f'Transfer session for "{session.path}" ended: {reason}')
    context: _StreamContext = session.context
    if context.started:
        emit_failed_transfer("download", context.dest_path, reason, transfer_id=context.transfer_id)


_reads = StreamReads(_publish, max_concurrent=MAX_CONCURRENT_READS, audience=_has_readers)
_store = StreamStore(
    max_per_owner=MAX_SESSIONS_PER_DEVICE,
    max_per_bucket=MAX_SESSIONS_PER_BUCKET,
    reads=_reads,
    on_open=_on_open,
    on_end=_on_end,
)


def stream_sessions() -> StreamStore:
    """The sessions this process holds while it serves as master."""
    return _store


def stream_reads() -> StreamReads:
    """What the devices of the group may read before a commit."""
    return _reads


def reset_stream_sessions() -> None:
    """End every session (the serving role was yielded or stopped)."""
    _store.reset("the master stopped serving")
    _reads.reset()


class _StreamEndpointsMixin(_UploadEndpointsMixin):
    """Handlers of ``/files/streams`` and everything below it."""

    def _dispatch_stream(self, method: str, path: str, query: dict) -> bool:
        """Serve a session route; ``False`` when *path* is not one.

        The caller has already authorized the request as a mutation.
        """
        head, marker, tail = path.partition(core.ENDPOINT_FILES_STREAMS_SUFFIX)
        if not marker or not head.startswith(core.ENDPOINT_BUCKETS_PREFIX):
            return False
        stream_id, _, action = tail.lstrip("/").partition("/")
        route = (method, "{id}" if stream_id else "", action)
        handler = {
            ("POST", "", ""): self._handle_stream_open,
            ("PUT", "{id}", "blocks"): self._handle_stream_write,
            ("GET", "{id}", ""): self._handle_stream_status,
            ("DELETE", "{id}", ""): self._handle_stream_discard,
            ("POST", "{id}", "commit"): self._handle_stream_commit,
        }.get(route)
        # A temporary share never resumes nor stages anything between requests.
        if handler is None or temporary_host_direction() is not None:
            self._refuse_stream(core.HTTP_NOT_FOUND, "Not found")
            return True
        if not core.CONFIG.get("P2P_KEY"):
            # Capabilities and devices are not authenticated without a key.
            self._refuse_stream(core.HTTP_FORBIDDEN, "Transfer sessions need a p2p key")
            return True
        cid = self._valid_origin(query)
        if cid is None:
            self._refuse_stream(core.HTTP_BAD_REQUEST, "Missing or invalid 'cid'")
            return True
        if self._claims_duplicate_cid(cid):
            self._refuse_stream(core.HTTP_CONFLICT, core.DUPLICATE_CID_ERROR)
            return True
        local_bucket = str(core.CONFIG.get("LOCAL_BUCKET", ""))
        if not local_bucket:
            self._refuse_stream(core.HTTP_NOT_FOUND, "Bucket not configured")
            return True
        try:
            handler(stream_id, cid, local_bucket, query)
        except StreamNotFoundError as exc:
            self._refuse_stream(core.HTTP_NOT_FOUND, str(exc))
        except StreamWriteError as exc:
            self._refuse_stream(core.HTTP_BAD_REQUEST, str(exc))
        except StreamBusyError as exc:
            self._refuse_stream(core.HTTP_CONFLICT, str(exc), retry_after=_BUSY_RETRY_AFTER_S)
        except StreamLimitError as exc:
            self._refuse_stream(
                core.HTTP_TOO_MANY_REQUESTS, str(exc), retry_after=_LIMIT_RETRY_AFTER_S
            )
        except (ConnectionError, TimeoutError):
            raise  # the peer is gone: it repeats the write or the lease expires
        except OSError as exc:
            log.error(f"Transfer session error: {exc}")
            self._refuse_stream(core.HTTP_INTERNAL_ERROR, "Transfer session error")
        return True

    def _dispatch_stream_read(self, path: str, query: dict) -> None:
        """Serve the blocks or the manifest of a session to another device.

        The caller has already authorized the request like a download.
        """
        head, _, tail = path.partition(core.ENDPOINT_FILES_STREAM_READS_SUFFIX)
        read_id, _, action = tail.lstrip("/").partition("/")
        if (
            not head.startswith(core.ENDPOINT_BUCKETS_PREFIX)
            or action not in ("blocks", "manifest")
            or temporary_host_direction() is not None
        ):
            self._send_error_response(core.HTTP_NOT_FOUND, "Not found")
            return
        if not core.CONFIG.get("P2P_KEY"):
            self._send_error_response(core.HTTP_FORBIDDEN, "Early reads need a p2p key")
            return
        local_bucket = str(core.CONFIG.get("LOCAL_BUCKET", ""))
        try:
            if action == "manifest":
                manifest = _reads.manifest(read_id, bucket=local_bucket)
                self._send_json_response(core.HTTP_OK, manifest.to_wire())
                return
            with _reads.slot():
                offset = int(_first(query, "offset", ""))
                self._send_blocks(_reads.read_blocks(read_id, bucket=local_bucket, offset=offset))
        except StreamReadNotFoundError as exc:
            self._send_error_response(core.HTTP_NOT_FOUND, str(exc))
        except StreamReadOpenError as exc:
            self._send_error_response(core.HTTP_CONFLICT, str(exc))
        except StreamReadLimitError as exc:
            self._send_error_response(
                core.HTTP_SERVICE_UNAVAILABLE,
                str(exc),
                extra_headers={"Retry-After": str(_BUSY_RETRY_AFTER_S)},
            )
        except ValueError:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'offset'")

    def _send_blocks(self, data: bytes) -> None:
        self.send_response(core.HTTP_OK if data else core.HTTP_NO_CONTENT)
        if data:
            self.send_header("Content-Type", CONTENT_TYPE_OCTET_STREAM)
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        for start in range(0, len(data), core.CHUNK_SIZE_SMALL):
            chunk = data[start : start + core.CHUNK_SIZE_SMALL]
            self.wfile.write(chunk)
            core._throttle_upload(len(chunk))

    def _refuse_stream(self, status: int, message: str, *, retry_after: int | None = None) -> None:
        """Refuse a request whose body may be unread: the connection is not reused."""
        self.close_connection = True
        headers = {"Retry-After": str(retry_after)} if retry_after else None
        self._send_error_response(status, message, extra_headers=headers)

    def _content_length(self) -> int:
        raw = self.headers.get("Content-Length") or ""
        if not (raw.isascii() and raw.isdigit()) or self.headers.get("Transfer-Encoding"):
            raise StreamWriteError("Invalid Content-Length")
        return int(raw)

    def _read_stream_json[Model: BaseModel](self, model: type[Model]) -> Model:
        length = self._content_length()
        if length > STREAM_MAX_JSON_BYTES:
            raise StreamWriteError("Request body too large")
        try:
            return model.model_validate_json(self.rfile.read(length))
        except ValidationError as exc:
            raise StreamWriteError("Invalid request body") from exc

    @staticmethod
    def _destination_refusal(dest_path: str | None) -> tuple[int, str] | None:
        """Why a session may not create *dest_path*, or ``None`` when it may."""
        if dest_path is None:
            return core.HTTP_FORBIDDEN, "Access denied"
        if covered_by_tree_delete(dest_path):
            return core.HTTP_CONFLICT, "Path is being deleted"
        if os.path.lexists(dest_path):
            return core.HTTP_CONFLICT, "destination_changed"
        return None

    def _handle_stream_open(
        self, _stream_id: str, cid: str, local_bucket: str, _query: dict
    ) -> None:
        from hsync_client.state.tombstones import deletion_marker_snapshot

        request = self._read_stream_json(StreamOpenRequest)
        dest_path = resolve_within(local_bucket, request.path)
        if should_skip(request.path):
            self._refuse_stream(core.HTTP_FORBIDDEN, "Excluded by the ignore rules")
            return
        refusal = self._destination_refusal(dest_path)
        if refusal is not None:
            self._refuse_stream(*refusal)
            return
        assert dest_path is not None  # a refusal covers the unconfined path
        if not self._admit_upload(STREAM_BLOCK_SIZE, local_bucket):
            return
        transfer_id = uuid.uuid4().hex
        session = _store.open(
            owner=cid,
            bucket=local_bucket,
            path=request.path,
            directory=local_bucket,
            cid=cid,
            context=_StreamContext(
                dest_path=dest_path,
                marker=deletion_marker_snapshot(dest_path),
                transfer_id=transfer_id,
                # Total -1: the size is unknown until the commit.
                reporter=progress_reporter(
                    dest_path, -1, "download", peer_cid=cid, transfer_id=transfer_id
                ),
            ),
        )
        self._send_json_response(
            core.HTTP_CREATED,
            {
                "stream_id": session.stream_id,
                "block_size": STREAM_BLOCK_SIZE,
                "lease_s": STREAM_LEASE_S,
            },
        )

    def _handle_stream_write(
        self, stream_id: str, cid: str, local_bucket: str, query: dict
    ) -> None:
        left = self._content_length()
        try:
            offset = int(_first(query, "offset", ""))
            size = int(_first(query, "size", ""))
        except ValueError as exc:
            raise StreamWriteError("Invalid 'offset' or 'size'") from exc
        compressed = _first(query, "compressed", "false").lower() == "true"
        session = _store.get(stream_id, owner=cid, bucket=local_bucket)
        ceiling = int(core.CONFIG.get("MAX_INBOUND_SIZE", 0) or 0)
        if 0 < ceiling < offset + size:
            self._refuse_stream(core.HTTP_CONTENT_TOO_LARGE, "The file exceeds the size limit")
            return
        reusable = self.close_connection
        self.close_connection = True  # until the whole body is read
        if not self._admit_upload(max(0, offset + size - session.size), local_bucket):
            return
        with _store.writing(session, offset=offset, length=size, compressed=compressed) as writer:
            while left > 0:
                chunk = self.rfile.read(min(left, core.CHUNK_SIZE_SMALL))
                if not chunk:
                    raise ConnectionError("The peer closed the connection during a block write")
                left -= len(chunk)
                writer.feed(chunk)
        self.close_connection = reusable
        context: _StreamContext = session.context
        if context.reporter is not None:
            context.started = True
            context.reporter.update(session.size)
        self._send_json_response(core.HTTP_OK, {"received": session.received})

    def _handle_stream_status(
        self, stream_id: str, cid: str, local_bucket: str, _query: dict
    ) -> None:
        session = _store.get(stream_id, owner=cid, bucket=local_bucket)
        self._send_json_response(core.HTTP_OK, {"received": session.received})

    def _handle_stream_discard(
        self, stream_id: str, cid: str, local_bucket: str, _query: dict
    ) -> None:
        _store.discard(stream_id, owner=cid, bucket=local_bucket, reason="discarded by the sender")
        self._send_json_response(core.HTTP_OK, {"info": "Transfer session discarded"})

    def _handle_stream_commit(
        self, stream_id: str, cid: str, local_bucket: str, _query: dict
    ) -> None:
        """Verify and publish; a refusal ends the session (the peer uploads)."""
        request = self._read_stream_json(StreamCommitRequest)
        session = _store.take(stream_id, owner=cid, bucket=local_bucket)
        context: _StreamContext = session.context
        ctx = _UploadContext(tmp_path=session.staging, dest_path=context.dest_path)
        try:
            with transfer_attempt(context.transfer_id), _reads.kept_alive(session.read_id):
                self._publish_stream(session, request, ctx, cid, local_bucket)
        finally:
            _reads.discard(session.read_id)  # without effect once committed
            self._discard_temp_artifact(session.staging)
            unregister_inflight_partial(session.staging)
            if context.started and not ctx.terminal:
                emit_failed_transfer(
                    "download",
                    context.dest_path,
                    ctx.fail_reason or "the transfer session was refused",
                    transfer_id=context.transfer_id,
                )

    def _publish_stream(
        self,
        session: StreamSession,
        request: StreamCommitRequest,
        ctx: _UploadContext,
        cid: str,
        local_bucket: str,
    ) -> None:
        from hsync_client.p2p.ws.events import mark_inbound_origin
        from hsync_client.state.tombstones import (
            deletion_marker_snapshot,
            destination_mutation_since,
        )
        from hsync_client.sync.arbitration import ArbitrationOutcome

        ceiling = int(core.CONFIG.get("MAX_INBOUND_SIZE", 0) or 0)
        if 0 < ceiling < request.size:
            message = "The file exceeds the size limit"
            self._refuse_upload(ctx, core.HTTP_CONTENT_TOO_LARGE, message, message)
            return
        # The snapshot describes the path the session was opened for.
        dest_path = resolve_within(local_bucket, request.path)
        if dest_path is None or should_skip(request.path):
            self._refuse_upload(ctx, core.HTTP_FORBIDDEN, "Access denied", "access denied")
            return
        marker = (
            session.context.marker
            if request.path == session.path
            else deletion_marker_snapshot(dest_path)
        )
        seal_staging(session, request.size)
        form = {
            "sha256sum": request.sha256sum,
            "mtime": str(request.mtime) if request.mtime else "",
            "permissions": request.permissions,
            "vclock": request.vclock,
            "version_id": request.version_id,
            "corrected_mtime": str(request.corrected_mtime),
        }
        with open(session.staging, "rb") as staged:
            actual, blocks = compute_block_digests(staged, STREAM_BLOCK_SIZE)
        digest = self._check_upload_integrity(form, session.staging, ctx, actual_sha=actual)
        if digest is None:
            return
        with _path_lock_for(dest_path), path_lock(dest_path):
            refusal = self._destination_refusal(dest_path)
            if refusal is not None:
                self._refuse_upload(ctx, *refusal, refusal[1])
                return
            ctx.dest_path = dest_path
            arbitration, _disk_hash, version_id = self._arbitrate_incoming_upload(
                dest_path=dest_path, expected_sha=digest, cid=cid, form_fields=form
            )
            if arbitration.outcome is not ArbitrationOutcome.accepted or destination_mutation_since(
                dest_path, False, marker
            ):
                self._refuse_upload(
                    ctx, core.HTTP_CONFLICT, "destination_changed", "the destination changed"
                )
                return
            mark_inbound_origin(dest_path, cid, authenticated=True)

            def publish() -> None:
                parent = Path(dest_path).parent
                keep_dir = nearest_existing_dir(parent, root=local_bucket)
                try:
                    # Created only now: an unfinished session must not propagate
                    # an empty directory.
                    parent.mkdir(parents=True, exist_ok=True)
                    replace_with_retry(session.staging, dest_path)
                    sync_directory(parent)
                    # Before the watcher can announce the file.
                    _reads.commit(
                        session.read_id,
                        path=request.path,
                        size=request.size,
                        sha256sum=digest,
                        blocks=blocks,
                    )
                except OSError:
                    prune_empty_ancestors(parent, keep_root=keep_dir)
                    raise

            self._commit_upload_result(
                ctx=ctx,
                form_fields=form,
                expected_sha=digest,
                cid=cid,
                arb=arbitration,
                incoming_version_id=version_id,
                commit=publish,
            )
