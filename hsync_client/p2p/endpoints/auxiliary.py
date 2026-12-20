# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Health, time, presence, listing and source-query endpoint handlers."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from hsync_common.listing import file_entry, iter_dir_entries, symlink_entry
from hsync_common.models.file import File
from hsync_common.models.version import version_info_from_mapping
from hsync_common.protocol.handshake import (
    PROTOCOL_VERSION_P2P,
    build_p2p_presence_bootstrap,
)
from hsync_common.text import compact_json_bytes
from loguru import logger as log

from hsync_client.net.timesync import serving_time_reply
from hsync_client.p2p.endpoints import core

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
    _presence_bool,
    _ServingContext,
)


class _AuxEndpointBase(_HTTPTransportBase):
    """Shared surface the auxiliary GET endpoint group relies on."""

    server: _ServingContext  # type: ignore[assignment]

    def _presence_client_ip(self) -> str:
        raise NotImplementedError

    def _valid_origin(self, query: dict) -> str | None:
        raise NotImplementedError

    def _send_json_response(
        self,
        status: int,
        data: Mapping[str, Any] | list[Any],
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None: ...

    def _send_error_response(
        self,
        status: int,
        message: str,
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> None: ...

    def _begin_chunked_json(self) -> None: ...

    def _write_chunk(self, data: bytes) -> None: ...

    def _end_chunked(self) -> None: ...


class _AuxEndpointsMixin(_AuxEndpointBase):
    """Health, presence, clock, listing and tombstone endpoints."""

    def _handle_health(self) -> None:
        """Handle health check endpoint."""
        self._send_json_response(core.HTTP_OK, {"status": "ok", "mode": "p2p_master"})

    def _handle_presence(self, query: dict) -> None:
        """Return the authoritative roster to an admitted HTTPS peer.

        The request must name the p2p protocol version. The first request for a
        CID issues a bounded session token bound to the caller address and the
        current serving stint; later polls must present it. A rejected request
        never mutates the roster, and the endpoint only credits an admitted
        session, never arbitrary authenticated data-plane traffic.
        """
        from hsync_client.p2p.presence import get_active

        if _first(query, "protocol_version") != PROTOCOL_VERSION_P2P:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Unsupported presence protocol")
            return
        cid = self._valid_origin(query)
        if cid is None:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid presence query")
            return
        coordinator = get_active()
        if coordinator is None or coordinator.role != "master":
            self._send_error_response(core.HTTP_SERVICE_UNAVAILABLE, "Presence is unavailable")
            return
        if cid == coordinator.self_cid:
            self._send_error_response(core.HTTP_FORBIDDEN, "Invalid presence identity")
            return
        token = _first(query, "token")
        if token is not None and not self._presence_token_valid(
            token, cid, coordinator.authority_instance
        ):
            self._send_error_response(core.HTTP_FORBIDDEN, "Invalid presence session")
            return
        client_ip = self._presence_client_ip()
        guard = getattr(self.server, "cid_guard", None)
        if guard is not None and guard.request_conflict(cid, client_ip):
            self._send_error_response(core.HTTP_FORBIDDEN, "Presence identity is in use")
            return
        publishes_index = _presence_bool(query, "publishes_index")
        if not coordinator.note_data_activity(
            cid, publishes_index=publishes_index, client_ip=client_ip
        ):
            self._send_error_response(core.HTTP_FORBIDDEN, "Presence identity is in use")
            return
        if token is None:
            # A new admission replaces any token the same CID presented before.
            self._invalidate_presence_tokens(cid)
            token = self._issue_presence_token(cid, coordinator.authority_instance)
        self._send_json_response(
            core.HTTP_OK,
            dict(
                build_p2p_presence_bootstrap(
                    session_token=token,
                    presence=coordinator.snapshot().to_payload(),
                )
            ),
        )

    def _invalidate_presence_tokens(self, cid: str) -> None:
        with core._presence_sessions_lock:
            for key, entry in list(core._presence_sessions.items()):
                if entry[0] == cid:
                    core._presence_sessions.pop(key, None)

    def _issue_presence_token(self, cid: str, authority_instance: str) -> str:
        token = uuid.uuid4().hex
        expires = time.monotonic() + core._PRESENCE_SESSION_TTL_S
        with core._presence_sessions_lock:
            now = time.monotonic()
            expired = [key for key, value in core._presence_sessions.items() if value[2] <= now]
            for key in expired:
                core._presence_sessions.pop(key, None)
            core._presence_sessions[token] = (
                cid,
                self._presence_client_ip(),
                expires,
                authority_instance,
            )
        return token

    def _presence_token_valid(self, token: str, cid: str, authority_instance: str) -> bool:
        with core._presence_sessions_lock:
            entry = core._presence_sessions.get(token)
            if entry is None:
                return False
            bound_cid, bound_ip, expires, bound_instance = entry
            if (
                expires <= time.monotonic()
                or bound_cid != cid
                or bound_instance != authority_instance
            ):
                core._presence_sessions.pop(token, None)
                return False
            if bound_ip != self._presence_client_ip():
                return False
            core._presence_sessions[token] = (
                bound_cid,
                bound_ip,
                time.monotonic() + core._PRESENCE_SESSION_TTL_S,
                bound_instance,
            )
            return True

    def _handle_time(self) -> None:
        """Serve this master's clock basis to its slaves.

        The body is the shared ``hsync_common.models.time.TimeSyncReply`` form
        every authority answers: a slave measures the round trip itself and
        adopts the offset when ``reference`` names a measured anchor
        (``ntp``/``rendezvous``) or a ``local`` basis it can align with within
        the tie-break resolution. A master with no basis reports
        ``reference: null``, so it never propagates a clock the group cannot
        order by (ADR-0055).
        """
        self._send_json_response(core.HTTP_OK, serving_time_reply())

    def _handle_list_dirs(self) -> None:
        """List directory metadata (path + permissions) inside the bucket.

        Mirrors the central server's ``GET …/dirs`` endpoint so the client
        download-only directory-permission converge works identically in
        remote and P2P mode. The walk, the hidden filter and the entry shape
        come from the shared ``hsync_common.listing.iter_dir_entries``.
        """
        local_bucket = core.CONFIG.get("LOCAL_BUCKET", "")
        if not local_bucket or not Path(local_bucket).exists():
            self._send_error_response(core.HTTP_NOT_FOUND, "Bucket not found")
            return

        self._send_json_response(core.HTTP_OK, list(iter_dir_entries(local_bucket)))

    def _handle_list_files(self, query: dict) -> None:
        """Handle list files endpoint.

        The listing is streamed as a chunked JSON array in deterministic path
        order, so the master holds O(directory fanout + one entry) instead of one
        dict per file and the first entry reaches the slave without waiting for
        the walk to finish. Slaves collect the whole array and apply the
        ``mtime`` priority locally.
        """
        filter_path = _first(query, "path")

        local_bucket = core.CONFIG.get("LOCAL_BUCKET", "")
        if not local_bucket or not Path(local_bucket).exists():
            self._send_error_response(core.HTTP_NOT_FOUND, "Bucket not found")
            return

        from hsync_common.listing import iter_bucket_entries

        from hsync_client.state.sync_state import flush as _flush_state
        from hsync_client.state.sync_state import note_local_edit_and_version

        self_recorded = False
        self._begin_chunked_json()
        buffer = bytearray(b"[")
        try:
            first = True
            for file_path, link in iter_bucket_entries(local_bucket):
                # Symlinks are emitted as structural entries (path + target),
                # never dereferenced: File.get() (exists/stat/sha256) would
                # follow the link and the listing would either exfiltrate an
                # out-of-bucket target (e.g. ``secret -> /etc/passwd``) to every
                # slave or advertise the target content instead of the link. The
                # shared entry builder also re-checks the confinement rule.
                if link is not None:
                    symlink_payload = symlink_entry(link, file_path, local_bucket)
                    if symlink_payload is None:
                        continue
                    entry = symlink_payload
                else:
                    file_obj = File.get(file_path)
                    if not file_obj:
                        continue
                    # Bucket-relative entry shape shared with the server listing.
                    file_normalized = file_entry(file_obj, local_bucket)

                    # Attach the effective causal version so slaves can run the
                    # causal matrix on the listing (ADR-0022). The listing is the
                    # master's *publication point*: before advertising, persist
                    # the self-record for a dirty/edited file (catch-all of the
                    # anti-aliasing invariant, §3.4.7) so two distinct contents
                    # can never share the same advertised clock — a pure tick
                    # without persistence would alias {master:1} across edits,
                    # letting a slave silently dominate a genuine divergence.
                    changed, eff = note_local_edit_and_version(file_path, file_obj.sha256sum or "")
                    if changed:
                        self_recorded = True
                    version = version_info_from_mapping(eff)
                    if version is not None:
                        file_normalized["version"] = version

                    # Apply path filter if specified
                    if filter_path:
                        rel_path = file_normalized.get("filepath", "")
                        if not rel_path.startswith(filter_path):
                            continue
                    entry = file_normalized

                if first:
                    first = False
                else:
                    buffer.extend(b",")
                buffer.extend(compact_json_bytes(entry))
                if len(buffer) >= core._LISTING_WRITE_BUFFER_BYTES:
                    self._write_chunk(bytes(buffer))
                    buffer.clear()
            buffer.extend(b"]")
            self._write_chunk(bytes(buffer))
        except Exception as exc:
            # The status/headers are already committed: truncate (invalid JSON)
            # so the slave fails loudly instead of acting on a partial listing.
            log.error(f"Listing stream failed after the first byte: {exc}")
        finally:
            self._end_chunked()
            # The master runs no sync cycle of its own, so any self-record made
            # while publishing must be persisted immediately: the advertised clock
            # has to survive a master restart (same guarantee as the server's
            # arbitration self-record).
            if self_recorded:
                _flush_state()

    def _handle_tombstones(self) -> None:
        """Serve this peer's deletion markers so slaves avoid resurrection."""
        from hsync_client.state.tombstones import get_payload

        try:
            self._send_json_response(core.HTTP_OK, get_payload())
        except Exception as e:  # pragma: no cover - defensive
            log.error(f"Error serving tombstones: {e}")
            self._send_error_response(core.HTTP_INTERNAL_ERROR, "Error reading tombstones")

    def _handle_tombstones_merge(self) -> None:
        """Merge a slave-pushed tombstone payload into the local store (gossip up).

        Lets a peer that holds deletion markers the current master lacks (e.g.
        accumulated while it was a former master) propagate them, so a freshly
        elected master converges to the union of known deletions.
        """
        from hsync_client.state.tombstones import merge_payload

        try:
            content_length = int(self.headers.get("Content-Length", 0))
        except ValueError:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid Content-Length")
            return
        if content_length <= 0:
            self._send_json_response(core.HTTP_OK, {"merged": 0})
            return
        # Gossip payloads are untrusted: reject bodies that could never be a
        # legitimate payload before buffering them in memory.
        if content_length > core.MAX_TOMBSTONE_PAYLOAD_BYTES:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Tombstone payload too large")
            return

        try:
            raw = self.rfile.read(content_length)
            payload = json.loads(raw.decode("utf-8"))
        except (OSError, ValueError):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid JSON body")
            return
        if not isinstance(payload, dict):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid tombstone payload")
            return

        merged = merge_payload(payload)
        self._send_json_response(core.HTTP_OK, {"merged": merged})
