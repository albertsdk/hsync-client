# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Tombstone, directory and mutation endpoint handlers."""

from __future__ import annotations

import json
import os
from pathlib import Path

from hsync_common.clock import (
    clamp_incoming_raw_mtime,
    parse_incoming_corrected_mtime,
    uncorrect_mtime,
)
from hsync_common.constants import (
    MTIME_PROPAGATION_TOLERANCE_SECONDS,
)
from hsync_common.deletions import (
    begin_tree_delete,
    covered_by_tree_delete,
    deletion_covers,
    end_tree_delete,
)
from hsync_common.fs import rmtree_converging
from hsync_common.hashing import content_digest_matches, is_sha256_hex
from hsync_common.ignore import should_skip
from hsync_common.listing import file_entry
from hsync_common.models.dir import Dir
from hsync_common.models.file import File
from hsync_common.models.sentinel import prune_empty_ancestors
from hsync_common.models.version import decode_wire_vclock, parse_vclock
from hsync_common.path_validation import links_stay_confined, resolve_within
from hsync_common.symlink_fs import SymlinkResult
from hsync_common.time_utils import utc_now_epoch
from loguru import logger as log

from hsync_client.config.constants import HSYNCKEEP_FILENAME, ActionLabel
from hsync_client.p2p.endpoints import core
from hsync_client.p2p.endpoints.core import (
    _EndpointHost,
    _first,
)
from hsync_client.telemetry.events import UiEventName, emit_event
from hsync_client.utils.paths import path_lock, path_locks

# Bounds of the list a directory DELETE carries. A sender splits a larger tree.
DELETE_LIST_MAX_BYTES = 4 * 1024 * 1024
DELETE_LIST_MAX_FILES = 50_000


class _MutationEndpointsMixin(_EndpointHost):
    """Metadata, rename, delete, directory and symlink endpoints."""

    def _parse_optional_int_param(
        self, query: dict, key: str, *, minimum: int
    ) -> tuple[int, bool, bool]:
        """Parse one optional integer query param as ``(value, present, ok)``.

        ``ok`` is False when a 400 was already sent, so the caller returns
        immediately. A missing param yields ``(0, False, True)``.
        """
        raw = _first(query, key)
        if raw is None:
            return 0, False, True
        try:
            value = int(raw)
        except (TypeError, ValueError, OverflowError):
            self._send_error_response(core.HTTP_BAD_REQUEST, f"Invalid '{key}' parameter")
            return 0, True, False
        if value < minimum:
            self._send_error_response(core.HTTP_BAD_REQUEST, f"Invalid '{key}' parameter")
            return 0, True, False
        return value, True, True

    def _parse_patch_mtimes(self, query: dict) -> tuple[int, int] | None:
        """Parse the optional corrected/raw mtime params; None when already answered."""
        mtime, present, ok = self._parse_optional_int_param(query, "mtime", minimum=0)
        if not ok:
            return None
        if present:
            # ADR-0023 receiver-side guard: a far-future peer value must not win
            # every tie-break.
            mtime = parse_incoming_corrected_mtime(mtime)
        # A clock-free peer (no reference measured its clock) cannot express a
        # *corrected* mtime, so it sends the raw on-disk value instead. It is
        # applied verbatim (clamped), never through the corrected conversion.
        raw_mtime, present, ok = self._parse_optional_int_param(query, "raw_mtime", minimum=1)
        if not ok:
            return None
        if present:
            raw_mtime = int(clamp_incoming_raw_mtime(raw_mtime))
        return mtime, raw_mtime

    def _check_expected_sha(
        self,
        query: dict,
        full_path: str,
        *,
        conflict_message: str = "File content changed; metadata not applied",
    ) -> bool:
        """Enforce the optional expected-SHA guard; False when a check already answered."""
        expected_sha256 = _first(query, "expected_sha256") or ""
        if not expected_sha256:
            return True
        # The slave only reached this branch because its content matched the
        # listing; a path that no longer holds that content was written
        # concurrently, so the metadata must not be applied.
        if not is_sha256_hex(expected_sha256):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'expected_sha256' parameter")
            return False
        current = File.get(full_path)
        if current is None or not content_digest_matches(expected_sha256, current.sha256sum):
            self._send_error_response(core.HTTP_CONFLICT, conflict_message)
            return False
        return True

    def _handle_patch_permissions(self, query: dict) -> None:
        """Apply a content-unchanged metadata change (chmod / touch) from a slave.

        Metadata-only convergence: the slave declares the bucket-relative
        ``filename``, the desired octal ``permissions`` and/or a corrected
        ``mtime`` — or, from a slave with no measured clock, a raw
        ``raw_mtime`` applied verbatim — and no file bytes cross the wire. Only
        REGULAR files are handled
        (directory modes go through the ``/dirs`` surface — a directory chmod
        must keep the owner rwx floor, which the file setter does not apply).
        The new mode is sanitized (special bits stripped) and the mtime applied
        when either diverges. The master's own watcher then observes the
        IN_ATTRIB change and broadcasts the ``modified`` event to the other
        slaves, exactly like the central server's same-SHA branch.
        """
        if self._reject_duplicate_cid(_first(query, "cid")):
            return

        rel_path = _first(query, "filename")
        permissions = _first(query, "permissions")
        parsed_mtimes = self._parse_patch_mtimes(query)
        if parsed_mtimes is None:
            return
        mtime, raw_mtime = parsed_mtimes

        if not rel_path or (not permissions and mtime <= 0 and raw_mtime <= 0):
            self._send_error_response(
                core.HTTP_BAD_REQUEST, "Missing 'filename' or metadata to apply"
            )
            return

        from hsync_common.permissions import is_valid_octal_permissions

        if permissions and not is_valid_octal_permissions(permissions):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'permissions' parameter")
            return

        resolved = self._resolve_confined_path(rel_path, resolve_final=False)
        if resolved is None:
            return
        full_path, _ = resolved

        target = Path(full_path)
        if target.is_symlink() or not target.is_file():
            # Symlinks are replicated structurally (their POSIX mode is always
            # 0777 anyway); directories go through the /dirs surface.
            self._send_error_response(core.HTTP_NOT_FOUND, "File not found")
            return

        if not self._check_expected_sha(query, full_path):
            return

        origin_cid = self._valid_origin(query)
        try:
            # Attribute the resulting IN_ATTRIB event to the slave that sent it
            # so its watcher can suppress its own echo (only honoured on
            # authenticated requests).
            if origin_cid:
                self._mark_origin(query, full_path)

            from hsync_client.utils.permissions import set_permissions

            if permissions:
                set_permissions(full_path, permissions)
            applied_mtime = 0
            if mtime > 0:
                # ``mtime`` is an ADR-0023 corrected time: convert it back to the
                # master's raw clock before writing it, or the next correction
                # re-adds the offset and the value never matches.
                applied_mtime = int(uncorrect_mtime(mtime))
            elif raw_mtime > 0:
                # Clock-free peer: the value already is the raw mtime.
                applied_mtime = raw_mtime
            if applied_mtime > 0:
                current_mtime = int(target.stat().st_mtime)
                if abs(current_mtime - applied_mtime) > MTIME_PROPAGATION_TOLERANCE_SECONDS:
                    os.utime(full_path, (applied_mtime, applied_mtime))
        except (OSError, ValueError, OverflowError) as e:
            log.warning(f'Metadata update failed for "{full_path}": {e}')
            self._send_error_response(core.HTTP_INTERNAL_ERROR, "Metadata update failed")
            return

        log.info(
            f'{ActionLabel.PERMISSION} Metadata updated: "{full_path}" '
            f"(permissions={permissions}, mtime={mtime or raw_mtime})"
        )
        self._send_json_response(core.HTTP_OK, {"info": "Metadata updated"})

    def _resolve_rename_paths(
        self, local_bucket: str, src_rel: str, dst_rel: str
    ) -> tuple[str, str] | None:
        """Confine and sanity-check both rename endpoints; None if already answered.

        Paths are peer-supplied and untrusted: ``resolve_final=False`` on BOTH
        endpoints keeps a link as the LINK entry (the default full resolve would
        dereference it and rename the target instead).
        """
        src_path = resolve_within(local_bucket, src_rel, resolve_final=False)
        dst_path = resolve_within(local_bucket, dst_rel, resolve_final=False)
        if not src_path or not dst_path:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid path")
            return None
        is_dir = Path(src_path).is_dir()
        if should_skip(src_rel, is_dir=is_dir) or should_skip(dst_rel, is_dir=is_dir):
            self._send_error_response(core.HTTP_FORBIDDEN, "Excluded by the ignore rules")
            return None
        if self._reject_inside_tree_delete(dst_path):
            return None
        # Dangling links are real entries: Path.exists() follows the link and would
        # report a dangling rename source as missing. Recognize both.
        src = Path(src_path)
        if not (src.is_symlink() or src.exists()):
            self._send_error_response(core.HTTP_NOT_FOUND, "Source not found")
            return None
        if Path(dst_path).is_symlink() or Path(dst_path).exists():
            # A concurrently created destination is a conflict, never an
            # overwrite: the slave falls back to the ordinary upload path.
            self._send_error_response(core.HTTP_CONFLICT, "Destination already exists")
            return None
        if not links_stay_confined(src, Path(dst_path), local_bucket):
            log.warning(
                f"{ActionLabel.SECURITY} Refused move {src_rel!r} -> {dst_rel!r}: a link inside "
                "would resolve outside the bucket"
            )
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid path")
            return None
        return src_path, dst_path

    def _parse_rename_params(
        self, query: dict, src_path: str, src: Path
    ) -> tuple[str, str, int] | None:
        """Validate the optional rename parameters; None when a check already answered."""
        expected_sha256 = _first(query, "expected_sha256") or ""
        if expected_sha256 and not is_sha256_hex(expected_sha256):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'expected_sha256' parameter")
            return None
        if (
            expected_sha256
            and not src.is_symlink()
            and not src.is_dir()
            # The listing the slave planned against is stale: never move bytes
            # nobody verified — let it fall back to an upload.
            and not self._check_expected_sha(
                query,
                src_path,
                conflict_message="Source content no longer matches the expected checksum",
            )
        ):
            return None
        permissions = _first(query, "permissions") or ""
        if permissions:
            from hsync_common.permissions import is_valid_octal_permissions

            if not is_valid_octal_permissions(permissions):
                self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'permissions' parameter")
                return None
        mtime, _, ok = self._parse_optional_int_param(query, "mtime", minimum=0)
        if not ok:
            return None
        return expected_sha256, permissions, mtime

    def _handle_rename(self, query: dict) -> None:
        """Handle a file/directory move without transferring bytes.

        Same contract as the central server's ``PATCH …/files`` (``src``, ``dst``,
        ``cid``, optional ``expected_sha256``/``mtime``/``permissions``): a slave
        renames a file locally while the master still holds the old path, and
        both sides advertise the same content hash, so moving the master's copy
        converges without re-uploading the bytes.

        A rename vacates the source exactly like a delete and repopulates the
        destination exactly like a creation: this handler records the source
        tombstone, carries the stored version lineage to the new path and refuses
        to overwrite an existing destination.
        """
        if self._reject_duplicate_cid(_first(query, "cid")):
            return

        src_rel = _first(query, "src")
        dst_rel = _first(query, "dst")

        if not src_rel or not dst_rel:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing 'src' or 'dst' parameter")
            return

        local_bucket = self._require_bucket()
        if not local_bucket:
            return

        # Uploads publish under the same locks: what is checked is what is moved,
        # and nothing appears at the destination in between.
        ends = (
            resolve_within(local_bucket, rel, resolve_final=False) for rel in (src_rel, dst_rel)
        )
        with path_locks(*filter(None, ends)):
            self._rename_entry(query, local_bucket, src_rel, dst_rel)

    def _rename_entry(self, query: dict, local_bucket: str, src_rel: str, dst_rel: str) -> None:
        """Check, move and answer one rename, the locks of both ends held."""
        from os import rename

        from hsync_client.p2p.ws.events import deletion_mark, rename_mark

        resolved = self._resolve_rename_paths(local_bucket, src_rel, dst_rel)
        if resolved is None:
            return
        src_path, dst_path = resolved
        src = Path(src_path)

        params = self._parse_rename_params(query, src_path, src)
        if params is None:
            return
        _expected_sha256, permissions, mtime = params

        try:
            # Create parent directory if needed
            dst_parent = str(Path(dst_path).parent)
            if dst_parent and not Path(dst_parent).exists():
                Path(dst_parent).mkdir(parents=True, exist_ok=True)

            # Mark the rename as inbound so the master's filesystem watcher
            # broadcasts the resulting `renamed` event with the originator
            # CID, allowing the sender to discard its own echo.  The CID is
            # only honoured on authenticated requests: without P2P_KEY any P2P
            # peer could spoof another peer's CID and suppress its events.
            if src.is_symlink():
                # The watcher reports a moved link as a deletion plus a creation.
                self._mark_origin(query, deletion_mark(src_path), dst_path)
            else:
                self._mark_origin(query, rename_mark(src_path, dst_path))

            rename(src_path, dst_path)

            # A rename is not an edit: carry the stored version lineage to the
            # destination so the master's arbitration view follows the content.
            from hsync_client.state.lineage import record_dir_rename, record_rename

            if Path(dst_path).is_dir() and not Path(dst_path).is_symlink():
                record_dir_rename(src_path, dst_path, confirmed=True)
            else:
                record_rename(src_path, dst_path, confirmed=True)

            if permissions:
                from hsync_client.utils.permissions import set_permissions, set_permissions_on_dir

                # A directory keeps the owner rwx floor: a peer-supplied ``000``
                # must never lock the master out of its own storage (ADR-0026).
                if Path(dst_path).is_dir():
                    self._mark_origin(query, dst_path)
                    set_permissions_on_dir(dst_path, permissions)
                else:
                    set_permissions(dst_path, permissions)
            if mtime > 0 and not Path(dst_path).is_dir():
                # Apply the uploader's raw mtime with the same far-future clamp
                # the central server applies: an absurd value must not win every
                # tie-break (ADR-0023).
                clamped = clamp_incoming_raw_mtime(mtime, utc_now_epoch())
                mtime = int(clamped) if clamped != mtime else mtime
                os.utime(dst_path, (mtime, mtime))

            # The move vacated the source path: keep the empty directory alive
            # with a sentinel, exactly like a delete does.
            self._ensure_sentinel_in_parent(src_path)

            content: dict = {"info": "Renamed successfully"}
            dst_file = File.get(dst_path)
            if dst_file is not None:
                from hsync_client.state.sync_state import version_info_for_path

                content["file"] = file_entry(dst_file, local_bucket)
                version = version_info_for_path(dst_path)
                if version is not None:
                    content["version"] = version
            self._send_json_response(core.HTTP_OK, content)

        except Exception as e:
            log.error(f"Error renaming {src_path} -> {dst_path}: {e}")
            self._send_error_response(core.HTTP_INTERNAL_ERROR, f"Rename error: {e}")

    def _read_deleted_files(self, rel_path: str) -> list[File] | None:
        """Read the descendant list a directory DELETE carries; None once refused."""
        raw = self.headers.get("Content-Length") or ""
        length = int(raw) if raw.isascii() and raw.isdigit() else -1
        if length > DELETE_LIST_MAX_BYTES:
            self._reject_unread_body(core.HTTP_CONTENT_TOO_LARGE, "Request body too large")
            return None
        if length <= 0:
            self._reject_unread_body(core.HTTP_BAD_REQUEST, "Missing list of deleted files")
            return None
        body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict) or set(payload) != {"files"}:
                raise ValueError("expected exactly 'files'")
            if isinstance(payload["files"], list) and len(payload["files"]) > DELETE_LIST_MAX_FILES:
                raise ValueError("too many entries")
            data = {"path": rel_path.strip("/"), "files": payload["files"]}
            return Dir.from_dict(data, str(core.CONFIG.get("LOCAL_BUCKET", ""))).files
        except ValueError:
            # Malformed JSON and undecodable bytes are ValueErrors too.
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid list of deleted files")
            return None

    def _refuse_unseen_deletion(self, query: dict, full_path: str) -> bool:
        """Answer 409 when the file is not a version the deleting peer knew.

        ``expected_sha256`` is the content the peer deleted and ``vclock`` the
        clock of its deletion marker. Modification beats deletion (add-wins,
        ADR-0003). A request that names neither protects only an unsent edit.
        """
        from hsync_client.state.lineage import last_known_version
        from hsync_client.sync.tree_delete import holds_unsent_edit

        expected = _first(query, "expected_sha256") or ""
        raw_vclock = _first(query, "vclock") or ""
        if expected and not is_sha256_hex(expected):
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'expected_sha256' parameter")
            return True
        vclock = parse_vclock(decode_wire_vclock(raw_vclock)) if raw_vclock else None
        if raw_vclock and vclock is None:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Invalid 'vclock' parameter")
            return True
        if not expected and not vclock:
            covered = not holds_unsent_edit(full_path)
        elif Path(full_path).name == HSYNCKEEP_FILENAME:
            covered = True
        else:
            current = File.get(full_path)
            base_hash, version = last_known_version(full_path)
            # The recorded clock describes the recorded content only.
            recorded = current is not None and base_hash == current.sha256sum
            covered = current is not None and deletion_covers(
                expected,
                vclock,
                current.sha256sum,
                version["vclock"] if version and recorded else None,
            )
        if covered:
            return False
        log.info(f'{ActionLabel.DELETE} Kept "{full_path}": the deleting peer never saw it')
        self._send_error_response(core.HTTP_CONFLICT, "File has a version the peer never saw")
        return True

    def _handle_delete(self, query: dict) -> None:
        """Handle file/directory deletion from client."""
        rel_path = _first(query, "path")
        is_dir = _first(query, "is_dir", "false").lower() == "true"

        # A directory DELETE carries a body: it is read before any other answer,
        # so the connection stays usable.
        listed: list[File] = []
        if is_dir:
            entries = self._read_deleted_files(rel_path or "")
            if entries is None:
                return
            listed = entries

        if self._reject_duplicate_cid(_first(query, "cid")):
            return

        if not rel_path:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing 'path' parameter")
            return

        # Peer-supplied path is untrusted: validated and confined to the bucket
        # (rejects traversal, absolute paths and sibling-prefix confusion).
        # resolve_final=False keeps a symlink AT this path as the LINK entry, so
        # "delete the link" never dereferences and deletes the target file.
        resolved = self._resolve_confined_path(rel_path, resolve_final=False)
        if resolved is None:
            return
        full_path, _ = resolved

        # An upload publishes under the same lock: the version checked here is the
        # one removed.
        with path_lock(full_path):
            self._delete_entry(query, full_path, is_dir=is_dir, listed=listed)

    def _delete_entry(
        self, query: dict, full_path: str, *, is_dir: bool, listed: list[File]
    ) -> None:
        """Check, remove and answer one confined path, its lock held."""
        from hsync_client.p2p.ws.events import deletion_mark

        if not (Path(full_path).is_symlink() or Path(full_path).exists()):
            # Already deleted, return success. No mark_inbound_origin is
            # recorded here, so if another concurrent request's rmtree fires
            # a `deleted` event for this path it will broadcast with the
            # master CID (echo not suppressed on the originator).
            log.debug(
                f"[DELETE-API] already-deleted branch: path={full_path} is_dir={is_dir} "
                f"origin_cid={_first(query, 'cid')}"
            )
            self._send_json_response(core.HTTP_OK, {"info": "File already deleted"})
            return

        if (
            not is_dir
            and not Path(full_path).is_symlink()
            and self._refuse_unseen_deletion(query, full_path)
        ):
            return

        # Mark the deletion as inbound so the resulting `deleted` event from the
        # filesystem watcher is broadcast with the originator's CID.
        # The CID is always recorded for accurate logging; only authenticated
        # CIDs are used for echo suppression (consume_inbound_origin gate).
        origin_cid = self._valid_origin(query)
        marked = self._mark_origin(query, deletion_mark(full_path)) is not None
        log.debug(
            f"[DELETE-API] delete branch: path={full_path} is_dir={is_dir} "
            f"origin_cid={origin_cid} marked={marked} p2p_key_set={bool(core.CONFIG.get('P2P_KEY'))}"
        )

        try:
            if Path(full_path).is_symlink():
                # Remove the LINK entry, never its target: the is_dir branch's
                # rmtree would dereference a dir-symlink and destroy the target
                # tree. A file-symlink is structurally a link too.
                os.remove(full_path)
            elif is_dir:
                # A recursive delete is authoritative for its whole subtree:
                # until it completes, no concurrent create/upload/event may
                # materialise anything inside it (see hsync_common.deletions),
                # or the rmtree would fail with ENOTEMPTY and leave the tree
                # half present.
                begin_tree_delete(full_path)
                try:
                    self._remove_deleted_tree(full_path, listed)
                finally:
                    end_tree_delete(full_path)
            else:
                # The bytes go to this device's trash first (ADR-0056): a peer's
                # deletion must stay as recoverable here as a local one. Imported
                # here because the sync engine is a lazy dependency of this module.
                from hsync_client.sync.trash import delete_local_file, store_for_local_bucket

                delete_local_file(store_for_local_bucket(core.CONFIG), full_path)
                parent = str(Path(full_path).parent)
                if Path(full_path).name == HSYNCKEEP_FILENAME:
                    # Sentinel removed — the directory is no longer an
                    # intentional empty directory: drop it (and any ancestor the
                    # removal emptied) instead of leaving a shell behind.
                    self._prune_empty_ancestors(parent)
                elif origin_cid:
                    # A peer deleted this file. When it was the directory's last
                    # entry, the shell left here is the residue of that deletion,
                    # not an intentional empty directory: ``GET /dirs`` advertises
                    # every directory on disk, so keeping it (with or without a
                    # ``.hsynckeep``) makes the folder the peer removed reappear
                    # there on its next reconcile. Dropping the shell lets the
                    # deletion converge. An *intentional* empty directory carries
                    # a ``.hsynckeep``, so it is never empty and survives this.
                    self._prune_empty_ancestors(parent)
                else:
                    # No originating peer (local tooling on the endpoint):
                    # preserve the directory the deletion vacated.
                    self._ensure_sentinel_in_parent(full_path)

            self._send_json_response(core.HTTP_OK, {"info": "Deleted successfully"})

        except Exception as e:
            log.error(f"Error deleting {full_path}: {e}")
            self._send_error_response(core.HTTP_INTERNAL_ERROR, f"Delete error: {e}")

    @staticmethod
    def _remove_deleted_tree(root: str, listed: list[File]) -> None:
        """Apply a directory DELETE: only what the sender listed is removed.

        The files are parked in this device's trash first (ADR-0056). Imported
        here because the sync engine is a lazy dependency of this module.
        """
        from hsync_client.sync.trash import (
            delete_local_file,
            delete_local_tree,
            store_for_local_bucket,
        )
        from hsync_client.sync.tree_delete import holds_unsent_edit, remove_listed_tree

        store = store_for_local_bucket(core.CONFIG)

        def remove_file(path: str, deleted_hash: str | None) -> bool:
            with path_lock(path):
                if holds_unsent_edit(path, deleted_hash):
                    return False
                delete_local_file(store, path)
            return True

        def remove_whole(_covered: list[str]) -> None:
            delete_local_tree(store, root)
            rmtree_converging(root)

        bucket = str(core.CONFIG.get("LOCAL_BUCKET", ""))
        remove_listed_tree(root, listed, bucket, remove_file=remove_file, remove_whole=remove_whole)

    @staticmethod
    def _ensure_sentinel_in_parent(path: str) -> None:
        """Create a .hsynckeep sentinel if *path*'s parent is now empty.

        A delete or a move vacates the container; the marker preserves the
        directory structure during sync.
        """
        from hsync_client.sync.sentinels import ensure_sentinel

        parent = str(Path(path).parent)
        if not parent or not Path(parent).exists() or not Path(parent).is_dir():
            return
        ensure_sentinel(parent)

    def _prune_empty_ancestors(self, dir_path: str) -> None:
        """Remove *dir_path* and its empty ancestors, never the bucket root."""
        bucket = str(core.CONFIG.get("LOCAL_BUCKET", ""))
        if bucket:
            prune_empty_ancestors(dir_path, keep_root=bucket)

    def _reject_inside_tree_delete(self, full_path: str) -> bool:
        """Refuse to materialise anything inside a subtree being deleted (409).

        A ``DELETE … is_dir=true`` closes its tree for the whole duration of the
        removal (``hsync_common.deletions``). A concurrent create, upload or
        rename into it would recreate what the caller asked to remove: the
        rmtree would then fail with ENOTEMPTY and the deletion would never
        converge. Refusing is safe — the peer that still holds the content
        re-offers it on the next reconcile, after the delete finished.
        """
        if not covered_by_tree_delete(full_path):
            return False
        log.debug(f'[TREE-DELETE] Refused a write inside an in-flight delete: "{full_path}"')
        self._send_error_response(core.HTTP_CONFLICT, "Path is being deleted")
        return True

    def _handle_create_dir(self, query: dict) -> None:
        """Handle directory creation from a slave peer.

        Creates the directory (and any missing parents) inside the local
        bucket, applies optional permissions, records the originator CID for
        echo suppression, and creates a ``.hsynckeep`` sentinel if the new
        directory is empty so the sync engine preserves it.
        """
        if self._reject_duplicate_cid(_first(query, "cid")):
            return

        rel_path = _first(query, "path")
        if not rel_path:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing 'path' parameter")
            return

        # Peer-supplied path is untrusted: validated and confined to the bucket
        # (rejects traversal, absolute paths and sibling-prefix confusion).
        resolved = self._resolve_confined_path(rel_path)
        if resolved is None:
            return
        full_path, local_bucket = resolved
        if should_skip(rel_path, is_dir=True):
            self._send_error_response(core.HTTP_FORBIDDEN, "Excluded by the ignore rules")
            return

        if self._reject_inside_tree_delete(full_path):
            return

        origin_cid = self._valid_origin(query)
        authenticated = bool(core.CONFIG.get("P2P_KEY"))
        try:
            # Only mark inbound origin if the directory doesn't already
            # exist: an already-existing directory means the slave is
            # echoing a directory it received from us via broadcast, so
            # the mark must not be recorded (it would paint the slave's
            # CID over a genuinely local path, causing later local
            # events to be misattributed as REMOTE).
            #
            # mkdir(parents=True) below also creates every missing ancestor,
            # and the master's watcher fires a create event for each of them;
            # those events must carry the slave's CID too, otherwise they
            # would be logged/broadcast as local creates (no echo
            # suppression possible on the slaves). Mark every missing
            # ancestor BEFORE the mkdir.
            if origin_cid:
                from hsync_client.p2p.ws.events import mark_inbound_origin

                bucket_path = Path(local_bucket)
                for candidate in Path(full_path).parents:
                    # Only candidates that are the bucket itself or live
                    # inside it are eligible; ancestors above the bucket
                    # root are never touched by the mkdir below.
                    if not (candidate == bucket_path or bucket_path in candidate.parents):
                        continue
                    if not candidate.exists():
                        mark_inbound_origin(str(candidate), origin_cid, authenticated=authenticated)
                if not Path(full_path).exists():
                    # A symlink *inside* the bucket pointing outside it must not
                    # redirect the mkdir into the out-of-bucket location (the
                    # path was already confined via resolve_within, which resolves
                    # existing symlink components — a symlink that would escape is
                    # rejected there). Nothing extra is needed here: resolve_within
                    # returns None when the path crosses an escaping symlink.
                    mark_inbound_origin(full_path, origin_cid, authenticated=authenticated)

            # The optional mode keeps the owner rwx floor, so a peer-supplied one
            # like ``000`` can never lock the master out of its own storage.
            from hsync_client.utils.permissions import make_dir_with_permissions

            make_dir_with_permissions(full_path, _first(query, "permissions"))

            # The directory itself is born here, so its empty-directory sentinel is
            # created here too: the serving role's local pass
            # (``hsync_client/p2p/master_maintenance.py::local_reconcile``) creates one
            # only on its next interval, and until then ``empty_dir_states`` —
            # which matches the sentinel identity held by the peers — reports this
            # folder as ``to_upload`` on every device, so the folder row never
            # settles.
            from hsync_client.sync.sentinels import ensure_sentinel

            ensure_sentinel(full_path)

            # This request path creates the directory directly (there is no
            # event-driven apply on a master), so it is the only place that can
            # tell the front-end the folder is now in place here. Emitted after
            # the permissions step: a failure there must not report the
            # folder as settled.
            emit_event(UiEventName.dir_status, path=full_path, state="synced")

            self._send_json_response(core.HTTP_CREATED, {"info": "Directory created successfully"})

        except Exception as e:
            log.error(f"Error creating directory {full_path}: {e}")
            self._send_error_response(core.HTTP_INTERNAL_ERROR, f"Create dir error: {e}")

    def _handle_symlink(self, query: dict) -> None:
        """Handle symlink creation from a slave peer (structural replication).

        The peer sends the (path, target) pair; the master materialises the
        LINK itself — never the target content. A target escaping the bucket
        is rejected; an existing file/link at the destination is replaced.
        Mirrors the central server's ``POST /symlinks`` semantics so remote
        mode and P2P mode behave identically.
        """
        if self._reject_duplicate_cid(_first(query, "cid")):
            return

        from hsync_common.path_validation import is_safe_symlink_target

        from hsync_client.sync.update import materialize_symlink_preserving

        rel_path = _first(query, "path")
        target = _first(query, "target")

        if not rel_path or not target:
            self._send_error_response(core.HTTP_BAD_REQUEST, "Missing 'path' or 'target' parameter")
            return

        # Peer-supplied link path is untrusted: validated and confined to the
        # bucket WITHOUT dereferencing the final component — an existing link
        # at the destination must be replaced as the LINK, never its target.
        resolved = self._resolve_confined_path(rel_path, resolve_final=False)
        if resolved is None:
            return
        full_path, local_bucket = resolved

        if self._reject_inside_tree_delete(full_path):
            return

        # The target must stay inside the bucket (an escaping target would
        # plant a symlink to arbitrary local files on the master).
        if not is_safe_symlink_target(full_path, target, local_bucket):
            log.warning(
                f"{ActionLabel.SECURITY} Symlink target escapes bucket, "
                f'not creating: "{full_path}" -> "{target}"'
            )
            self._send_error_response(core.HTTP_FORBIDDEN, "Target escapes bucket")
            return

        try:
            # Mark the path as inbound so the master's watcher rebroadcasts
            # the symlink event with the originator CID (echo suppression).
            self._mark_origin(query, full_path)

            result = materialize_symlink_preserving(full_path, target, local_bucket)
            if result is SymlinkResult.CREATED:
                self._send_json_response(core.HTTP_CREATED, {"status": "created"})
            elif result is SymlinkResult.UNCHANGED:
                self._send_json_response(core.HTTP_OK, {"status": "already exists"})
            elif result is SymlinkResult.SKIPPED_UNSUPPORTED:
                # This host cannot create symlinks (Windows without Developer
                # Mode): the upload succeeded structurally, the link is skipped
                # on this side instead of failing the peer's cycle forever.
                self._send_json_response(core.HTTP_OK, {"status": "skipped"})
            elif result is SymlinkResult.REFUSED_NON_EMPTY:
                log.warning(
                    f"{ActionLabel.SECURITY} Refusing to replace non-empty directory "
                    f'with symlink: "{full_path}"'
                )
                self._send_error_response(
                    core.HTTP_BAD_REQUEST, "Cannot replace non-empty directory"
                )
            elif result is SymlinkResult.UNSAFE_TARGET:
                log.warning(
                    f"{ActionLabel.SECURITY} Symlink target escapes bucket, "
                    f'not creating: "{full_path}" -> "{target}"'
                )
                self._send_error_response(core.HTTP_FORBIDDEN, "Target escapes bucket")
            else:
                self._send_error_response(
                    core.HTTP_BAD_REQUEST, "Missing 'path' or 'target' parameter"
                )
        except Exception as e:
            log.error(f"Error creating symlink {full_path}: {e}")
            self._send_error_response(core.HTTP_INTERNAL_ERROR, f"Symlink error: {e}")
