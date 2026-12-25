# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Symlink materialization in both directions."""

from pathlib import Path

from hsync_common.models.symlink import Symlink
from hsync_common.path_validation import (
    resolve_within,
)
from hsync_common.symlink_fs import SymlinkResult
from loguru import logger as log
from requests import RequestException

from hsync_client.config.constants import (
    HTTP_TIMEOUT_DEFAULT,
    ActionLabel,
)
from hsync_client.config.model import CONFIG
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.utils.fs_ops import remove_with_retry
from hsync_client.utils.http import bucket_uri, get_ssl_verify
from hsync_client.utils.http import http_post as post
from hsync_client.utils.paths import absolute_path_length_ok, path_lock

# =============================================================================
# Symlink Structural Replication
# =============================================================================
#
# Symlinks are replicated STRUCTURALLY: the (path, target) pair travels the
# sync channel and the receiver recreates the link. Never the target content.
# This is the reconcile (full-sync) counterpart of the realtime WS `symlink`
# event. Both server mode and P2P mode use the same HTTP surface: the central
# server exposes POST /symlinks; the P2P master exposes the same route
# (p2p_server.py) so the client code is transport-agnostic.


def _local_symlink_relpath(link: Symlink) -> str | None:
    """Return the bucket-relative path of *link*'s local filepath.

    The link produced by the reconcile is already bucket-relative (built via
    ``Symlink.from_dict`` with prefix strip); realtime watchers may pass an
    absolute path. Both forms are normalized to the wire ``path`` parameter.
    """
    if not link.filepath:
        return None
    fp = str(link.filepath)
    bucket = CONFIG.get("LOCAL_BUCKET", "")
    if bucket and Path(fp).is_absolute():
        try:
            fp = str(Path(fp).relative_to(bucket))
        except ValueError:
            return None
    return fp.lstrip("/") or None


def materialize_symlink_local(link: Symlink) -> bool:
    """Recreate *link* locally as a symlink; return True on success.

    The link location is confined to LOCAL_BUCKET WITHOUT dereferencing the
    final component; the target must stay inside the bucket (``is_safe_symlink_target``).
    An existing link at the path is replaced, a regular file is preserved first
    (``materialize_symlink_preserving``); a non-empty directory is refused.
    Mirrors the inbound-event materialisation (event_dispatch._apply_symlink).
    """
    bucket = CONFIG.get("LOCAL_BUCKET", "")
    if not bucket or not link.filepath or link.target is None:
        return False
    local = resolve_within(bucket, link.filepath, resolve_final=False)
    if local is None:
        log.warning(f'{ActionLabel.SECURITY} Rejected unsafe symlink path: "{link.filepath}"')
        return False
    if not absolute_path_length_ok(local):
        log.warning(
            f'{ActionLabel.SKIP} Path exceeds this platform limit; skipping symlink "{local}"'
        )
        return False
    # Imported here: the sync package imports the transfer layer.
    from hsync_client.sync.update import materialize_symlink_preserving

    result = materialize_symlink_preserving(str(local), link.target, bucket)
    if result is SymlinkResult.CREATED:
        log.info(f'{ActionLabel.SYMLINK} Created symlink: "{local}" -> "{link.target}"')
        return True
    if result is SymlinkResult.UNCHANGED:
        return True
    if result is SymlinkResult.MISSING_TARGET:
        log.warning(f'{ActionLabel.SECURITY} Refusing symlink with empty target: "{local}"')
    elif result is SymlinkResult.UNSAFE_TARGET:
        log.warning(
            f"{ActionLabel.SECURITY} Symlink target escapes bucket, not creating: "
            f'"{local}" -> "{link.target}"'
        )
    elif result is SymlinkResult.REFUSED_NON_EMPTY:
        log.warning(
            f"{ActionLabel.SECURITY} Refusing to replace non-empty directory with "
            f'symlink: "{local}"'
        )
    return False


def upload_symlink(link: Symlink) -> None:
    """Upload a symlink structurally to the remote (server in remote mode,
    P2P master in P2P mode — the same POST /symlinks surface)."""
    rel = _local_symlink_relpath(link)
    if rel is None or not link.target:
        log.warning(
            f"{ActionLabel.SECURITY} Cannot derive bucket-relative path for symlink "
            f'"{link.filepath}"'
        )
        return
    # An absolute target refers to THIS host's layout and is not portable:
    # relativize it against the link's directory (rsync munge semantics) so
    # every peer mounts the same reference. Escaping targets yield None.
    # ``wire_symlink_target`` requires the link's ABSOLUTE path: the reconcile
    # builds ``link.filepath`` bucket-relative, so resolve it first (a bare
    # relative path would be resolved against the process cwd, producing a
    # bogus ``../../…`` wire target).
    from hsync_common.path_validation import wire_symlink_target

    if Path(link.filepath).is_absolute():
        abs_link_path = link.filepath
    else:
        abs_link_path = str(Path(CONFIG["LOCAL_BUCKET"]) / link.filepath)
    wire_target = wire_symlink_target(abs_link_path, link.target, CONFIG["LOCAL_BUCKET"])
    if wire_target is None:
        log.warning(
            f"{ActionLabel.SECURITY} Symlink target escapes bucket, "
            f'not uploading: "{link.filepath}" -> "{link.target}"'
        )
        emit_event(
            UiEventName.security_rejected,
            op="upload_symlink",
            path=rel,
            message="symlink target escapes bucket",
        )
        return
    uri = bucket_uri(CONFIG, "symlinks")
    params = {"path": rel, "target": wire_target, "cid": CONFIG.get("CID", "")}
    try:
        response = post(
            uri,
            params=params,
            headers=CONFIG["REQUEST_HEADERS"],
            verify=get_ssl_verify(),
            timeout=CONFIG.get("HTTP_TIMEOUT", HTTP_TIMEOUT_DEFAULT),
        )
    except RequestException as e:
        log.error(f'Upload symlink failed for "{rel}": {e}')
        emit_event(UiEventName.transfer_failed, op="upload_symlink", file=rel, message=str(e))
        return
    if response.status_code in (200, 201):
        emit_event(UiEventName.transfer, op="upload_symlink", file=rel)
    elif response.status_code in (400, 403):
        log.warning(
            f'{ActionLabel.SECURITY} Remote refused symlink "{rel}" -> '
            f'"{wire_target}" (status {response.status_code})'
        )
        emit_event(
            UiEventName.security_rejected,
            op="upload_symlink",
            path=rel,
            message=f"remote refused symlink: {response.status_code}",
        )
    else:
        log.error(f'Upload symlink "{rel}": unexpected status {response.status_code}')


def download_symlink(
    link: Symlink,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> None:
    """Materialise a remote symlink entry locally as a link."""
    with path_lock(str(Path(CONFIG["LOCAL_BUCKET"]) / (link.filepath or ""))):
        if materialize_symlink_local(link) and link.filepath:
            inventory_observer.remove_file(link.filepath)


def delete_symlink_local(
    link: Symlink,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> None:
    """Remove a local link that a peer deleted; never its target."""
    local = Path(CONFIG["LOCAL_BUCKET"]) / link.filepath
    with path_lock(str(local)):
        current = Symlink.get(str(local))
        if current is None or (current.target, current.ctime) != (link.target, link.ctime):
            return  # replaced since the listing
        remove_with_retry(str(local))
    log.info(f'{ActionLabel.DELETE} "{local}" (deleted by a peer)')
    emit_event(UiEventName.transfer, op="delete", file=str(local))
    inventory_observer.remove_file(link.filepath)
