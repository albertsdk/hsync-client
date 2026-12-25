# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Persistent device identity for P2P mode (Syncthing-style).

Every hsync installation owns **one** device identity: a stable device ID
plus the TLS keypair used for P2P mode. The identity lives in a single
state directory (``$HSYNC_DEVICE_DIR``, falling back to an OS state dir) so
it survives process restarts:

* the **device ID** is the identity anchor used in TOFU pinning keys
  (``(cid, bucket)``): it never changes unless the whole directory is
  deleted, so pins survive restarts and a *changed certificate for the same
  device ID* is detectable (``[FINGERPRINT CHANGED]``);
* the **keypair** is the cryptographic identity: it may be rotated (delete
  the ``.pem`` files) without changing the device ID — peers then see the
  same device presenting a new fingerprint and refuse it.

Consequences of the one-identity-per-installation model (same as Syncthing):

* multiple instances on one host syncing **different buckets** work out of
  the box (mDNS service names are ``{bucket}-{device_id}``);
* two instances on one host syncing the **same bucket** are the *same*
  device and cannot discover each other — run the second one with a
  separate ``$HSYNC_DEVICE_DIR`` to give it its own identity;
* copying the device directory to another machine clones the device.

The directory also holds the **device name**, the label peers and administrators
read next to the device ID. It is display text: renaming a device changes neither
its ID nor any pin.

The module also provides the per-directory **instance lock**: a cross-process
advisory file lock that refuses to start two hsync processes on the same synced
directory (they would race the same folder UUID in ``state DB`` and
echo each other's watcher events).
"""

from __future__ import annotations

import atexit
import os
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from hsync_common.device_name import (
    default_device_name,
    is_valid_device_name,
    normalize_device_name,
)
from hsync_common.filelock import lock_path_for, try_lock, unlock
from hsync_common.ids import is_valid_cid
from hsync_common.protocol.peer_auth import verify_peer_token
from hsync_common.state_paths import state_path
from loguru import logger as log

from hsync_client.net.tls import CertificateInfo, load_or_create_master_cert

# Environment override for the device identity directory (tests and operators
# who keep state outside the default OS location).
DEVICE_DIR_ENV = "HSYNC_DEVICE_DIR"

# Environment override for the directory holding per-path instance locks.
# Defaults to ``<state dir>/locks``.
LOCKS_DIR_ENV = "HSYNC_LOCKS_DIR"

_DEVICE_ID_FILENAME = "device_id"
_DEVICE_NAME_FILENAME = "device_name"
_LOCK_FILE_MODE = 0o600

__all__ = [
    "DEVICE_DIR_ENV",
    "LOCKS_DIR_ENV",
    "DeviceIdentity",
    "InstanceLock",
    "InstanceLockError",
    "default_device_dir",
    "default_locks_dir",
    "load_or_create_device_identity",
    "read_device_id",
    "reset_device_identity_cache",
    "resolve_device_name",
    "save_device_name",
    "verify_presented_peer_token",
]


def default_device_dir() -> Path:
    """Resolve the device identity dir: ``$HSYNC_DEVICE_DIR`` or the state dir.

    This is the single source of truth for the identity directory:
    ``ssl_utils.default_master_cert_dir`` delegates here. Without an explicit
    override it lives under ``HSYNC_STATE_DIR`` (``<state dir>/device``), so
    relocating the installation state moves the identity with it.
    """
    return state_path("device", override_env=DEVICE_DIR_ENV)


def default_locks_dir() -> Path:
    """Resolve the instance-lock directory.

    ``$HSYNC_LOCKS_DIR``, then ``<state dir>/locks``. Two processes exclude each
    other only when both resolve the same directory, so it must not depend on
    how a process was started: ``$XDG_RUNTIME_DIR`` exists in a login session
    but not under cron, and ``$HSYNC_DEVICE_DIR`` may differ between two
    identities that point at the same folder.
    """
    return state_path("locks", override_env=LOCKS_DIR_ENV)


@dataclass
class DeviceIdentity:
    """The persistent identity of this installation.

    Attributes:
        device_id: Stable 21-char alphanumeric ID (CID_PATTERN-compatible),
            used as the P2P ``cid`` and as the identity anchor in TOFU pins.
        cert_info: The persistent P2P keypair and its fingerprint.
    """

    device_id: str
    cert_info: CertificateInfo


_cached_identity: DeviceIdentity | None = None


def reset_device_identity_cache() -> None:
    """Drop the cached identity (test isolation helper)."""
    global _cached_identity
    _cached_identity = None


def load_or_create_device_identity() -> DeviceIdentity:
    """Load the persistent device identity, creating it on first use.

    Resolution order for the device ID:

    1. ``<device dir>/device_id`` containing a valid CID — reused;
    2. a missing file or invalid content — a fresh ID is generated and
       persisted atomically, under a lock so that two processes starting
       together agree on it.

    A file that exists but cannot be read is an error: replacing it would turn
    this device into another one for every peer.

    The keypair is loaded/created via
    :func:`hsync_client.net.tls.load_or_create_master_cert`, which honours
    the same directory overrides.

    The result is cached process-wide: every caller in one run shares the
    same identity, and identity files are written at most once.

    Raises:
        OSError: The identity files cannot be read or written.
    """
    global _cached_identity
    if _cached_identity is not None:
        return _cached_identity

    device_dir = default_device_dir()
    device_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(device_dir, 0o700)

    id_path = device_dir / _DEVICE_ID_FILENAME
    device_id = _load_device_id(id_path)
    if device_id is None:
        device_id = _create_device_id(id_path)
    else:
        log.info(f"Loaded persistent device ID: {device_id}")

    cert_info = load_or_create_master_cert()
    _cached_identity = DeviceIdentity(device_id=device_id, cert_info=cert_info)
    return _cached_identity


def _load_device_id(id_path: Path) -> str | None:
    """Return the ID stored at *id_path*, or ``None`` when it is missing or invalid."""
    try:
        candidate = id_path.read_bytes().decode("utf-8", errors="replace").strip()
    except FileNotFoundError:
        return None
    return candidate if is_valid_cid(candidate) else None


def _create_device_id(id_path: Path) -> str:
    """Persist a fresh ID, or return the one another process has just stored."""
    from hsync_common.filelock import exclusive_lock
    from hsync_common.fs import atomic_write_text
    from hsync_common.ids import mint_cid

    with exclusive_lock(id_path.with_name(f".{id_path.name}.lock")):
        device_id = _load_device_id(id_path)
        if device_id is not None:
            return device_id
        if id_path.exists():
            log.warning(
                f"Ignoring invalid device ID in {id_path} (must match 21 alphanumeric "
                "chars); generating a fresh device identity"
            )
        device_id = mint_cid()
        atomic_write_text(id_path, device_id + "\n")
    log.info(f"Generated persistent device ID: {device_id}")
    return device_id


def read_device_id() -> str | None:
    """Return the persisted device ID, or ``None`` when p2p mode never ran here."""
    try:
        candidate = (default_device_dir() / _DEVICE_ID_FILENAME).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    return candidate.strip() if is_valid_cid(candidate.strip()) else None


def save_device_name(name: str) -> str:
    """Persist *name* for this installation and return its canonical form.

    Raises:
        ValueError: when *name* is not a valid device name.
    """
    from hsync_common.fs import atomic_write_text

    normalized = normalize_device_name(name)
    device_dir = default_device_dir()
    device_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(device_dir, 0o700)
    atomic_write_text(device_dir / _DEVICE_NAME_FILENAME, normalized + "\n")
    return normalized


def _load_device_name() -> str | None:
    """Return the persisted device name, ignoring an unusable file."""
    path = default_device_dir() / _DEVICE_NAME_FILENAME
    try:
        name = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    except (OSError, UnicodeDecodeError) as exc:
        log.warning(f"Ignoring unreadable device name in {path}: {exc}")
        return None
    if not is_valid_device_name(name):
        log.warning(f"Ignoring invalid device name in {path}")
        return None
    return name


def resolve_device_name(configured: str | None = None) -> str:
    """Return this device's name: *configured*, the persisted one, or the host name.

    *configured* is the already validated ``--device-name``/``HSYNC_DEVICE_NAME``.
    """
    return configured or _load_device_name() or default_device_name()


def verify_presented_peer_token(group_key: str, token: object) -> bool:
    """True iff *token* is the group's peer token for this device's certificate.

    The serving side of ``hsync_common.protocol.peer_auth``: a REST request or a
    WSS ``auth`` frame is admitted only with the token minted for the
    certificate this device serves, so a token captured by an impostor for its
    own certificate is refused here. Consumers: the p2p REST endpoints and the
    master's WSS handshake.
    """
    fingerprint = load_or_create_device_identity().cert_info.fingerprint
    return verify_peer_token(group_key, fingerprint, token)


class InstanceLockError(RuntimeError):
    """Raised when another live hsync process already syncs a directory."""


class InstanceLock:
    """Cross-process advisory lock guarding one synced directory.

    Two hsync processes writing the same local directory corrupt each
    other's folder state in ``state DB`` and
    echo each other's watcher events. The lock is an advisory OS file lock
    (``flock`` on POSIX, a one-byte ``msvcrt.locking`` range on Windows) on a
    file in the locks dir keyed by the directory's canonical path — the OS
    releases it when the holder dies (even on SIGKILL), so it can never go
    stale. The holder's PID is written into the file for diagnostics only;
    liveness is established by the lock, never by the PID file content.

    Acquiring the same path twice in one process is a no-op returning the
    existing lock (in-process runs, e.g. CliRunner tests).
    """

    _held: ClassVar[dict[str, InstanceLock]] = {}
    _atexit_registered: ClassVar[bool] = False

    def __init__(self, path: str) -> None:
        self._key = os.path.realpath(path)
        self._lock_path = lock_path_for(default_locks_dir(), path)
        self._fd: int | None = None

    @property
    def lock_path(self) -> Path:
        return self._lock_path

    @classmethod
    def acquire(cls, path: str) -> InstanceLock:
        """Acquire the lock for *path* or raise :class:`InstanceLockError`.

        The error message names the synced directory and, when readable, the
        PID recorded in the lock file, so the user can find the conflicting
        process.
        """
        key = os.path.realpath(path)
        existing = cls._held.get(key)
        if existing is not None:
            return existing

        lock = cls(path)
        lock._lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock._lock_path, os.O_RDWR | os.O_CREAT, _LOCK_FILE_MODE)
        try:
            locked = try_lock(fd)
        except OSError as exc:
            os.close(fd)
            raise InstanceLockError(
                f"Cannot lock '{lock._lock_path}': {exc}. Refusing to start: without the "
                f"lock, another hsync process syncing '{key}' would go unnoticed."
            ) from exc
        if not locked:
            holder = ""
            try:
                with os.fdopen(os.dup(fd), "r", encoding="utf-8", errors="replace") as f:
                    holder = f.read().strip()
            except OSError:
                pass
            os.close(fd)
            holder_info = f" (pid {holder})" if holder else ""
            raise InstanceLockError(
                f"Another hsync process is already syncing '{key}'{holder_info}. "
                "Refusing to start: two processes on the same directory would "
                "corrupt each other's sync state."
            ) from None

        lock._fd = fd
        try:
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode())
        except OSError:
            # Never leave a held lock without an owner to release it.
            unlock(fd)
            os.close(fd)
            lock._fd = None
            raise
        cls._held[key] = lock
        if not cls._atexit_registered:
            atexit.register(cls.release_all)
            cls._atexit_registered = True
        log.debug(f"Instance lock acquired for '{key}' ({lock._lock_path})")
        return lock

    def release(self) -> None:
        """Release the lock. Idempotent."""
        if self._fd is None:
            return
        unlock(self._fd)
        try:
            os.close(self._fd)
        except OSError:
            pass
        self._fd = None
        type(self)._held.pop(self._key, None)
        log.debug(f"Instance lock released for '{self._key}'")

    @classmethod
    def release_all(cls) -> None:
        """Release every held lock (atexit handler)."""
        for lock in list(cls._held.values()):
            lock.release()
