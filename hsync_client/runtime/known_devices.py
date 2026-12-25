# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Last known name of each peer, so an offline or silent device stays recognisable.

Names are self-declared display text learned from admitted sessions and from the
master's roster. This store is therefore separate from the certificate pins and
no decision reads it: an unreadable file costs readability, never a sync.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from pathlib import Path

from hsync_common.device_name import is_valid_device_name
from hsync_common.ids import is_valid_cid, short_cid
from hsync_common.state_paths import state_path
from hsync_common.time_utils import utc_now_iso
from loguru import logger as log

from hsync_client.trust.store import JsonStore, StoreError

__all__ = ["KnownDeviceStore", "known_device_name", "remember_device", "remember_devices"]

# Peers declare their own CID, so the file must not grow with what they send.
MAX_KNOWN_DEVICES = 256


class KnownDeviceStore(JsonStore):
    """Disk-backed map of a CID to ``{"name", "named_at"}``, oldest evicted first."""

    label = "known-devices store"

    def __init__(self, path: Path | None = None) -> None:
        super().__init__(path or state_path("known_devices.json"))

    def _load_unlocked(self) -> dict[str, dict[str, str]]:
        data = super()._load_unlocked()
        for cid, record in data.items():
            if (
                not is_valid_cid(cid)
                or not isinstance(record, dict)
                or not is_valid_device_name(record.get("name"))
                or not isinstance(record.get("named_at"), str)
            ):
                raise StoreError(f"{self.label} is corrupt")
        return data

    def names(self) -> dict[str, str]:
        """Return every known name by CID."""
        with self._transaction():
            return {cid: record["name"] for cid, record in self._load_unlocked().items()}

    def update(self, names: Mapping[str, str]) -> None:
        """Record *names* by CID, in one write."""
        with self._transaction():
            data = self._load_unlocked()
            now = utc_now_iso()
            data.update({cid: {"name": name, "named_at": now} for cid, name in names.items()})
            while len(data) > MAX_KNOWN_DEVICES:
                del data[min(data, key=lambda key: (key in names, data[key]["named_at"]))]
            self._save_unlocked(data)


_lock = threading.Lock()
# The names of the store at that path; log lines and events look names up often.
_cache: tuple[Path, dict[str, str]] | None = None


def _names_unlocked(store: KnownDeviceStore) -> dict[str, str]:
    global _cache
    if _cache is None or _cache[0] != store.path:
        try:
            names = store.names()
        except StoreError as exc:
            log.warning(f"Device names are unavailable: {exc}")
            names = {}
        _cache = (store.path, names)
    return _cache[1]


def known_device_name(cid: object) -> str | None:
    """Return the last name *cid* declared, or ``None``."""
    if not is_valid_cid(cid):
        return None
    with _lock:
        return _names_unlocked(KnownDeviceStore()).get(str(cid))


def remember_device(cid: str, name: object) -> None:
    """Record the name an admitted peer declared; a no-op when it is unchanged."""
    remember_devices({cid: name})


def remember_devices(declared: Mapping[str, object]) -> None:
    """Record the names of a roster, writing only when one changed.

    The short CID a roster shows for an unnamed device is not a name. A roster
    larger than the store keeps its first devices, so an unchanged one never
    evicts and rewrites its own names.
    """
    usable = {
        cid: name
        for cid, name in declared.items()
        if is_valid_cid(cid)
        and isinstance(name, str)
        and is_valid_device_name(name)
        and name != short_cid(cid)
    }
    kept = dict(list(usable.items())[:MAX_KNOWN_DEVICES])
    store = KnownDeviceStore()
    with _lock:
        names = _names_unlocked(store)
        changed = {cid: name for cid, name in kept.items() if names.get(cid) != name}
        if not changed:
            return
        for cid in kept:
            names.pop(cid, None)
        names.update(kept)
        while len(names) > MAX_KNOWN_DEVICES:
            del names[next(iter(names))]
        try:
            store.update(kept)
        except StoreError as exc:
            log.warning(f"Could not remember device names: {exc}")
