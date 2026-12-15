"""Resolve and patch symbols across the ``hsync_client.sync`` submodules.

The sync engine was split into cohesive modules; a test that used to patch the
single flat module patches the name on **every** sync module that has it, which
preserves the old single-namespace behaviour for by-value imports.
"""

from __future__ import annotations

import importlib
from contextlib import ExitStack, contextmanager
from types import ModuleType
from unittest.mock import MagicMock, patch

_SUBMODULES = [
    "cycle",
    "cycle_state",
    "collisions",
    "tombstones",
    "listings",
    "transfers",
    "sentinels",
    "maintenance",
    "folder_size",
    "failures",
    "deletions",
    "directories",
    "reconcile",
    "update",
    "paths",
    "arbitration",
    "empty_dirs",
    "event_dispatch",
    "event_queue",
    "file_event_handler",
    "inbound_queue",
    "poller",
    "preview",
    "temporary",
    "trash",
    "watcher",
]

_UNSET = object()


def sync_module_for(module: str) -> ModuleType:
    """Return the ``hsync_client.sync.<module>`` module for a patch target."""
    return importlib.import_module(f"hsync_client.sync.{module}")


def _sync_modules() -> list[ModuleType]:
    return [sync_module_for(name) for name in _SUBMODULES]


@contextmanager
def patch_sync(name: str, new: object = _UNSET, **kwargs: object):
    """Patch ``name`` on every sync module that has it, yielding the mock."""
    target = new if new is not _UNSET else MagicMock()
    if isinstance(target, MagicMock):
        if "return_value" in kwargs:
            target.return_value = kwargs["return_value"]
        if "side_effect" in kwargs:
            target.side_effect = kwargs["side_effect"]
    modules = [module for module in _sync_modules() if hasattr(module, name)]
    with ExitStack() as stack:
        for module in modules:
            stack.enter_context(patch.object(module, name, target))
        yield target
