# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The local content a planned download is allowed to replace.

A download is decided by comparing one local version with the remote one, but it
commits later: after the rest of the queue, and after its own body streamed. The
decision covers only the bytes it compared, so they travel with the ``File`` and
are checked again right before the commit.
"""

from pathlib import Path

from hsync_common.models.file import File

_ATTR = "_planned_local_sha256"


def plan_local_content(file: File, sha256sum: str | None) -> None:
    """Record the local digest *file* was compared with (``None`` = no local file)."""
    setattr(file, _ATTR, sha256sum or "")


def has_local_plan(file: File) -> bool:
    """Whether the decision that queued *file* recorded the local content."""
    return hasattr(file, _ATTR)


def local_copy_changed(file: File, abs_path: str) -> bool:
    """True when *abs_path* holds content the decision behind *file* never saw.

    Content equal to the incoming version is not a change (nothing would be
    lost). A file that exists but yields no coherent snapshot is one: it is being
    written, or cannot be read to prove it expendable.
    """
    if not has_local_plan(file) or not Path(abs_path).is_file():
        return False
    current = File.get(abs_path)
    if current is None:
        return True
    return current.sha256sum not in (getattr(file, _ATTR), file.sha256sum)
