# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The descendant list a directory deletion carries."""

from pathlib import Path

from hsync_common.hashing import compute_sha256


def listed(bucket: Path, directory: str) -> list[dict]:
    """List every file and link under *directory*, as the sender saw it."""
    return [
        {
            "filepath": path.relative_to(bucket).as_posix(),
            "sha256sum": None if path.is_symlink() else compute_sha256(str(path)),
        }
        for path in sorted((bucket / directory).rglob("*"))
        if path.is_symlink() or path.is_file()
    ]
