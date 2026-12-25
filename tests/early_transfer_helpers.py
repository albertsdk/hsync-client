# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Shared steps of the black-box early-transfer tests (ADR-0070, ADR-0071)."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from pathlib import Path

MIB = 1024 * 1024
# About five seconds for the file of drop_complete_file.
SLOW_UPLOAD = ("--limit-upload", "20MB")
OPTIONS = ("--early-transfer", "--early-transfer-min-size", "8MB")


def wait_until(condition: Callable[[], object], timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.1)
    return False


def staged_bytes(folder: Path) -> int:
    """Bytes a device holds under a temporary name in its folder."""
    sizes = [0]
    for entry in folder.glob(".hsync-stream-*"):
        try:
            sizes.append(entry.stat().st_size)
        except FileNotFoundError:
            continue
    return max(sizes)


def grow_and_close(path: Path, reader: Path, *, early: bool = True) -> bytes:
    """Record a file next to *reader*, patching its header last like an MP4 muxer.

    With *early* the reader must hold most of it before the close; in every case
    nothing may appear under the final name until then.
    """
    name = path.name
    written = bytearray()
    with open(path, "wb") as stream:
        for _ in range(12):
            chunk = os.urandom(2 * MIB)
            stream.write(chunk)
            stream.flush()
            written += chunk
            time.sleep(0.25)
        if early:
            assert wait_until(lambda: staged_bytes(reader) >= 16 * MIB), (
                f"the reader holds {staged_bytes(reader)} bytes before the close"
            )
        assert not (reader / name).exists()
        stream.seek(0)
        stream.write(b"patched header")
        written[:14] = b"patched header"
    return bytes(written)


def drop_complete_file(folder: Path, outside: Path, reader: Path, name: str = "film.mkv") -> bytes:
    """Move a finished file into *folder*; *reader* must hold much of it before it is stored.

    The sending device needs a limited upload (:data:`SLOW_UPLOAD`), or the transfer
    is over before anything can be observed.
    """
    content = os.urandom(96 * MIB)
    outside.write_bytes(content)
    outside.rename(folder / name)
    assert wait_until(lambda: staged_bytes(reader) >= 32 * MIB), (
        f"the reader holds {staged_bytes(reader)} bytes"
    )
    assert not (reader / name).exists()
    return content


def assert_received(reader: Path, name: str, content: bytes, timeout: float = 40.0) -> None:
    target = reader / name
    assert wait_until(target.exists, timeout), f"{name} never arrived"
    assert target.read_bytes() == content
    assert wait_until(lambda: not list(reader.glob(".hsync-stream-*")), 10)
