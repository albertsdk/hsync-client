# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An upload whose connection drops is resumed from the bytes already received."""

import hashlib
import os
import socket
import struct
import time
from unittest.mock import patch

import pytest
import requests

from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.utils.paths import is_inflight_partial

from .p2p_helpers import unauth_write_config

NAME = "big.bin"
CONTENT = os.urandom(1024 * 1024)
BOUNDARY = "hsync-test-boundary"


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _fields(content: bytes, offset: int, **extra: str) -> dict[str, str]:
    return {
        "cid": "test_cid_12345678901",
        "path": "",
        "size": str(len(content)),
        "sha256sum": _sha(content),
        "offset": str(offset),
        **extra,
    }


class _Master:
    """A running p2p master and the requests a sender makes to it."""

    def __init__(self, port: int, root) -> None:
        self.port = port
        self.root = root
        self.part = root / f"{NAME}.hsync-part"
        self.url = f"http://localhost:{port}/api/v1/buckets/test/files"

    def status(self, content: bytes) -> tuple[str, int]:
        params = {"filename": NAME, "sha256sum": _sha(content), "size": len(content)}
        body = requests.get(f"{self.url}/upload-status", params=params, timeout=5).json()
        return body["status"], body["offset"]

    def upload(self, content: bytes, offset: int) -> requests.Response:
        files = {"file": (NAME, content[offset:])}
        return requests.post(self.url, files=files, data=_fields(content, offset), timeout=5)

    def interrupted_upload(
        self, content: bytes, offset: int, sent: int, *, reset: bool = False, **extra: str
    ) -> None:
        """Announce the whole body, send *sent* bytes of the file, then drop the link."""
        head = "".join(
            f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'
            for key, value in _fields(content, offset, **extra).items()
        )
        head += (
            f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="file"; '
            f'filename="{NAME}"\r\n\r\n'
        )
        body = head.encode() + content[offset:]
        request = (
            "POST /api/v1/buckets/test/files HTTP/1.1\r\nHost: localhost\r\n"
            f"Content-Type: multipart/form-data; boundary={BOUNDARY}\r\n"
            f"Content-Length: {len(body) + len(BOUNDARY) + 8}\r\n\r\n"
        ).encode()
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as link:
            link.sendall(request + body[: len(head) + sent])
            self._wait(self._receiving)
            time.sleep(0.2)  # let the master drain what the kernel buffered
            if reset:
                link.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self._wait(lambda: not self._receiving())

    def _receiving(self) -> bool:
        from hsync_client.utils import paths

        return any(NAME in path for path in tuple(paths._inflight_partials))

    @staticmethod
    def _wait(condition) -> None:
        deadline = time.monotonic() + 5
        while not condition():
            assert time.monotonic() < deadline, "the master did not reach the expected state"
            time.sleep(0.01)


@pytest.fixture
def config(tmp_path):
    return unauth_write_config(tmp_path)


@pytest.fixture
def master(tmp_path, config):
    port = get_free_port()
    server = P2PServer(port=port)
    server.start()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", config):
        yield _Master(port, tmp_path)
    server.stop()


@pytest.mark.parametrize("reset", [False, True], ids=["closed", "reset"])
def test_a_dropped_upload_resumes_and_completes(master, reset):
    master.interrupted_upload(CONTENT, 0, 600_000, reset=reset)

    status, offset = master.status(CONTENT)
    assert status == "resumable"
    assert 0 < offset <= 600_000
    assert master.part.read_bytes() == CONTENT[:offset]

    assert master.upload(CONTENT, offset).status_code == 201
    assert (master.root / NAME).read_bytes() == CONTENT
    assert not master.part.exists()


def test_a_second_drop_keeps_the_progress_of_both_attempts(master):
    master.interrupted_upload(CONTENT, 0, 300_000)
    _, first = master.status(CONTENT)
    master.interrupted_upload(CONTENT, first, 300_000)
    status, second = master.status(CONTENT)

    assert status == "resumable"
    assert second > first
    assert master.part.read_bytes() == CONTENT[:second]


def test_the_kept_part_is_released_for_the_leftover_sweep(master):
    master.interrupted_upload(CONTENT, 0, 300_000)

    assert master.part.exists()
    assert not is_inflight_partial(str(master.part))


def test_an_edited_file_starts_over(master):
    """Appending the new version to the old bytes could only fail the checksum."""
    master.interrupted_upload(CONTENT, 0, 300_000)
    edited = os.urandom(len(CONTENT))

    assert master.status(edited) == ("new", 0)
    assert master.upload(edited, 0).status_code == 201
    assert (master.root / NAME).read_bytes() == edited


def test_an_offset_probed_on_another_version_is_resynced(master):
    """The part may change version between the sender's probe and its upload."""
    master.interrupted_upload(CONTENT, 0, 300_000)
    offset = master.part.stat().st_size
    edited = os.urandom(len(CONTENT))

    response = master.upload(edited, offset)

    assert response.status_code == 202
    assert response.json()["offset"] == 0
    assert master.part.read_bytes() == CONTENT[:offset]


def test_a_drop_during_a_resync_keeps_the_part(master):
    """The body of a diverged offset is discarded, the stored bytes are not."""
    master.part.write_bytes(CONTENT[:1000])

    master.interrupted_upload(CONTENT, 500, 300_000)

    assert master.part.read_bytes() == CONTENT[:1000]


def test_a_dropped_compressed_upload_leaves_nothing(master):
    """A compressed body cannot be resumed."""
    import zstandard as zstd

    frame = zstd.ZstdCompressor().compress(CONTENT)
    master.interrupted_upload(frame, 0, 600_000, compressed="true", size=str(len(CONTENT)))

    assert list(master.root.glob("*.hsync-part")) == []


def test_a_dropped_receive_only_submission_leaves_nothing(master):
    """A receive-only share never resumes, so a kept part would be garbage."""
    with patch(
        "hsync_client.p2p.endpoints.upload.temporary_host_direction",
        return_value="download-only",
    ):
        master.interrupted_upload(CONTENT, 0, 300_000)

    assert list(master.root.glob("*.hsync-part")) == []
