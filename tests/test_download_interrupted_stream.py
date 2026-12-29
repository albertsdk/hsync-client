# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A connection lost inside a response body keeps the partial for a resume."""

import hashlib
import io
from pathlib import Path
from unittest.mock import MagicMock, patch

import zstandard as zstd
from hsync_common.constants import PARTIAL_DOWNLOAD_SUFFIX
from hsync_common.models.file import File
from hsync_common.transfer_paths import transfer_sidecar
from urllib3.exceptions import ProtocolError

from hsync_client.transfer.download import download_file

_CONTENT = bytes(range(256)) * 4096


class _DroppedStream(io.BytesIO):
    """A raw urllib3 body whose connection dies after the buffered bytes."""

    def read(self, size: int = -1) -> bytes:
        if chunk := super().read(size):
            return chunk
        raise ProtocolError("Connection broken")


def _response(status: int, headers: dict[str, str]) -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.headers = headers
    return response


def test_a_dropped_compressed_body_is_resumed_from_the_partial(tmp_path):
    file = File(
        filepath="big.bin", sha256sum=hashlib.sha256(_CONTENT).hexdigest(), size=len(_CONTENT)
    )
    compressed = zstd.ZstdCompressor(level=1).compressobj()
    head = compressed.compress(_CONTENT[: len(_CONTENT) // 2]) + compressed.flush(
        zstd.COMPRESSOBJ_FLUSH_BLOCK
    )
    dropped = _response(200, {"Content-Encoding": "zstd"})
    dropped.raw = _DroppedStream(head)
    partial = Path(transfer_sidecar(str(tmp_path / "big.bin"), PARTIAL_DOWNLOAD_SUFFIX))
    requested: list[str] = []

    def get(*_args, headers, **_kwargs):
        requested.append(headers.get("Range", ""))
        if len(requested) == 1:
            return dropped
        offset = partial.stat().st_size
        rest = _response(
            206, {"Content-Range": f"bytes {offset}-{len(_CONTENT) - 1}/{len(_CONTENT)}"}
        )
        rest.iter_content.return_value = [_CONTENT[offset:]]
        return rest

    config = {
        "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
        "REMOTE_BUCKET": "test",
        "REQUEST_HEADERS": {},
        "LOCAL_BUCKET": str(tmp_path),
        "TRANSFER_RETRY_ATTEMPTS": 2,
        "TRANSFER_RETRY_DELAY": 0,
    }
    with (
        patch("hsync_client.transfer.download.CONFIG", config),
        patch("hsync_client.transfer.download.get", side_effect=get),
        patch("hsync_client.transfer.download.get_ssl_verify", return_value=False),
    ):
        download_file(file)

    assert requested[0] == ""
    assert requested[1].startswith("bytes=")
    assert requested[1] != "bytes=0-"
    assert (tmp_path / "big.bin").read_bytes() == _CONTENT
    assert not partial.exists()
