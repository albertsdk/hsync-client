# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the black-box download helper ``p2p_helpers.response_body``.

A download may be zstd-compressed, and ``requests`` decodes zstd only on some
Python versions. The helper must return the file bytes on all of them (it runs
in the plain unit suite, not behind ``HSYNC_BB_*``).
"""

import io
import os

import pytest
import requests
import zstandard
from urllib3 import HTTPResponse

from tests.p2p_helpers import response_body

_CONTENT = os.urandom(3 * 1024 * 1024)


def _response(body: bytes, headers: dict[str, str]) -> requests.Response:
    raw = HTTPResponse(body=io.BytesIO(body), headers=headers, status=200, preload_content=False)
    request = requests.Request("GET", "https://127.0.0.1/file").prepare()
    return requests.adapters.HTTPAdapter().build_response(request, raw)


@pytest.mark.parametrize("read_first", [False, True], ids=["streamed", "already-read"])
def test_a_zstd_download_returns_the_file_bytes(read_first):
    # Given a compressed download, as the server and a p2p master send it
    body = zstandard.ZstdCompressor().compress(_CONTENT)
    response = _response(body, {"Content-Encoding": "zstd"})
    if read_first:
        assert response.content

    # When the test reads the file it carries
    intact = response_body(response) == _CONTENT

    # Then the bytes are the original ones on every supported Python
    assert intact


def test_an_identity_download_is_returned_unchanged():
    # Given a raw download whose content is itself a zstd file
    body = zstandard.ZstdCompressor().compress(b"archive")

    # When / Then it is not decoded
    assert response_body(_response(body, {})) == body
