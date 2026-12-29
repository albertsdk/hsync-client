# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The free-space reserve applies to the file an upload lands, not to its wire size."""

from hashlib import sha256
from unittest.mock import patch

import requests
import zstandard

from hsync_client.p2p.server import P2PServer

from .peer_session import session_headers

CID = "TestClientX1234567890"


def test_a_compressed_upload_that_would_not_fit_is_refused(tmp_path):
    content = b"a" * 1000
    server = P2PServer(port=0)
    values = {"LOCAL_BUCKET": str(tmp_path), "P2P_KEY": "secret", "MIN_FREE_DISK_SPACE": 1}
    with patch("hsync_client.p2p.endpoints.core.CONFIG", values):
        server.start()
        try:
            response = requests.post(
                f"http://localhost:{server.port}/api/v1/buckets/test/files",
                data={
                    "cid": CID,
                    "path": "",
                    "size": str(1 << 60),
                    "compressed": "true",
                    "sha256sum": sha256(content).hexdigest(),
                },
                files={"file": ("big.bin", zstandard.ZstdCompressor().compress(content))},
                headers=session_headers(CID),
                timeout=10,
            )
        finally:
            server.stop()

    assert response.status_code == 507
    assert not list(tmp_path.glob("big.bin*"))
