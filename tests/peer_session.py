# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Session helpers for tests that talk to this process's p2p serving stack.

They open a session directly in the serving authority, as the handshake would,
for tests whose subject is what an authenticated caller may then do.
"""

from hsync_client.p2p.peer_session import authority, bearer

SESSION_CID = "TestSessionX123456789"


def session_headers(cid: str = SESSION_CID) -> dict[str, str]:
    """Headers of an authenticated request by the device *cid*."""
    return {"Authorization": bearer(authority.mint(cid)), "X-Client-Id": cid}
