# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Under ``ask`` a first-seen master is pinned only when the user confirms it."""

from types import SimpleNamespace

import pytest
from hsync_common.protocol.tls_trust import TrustPolicy
from loguru import logger

from hsync_client.p2p.transport import master_connect
from hsync_client.trust.pinning import default_pin_store

_MASTER = SimpleNamespace(cid="M" * 21, cert_fingerprint="ab" * 32, address="10.0.0.1", port=1)


@pytest.mark.parametrize("prompt", [None, lambda *_args: False], ids=["no terminal", "declined"])
def test_an_unconfirmed_master_is_refused_and_not_pinned(monkeypatch, tmp_path, prompt):
    monkeypatch.setenv("HSYNC_P2P_PIN_FILE", str(tmp_path / "pins.json"))
    monkeypatch.setattr(master_connect, "build_peer_trust_prompt", lambda _config: prompt)
    config = {"REMOTE_BUCKET": "demo", "P2P_TRUST": TrustPolicy.ask}

    assert not master_connect._evaluate_master_pin(config, _MASTER, logger)

    assert default_pin_store().get(_MASTER.cid, "demo") is None
