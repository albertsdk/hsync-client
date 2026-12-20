# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""CID log formatting."""


def cid_suffix(cid: object) -> str:
    """Return a ``" (CID: <cid>)"`` log suffix, or ``""`` when *cid* is falsy."""
    return f" (CID: {cid})" if cid else ""
