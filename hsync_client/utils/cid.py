# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""CID log formatting."""

from hsync_client.runtime.known_devices import known_device_name


def describe_cid(cid: object) -> str:
    """Return ``<cid>``, followed by the quoted device name when it is known."""
    name = known_device_name(cid)
    return f'{cid}, "{name}"' if name else str(cid)


def cid_suffix(cid: object) -> str:
    """Return a ``" (CID: <cid>[, "<name>"])"`` log suffix, or ``""`` when *cid* is falsy."""
    return f" (CID: {describe_cid(cid)})" if cid else ""
