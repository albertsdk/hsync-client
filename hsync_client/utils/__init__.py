# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Utility functions for HSYNC Client, split by responsibility.

Import from the submodule that owns a name:

    cid         — CID log suffix
    http        — fingerprint-pinned HTTP sessions, request wrappers, TLS hints
    paths       — path helpers, per-path locks, in-flight partial registry
    permissions — file/directory permission setters (remote-value sanitization)
    ready       — the test-harness ready-file signalling seam
    resources   — host-resource diagnostics (inotify watch limit, open FDs)
    throttle    — bandwidth parsing and schedule-based throttling
"""
