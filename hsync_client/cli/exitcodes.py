# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Process exit codes for one-shot sync runs.

The numeric contract is owned by :mod:`hsync_common.exit_codes` so the client
and the desktop classify the same code as fatal. This module keeps the
historical client import path (``hsync_client.cli.exitcodes``) stable.
"""

from hsync_common.exit_codes import ExitCode, exit_code_for_result

__all__ = ["ExitCode", "exit_code_for_result"]
