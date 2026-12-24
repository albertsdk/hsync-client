"""Override ``EnvSettings`` fields for one ``run_sync`` / config-build call."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch

from hsync_client.config.model import EnvSettings, get_env_settings


@contextmanager
def patched_env_settings(**fields: Any) -> Iterator[EnvSettings]:
    """Make the config resolvers read the ambient settings with ``fields`` replaced.

    The override reaches ``hsync_client.config.build`` and
    ``hsync_client.config.runtime_resolvers`` (the modules that read the settings
    by name); a field set to ``None`` reads as unset whatever the environment holds.
    """
    settings = get_env_settings().model_copy(update=fields)
    with (
        patch("hsync_client.config.build.get_env_settings", return_value=settings),
        patch("hsync_client.config.runtime_resolvers.get_env_settings", return_value=settings),
    ):
        yield settings
