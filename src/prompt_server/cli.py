"""Console script surface for the local server."""

from __future__ import annotations

from collections.abc import Sequence

from .config import load_settings
from .server import create_server


def main(argv: Sequence[str] | None = None) -> None:
    """Load startup configuration and launch the server."""
    raise NotImplementedError("Milestone 1A: prompt-server --config")
