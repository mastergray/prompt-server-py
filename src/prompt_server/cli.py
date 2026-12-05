"""Console script surface for the local server."""

from __future__ import annotations

from argparse import ArgumentParser
from collections.abc import Sequence
from pathlib import Path

from .config import ConfigurationError, load_settings
from .server import create_server


def main(argv: Sequence[str] | None = None) -> None:
    """Load startup configuration and launch the server."""
    parser = ArgumentParser(prog="prompt-server", description="Run a local Prompt Server.")
    parser.add_argument("--config", required=True, type=Path, help="UTF-8 JSON startup settings")
    args = parser.parse_args(argv)
    try:
        create_server(load_settings(args.config)).launch()
    except ConfigurationError as exc:
        parser.error(str(exc))
