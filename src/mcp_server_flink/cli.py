"""Command-line entry point."""

from __future__ import annotations

import os
import sys
from collections.abc import Sequence

from . import __version__
from .config import ConfigError, insecure_auth_targets, load_settings
from .server import build_server


def main(argv: Sequence[str] | None = None) -> None:
    try:
        settings, args = load_settings(argv)
    except ConfigError as exc:
        print(f"mcp-server-flink: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    if args.version:
        print(__version__)
        return

    insecure = insecure_auth_targets(settings)
    if insecure and os.environ.get("FLINK_ALLOW_INSECURE_AUTH", "").lower() not in ("1", "true"):
        print(
            "mcp-server-flink: refusing to send credentials over cleartext HTTP to "
            + ", ".join(insecure)
            + "; use https:// or set FLINK_ALLOW_INSECURE_AUTH=true",
            file=sys.stderr,
        )
        raise SystemExit(2)

    server = build_server(settings)
    if settings.transport == "streamable-http":
        server.run("streamable-http", host=settings.host, port=settings.port)
    else:
        server.run("stdio")
