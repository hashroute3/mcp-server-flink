"""Settings, read from environment variables and command-line flags."""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from urllib.parse import urlsplit, urlunsplit

DEFAULT_REST_URL = "http://localhost:8081"
TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
FALSE_VALUES = frozenset({"0", "false", "no", "off"})


class ConfigError(ValueError):
    """The configuration is invalid."""


@dataclass(frozen=True)
class Settings:
    rest_url: str = DEFAULT_REST_URL
    sql_gateway_url: str | None = None
    username: str | None = field(default=None, repr=False)
    password: str | None = field(default=None, repr=False)
    token: str | None = field(default=None, repr=False)
    verify_tls: bool | str = True
    timeout: float = 30.0
    allow_write: bool = False
    sql_max_rows: int = 1000
    sql_default_rows: int = 100
    sql_timeout: float = 30.0
    transport: str = "stdio"
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "WARNING"

    @property
    def has_auth(self) -> bool:
        return bool(self.token or self.username)

    def auth_headers(self) -> dict[str, str]:
        if self.token:
            return {"Authorization": f"Bearer {self.token}"}
        return {}

    def basic_auth(self) -> tuple[str, str] | None:
        if self.username and not self.token:
            return (self.username, self.password or "")
        return None


def _bool(value: str, name: str) -> bool:
    v = value.strip().lower()
    if v in TRUE_VALUES:
        return True
    if v in FALSE_VALUES:
        return False
    raise ConfigError(f"{name} must be true or false, got {value!r}")


def _positive(value: str, name: str, kind: type = float) -> float:
    try:
        number = kind(value)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {value!r}") from None
    if number <= 0:
        raise ConfigError(f"{name} must be positive, got {value!r}")
    return number


def _split_userinfo(url: str, name: str) -> tuple[str, str | None, str | None]:
    """Validate ``url`` and move any ``user:password@`` part out of it.

    The URL is kept without credentials, so it can be shown in errors.
    """
    parts = urlsplit(url.strip())
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ConfigError(f"{name} must be an http:// or https:// URL, got {url!r}")
    user = parts.username
    password = parts.password
    netloc = parts.hostname
    if ":" in netloc:  # IPv6 literal
        netloc = f"[{netloc}]"
    if parts.port:
        netloc += f":{parts.port}"
    clean = urlunsplit((parts.scheme, netloc, parts.path.rstrip("/"), "", ""))
    return clean, user, password


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="mcp-server-flink",
        description=(
            "An MCP server for Apache Flink: inspect jobs through the Flink REST API "
            "and run read-only SQL through the SQL Gateway."
        ),
    )
    p.add_argument("--rest-url", help=f"Flink REST API URL (FLINK_REST_URL, {DEFAULT_REST_URL})")
    p.add_argument(
        "--sql-gateway-url",
        help="SQL Gateway URL (FLINK_SQL_GATEWAY_URL); the SQL tools are off without it",
    )
    p.add_argument(
        "--allow-write",
        action="store_true",
        default=None,
        help="register the job control tools and allow any SQL statement (FLINK_MCP_ALLOW_WRITE)",
    )
    p.add_argument("--timeout", type=float, help="HTTP timeout in seconds (FLINK_TIMEOUT, 30)")
    p.add_argument(
        "--no-verify-tls",
        dest="verify_tls",
        action="store_false",
        default=None,
        help="do not verify TLS certificates (FLINK_VERIFY_TLS=false)",
    )
    p.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        help="MCP transport (FLINK_MCP_TRANSPORT, stdio)",
    )
    p.add_argument("--host", help="bind address for streamable-http (FLINK_MCP_HOST, 127.0.0.1)")
    p.add_argument("--port", type=int, help="port for streamable-http (FLINK_MCP_PORT, 8000)")
    p.add_argument("--version", action="store_true", help="print the version and exit")
    return p


def load_settings(
    argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None
) -> tuple[Settings, argparse.Namespace]:
    """Build Settings from flags, falling back to environment variables."""
    env = os.environ if env is None else env
    args = build_parser().parse_args(argv)

    def get(name: str) -> str | None:
        value = env.get(name)
        return value if value not in (None, "") else None

    rest_raw = args.rest_url or get("FLINK_REST_URL") or DEFAULT_REST_URL
    rest_url, url_user, url_password = _split_userinfo(rest_raw, "FLINK_REST_URL")

    gateway_raw = args.sql_gateway_url or get("FLINK_SQL_GATEWAY_URL")
    gateway_url = None
    if gateway_raw:
        gateway_url, gw_user, gw_password = _split_userinfo(gateway_raw, "FLINK_SQL_GATEWAY_URL")
        url_user = url_user or gw_user
        url_password = url_password or gw_password

    username = get("FLINK_USERNAME") or url_user
    password = get("FLINK_PASSWORD") or url_password
    token = get("FLINK_TOKEN")
    if password and not username:
        raise ConfigError("FLINK_PASSWORD is set but FLINK_USERNAME is not")

    verify: bool | str = True
    if get("FLINK_CA_BUNDLE"):
        verify = str(get("FLINK_CA_BUNDLE"))
    if get("FLINK_VERIFY_TLS") is not None:
        if not _bool(str(get("FLINK_VERIFY_TLS")), "FLINK_VERIFY_TLS"):
            verify = False
    if args.verify_tls is False:
        verify = False

    timeout = args.timeout or (
        _positive(str(get("FLINK_TIMEOUT")), "FLINK_TIMEOUT") if get("FLINK_TIMEOUT") else 30.0
    )
    if timeout <= 0:
        raise ConfigError("--timeout must be positive")

    allow_write = bool(args.allow_write) or (
        _bool(str(get("FLINK_MCP_ALLOW_WRITE")), "FLINK_MCP_ALLOW_WRITE")
        if get("FLINK_MCP_ALLOW_WRITE")
        else False
    )

    max_rows = int(
        _positive(str(get("FLINK_SQL_MAX_ROWS")), "FLINK_SQL_MAX_ROWS", int)
        if get("FLINK_SQL_MAX_ROWS")
        else 1000
    )
    sql_timeout = (
        _positive(str(get("FLINK_SQL_TIMEOUT")), "FLINK_SQL_TIMEOUT")
        if get("FLINK_SQL_TIMEOUT")
        else 30.0
    )

    port = args.port or int(
        _positive(str(get("FLINK_MCP_PORT")), "FLINK_MCP_PORT", int)
        if get("FLINK_MCP_PORT")
        else 8000
    )

    settings = Settings(
        rest_url=rest_url,
        sql_gateway_url=gateway_url,
        username=username,
        password=password,
        token=token,
        verify_tls=verify,
        timeout=float(timeout),
        allow_write=allow_write,
        sql_max_rows=max_rows,
        sql_default_rows=min(100, max_rows),
        sql_timeout=float(sql_timeout),
        transport=args.transport or get("FLINK_MCP_TRANSPORT") or "stdio",
        host=args.host or get("FLINK_MCP_HOST") or "127.0.0.1",
        port=port,
        log_level=(get("FLINK_MCP_LOG_LEVEL") or "WARNING").upper(),
    )
    if settings.transport not in ("stdio", "streamable-http"):
        raise ConfigError(
            f"FLINK_MCP_TRANSPORT must be stdio or streamable-http, got {settings.transport!r}"
        )
    if settings.log_level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        raise ConfigError(f"FLINK_MCP_LOG_LEVEL is not a log level: {settings.log_level!r}")
    return settings, args


def insecure_auth_targets(settings: Settings) -> list[str]:
    """URLs that would receive credentials over cleartext HTTP to a remote host."""
    if not settings.has_auth:
        return []
    out = []
    for url in (settings.rest_url, settings.sql_gateway_url):
        if not url:
            continue
        parts = urlsplit(url)
        if parts.scheme == "http" and parts.hostname not in ("localhost", "127.0.0.1", "::1"):
            out.append(url)
    return out
