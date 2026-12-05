from __future__ import annotations

import pytest

from mcp_server_flink.config import ConfigError, Settings, insecure_auth_targets, load_settings


def settings(argv: list[str] | None = None, **env: str) -> Settings:
    return load_settings(argv or [], env)[0]


def test_defaults() -> None:
    s = settings()
    assert s.rest_url == "http://localhost:8081"
    assert s.sql_gateway_url is None
    assert s.allow_write is False
    assert s.verify_tls is True
    assert s.timeout == 30.0
    assert s.transport == "stdio"
    assert s.host == "127.0.0.1"
    assert s.log_level == "WARNING"


def test_env() -> None:
    s = settings(
        FLINK_REST_URL="https://flink.example.com:8443/",
        FLINK_SQL_GATEWAY_URL="https://gw.example.com",
        FLINK_TIMEOUT="12.5",
        FLINK_MCP_ALLOW_WRITE="true",
        FLINK_VERIFY_TLS="false",
        FLINK_SQL_MAX_ROWS="50",
        FLINK_SQL_TIMEOUT="5",
        FLINK_MCP_TRANSPORT="streamable-http",
        FLINK_MCP_PORT="9000",
        FLINK_MCP_LOG_LEVEL="debug",
    )
    assert s.rest_url == "https://flink.example.com:8443"
    assert s.sql_gateway_url == "https://gw.example.com"
    assert s.timeout == 12.5
    assert s.allow_write is True
    assert s.verify_tls is False
    assert s.sql_max_rows == 50
    assert s.sql_default_rows == 50
    assert s.sql_timeout == 5.0
    assert s.transport == "streamable-http"
    assert s.port == 9000
    assert s.log_level == "DEBUG"


def test_flags_override_env() -> None:
    s = settings(
        ["--rest-url", "http://a:1", "--allow-write", "--timeout", "3", "--no-verify-tls"],
        FLINK_REST_URL="http://b:2",
    )
    assert s.rest_url == "http://a:1"
    assert s.allow_write is True
    assert s.timeout == 3.0
    assert s.verify_tls is False


def test_ca_bundle() -> None:
    assert settings(FLINK_CA_BUNDLE="/etc/ca.pem").verify_tls == "/etc/ca.pem"


def test_credentials_in_url_are_moved_out() -> None:
    s = settings(FLINK_REST_URL="https://alice:s3cret@flink.example.com/")
    assert s.rest_url == "https://flink.example.com"
    assert s.username == "alice"
    assert s.password == "s3cret"
    assert s.basic_auth() == ("alice", "s3cret")


def test_credentials_are_not_in_repr() -> None:
    s = settings(FLINK_USERNAME="alice", FLINK_PASSWORD="s3cret", FLINK_TOKEN="tok")
    assert "s3cret" not in repr(s)
    assert "tok" not in repr(s)


def test_token_wins_over_basic_auth() -> None:
    s = settings(FLINK_USERNAME="alice", FLINK_PASSWORD="pw", FLINK_TOKEN="tok")
    assert s.auth_headers() == {"Authorization": "Bearer tok"}
    assert s.basic_auth() is None


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({"FLINK_REST_URL": "flink:8081"}, "http:// or https://"),
        ({"FLINK_REST_URL": "ftp://flink"}, "http:// or https://"),
        ({"FLINK_SQL_GATEWAY_URL": "gateway"}, "FLINK_SQL_GATEWAY_URL"),
        ({"FLINK_TIMEOUT": "soon"}, "FLINK_TIMEOUT must be a number"),
        ({"FLINK_TIMEOUT": "-1"}, "positive"),
        ({"FLINK_MCP_ALLOW_WRITE": "maybe"}, "true or false"),
        ({"FLINK_PASSWORD": "pw"}, "FLINK_USERNAME"),
        ({"FLINK_MCP_TRANSPORT": "sse"}, "stdio or streamable-http"),
        ({"FLINK_MCP_LOG_LEVEL": "loud"}, "log level"),
    ],
)
def test_invalid(env: dict[str, str], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        settings(**env)


def test_insecure_auth_targets() -> None:
    assert insecure_auth_targets(settings(FLINK_REST_URL="http://remote:8081")) == []
    remote = settings(FLINK_REST_URL="http://remote:8081", FLINK_TOKEN="t")
    assert insecure_auth_targets(remote) == ["http://remote:8081"]
    local = settings(FLINK_REST_URL="http://localhost:8081", FLINK_TOKEN="t")
    assert insecure_auth_targets(local) == []
    tls = settings(FLINK_REST_URL="https://remote", FLINK_TOKEN="t")
    assert insecure_auth_targets(tls) == []
