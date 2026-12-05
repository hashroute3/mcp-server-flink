from __future__ import annotations

import httpx
import pytest
import respx

from mcp_server_flink.client import (
    FlinkApiError,
    FlinkNotFound,
    FlinkRestClient,
    FlinkTimeout,
    FlinkUnavailable,
    SqlGatewayClient,
    strip_class_prefix,
    summarize_java_error,
)
from mcp_server_flink.config import Settings

from .conftest import GATEWAY, MISSING_JOB, REST, not_found

pytestmark = pytest.mark.anyio

GATEWAY_PARSE_ERROR = (
    "<Exception on server side:\n"
    "org.apache.flink.table.gateway.api.utils.SqlGatewayException: Failed to fetchResults.\n"
    "\tat org.apache.flink.table.gateway.rest.handler.statement.FetchResultsHandler.handleRequest"
    "(FetchResultsHandler.java:91)\n"
    "Caused by: org.apache.flink.table.gateway.service.utils.SqlExecutionException: "
    "Failed to execute the operation abc.\n"
    "\tat x.Y.z(Y.java:1)\n"
    "\t... 48 more\n"
    "Caused by: org.apache.flink.table.api.SqlParserException: SQL parse failed. "
    'Encountered "SELEC" at line 1, column 1.\n'
    "\tat x.Y.z(Y.java:1)\n"
    "\nEnd of exception on server side>"
)


def test_summarize_java_error_keeps_the_causes() -> None:
    text = summarize_java_error(GATEWAY_PARSE_ERROR)
    assert text.startswith('SqlParserException: SQL parse failed. Encountered "SELEC"')
    assert "SqlExecutionException" in text
    assert "\tat " not in text
    assert "End of exception" not in text


def test_summarize_java_error_bounds_length() -> None:
    text = summarize_java_error("java.lang.RuntimeException: " + "x" * 5000)
    assert len(text) <= 403


def test_summarize_plain_text() -> None:
    assert summarize_java_error("Bad request") == "Bad request"


def test_strip_class_prefix() -> None:
    assert strip_class_prefix("org.apache.flink.FooException: bad") == "FooException: bad"
    assert strip_class_prefix("java.lang.NullPointerException") == "NullPointerException"
    assert strip_class_prefix("Job failed: x.y") == "Job failed: x.y"


@pytest.fixture
def client() -> FlinkRestClient:
    return FlinkRestClient(REST, Settings(rest_url=REST, timeout=2))


async def test_not_found(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get(f"/jobs/{MISSING_JOB}").respond(404, json=not_found())
    with pytest.raises(FlinkNotFound) as err:
        await client.job(MISSING_JOB)
    assert "FlinkJobNotFoundException: Could not find Flink job" in str(err.value)
    assert "\tat" not in str(err.value)


async def test_server_error(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get("/overview").respond(500, json={"errors": ["Internal server error."]})
    with pytest.raises(FlinkApiError) as err:
        await client.overview()
    assert err.value.status == 500
    assert "HTTP 500" in str(err.value)
    assert err.value.detail == "Internal server error."


async def test_non_json_error(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get("/overview").respond(502, text="<html>Bad gateway</html>")
    with pytest.raises(FlinkApiError, match="Bad gateway"):
        await client.overview()


async def test_non_json_success(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get("/overview").respond(200, text="not json")
    with pytest.raises(FlinkApiError, match="non-JSON"):
        await client.overview()


async def test_timeout(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get("/overview").mock(side_effect=httpx.ReadTimeout("slow"))
    with pytest.raises(FlinkTimeout, match="did not answer GET /overview within 2s"):
        await client.overview()


async def test_connection_refused(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    rest.get("/overview").mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(
        FlinkUnavailable, match=r"cannot reach Flink REST API at http://flink\.test"
    ):
        await client.overview()


async def test_bearer_token_is_sent(rest: respx.MockRouter) -> None:
    route = rest.get("/overview").respond(200, json={})
    client = FlinkRestClient(REST, Settings(rest_url=REST, token="tok"))
    await client.overview()
    assert route.calls.last.request.headers["Authorization"] == "Bearer tok"


async def test_basic_auth_is_sent(rest: respx.MockRouter) -> None:
    route = rest.get("/overview").respond(200, json={})
    client = FlinkRestClient(REST, Settings(rest_url=REST, username="u", password="p"))
    await client.overview()
    assert route.calls.last.request.headers["Authorization"].startswith("Basic ")


async def test_credentials_not_in_errors(rest: respx.MockRouter) -> None:
    rest.get("/overview").mock(side_effect=httpx.ConnectError("refused"))
    client = FlinkRestClient(REST, Settings(rest_url=REST, username="u", password="hunter2"))
    with pytest.raises(FlinkUnavailable) as err:
        await client.overview()
    assert "hunter2" not in str(err.value)


async def test_taskmanager_id_is_escaped(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    route = rest.get("/taskmanagers/10.0.0.1%3A6122-abc%2F..").respond(200, json={})
    await client.taskmanager("10.0.0.1:6122-abc/..")
    assert route.called


async def test_metric_names_are_joined(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    route = rest.get(f"/jobs/{MISSING_JOB}/metrics").respond(200, json=[])
    await client.job_metrics(MISSING_JOB, ["a", "b"])
    assert route.calls.last.request.url.params["get"] == "a,b"


async def test_gateway_requests(gateway: respx.MockRouter) -> None:
    gw = SqlGatewayClient(GATEWAY, Settings(rest_url=REST, sql_gateway_url=GATEWAY))
    gateway.post("/v1/sessions").respond(200, json={"sessionHandle": "s1"})
    gateway.post("/v1/sessions/s1/statements").respond(200, json={"operationHandle": "o1"})
    gateway.get("/v1/sessions/s1/operations/o1/status").respond(200, json={"status": "RUNNING"})
    gateway.delete("/v1/sessions/s1/operations/o1/close").respond(200, json={"status": "CLOSED"})
    gateway.post("/v1/sessions/s1/heartbeat").respond(200, json={})
    gateway.delete("/v1/sessions/s1").respond(200, json={"status": "CLOSED"})
    gateway.get("/v1/info").respond(200, json={"productName": "Apache Flink", "version": "1.20.5"})
    assert await gw.open_session("x") == "s1"
    assert await gw.execute("s1", "SELECT 1") == "o1"
    assert await gw.operation_status("s1", "o1") == "RUNNING"
    await gw.close_operation("s1", "o1")
    await gw.heartbeat("s1")
    await gw.close_session("s1")
    assert (await gw.info())["version"] == "1.20.5"


async def test_backpressure_waits_for_statistics(
    rest: respx.MockRouter, client: FlinkRestClient
) -> None:
    pages = iter([{"status": "deprecated"}, {"status": "ok", "backpressureLevel": "ok"}])
    route = rest.get(f"/jobs/{MISSING_JOB}/vertices/{MISSING_JOB}/backpressure").mock(
        side_effect=lambda _: httpx.Response(200, json=next(pages))
    )
    out = await client.backpressure(MISSING_JOB, MISSING_JOB, delay=0)
    assert out["backpressureLevel"] == "ok"
    assert route.call_count == 2


async def test_backpressure_gives_up(rest: respx.MockRouter, client: FlinkRestClient) -> None:
    route = rest.get(f"/jobs/{MISSING_JOB}/vertices/{MISSING_JOB}/backpressure").respond(
        json={"status": "deprecated"}
    )
    out = await client.backpressure(MISSING_JOB, MISSING_JOB, attempts=3, delay=0)
    assert out == {"status": "deprecated"}
    assert route.call_count == 3
