# mcp-server-flink

[![CI](https://github.com/hashroute3/mcp-server-flink/actions/workflows/ci.yml/badge.svg)](https://github.com/hashroute3/mcp-server-flink/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/mcp-server-flink)](https://pypi.org/project/mcp-server-flink/)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/hashroute3/mcp-server-flink/badge)](https://scorecard.dev/viewer/?uri=github.com/hashroute3/mcp-server-flink)

An MCP server for Apache Flink. It lets an MCP client inspect a self-managed
Flink cluster through the Flink REST API and query it through the Flink SQL
Gateway, read-only by default.

- **21 tools**: 13 read-only REST tools, 5 SQL Gateway tools and 3 job control
  tools that only exist when you opt in with `--allow-write`.
- **`diagnose_job`** checks a job's state, restarts, exceptions, checkpoints,
  backpressure and watermarks in one call and returns a short list of
  findings, worst first, with the innermost exception cause and the likely
  bottleneck vertex.
- **A SQL guard** that refuses anything but `SELECT`, `WITH`, `VALUES`, `SHOW`,
  `DESCRIBE` and `EXPLAIN` of a query before it reaches Flink (see
  [Safety model](#safety-model)).
- **Bounded output**: lists are paginated, stack traces are reduced to their
  causes and a few frames, SQL results stop at a row limit and a timeout.
- **Tested against real clusters**: unit tests for every tool, and live tests
  that run every tool against Flink 1.20 and 2.3 in Docker.

<!-- mcp-name: io.github.hashroute3/mcp-server-flink -->

## Install

Python 3.10 or later.

```bash
uvx mcp-server-flink --help        # run without installing
pip install mcp-server-flink       # or install it
```

The server needs network access to the JobManager's REST port (8081 by
default) and, for the SQL tools, to a running SQL Gateway (8083 by default).

### Docker

```bash
docker build -t mcp-server-flink .
docker run -i --rm \
  -e FLINK_REST_URL=http://host.docker.internal:8081 \
  -e FLINK_SQL_GATEWAY_URL=http://host.docker.internal:8083 \
  mcp-server-flink
```

The image runs the server over stdio as a non-root user. Use
`host.docker.internal` to reach a Flink cluster on the host machine.

## Configure your MCP client

Most MCP clients accept a JSON block like this one (in Cursor it goes in
`.cursor/mcp.json`; VS Code uses the same fields under `servers` in
`.vscode/mcp.json`):

```json
{
  "mcpServers": {
    "flink": {
      "command": "uvx",
      "args": ["mcp-server-flink"],
      "env": {
        "FLINK_REST_URL": "http://localhost:8081",
        "FLINK_SQL_GATEWAY_URL": "http://localhost:8083"
      }
    }
  }
}
```

To allow job control and write SQL, add `"--allow-write"` to `args`.

To serve over streamable HTTP instead of stdio:

```bash
mcp-server-flink --transport streamable-http --host 127.0.0.1 --port 8000
# the MCP endpoint is http://127.0.0.1:8000/mcp
```

The HTTP transport has no authentication of its own; keep it on localhost or
behind a proxy that authenticates clients.

## Configuration

Flags override environment variables.

| Variable | Flag | Default | Meaning |
|---|---|---|---|
| `FLINK_REST_URL` | `--rest-url` | `http://localhost:8081` | JobManager REST API |
| `FLINK_SQL_GATEWAY_URL` | `--sql-gateway-url` | unset | SQL Gateway REST API; the SQL tools are off without it |
| `FLINK_USERNAME`, `FLINK_PASSWORD` | | unset | HTTP basic auth, sent to both APIs |
| `FLINK_TOKEN` | | unset | Bearer token, sent to both APIs (wins over basic auth) |
| `FLINK_VERIFY_TLS` | `--no-verify-tls` | `true` | Verify TLS certificates |
| `FLINK_CA_BUNDLE` | | unset | CA bundle file for TLS verification |
| `FLINK_TIMEOUT` | `--timeout` | `30` | HTTP timeout in seconds |
| `FLINK_MCP_ALLOW_WRITE` | `--allow-write` | `false` | Register job control tools, allow any single SQL statement |
| `FLINK_SQL_MAX_ROWS` | | `1000` | Upper bound for `run_sql`'s `max_rows` (default 100) |
| `FLINK_SQL_TIMEOUT` | | `30` | Default `run_sql` timeout in seconds |
| `FLINK_MCP_TRANSPORT` | `--transport` | `stdio` | `stdio` or `streamable-http` |
| `FLINK_MCP_HOST`, `FLINK_MCP_PORT` | `--host`, `--port` | `127.0.0.1`, `8000` | Bind address for streamable HTTP |
| `FLINK_MCP_LOG_LEVEL` | | `WARNING` | Log level (logs go to stderr) |

Credentials can also be given in the URL (`https://user:pass@host`); they are
moved out of it before the URL is used or shown. They never appear in logs or
error messages. The server refuses to send credentials over plain `http://` to
a host other than localhost unless `FLINK_ALLOW_INSECURE_AUTH=true` is set.

## Tools

### Cluster and jobs (Flink REST API, read-only)

| Tool | What it returns |
|---|---|
| `cluster_overview` | Flink version, task managers, slots, job counts by state |
| `get_jobmanager_config` | Effective JobManager configuration, filterable and paginated (Flink masks secret values) |
| `list_jobs` | Jobs, newest first, filterable by state and name, paginated |
| `get_job` | State, timings and vertices: parallelism, task states, record counts, upstream vertices; optionally the execution config |
| `get_job_exceptions` | Latest failure and exception history: innermost cause, cause chain and a few frames |
| `get_checkpoints` | Counts, latest completed/failed/savepoint/restored, duration and size statistics, recent history, configuration |
| `get_backpressure` | Backpressure level and highest backpressure/busy ratios per vertex |
| `get_job_metrics` | Job metrics, or vertex metrics aggregated over subtasks (min/max/avg/sum/skew); lists names when none are given |
| `get_watermarks` | Per vertex: lowest and highest input watermark, subtasks without one, lag behind wall-clock time |
| `diagnose_job` | Findings from all of the above, worst first, with an overall status |
| `list_taskmanagers` | Task managers with slots, CPU and memory |
| `get_taskmanager` | One task manager: resources, memory configuration, JVM and GC metrics, allocated slots |
| `get_taskmanager_metrics` | Task manager metrics; lists names when none are given |

### SQL Gateway

| Tool | Read-only | What it does |
|---|---|---|
| `run_sql` | yes, unless `--allow-write` | Runs one statement and returns columns and rows, bounded by `max_rows` and `timeout_seconds` |
| `list_catalogs` | yes | Catalogs and the current catalog |
| `list_databases` | yes | Databases in a catalog |
| `list_tables` | yes | Tables and views in a database |
| `describe_table` | yes | Columns with type, nullability, key, computed expression and watermark |

### Job control (only with `--allow-write`)

| Tool | Annotations | What it does |
|---|---|---|
| `trigger_savepoint` | not read-only, not destructive | Takes a savepoint; the job keeps running |
| `stop_job_with_savepoint` | destructive | Takes a savepoint and stops the job (optionally draining) |
| `cancel_job` | destructive, idempotent | Cancels the job without a savepoint |

Every tool carries MCP annotations (`readOnlyHint`, `destructiveHint`,
`idempotentHint`, `openWorldHint`) so clients can decide what to confirm.

### What `diagnose_job` checks

| Check | Finding |
|---|---|
| state | Failed, failing or restarting (critical, with the root cause); stuck in created/initializing; vertices not running; no free slots |
| restarts | `numRestarts` greater than zero |
| exceptions | Exceptions in the history; a warning when the latest is less than 15 minutes old |
| checkpoints | Checkpointing disabled; failed checkpoints, especially when the latest attempt failed; last completed checkpoint older than three intervals; none completed since start |
| backpressure | Backpressured vertices, and the likely bottleneck: a downstream vertex that is not backpressured itself |
| watermarks | Some subtasks of a vertex without a watermark (idle partitions); a vertex without a watermark while upstream has one; watermarks far behind wall-clock time |

Example, for a job that failed on bad input:

```json
{
  "job_id": "f3294d73321fb06d4de2fcc1182582d4",
  "state": "FAILED",
  "status": "critical",
  "summary": "The job has failed. Root cause: NumberFormatException: For input string: '72da'. Invalid character found.",
  "findings": [{"severity": "critical", "check": "state", "message": "The job has failed. Root cause: ..."}],
  "checked": ["state", "restarts", "exceptions"]
}
```

## Safety model

**Read-only by default.** Without `--allow-write` the job control tools are not
registered at all, and `run_sql` goes through a guard before anything is sent
to the gateway:

1. A lexer that follows Flink's lexical rules splits the input into tokens:
   `--` and `/* */` comments (including `/*+ hints */`) are dropped, and
   `'...'` strings (with `''` escapes; a backslash escapes nothing in Flink
   SQL), `` `...` `` and `"..."` quoted parts are kept as single tokens.
   Unterminated strings or comments are rejected, as is any character outside
   a literal that Flink would not accept there (zero-width spaces, a BOM,
   non-breaking spaces, a full-width semicolon...).
2. The input must contain exactly one statement. A trailing semicolon is fine;
   a semicolon inside a string or a quoted identifier is not a separator.
3. The statement must start with `SELECT`, `WITH`, `VALUES`, `SHOW`,
   `DESCRIBE`/`DESC` or `EXPLAIN` (a query may be parenthesized), and `EXPLAIN`
   may only explain a query.
4. No word that changes data, metadata or session state may appear anywhere
   outside literals and comments: `INSERT`, `UPDATE`, `DELETE`, `MERGE`,
   `CREATE`, `DROP`, `ALTER`, `EXECUTE`, `STATEMENT`, `BEGIN`, `SET`, `RESET`,
   `CALL`, `COMPILE`, `ANALYZE`, `STOP`, `ADD`, `REMOVE`, `LOAD`, `UNLOAD`,
   `USE` and a few more. This catches `INSERT` hidden in a CTE or a subquery.
   A column that happens to be called `update` must be quoted
   (`` `update` ``). `SHOW CREATE TABLE` is allowed.
5. Words are compared after Unicode NFKC normalization, so full-width letters
   do not get past the check.

With `--allow-write`, any single statement is accepted except those that load
code into the gateway: `ADD JAR`, `REMOVE JAR`, `LOAD MODULE`, `UNLOAD MODULE`
and `CREATE FUNCTION ... USING JAR` are always refused. `run_sql` is then
annotated as destructive.

Things to know:

- A `SELECT` on an unbounded source starts a Flink job. `run_sql` collects rows
  until `max_rows` or `timeout_seconds`, then closes the operation, which
  cancels that job.
- The server keeps one gateway session per client connection, so temporary
  tables created with `--allow-write` stay visible to later calls. Read-only
  mode cannot change session state (`SET` and `USE` are refused).
- Read-only SQL still reads data. `SHOW CREATE TABLE` prints connector options,
  which can include credentials stored in the catalog. Point the server at a
  gateway whose catalogs the client is allowed to see.
- The guard is a second line of defence. The first is the access the
  configured Flink credentials have.

## How this differs from other Flink MCP servers

Checked in December 2026; each project may have changed since.

| | mcp-server-flink | [Ashfaqbs/apache-flink-mcp-server](https://github.com/Ashfaqbs/apache-flink-mcp-server) | [Cledar/flink-mcp](https://github.com/Cledar/flink-mcp) | [mcp-confluent](https://github.com/confluentinc/mcp-confluent) Flink tools |
|---|---|---|---|---|
| Target | Self-managed Flink: REST API and SQL Gateway | Self-managed Flink: REST API, several named connections | Self-managed Flink: SQL Gateway | Confluent Cloud for Apache Flink only |
| Cluster and job inspection | Jobs, vertices, exceptions, checkpoints, backpressure, job, vertex and task manager metrics, watermarks, configuration | Cluster info, jobs, job details, exceptions, job metrics, task managers and their metrics, vertex backpressure, uploaded JARs | Gateway info only | Statements, compute pools, statement exceptions |
| SQL | `run_sql` and catalog tools, behind a read-only guard by default | Not covered | Sessions, session configuration, queries with row and time limits, result paging, stopping a query's job; statements are passed through as given | Create, list, read and delete statements; catalog and table tools |
| One-call diagnosis | `diagnose_job` | Not covered | Not covered | Statement health check, issue detection and query profile |
| Write operations | Only with `--allow-write`, annotated as destructive | No job control; has an e-mail notification tool | Always available | Statement creation and deletion |
| Tests | Mocked unit tests for every tool and the guard; live tests on Flink 1.20 and 2.3 | No test suite in the repository | Mocked tests and integration tests against a gateway | Unit and integration tests |
| Packaging | PyPI, console script, stdio and streamable HTTP | Run from source or Docker | PyPI (`flink-mcp`) | npm |

Confluent's diagnostics are the closest match to `diagnose_job`, for Flink
statements on Confluent Cloud. [hakkiburakalks/flink-mcp-server](https://github.com/hakkiburakalks/flink-mcp-server)
also offers a read-only REST server with a `diagnose_job` tool, multi-cluster
and Kubernetes discovery, but no SQL Gateway tools. This project combines REST
diagnostics with guarded SQL access to clusters you run yourself.

## MCP conformance

CI runs the official [MCP conformance suite](https://github.com/modelcontextprotocol/conformance)
against the server over streamable HTTP (spec version 2025-11-25):
initialize, session lifecycle, ping, `tools/list`, `resources/list`,
`prompts/list`, multiple SSE streams and DNS rebinding protection. The other
scenarios exercise the suite's own fixture tools, prompts and resources
(`test_image`, `test_prompt_with_arguments` and so on), so they do not apply
to this server. Run it locally with `scripts/conformance.sh` (needs Node.js).

## Development

```bash
uv sync
uv run ruff check . && uv run ruff format --check .
uv run pyright
uv run pytest                      # unit tests; live tests are skipped
scripts/live-test.sh               # live tests on Flink 1.20.5 and 2.3.0 in Docker
scripts/live-test.sh 2.3.0         # one version
scripts/conformance.sh             # MCP conformance suite (needs Node.js)
```

The live cluster runs as the Compose project `flinkmcp` on `127.0.0.1:18081`
(REST) and `127.0.0.1:18083` (gateway). See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache License 2.0. Apache Flink and Flink are trademarks of the Apache
Software Foundation; this project is not affiliated with or endorsed by it.
