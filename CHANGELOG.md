# Changelog

## Unreleased

- CI runs the MCP conformance suite (`scripts/conformance.sh`).
- Releases also publish `server.json` to the MCP Registry.

## 0.1.0 (2026-12-06)

First release.

- 13 read-only tools on the Flink REST API: cluster overview, JobManager
  configuration, jobs, job details, exceptions, checkpoints, backpressure, job
  and vertex metrics, watermarks, task managers and their metrics.
- `diagnose_job`: state, restarts, exceptions, checkpoints, backpressure and
  watermarks in one call, as findings ordered by severity.
- SQL Gateway tools: `run_sql`, `list_catalogs`, `list_databases`,
  `list_tables` and `describe_table`. `run_sql` accepts only read-only
  statements unless the server runs with `--allow-write`, and its results are
  bounded by a row limit and a timeout.
- Job control tools, registered only with `--allow-write`: `cancel_job`,
  `stop_job_with_savepoint` and `trigger_savepoint`.
- stdio and streamable HTTP transports; basic auth, bearer tokens and TLS
  options for both APIs.
- Tested on Flink 1.20.5 and 2.3.0.
