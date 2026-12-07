# Contributing

Bug reports, fixes and new tools are welcome.

## Reporting a problem

Open an [issue](https://github.com/hashroute3/mcp-server-flink/issues) with:

- the tool you called and its arguments;
- what it returned, and what you expected;
- your Flink version, and whether the SQL Gateway is involved.

Security problems go through private reporting instead; see
[SECURITY.md](SECURITY.md).

## Sending a change

Changes are made through pull requests to `main`. Every pull request needs the
CI checks (lint, type check, unit tests and live tests on Flink 1.20 and 2.3)
to pass before it is merged.

1. Fork the repository and create a branch from `main`.
2. Make the change, with tests (see below).
3. Run the checks locally:

   ```bash
   uv sync
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run pytest
   scripts/live-test.sh        # needs Docker; starts and stops the cluster
   ```

4. Open a pull request that explains what changes for a user of the server.
   Add a line to the unreleased section of [CHANGELOG.md](CHANGELOG.md) for
   anything a user would notice.

## Requirements for a change

- **Every tool has a unit test** in `tests/test_tools.py` that calls it through
  an MCP client against mocked HTTP, and a live test in `tests/test_live.py`.
  Prefer fixtures captured from a real cluster (`tests/fixtures`) over
  hand-written responses.
- **The SQL guard only gets stricter by accident, never looser.** A change to
  `sql_guard.py` needs tests in `tests/test_sql_guard.py` for the statements it
  newly allows and for the bypasses it must still reject.
- **Tool output stays bounded.** Lists are paginated or truncated, long
  strings are cut, and stack traces are summarized.
- **New tools carry correct annotations.** Anything that changes the cluster
  is registered only with `--allow-write`.
- **Style** is whatever `ruff check`, `ruff format` and `pyright` accept with
  the settings in `pyproject.toml`. Code supports Python 3.10 and later.
- **Credentials never reach logs, errors or tool output.**

## Releases

The maintainer bumps the version in `src/mcp_server_flink/__init__.py` and
`server.json`, dates the CHANGELOG entry, and pushes a `vX.Y.Z` tag. The release
workflow builds the package, publishes it to PyPI through trusted publishing,
creates a GitHub release whose files are signed with Sigstore, and publishes
`server.json` to the MCP Registry. The release fails early if the tag, the
package version and both versions in `server.json` don't all match.
