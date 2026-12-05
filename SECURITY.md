# Security policy

## Supported versions

Security fixes go into the latest release only.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub:
**Security → Report a vulnerability** on this repository
(https://github.com/hashroute3/mcp-server-flink/security/advisories/new).
Please don't open a public issue for them.

You can expect a reply within a week. Once a fix is released, the advisory is
published with credit to the reporter unless you'd rather stay anonymous.

## Scope

In scope, for example:

- a statement that gets past the read-only SQL guard and changes data,
  metadata or session state, or loads code;
- a tool that changes the cluster without `--allow-write`;
- credentials appearing in logs, errors or tool output;
- a tool argument that makes the server call an endpoint other than the one
  the tool is for.

Out of scope: what the configured Flink credentials allow anyway, data that a
read-only query legitimately returns, and the streamable HTTP transport
exposed without an authenticating proxy (it has no authentication of its own).
