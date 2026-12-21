# Connect an MCP client

[User guide](README.md) · [Local storage](setup.md#local-storage)

The Model Context Protocol (MCP) server gives agents and other tools read-only
access to the local SQLite database over standard input and output. Clients can
read recorded prompts, outputs, and span attributes. Connect only clients you
trust with that data.

## Configure the client

Run `ottyel` first to create the database and collect telemetry. Then add
this entry to your client's MCP configuration so it can launch `ottyel mcp`.

```json
{
  "mcpServers": {
    "ottyel": {
      "command": "ottyel",
      "args": ["mcp"]
    }
  }
}
```

If your client can't find `ottyel`, use the absolute path to the binary as
`command`. If you started the receiver with `--db-path`, set `args` as shown
below, using the absolute path to that database.

```json
["mcp", "--db-path", "/path/to/ottyel.db"]
```

Try asking the client to find the most recent failed trace, identify the
first failing span, and show the logs linked to that span.

## Tools

| Tool | Use |
| --- | --- |
| `search_traces` | Find requests by service, text, error status, or time window. |
| `get_trace` | Inspect all spans for a `traceId`. |
| `search_logs` | Filter logs by severity, correlation, `traceId`, or `spanId`. |
| `search_metrics` | Find metric summaries by service, text, or time window. |
| `search_llm` | Find LLM calls and their aggregates. |
| `get_llm_timeline` | Follow prompts, tool calls, and outputs for a `traceId` and `spanId`. |

## Resources

| Resource | Contents |
| --- | --- |
| `ottyel://overview` | Counts and services |
| `ottyel://traces/recent` | Recent trace summaries |
| `ottyel://logs/recent` | Recent log records |
| `ottyel://metrics/recent` | Recent metric summaries |
| `ottyel://llm/recent` | Recent LLM calls |
| `ottyel://llm/rollups` | Totals by model, provider, and service |

## Resource templates

Replace the placeholders with IDs from the search results.

| Template | Contents |
| --- | --- |
| `ottyel://trace/{trace_id}` | Spans in a trace |
| `ottyel://logs/{trace_id}` | Logs linked to a trace |
| `ottyel://llm/{trace_id}/{span_id}/timeline` | Timeline for one LLM call |
