# ottyel

`ottyel` is a local OpenTelemetry workstation for the terminal.

It accepts OTLP over HTTP and gRPC, stores traces, logs, metrics, and LLM
telemetry in SQLite, and gives you a fast keyboard-first interface with mouse
support for investigating systems without shipping data to a hosted backend.

It is built for two jobs:

- inspect ordinary distributed traces, logs, and metrics locally
- inspect LLM-heavy workflows with prompt/output views, model rollups, sessions,
  timelines, and token or cost summaries

## Quick Start
1. Clone the repo
1. build with `cargo install --locked --path .`
1. run `ottyel`

That’s it. It will run both the TUI and the server to ingest telemetry.

## Why

Most local observability setups are either too thin to be useful or too tied to
remote infrastructure. `ottyel` is meant to be a serious local workstation:

- OTLP/HTTP and OTLP/gRPC ingest on the standard local ports
- trace exploration with tree navigation, timing bars, and hot-path highlighting
- logs, metrics, and LLM views in the same terminal app
- local-first workflow for debugging apps, agents, eval runs, and prompt loops

## Screenshots

<p>
  <img src="docs/screenshots/overview.png" alt="Overview with ingest totals, per-service latency and errors, findings with supporting evidence, failing traces and error logs, slowest traces, and LLM usage by model" />
  <br /><strong>Overview</strong>: what is arriving, what is failing, and what is slow, at a glance.
</p>

<table>
  <tr>
    <td width="50%" valign="top">
      <img src="docs/screenshots/traces.png" alt="Trace Explorer showing a nested checkout trace with waterfall timing, hot-path and error highlighting, and span detail with events" />
      <p><strong>Trace Explorer</strong><br />Nested trace trees with waterfall timing, hot-path and error highlighting, and full span detail.</p>
    </td>
    <td width="50%" valign="top">
      <img src="docs/screenshots/llm.png" alt="LLM Inspector showing model and session rollups, a call feed, and prompt and output inspection with a timeline" />
      <p><strong>LLM Inspector</strong><br />Model and session rollups, every call with tokens and latency, and prompt and output inspection.</p>
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <img src="docs/screenshots/metrics.png" alt="Metrics tab listing series with sparklines, a line chart of the selected series, and its statistics" />
      <p><strong>Metrics</strong><br />Series with inline sparklines, a trend chart, and min, max, and average for the selection.</p>
    </td>
    <td width="50%" valign="top">
      <img src="docs/screenshots/logs.png" alt="Logs tab with a severity-colored feed and structured log detail" />
      <p><strong>Logs</strong><br />Severity-colored feed with trace correlation and structured, pretty-printed detail.</p>
    </td>
  </tr>
</table>

Screenshots are rendered from a demo workload by `scripts/readme-screenshots.sh`.

## Install

From the repo:

```bash
cargo install --locked --path .
```

The binary is installed into Cargo's bin directory, typically
`~/.cargo/bin`.

## Quick Start

Start the app:

```bash
ottyel
```

Default listeners:

- OTLP/HTTP protobuf: `127.0.0.1:4318`
- OTLP/gRPC: `127.0.0.1:4317`

Default database location:

- macOS: `~/Library/Application Support/ottyel/ottyel.db`
- Linux: `$XDG_DATA_HOME/ottyel/ottyel.db` or `~/.local/share/ottyel/ottyel.db`
- Windows: `%APPDATA%\ottyel\ottyel.db`

Point an OpenTelemetry SDK at it with OTLP/HTTP:

```bash
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
```

Or with OTLP/gRPC:

```bash
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
```

## Investigate findings

When a recent request triggers a local rule, **Overview** shows a **Findings**
panel. Select a row with `j`/`k`, the arrow keys or the mouse. Press `Enter`
or click **Inspect spans** to open the waterfall at the first match.
Use `n` and `N` to jump between highlighted spans, `L` for related logs and
`Esc` to return to Overview. Wider terminals show the evidence beside the trace.

![Checkout trace with twelve matching inventory queries highlighted and their combined duration, threshold and hypothesis](docs/screenshots/finding.png)

A finding describes a pattern worth checking. For example, twelve similar
queries could be a lookup per item or intentional batch processing. Review
the spans before changing the code. Detection runs locally without a model.
The findings panel omits SQL text, tool arguments and input values. Opening a
span exposes its recorded attributes as usual.

| Rule | Default evidence |
| --- | --- |
| `repeated_queries` | 5 calls with the same SQL shape in one trace. Common numeric and single-quoted literals are normalized. |
| `retries` | 2 recorded retries or 2 sequential failures followed by success with matching inputs. |
| `failed_children` | 1 failed child under a parent explicitly marked OK. |
| `duplicate_work` | 3 successful sibling calls with the same operation and recorded input. |
| `tool_calls` | 3 executions of the same tool with matching arguments in an agent run. |
| `context_multiplier`, `context_added_tokens` | Input tokens grow at least 3× and by 8,000 or more across sequential turns for the same model and conversation. |
| `serial_calls`, `serial_percent` | 5 nonoverlapping sibling client calls with distinct inputs occupy at least 70% of the trace. |
| `latency_multiplier`, `latency_samples` | Duration reaches 3× the p95 of at least 30 earlier requests with the same root service and operation. The baseline uses up to 100 prior matches. |

To tune a rule, pass a JSON file to `ottyel serve --finding-rules rules.json`.
Omitted keys keep their defaults. Zero disables the associated rule. For
example, this file raises the query threshold and disables tool-loop detection.

```json
{
  "repeated_queries": 10,
  "tool_calls": 0
}
```

The scan uses the first page of filtered traces, up to 500 requests, 10,000
spans and 16 MiB of names and attributes per refresh. It skips traces with
missing parents, multiple roots or invalid timing. Each refresh replaces
the list. Mark intentional polling spans with `polling=true` or set
`ottyel.ignore_repetition=true` to exclude them from repetition checks.
Missing or redacted inputs can limit detection. The latency sample setting
accepts 10–100 or zero.

## Compare requests

Open **Traces** and click **Compare** on a request. Ottyel finds the previous
request with the same service and root operation. The keyboard shortcut is `c`.

Repeated calls appear on one row. **Show calls** opens the individual calls.
**Show values** reveals recorded fields for a single call. Use **Back** or
`Esc` to return.

For a specific baseline, click **Pin** on a request. Then click **Compare** on
another request, or **Follow** on the pinned row to watch new matching requests.
A pin lasts until you unpin it or quit. Keyboard shortcuts are in `?`.

## MCP

`ottyel` can expose the local SQLite dataset over MCP for agents and other
tools. The MCP server is read-only.

```bash
ottyel mcp
```

Example client config:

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

Use a specific database:

```json
{
  "mcpServers": {
    "ottyel": {
      "command": "ottyel",
      "args": ["mcp", "--db-path", "/path/to/ottyel.db"]
    }
  }
}
```

Resources:

- `ottyel://overview`
- `ottyel://traces/recent`
- `ottyel://logs/recent`
- `ottyel://metrics/recent`
- `ottyel://llm/recent`
- `ottyel://llm/rollups`

Resource templates:

- `ottyel://trace/{trace_id}`
- `ottyel://logs/{trace_id}`
- `ottyel://llm/{trace_id}/{span_id}/timeline`

Tools:

- `search_traces`
- `get_trace`
- `search_logs`
- `search_metrics`
- `search_llm`
- `get_llm_timeline`

## Current Capabilities

- trace list and trace drilldown
- expandable trace tree with waterfall timing bars
- hot-path highlighting
- span detail with attributes, events, links, and LLM fields
- logs feed with filters and detail inspection
- metrics feed with charting and detail views
- LLM inspector with rollups, sessions, model comparison, prompt and output
  views, and timelines
- span-to-logs pivot from the trace explorer
- command palette, help overlays, mouse support, and layout presets

## Notes

- `ottyel` is local-first. It is not a hosted collector or multi-user service.
- SQLite is the source of truth for the local dataset.
- Raw attributes remain visible even when higher-level LLM normalization is
  available.

## License

MIT
