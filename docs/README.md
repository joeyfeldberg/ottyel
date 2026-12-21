# ottyel user guide

[Quick start](../README.md#quick-start) · [Setup](setup.md) · [Findings](findings.md) · [MCP](mcp.md)

Use the number keys or click a tab to switch views. Press `s` to cycle through
services, `t` to change the time window, and `/` to search. Press `?` for
shortcuts in the current view or `:` to open the command palette.

| Key | View | What to look for |
| --- | --- | --- |
| `1` | [Overview](#overview) | Which service is slow or failing? |
| `2` | [Traces](#traces) | Where did a request spend its time? [What changed between requests?](#compare-requests) |
| `3` | [Logs](#logs) | What did the service log during a span? |
| `4` | [Metrics](#metrics) | When did a value spike? |
| `5` | [LLM Inspector](#llm-inspector) | Which prompt and response drove up token usage? |

## Overview

Check the incoming telemetry counts, then look at latency and errors by
service. **Needs attention** lists failed traces and error logs. **Slowest
traces** shows the longest requests.

If **Findings** appears, select a pattern and press `Enter` to inspect the
spans behind it. See [Investigate findings](findings.md) for examples and
rule settings.

![Overview with service latency, recent failures, slow traces, and token usage](screenshots/overview.png)

## Traces

Select a request with `j` and `k` or the arrow keys. Press `e` to show only
traces with errors. Press `Enter` to open the waterfall.

- Follow the highlighted hot path and use `Space` to expand or collapse a branch.
- Jump between errors with `[` and `]`, to the parent with `p`, or to the root with `r`.
- Press `→` to inspect the span's attributes, events, and links. Press `←` to return to the tree.
- Press `L` to see [logs](#logs) for the selected span.

![Checkout trace with nested spans, a timing waterfall, and details for the selected span](screenshots/traces.png)

### Compare requests

In the trace list, click **Compare** or press `c`. By default, ottyel compares
the selected request with the previous one from the same service and root
operation.

Repeated calls share a row. Choose **Show calls** to inspect individual calls,
then **Show values** to reveal recorded fields. Use **Back** or `Esc` to return.

To compare several runs against one request, click **Pin** or press `b` on
that request. Choose **Compare** on another row, or **Follow** on the pinned
row to watch new matches. Press `u` to clear the pin. Quitting also clears it.

## Logs

Press `x` to search log text, `v` to filter by severity, and `c` to cycle
through correlation filters. Press `→` to read a structured log entry.
If you came from a span, press `u` to clear that selection. Use `f` to
follow incoming logs.

![Log feed colored by severity with structured fields for the selected entry](screenshots/logs.png)

## Metrics

Scan the sparklines for a change, then select a series to see its chart,
minimum, maximum, and average. Press `→` to focus the details.

![Metric series with sparklines, a line chart, and summary statistics](screenshots/metrics.png)

## LLM Inspector

Compare models and sessions by latency, tokens, and cost. Select a call and
press `→` to inspect its details. Use `i` to expand the prompt and `o` to
expand the output. Press `→` again to follow the timeline of prompts, tool
calls, and responses. The original attributes remain available in the trace.

![LLM Inspector with model and session totals, a call feed, and a prompt timeline](screenshots/llm.png)

## Customize the view

Press `g` to change themes, `w` to cycle through layouts, and `=` or `-` to
resize the focused pane. You can also click to focus a pane and scroll with
the mouse wheel.

---

See [Performance baselines](performance.md) for benchmark instructions.
To regenerate the screenshots from a demo workload, run
[`scripts/readme-screenshots.sh`](../scripts/readme-screenshots.sh) from the
repository root with Chrome installed.
