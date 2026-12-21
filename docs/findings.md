# Investigate findings

[User guide](README.md) · [Traces](README.md#traces) · [Compare requests](README.md#compare-requests)

A finding points to a pattern worth checking. For example, twelve similar
inventory queries in one checkout could mean a lookup per item. Inspect the
spans to see whether the calls were intentional.

1. In **Overview**, select a row in **Findings** with `j` and `k`, the arrow keys, or the mouse.
2. Press `Enter` or click **Inspect spans** to open the waterfall at the first match. Wider terminals show the evidence beside the trace.
3. Press `n` or `N` to move between matches. Press `L` for related logs or `Esc` from the waterfall to return to **Overview**.

![Checkout waterfall highlighting twelve matching inventory queries with their combined duration and the rule threshold](screenshots/finding.png)

Detection runs locally without a model. The findings panel omits SQL text,
tool arguments, and input values. Opening a span reveals its recorded attributes.

## Default rules

| Setting | When a finding appears |
| --- | --- |
| `repeated_queries` | 5 calls share a SQL shape in one trace. ottyel normalizes common numeric and single-quoted literals. |
| `retries` | 2 recorded retries, or 2 sequential failures followed by success with matching inputs. |
| `failed_children` | 1 child fails under a parent explicitly marked OK. |
| `duplicate_work` | 3 successful sibling calls share the same operation and recorded input. |
| `tool_calls` | An agent calls the same tool 3 times with matching arguments. |
| `context_multiplier`, `context_added_tokens` | Input tokens grow at least 3× and by at least 8,000 across sequential turns for the same model and conversation. |
| `serial_calls`, `serial_percent` | 5 nonoverlapping sibling client calls with distinct inputs occupy at least 70% of the trace. |
| `latency_multiplier`, `latency_samples` | Duration reaches 3× the p95 of at least 30 earlier requests with the same root service and operation. The baseline uses up to 100 prior matches. |

## Tune thresholds

Save this example as `rules.json` to raise the repeated query threshold to
10 and disable tool loop detection.

```json
{
  "repeated_queries": 10,
  "tool_calls": 0
}
```

Start ottyel with the file.

```sh
ottyel serve --finding-rules rules.json
```

Omitted settings keep their defaults. Zero disables the associated rule.
When enabled, `latency_samples` accepts 10–100 and `serial_percent` accepts 1–100.
Call counts and multipliers must be at least 2, except that `retries` and
`failed_children` can be 1.

To exclude intentional polling from repetition checks, set the span attribute
`polling=true` or `ottyel.ignore_repetition=true`.

## Scan limits

Each refresh replaces the list using the first page of filtered traces.
The scan covers up to 500 requests, 10,000 spans, and 16 MiB of names and
attributes. It skips traces with missing parents, multiple roots, or invalid
timing. Missing or redacted inputs can prevent matches.
