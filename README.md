<h1 align="center">ottyel</h1>

<p align="center">
  Inspect OpenTelemetry traces, logs, metrics, and LLM calls in your terminal.<br>
  ottyel receives OTLP data and stores it locally in SQLite.
</p>

![Overview showing slow traces, service errors, repeated queries, and LLM usage by model](docs/screenshots/overview.png)

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="docs/setup.md">Setup</a> ·
  <a href="docs/README.md">User guide</a> ·
  <a href="docs/findings.md">Findings</a> ·
  <a href="docs/mcp.md">MCP</a>
</p>

## Quick start

Install with Cargo, then run `ottyel` to start the terminal UI and OTLP receiver.

```sh
cargo install --locked --git https://github.com/joeyfeldberg/ottyel.git
ottyel
```

In another terminal, set these variables before starting your instrumented app.

```sh
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
```

Make a request in your app. In ottyel, press `2` for **Traces**, select the
request, and press `Enter` to open the waterfall. Press `?` for shortcuts or
`q` to quit.

## License

[MIT](LICENSE)
