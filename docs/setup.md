# Set up ottyel

[Quick start](../README.md#quick-start) · [User guide](README.md) · [MCP](mcp.md)

## Install from a checkout

With a recent Rust toolchain installed, run these commands from the repository root.

```sh
cargo install --locked --path .
ottyel
```

Cargo puts the binary in its bin directory, usually `~/.cargo/bin`. If your shell
can't find `ottyel`, add that directory to your `PATH`.

Running `ottyel` starts the terminal UI and both OTLP listeners. Leave it open
while your application sends telemetry. Use `ottyel serve --help` to see all
startup options.

## Connect your application

Choose the protocol your OpenTelemetry exporter supports. Set the variables
in the shell where you start your application. Your app needs instrumentation
and an enabled OTLP exporter.

### OTLP over HTTP

The HTTP listener accepts protobuf on `127.0.0.1:4318`.

```sh
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
```

### OTLP over gRPC

The gRPC listener uses `127.0.0.1:4317`.

```sh
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317
```

### Change ports

If another collector uses the default ports, start ottyel on a different pair.

```sh
ottyel serve --http-bind 127.0.0.1:5318 --grpc-bind 127.0.0.1:5317
```

Update `OTEL_EXPORTER_OTLP_ENDPOINT` in your application's shell to match the
new port for your protocol.

## Check that data arrived

Start your app and make a request. Look for your service in **Overview**.
If it doesn't appear, check that the app inherited the variables and that its
exporter uses the matching protocol and port. Allow time for batched exports.

Run `ottyel doctor` in a separate terminal to print the database path and stored
record counts. If counts are increasing but the view is empty, check the
service and time filters in the [user guide](README.md).

## Local storage

ottyel stores telemetry in a local SQLite database. Recorded attributes may
include sensitive inputs, prompts, and outputs.

| Platform | Default database |
| --- | --- |
| macOS | `~/Library/Application Support/ottyel/ottyel.db` |
| Linux | `$XDG_DATA_HOME/ottyel/ottyel.db` or `~/.local/share/ottyel/ottyel.db` |
| Windows | `%LOCALAPPDATA%\ottyel\data\ottyel.db` |

To keep a project separate, start the receiver with its own database.

```sh
ottyel serve --db-path ./project.db
```

Use the same database for diagnostics and any [MCP client](mcp.md).

```sh
ottyel doctor --db-path ./project.db
```

The default retention settings are 24 hours and 100,000 spans. Adjust them
with `--retention-hours` and `--max-spans` on `ottyel serve`.
