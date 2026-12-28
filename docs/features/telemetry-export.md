# OpenTelemetry Export

itdastream can send its own logs, traces and metrics to any receiver that speaks **OpenTelemetry (OTLP over HTTP)**: Ontul
Telemetry, an OpenTelemetry Collector, or another product. It is **off by default**.

## Turning it on

Open **Governance > OpenTelemetry Export** in the admin console as an administrator.

| Field | |
|---|---|
| **Send telemetry** | The switch that turns sending on |
| **Endpoint** | Base address of the receiver, such as `http://ontul.example:4318`. `/v1/logs`, `/v1/traces` and `/v1/metrics` are added |
| **Token** | Sent as `Authorization: Token …`. A value with a space is sent as it is (`Bearer …`). Stored encrypted and never shown again; enter it anew when the endpoint changes |
| **What to send** | logs, traces, metrics — each on its own |
| **Least severe log level** | What is below is not sent. The log files do not change |
| **Share of traces (0 – 1)** | Share of traces sent |
| **Metrics every (seconds)** | Seconds between two sends |

**Send a test line** sends one log line with what is on the screen and shows the receiver's answer. **Save** applies to every
node without a restart, and the table below shows for each node what was sent, what was dropped and the last error.

For Ontul Telemetry, use the token of an Ontul access key whose user is allowed `telemetry:Write` on
`telemetry:signal:*`.

## What is sent

- **Traces**: admin requests, and start, stop, checkpoint and commit of streaming jobs. There is no span per Kafka request or record.
- **Metrics**: number and duration of Kafka requests, bytes, errors, records of streaming jobs, and commit duration.
- **Logs**: the brokers' log lines, without those written for each Kafka request or that may quote a record.

## When the receiver is slow or down

itdastream never waits for it. Data is queued in memory up to a fixed size and tried again for a while; what does not fit is
dropped and counted on the screen. The local log files stay complete.

## Settings

The keys `itdastream.otel.export.*` in `itdastream.properties` are the defaults until something is saved on the console.

| Key | Default |
|---|---|
| `itdastream.otel.export.enabled` | `false` |
| `itdastream.otel.export.endpoint`, `itdastream.otel.export.token` | empty |
| `itdastream.otel.export.logs`, `itdastream.otel.export.traces`, `itdastream.otel.export.metrics` | `true` |
| `itdastream.otel.export.logLevel` | `INFO` |
| `itdastream.otel.export.sampleRatio` | `1` |
| `itdastream.otel.export.metricsIntervalSeconds` | `60` |
| `itdastream.otel.export.excludeLoggers` — loggers (name prefixes, comma-separated) whose lines are never sent, because they may quote record values | `com.cloudcheflabs.itdastream.streaming.sink.,com.cloudcheflabs.itdastream.connector.,com.cloudcheflabs.itdastream.sdk.` |
| `itdastream.otel.export.apply.wait.ms` — how long **Save** waits for the leader's own exporter to follow before it answers; the change goes on after that (ms) | `3000` |
| `itdastream.otel.export.peer.timeout.ms` — how long a broker waits for another broker's export state for the table (ms) | `3000` |

## REST API

Administrators only.

| Method | Path | |
|---|---|---|
| GET | `/admin/api/telemetry-export` | The settings (the token only as set / not set) and the state of every node |
| PUT | `/admin/api/telemetry-export` | Save the settings |
| POST | `/admin/api/telemetry-export/test` | Send one test line and return the receiver's answer |
