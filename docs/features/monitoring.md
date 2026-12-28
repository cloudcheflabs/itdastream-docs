# Monitoring and Metrics

ItdaStream collects and exposes system and request metrics for monitoring and alerting.

- **Metrics collected**: process CPU, JVM heap and host memory, network packets and bytes in and out, and Kafka requests per second, in total and per API
- **Storage**: Time-series in RocksDB, controller aggregates from all brokers every 30s (`itdastream.metrics.collector.interval.ms`), 7-day retention (`itdastream.metrics.retention.days`)
- **Prometheus**: `GET /metrics` on every broker's admin port, without authentication, returns that broker's gauges and counters; scrape every broker
- **JMX**: the same metrics under the domain `com.cloudcheflabs.itdastream`
- **OpenTelemetry**: request duration, streaming and commit metrics, logs and traces can be sent to an OTLP receiver — see [OpenTelemetry Export](telemetry-export.md)
- **Admin console**: the dashboard charts the collected metrics; the [Cluster Topology](cluster-topology.md) page shows every broker and every ZooKeeper server with its role, health, connections, latency and zxid
