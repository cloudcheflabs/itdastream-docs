# Release Notes

## 1.1.0

ItdaStream 1.1.0 is the release for Kafka 4.x clients: kafka-clients 4.2.2 (command-line tools, Kafka Connect 4.2.2), with 3.x clients still supported. See [Full Kafka Protocol Compatibility](features/kafka-compatible.md) for the versions served and what was tested.

### New

- **Kafka 4.x clients.** Every API the broker serves overlaps the versions a 4.x client still speaks. The distribution ships kafka-clients 4.2.2 and Confluent serializers 8.2.0. ([#8](https://github.com/cloudcheflabs/itdastream/issues/8))
- **`IncrementalAlterConfigs`** — `kafka-configs.sh --alter` changes a topic's `retention.ms`, `cleanup.policy` and other configs. ([#8](https://github.com/cloudcheflabs/itdastream/issues/8))
- **`DeleteGroups`** — `kafka-consumer-groups.sh --delete` removes a consumer group without members and its committed offsets. ([#8](https://github.com/cloudcheflabs/itdastream/issues/8))
- **Per-topic retention.** A topic's `retention.ms` replaces the cluster default. ([#9](https://github.com/cloudcheflabs/itdastream/issues/9))
- **Paged, searchable console lists.** Topics, IAM users, the streaming log history and the backup lists come a page at a time, with a name search; groups, policies, a topic's partitions and the active jobs are paged in the browser. The object browser lists one level at a time instead of walking everything under the folder. The Admin API endpoints behind them take `offset`, `limit` and `q`; without them they answer as before. New setting `itdastream.admin.list.max.page.size`. ([#11](https://github.com/cloudcheflabs/itdastream/issues/11), [Admin REST API](features/admin-rest-api.md#paging-the-list-endpoints))
- **Iceberg: static keys or credentials issued by the catalog.** A connection (`s3.credentials`), a streaming job (`s3Credentials` on its sink) or the server (`itdastream.iceberg.s3.credentials`) chooses `static` — the connection's own S3 keys, the default — or `vended` — short-lived credentials a Polaris catalog with STS issues per table, requested as the user whose credential is stored on the connection. Nothing falls back from one to the other. A credential replaced on a connection is picked up by running jobs without a restart, and each job records who submitted it. ([#12](https://github.com/cloudcheflabs/itdastream/issues/12), [Connection Registry](features/connections.md))
- **Four settings** that were fixed in the code: `itdastream.broker.net.max.request.bytes`, `itdastream.produce.serving.cache.ttl.ms`, `itdastream.metadata.group.offsets.cache.ttl.ms`, `itdastream.iam.policy.pattern.cache.max.entries`. Their defaults are the former values. ([Configuration](features/configuration.md))

### Fixed

- A producer using `compression.type` `gzip`, `snappy`, `lz4` or `zstd` got `KAFKA_STORAGE_ERROR` and retried without end. Compressed batches are now stored as sent. ([#5](https://github.com/cloudcheflabs/itdastream/issues/5))
- A consumer could silently skip records when a fetch reached its size limit between two segments (888 of 25,000 records in the reproducing test). ([#6](https://github.com/cloudcheflabs/itdastream/issues/6))
- `kafka-consumer-groups.sh --describe` and `--reset-offsets` failed with a buffer underflow in the client. ([#7](https://github.com/cloudcheflabs/itdastream/issues/7))
- Retention deleted the old segments of compacted topics — a schema registry's `_schemas`, Kafka Connect's internal topics — once they passed the cluster retention. ([#9](https://github.com/cloudcheflabs/itdastream/issues/9))
- A Kafka Connect distributed worker rebalanced without end and never started its connectors; a consumer that changed its subscription kept its old assignment. ([#10](https://github.com/cloudcheflabs/itdastream/issues/10))
- **The Kafka port keeps serving after a failure in one connection.** A network thread could end on an unexpected error, including running out of memory while reading a request, without a log line; the broker stayed up while part of the Kafka port stopped answering. A failure now closes only the connection it came from and is logged at ERROR, a network thread that has ended is skipped and reported, and with SASL enabled a connection that has not authenticated may send at most `itdastream.broker.net.max.unauthenticated.request.bytes` (512 KiB) per request. ([#13](https://github.com/cloudcheflabs/itdastream/issues/13))
- **The internal port processes state-changing requests only from brokers of the cluster.** It used to apply metadata, offset, connection-registry and streaming-coordination requests from anything that could reach it. They are now sealed with the cluster KMS key and anything unsealed is rejected. ([#14](https://github.com/cloudcheflabs/itdastream/issues/14))
- **A single sign-on user whose name matches a local account no longer receives that account's permissions** — the sign-in is refused. A password change or reset now ends the console sessions opened under the old password, and a Kafka connection is closed once the access key or user it authenticated with is deleted or expired. ([#15](https://github.com/cloudcheflabs/itdastream/issues/15))

### Upgrade notes

- **A topic's `retention.ms` is now applied.** 1.0.0 stored it and used the cluster retention for every topic. A topic carrying a `retention.ms` shorter than the cluster default is cleaned up on that shorter schedule at the first cleanup after the upgrade. List the topics that set one with `kafka-configs.sh --describe --entity-type topics` before upgrading. ([Log Retention](features/retention.md#upgrading-from-100))
- With SASL enabled, deleting a consumer group needs the IAM action `kafka:DeleteConsumerGroup`, and changing a topic's configs `kafka:UpdateTopic`.
- A sink connection no longer needs `catalog.type=rest`: with fixed keys the sink always writes and commits through its own S3 client. ([#12](https://github.com/cloudcheflabs/itdastream/issues/12))
- A Polaris or generic REST connection used with fixed keys must carry `s3.accessKey` and `s3.secretKey`; a job on a connection without them now stops at start with a message instead of running on whatever the catalog returned.
- `itdastream.iceberg.rest.credential.vending.bypass` is still read when `itdastream.iceberg.s3.credentials` is absent. No existing configuration key was renamed or removed.
- **Rolling upgrade from 1.0.0 and the internal port.** 1.0.0 brokers do not seal internal requests, so a 1.1.0 broker with the default `itdastream.internal.nio.request.sealing=required` and a 1.0.0 broker reject each other's updates. Either stop and start all brokers together, or step through `off` → `permissive` → `required` as described in [Network](features/network.md#what-the-listeners-accept). Brokers need synchronized clocks.
- **Behaviour changes in authentication.** An SSO user named like a local account cannot sign in; changing a password signs out that account's other console sessions; deleting or expiring an access key disconnects the Kafka clients using it. See [IAM](features/iam.md#when-a-session-or-a-credential-stops-working).
