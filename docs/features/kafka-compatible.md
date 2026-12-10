# Full Kafka Protocol Compatibility

ItdaStream implements 26 standard Apache Kafka APIs with multi-version support. Applications connect with any standard Kafka client library without code changes — point `bootstrap.servers` at the ItdaStream cluster.

- **Producer/Consumer**: Produce, Fetch (with isolation levels), ListOffsets
- **Metadata & Offsets**: Metadata, OffsetCommit, OffsetFetch
- **Consumer Groups**: JoinGroup, SyncGroup, Heartbeat, LeaveGroup, FindCoordinator, DescribeGroups, ListGroups, DeleteGroups
- **Topic Management**: CreateTopics, DeleteTopics with optional auto-creation
- **Transactions**: InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit (full exactly-once semantics)
- **Cluster & Config**: ApiVersions, DescribeConfigs, IncrementalAlterConfigs
- **Authentication**: SaslHandshake, SaslAuthenticate (SASL/PLAIN, SASL_SSL)

The 26 APIs are the request handlers registered in `RequestDispatcher` plus `SaslAuthenticate` (processed inline by the network auth layer). Standard client operations — producing, consuming, consumer-group membership, topic administration, and transactions — all work against these handlers.

## Client Versions

Kafka 4.0 removed the oldest protocol versions from its clients (KIP-896): a 4.x client only speaks the versions introduced since roughly Kafka 2.1. Every API ItdaStream serves overlaps the range a 4.x client accepts, so Kafka **4.x and 3.x clients both connect**. A client picks the highest version both sides know.

| API | Versions served | API | Versions served |
| --- | --- | --- | --- |
| Produce | 0–9 | ListGroups | 0–2 |
| Fetch | 0–12 | SaslHandshake | 0–1 |
| ListOffsets | 0–6 | ApiVersions | 0–4 |
| Metadata | 0–9 | CreateTopics | 0–4 |
| OffsetCommit | 0–7 | DeleteTopics | 0–3 |
| OffsetFetch | 0–5 | InitProducerId | 0–1 |
| FindCoordinator | 0–3 | AddPartitionsToTxn | 0–1 |
| JoinGroup | 0–5 | AddOffsetsToTxn | 0–1 |
| Heartbeat | 0–3 | EndTxn | 0–1 |
| LeaveGroup | 0–3 | TxnOffsetCommit | 0–2 |
| SyncGroup | 0–3 | DescribeConfigs | 0–2 |
| DescribeGroups | 0–4 | SaslAuthenticate | 0–1 |
| DeleteGroups | 0–1 | IncrementalAlterConfigs | 0 |

What 1.1.0 was run against, with the real client of each distribution:

| Client | What was exercised |
| --- | --- |
| Kafka **4.2.2** command-line tools | Topic create/describe/delete, idempotent produce with every codec, consume, transactions with `read_committed`, consumer-group list/describe/reset/delete, topic config describe/alter |
| Kafka **3.9.1** command-line tools | The same 21 checks |
| Kafka Connect **4.2.2**, distributed worker | Its three compacted internal topics, a source and a sink connector, a worker restart that resumes without re-reading or duplicating |

The checks are in the distribution's source tree as `tests/kafka-client-compat-test.sh`; point `KAFKA_HOME` at an extracted Kafka distribution and `BOOTSTRAP` at a cluster to run them with another client version.

Not served: the KIP-848 consumer group protocol (`group.protocol=consumer`) — use the default `classic` protocol — and the newer admin APIs a 4.x `AdminClient` falls back from on its own (`DescribeCluster`, `DescribeTopicPartitions`). A request for an API or version the broker does not serve is refused by the client before it is sent, with `UnsupportedVersionException`.

## Producer Compression

A producer may compress with any codec Kafka defines: `gzip`, `snappy`, `lz4` or `zstd` (`compression.type`). The broker stores each batch exactly as the producer sent it — only the batch's base offset is rewritten to the offset the broker assigns — and the consumer decompresses it. Before 1.1.0 a compressed batch was refused with `KAFKA_STORAGE_ERROR`.

Compressed batches are not rewritten by [log compaction](schema-registry.md): on a compacted topic they are kept whole. Topics that rely on compaction (a schema registry's `_schemas`, Kafka Connect's internal topics) are written uncompressed by those systems by default.

## Changing Topic Configs

`kafka-configs.sh --alter` from Kafka 4.x sends `IncrementalAlterConfigs`, the only way that tool changes a config.

```bash
# keep this topic's records for one hour
kafka-configs.sh --bootstrap-server broker:9092 --alter \
  --entity-type topics --entity-name events --add-config retention.ms=3600000

# back to the cluster default
kafka-configs.sh --bootstrap-server broker:9092 --alter \
  --entity-type topics --entity-name events --delete-config retention.ms

kafka-configs.sh --bootstrap-server broker:9092 --describe --entity-type topics --entity-name events
```

Only topic configs can be changed this way. The broker acts on two of them: `retention.ms` ([log retention](retention.md)) and `cleanup.policy` (`delete`, `compact` or both). Their values are checked and a bad one is refused with `InvalidConfigurationException`. Any other config is stored and reported back by `DescribeConfigs`, as `CreateTopics` does with the configs it is given. The change is written to the bucket and to ZooKeeper, where every broker picks it up, so any broker can take the request.

With SASL enabled the caller needs the IAM action `kafka:UpdateTopic` on the topic.

## Deleting a Consumer Group

```bash
kafka-consumer-groups.sh --bootstrap-server broker:9092 --delete --group my-group
```

A group is deleted with its committed offsets when it has no members; a group that still has members is refused with `GroupNotEmptyException`. A group that exists only as committed offsets (its members left, or the broker restarted since) is deleted too. With SASL enabled the caller needs the IAM action `kafka:DeleteConsumerGroup` on the group id.
