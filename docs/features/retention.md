# Log Retention and Lifecycle Management

ItdaStream provides configurable time-based log retention with automatic cleanup of expired segments from S3 storage.

- **Defaults**: 7-day retention (`itdastream.storage.log.retention.ms`, cluster-wide), 1-hour cleanup interval, 180-day cleanup history
- **Unlimited**: `-1` (or any value ≤ 0) keeps data forever. Earlier versions treated it as "now + 1 ms" and deleted every segment
- **Standby clusters** do not run retention: their bucket is a replica ([Disaster Recovery](disaster-recovery.md))
- **Cleanup process**: Controller-only; deletes expired segments (.seg/.idx) and their entries in the bucket's segment list
- **Operations**: Manual trigger via Admin API (`POST /admin/maintenance/cleanup/trigger`), cleanup history viewer (`GET /admin/maintenance/cleanup/history`)

## Per-Topic Retention

A topic's own `retention.ms` replaces the cluster default for that topic. Set it when the topic is created (`kafka-topics.sh --create ... --config retention.ms=3600000`) or later with `kafka-configs.sh --alter` ([Changing Topic Configs](kafka-compatible.md#changing-topic-configs)).

| Topic config | Retention applied by the scheduled cleanup |
| --- | --- |
| none | The cluster default, `itdastream.storage.log.retention.ms` |
| `retention.ms=<n>` | `n` milliseconds |
| `retention.ms=-1` | Kept forever, whatever the cluster default |
| `cleanup.policy=compact` | Never cleaned up by age |
| `cleanup.policy=compact,delete` | Cleaned up by age like any other topic |

A manual cleanup triggered through the Admin API with an explicit retention applies that retention to the topics it covers instead of each topic's own — except compacted topics, which it leaves alone as well.

`DescribeConfigs` (`kafka-configs.sh --describe`) reports the retention a topic really gets: its own `retention.ms` if it has one, otherwise the cluster's.

### Compacted topics are not cleaned up by age

A topic whose `cleanup.policy` is `compact` alone holds its current state in its old records: a schema registry's `_schemas`, Kafka Connect's config, offset and status topics. Its segments are never deleted by age.

### Upgrading from 1.0.0

Both behaviours are new in 1.1.0. In 1.0.0 every topic followed the cluster retention:

- A `retention.ms` given to a topic was stored but **not applied**. From 1.1.0 it is. A topic that carries a `retention.ms` shorter than the cluster default will be cleaned up on that shorter schedule at the first cleanup after the upgrade. Check before upgrading: `kafka-configs.sh --describe --entity-type topics` lists the topics that set one.
- A compacted topic lost the segments older than the cluster retention. From 1.1.0 it keeps them.
