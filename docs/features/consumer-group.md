# Consumer Group Coordination

ItdaStream implements the full Kafka consumer group rebalancing protocol, enabling automatic partition assignment with dynamic scaling.

- **Rebalance protocol**: EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE, with generation ID tracking
- **Session management**: Heartbeat-based liveness detection with configurable timeout; automatic rebalance on member join/leave
- **Offset management**: Per-group, per-partition offsets stored in the bucket next to the log

## One coordinator per group, cluster-wide

Group membership lives in the coordinating broker's memory, so every member of a group must talk to the same broker. `FindCoordinator` answers with the same broker for a group id no matter which broker is asked: it picks one by **rendezvous hashing** of the group id over the live brokers, skipping draining brokers while any other is serving. A broker joining or leaving moves only the groups it gains or loses.

`JoinGroup`, `SyncGroup`, `Heartbeat` and `LeaveGroup` sent to any other broker answer `NOT_COORDINATOR`, which makes Kafka clients look the coordinator up again. That is how members converge when the coordinator moves (a broker drains, stops or joins).

This matters for streaming jobs too: each executor's consumer bootstraps to the broker it runs on, and with parallelism above one the executors sit on different brokers. They still form one group, share the partitions, and each record is processed once.

`DeleteGroups` (`kafka-consumer-groups.sh --delete`) removes a group without members together with its committed offsets; it is answered by the group's coordinator like the membership requests ([Deleting a Consumer Group](kafka-compatible.md#deleting-a-consumer-group)).

A member's metadata — a consumer's subscription and owned partitions, a Kafka Connect worker's config offset — is taken from its latest `JoinGroup`, so the group leader always assigns from what the members currently report.

Committed offsets are stored in the bucket, one object per group (in ZooKeeper only with `itdastream.metadata.storage=zookeeper`), so `OffsetCommit` / `OffsetFetch` work on any broker and survive a coordinator move.

After the coordinating broker restarts or the coordinator moves, a group without members is not listed by `kafka-consumer-groups.sh --list`, and `--describe` answers that it does not exist, until a member joins again. Its committed offsets are kept: the group resumes where it committed.
