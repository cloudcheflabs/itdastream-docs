# Disaggregated Compute-Storage Architecture

ItdaStream separates compute (brokers) from storage (S3-compatible object storage), enabling independent scaling and cost optimization. Brokers are stateless — all persistent data resides in S3.

- **Three-tier write path**: In-memory WriteBuffer (16MB/partition) → RocksDB Staging Store (local crash recovery) → S3 Object Storage (permanent)
- **S3 compatibility**: Works with AWS S3, MinIO, ShannonStore, and any S3-compatible object storage
- **Flush triggers**: Buffer full (16MB), oldest record 5 minutes old (checked every 5s), or an `acks=all` produce waiting ([Durability](durability.md))

## What statelessness actually buys

The point of keeping the log in object storage is not storage cost. It is that **a broker owns nothing**, so removing one is not a handover.

- **Scaling out** is starting a process. It registers, and the next metadata response spreads partitions across it. There is no data to copy first.
- **Scaling in** is stopping a process, and [draining](broker-drain.md) makes it invisible to clients before it stops rather than after.
- **Losing a broker** costs whatever was in its write buffer and not yet flushed — which its [staging store](staging-store.md) replays when it comes back.

The cost is latency to the object store: an `acks=all` produce waits for the upload, and a read of old data that is not in the [segment cache](caching.md) fetches the segment from S3. Recent records do not pay it — the partition leader serves what it has not flushed yet from its write buffer.
