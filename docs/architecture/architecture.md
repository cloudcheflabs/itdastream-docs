# Architecture

ItdaStream is a high-performance, distributed streaming platform designed to provide a Kafka-compatible interface while leveraging Cloud-Native Tiered Storage. It decouples compute from
storage by using S3-compatible object storage as its primary persistence layer, while maintaining extreme performance for real-time workloads through a custom NIO-based storage engine.


## ItdaStream Architecture

### Core Philosophy

* API Compatibility: Full support for the Kafka Wire Protocol, allowing existing applications to migrate without code changes.
* Tiered Storage by Default: Seamless movement of data from high-speed memory/local SSDs to cost-effective S3 storage.
* Stateless Scalability: By offloading logs to S3, brokers maintain minimal local state, enabling rapid scaling and recovery.
* Security First: Integrated Key Management Service (KMS) with envelope encryption for cache data on local.


### High-Level Components

#### Broker
The Broker is the entry point for Kafka clients. It implements the Kafka request/response protocol using NIO.

* Responsibility: Handling Produce, Fetch, and Metadata requests.
* Concurrency Model: Utilizes a multi-threaded event loop (Acceptor/Processor/Handler) to handle thousands of concurrent connections with minimal latency.


#### Log Store
A custom-built distributed log engine that manages the lifecycle of a message.

* Write Path: Messages are first written to a Memory Write Buffer and persisted to a local RocksDB instance (WAL fsynced). The acknowledgement follows the producer's `acks`: `acks=1` after the local write, `acks=all` after the batch is in object storage — see [Durability](../features/durability.md).
* S3 Flush: Background workers aggregate memory segments into immutable objects and flush them to S3 once they reach a size threshold or time limit.
* Read Path: a read is served from flushed segments, with an in-memory segment cache in front of the object store so repeated tail reads rarely pay for a round trip, and from the partition leader's write buffer for the records not flushed yet. A consumer at the tail does not wait for a flush.


#### Metadata & Coordination
The metadata needed to read the log — the segment list, topics, committed consumer offsets, schemas and streaming job definitions — is kept in the bucket next to the log, so the bucket alone can be served by another cluster ([Disaster Recovery](../features/disaster-recovery.md)). Apache ZooKeeper is used for coordination only, and RocksDB for local caching.

* Broker Registration: each broker writes an ephemeral node under `/brokers/ids`. It disappears the moment the process does, which is what makes a broker's departure observable without a heartbeat protocol.
* Controller Election: one broker wins a Curator leader election and records itself at `/controller`. The controller owns work that must happen exactly once — topic creation, streaming job assignment, checkpoint coordination.
* Partition Leadership is **assigned, not elected.** Every metadata response spreads the topic's partitions across the brokers that are currently serving, by position in the sorted broker list. There is no per-partition election and no leadership znode, because there is nothing to elect over: the log lives in object storage, so any broker can serve any partition. Leadership here is load spreading, not ownership.
* Draining: a broker that is shutting down marks itself draining in its own registration, and every broker leaves it out of the metadata it hands clients. See [Broker Drain](../features/broker-drain.md).
* KMS Integration: a versioned key hierarchy under the master key encrypts what a broker keeps on local disk (the staging store, IAM, connections) and the snapshots brokers exchange. See [KMS](../features/kms.md).


#### Streaming Engine
A built-in, Flink-style streaming layer that runs on the brokers themselves.

* The controller broker acts as the **master** (job assignment + checkpoint coordination) and every broker, the controller included, acts as a **worker** (running consumer-thread executors).
* Pipelines move data from a topic to Iceberg and other sinks with exactly-once semantics for transactional sinks, configured no-code in the Admin UI or via the Java SDK. See [Streaming](../features/streaming.md).

#### Admin UI (Control Center)
Management console.

* Features: Real-time monitoring of TPS (Transactions Per Second), topic management, IAM (Identity and Access Management) configuration, streaming jobs, connection registry, and a built-in log browser.



### Data Flow Architecture


The Write Path (Produce)

* Client Request: A Kafka Producer sends messages to the Broker.
* Validation: The Broker validates the request.
* Local Append: Data is appended to the active Write Buffer.
* Local Durability: The batch is staged in the local RocksDB and the WAL fsynced. With `acks=1` the ACK is returned here; with `acks=all` it is returned after the background upload below.
* Background Upload: Once the segment is full (e.g., 16MB), it is uploaded to S3.


The Read Path (Fetch)

* Client Request: A Kafka Consumer requests data at a specific offset.
* Cache Hit (Hot Data): If the data is in the write buffer or the segment cache, it is served from memory.
* Cache Miss (Cold Data): If the data is older, the LogStore fetches the relevant segment from S3.
* Streaming Delivery: The record batches are returned to the consumer as they were stored.


### Key Advantages

Separation of Storage and Compute

* Unlike traditional Kafka, where disk space limits retention, ItdaStream allows you to store petabytes of data on S3 while keeping your broker fleet lean. You only scale CPU/RAM for active
traffic.


Cost Efficiency

* By utilizing S3 for 99% of data storage, ItdaStream reduces infrastructure costs compared to clusters relying solely on expensive local NVMe/SSD storage.

