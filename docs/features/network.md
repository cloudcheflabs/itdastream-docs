# High-Performance NIO Network Layer

ItdaStream implements a custom multi-reactor NIO network layer inspired by Apache Kafka's architecture, optimized for high-throughput, low-latency message processing.

- **Multi-reactor pattern**: Acceptor (connection distribution) → Processor threads (NIO I/O) → Handler threads (business logic)
- **Response ordering**: TreeMap-based sequence buffering ensures strict FIFO ordering despite concurrent handlers
- **Connection management**: TCP_NODELAY, KEEP_ALIVE, configurable max connections and backpressure via request queue

## What the listeners accept

**Kafka port.** A request's length is checked against `itdastream.broker.net.max.request.bytes`
before anything is allocated, and the buffer then grows only as bytes arrive — a connection that
announces the largest request and sends nothing holds four bytes, not 100 MiB. With SASL enabled, a
connection that has not authenticated may send at most
`itdastream.broker.net.max.unauthenticated.request.bytes` per request. A failure while serving one
connection (including running out of memory) closes that connection and is logged at ERROR; the
network threads keep running, and one that has ended is skipped and reported.

**Internal port** (`itdastream.nio.port`, broker to broker). The port has no connection
authentication, so every request that changes a broker's state — metadata and offset propagation,
the connection registry, streaming checkpoints and task assignment, forwarded admin requests — is
**sealed with the cluster KMS key** by the sending broker and processed only if it decrypts, was
sealed for that request type, and was sent within
`itdastream.internal.nio.request.max.age.ms` of the receiving broker's clock. Anything else is
dropped with a WARN line (`Rejected internal request ...`). Only a broker holding the cluster
keystore can therefore change another broker's state.

- Brokers need synchronized clocks (NTP). A broker whose clock is off by more than the allowed age
  has its requests rejected by the others.
- The requests a starting broker uses to fetch the keystore, IAM and connection snapshots are not
  sealed — it has no key yet. They change nothing and answer with ciphertext only.
- Sealing authenticates requests; it is not a reason to expose the port. Keep it reachable only
  from the other brokers.

`itdastream.internal.nio.request.sealing` is `required` on a new cluster and should stay so. The
other values exist for a rolling upgrade from 1.0.0, whose brokers neither seal nor understand
sealed requests:

| Value | Sends | Accepts |
|---|---|---|
| `required` (default) | sealed | sealed only |
| `permissive` | sealed | sealed and unsealed |
| `off` | unsealed | sealed and unsealed |

Rolling upgrade from 1.0.0: start each upgraded broker with `off`; once every broker runs the new
release, restart them one by one with `permissive`, then one by one with `required`. If every broker
is stopped and started together, no step is needed.
