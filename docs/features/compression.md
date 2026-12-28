# Network Compression

Compression is chosen by the producer and carried end to end: the batch crosses the network, is stored and is served compressed.

- **Supported codecs**: `gzip`, `snappy`, `lz4` and `zstd` (the producer's `compression.type`), or none
- **Stored as sent**: the broker does not decompress or recompress a batch; the codec is in the Kafka RecordBatch attributes and the consumer decompresses it. See [Producer Compression](kafka-compatible.md#producer-compression)
- **Between brokers**: the internal protocol is not compressed; `itdastream.network.compression.type` has no effect
