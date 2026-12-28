# Envelope Encryption and Key Management Service (KMS)

ItdaStream includes a built-in distributed KMS that provides envelope encryption for what brokers keep on local disk and exchange with each other: the staging store, the IAM and connection snapshots, streaming checkpoint state, the IAM part of backups and sealed internal requests. Log segments in the bucket are not encrypted by the KMS; use the object store's server-side encryption for them.

- **Three-layer key hierarchy**: Master Key (PBKDF2-SHA256) → Key Encryption Key (AES-256, versioned) → Data Encryption Key (AES-256-GCM, per-operation)
- **Key lifecycle**: ACTIVE → RETIRED: a rotation creates a new ACTIVE version, and the older ones stay available for decryption
- **Management**: Only the controller broker creates/rotates keys; changes are broadcast to all followers via internal NIO protocol
- **Storage**: RocksDB-backed persistent keystore, encrypted with master key
