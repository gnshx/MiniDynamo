# ADR-0001: Custom LSM-Tree Storage Engine + Established Raft Library

## Status
Accepted

## Context
MiniDynamo aims to demonstrate systems engineering depth in storage internals and distributed consensus without shipping subtle, unverifiable consensus bugs.

## Decision
1. Implement the **entire KV storage engine** from scratch (WAL, MemTable, SSTables, sparse index, Bloom filters, manifest, k-way merge compaction).
2. Use **HashiCorp Raft** (with a separate durable BoltDB log/stable store) for leader election, replicated logs, and snapshotting.

## Consequences
- Storage internals remain 100% custom and inspectable with zero embedded DB dependencies under `internal/storage/`.
- Consensus safety (Raft election restrictions, log matching, commit rules) relies on a battle-tested implementation.
- The Raft log and storage WAL are distinct files whose applied-index relationship must be explicitly managed in `internal/cluster/fsm.go`.
