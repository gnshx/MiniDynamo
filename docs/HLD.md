# MiniDynamo — High-Level Design (HLD)

## 1. Objectives

Build a crash-recoverable, three-node replicated key-value store in Go whose storage engine is implemented from scratch (LSM-tree with WAL, MemTable, SSTables, Bloom filters, manifest, and k-way merge compaction) and whose consensus layer uses HashiCorp Raft.

## 2. System Topology

One Raft replication group of 3 nodes (`node-1`, `node-2`, `node-3`). Each node runs:
- An HTTP REST gateway (`net/http`) handling client APIs, leader redirects, readiness/liveness probes, and Prometheus `/metrics`.
- A Raft consensus instance with its own durable log/stable store (separate from the storage engine WAL).
- A Raft Finite State Machine (FSM) that applies committed commands (`PUT`, `DELETE`, `BATCH`, and optional replicated `GET`) to the local custom LSM-tree storage engine.

## 3. Write Path (Single-Node)

```text
PUT(key, value) / DELETE(key)
  1. Validate bounds (max key size, max value size).
  2. Assign monotonic sequence number under short mutex (or serialized writer).
  3. Append binary CRC32C-checksummed record to active WAL segment.
  4. If DurabilityMode == Sync: fsync() WAL file before proceeding.
  5. Apply mutation (or tombstone) to active MemTable.
  6. If active MemTable bytes >= MemTableMaxBytes: freeze to immutable queue & signal flush worker.
  7. Return version (sequence number) to caller.
```

## 4. Read Path (Single-Node)

```text
GET(key)
  1. Check active MemTable (newest seq).
  2. Check immutable MemTables (newest to oldest).
  3. Check SSTables newest-to-oldest (Bloom filter -> sparse index -> checksummed data block).
  4. First hit wins:
     - If tombstone -> ErrNotFound.
     - If value -> return copy of value + sequence number.
  5. Never hold global write lock during SSTable disk I/O.
```

## 5. Distributed Write & Read Path (Cluster Mode)

- **Writes (`PUT`, `DELETE`, `BATCH`):** Follower responds with HTTP `307 Temporary Redirect` (or `X-Leader-Addr` / JSON leader hint) pointing to the known Raft leader. Leader appends the command to Raft, waits for quorum commit, applies via `FSM.Apply`, and acknowledges the client.
- **Strong reads (`GET`):** Issued through the replicated state machine (`raft.Apply` of a `GET` op) in v1 for simplicity and linearizability without subtle lease bugs.
- **Stale reads (`GET ?stale=true`):** Read directly from the local node's storage engine, explicitly labeled `"stale": true` in the response and `X-Read-Consistency: stale` header.

## 6. Module Boundaries

- `internal/storage/wal`: Binary framing, CRC32C, sync modes, recovery distinguishing truncated tail vs mid-file corruption.
- `internal/storage/memtable`: Concurrent versioned map with tombstones and approximate byte accounting.
- `internal/storage/bloom`: Sizing calculator (`m = -n ln(p) / (ln 2)^2`, `k = (m/n) ln 2`) + double-hashed bitset.
- `internal/storage/sstable`: Immutable sorted block file with block CRC32C, sparse index, embedded Bloom filter, and verified footer.
- `internal/storage/manifest`: Atomic JSON/binary versioned table list + min-kept WAL sequence number (`temp -> fsync -> rename -> dir fsync`).
- `internal/storage/compaction`: Size-tiered trigger + min-heap `k`-way merge (`O(N log k)`) + safe tombstone elimination.
- `internal/storage`: Top-level `Engine` coordinating WAL, MemTables, background flush/compaction, snapshots, and recovery.
- `internal/cluster`: HashiCorp Raft node, FSM, snapshot/restore, leader routing.
- `internal/server`: HTTP handlers, request limits, deadlines, error mapping.
- `internal/metrics`: Prometheus instrumentation.
