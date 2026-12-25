# MiniDynamo

A crash-recoverable, replicated key-value database written in Go with a **custom LSM-tree storage engine** (WAL, MemTable, SSTables, Bloom filters, atomic manifest, k-way merge compaction) and **Raft-based consensus** for three-node replication.

## Design Principles

- **Storage engine built from scratch:** No Redis, PostgreSQL, Badger, Pebble, or RocksDB behind the KV store.
- **Established Raft consensus:** Replication, leader election, and log safety use HashiCorp Raft (with a separate durable Raft log store) so correctness risk stays isolated — see [ADR-0001](docs/adr/0001-storage-engine-from-scratch-raft-library.md).
- **Evidence-driven:** Every phase passes `gofmt`, `go vet`, `go test -race`, property/reference-model tests, and fault-injection checks before promotion. No fabricated benchmarks.

## Architecture

```text
Client (HTTP REST / dynamocli)
   │
   ▼
HTTP Server (leader forwarding, bounds, timeouts, Prometheus /metrics)
   │
   ▼
Cluster Layer (HashiCorp Raft: Leader Election, Replicated Log, Snapshots)
   │  (only committed commands enter the FSM)
   ▼
Custom LSM-Tree Storage Engine (from scratch)
   ├── Binary WAL (CRC32C, sync/async durability, truncated-tail recovery)
   ├── Active MemTable + Immutable MemTable Queue (sequence numbers, tombstones)
   ├── SSTables (sorted blocks, sparse index, block CRC32C, Bloom filter)
   ├── Atomic Manifest (temp-write + fsync + rename + dir-fsync)
   └── Size-Tiered Compaction (min-heap k-way merge, safe tombstone dropping)
```

## Development Phases

- [x] **Phase 0 — Design & CI:** HLD, LLD, consistency, failure model, ADRs, repo & CI scaffold
- [ ] **Phase 1 — Storage Core:** Concurrent KV engine, binary WAL, CRC32C, replay & reference-map tests
- [ ] **Phase 2 — LSM Storage:** SSTables, sparse indexes, Bloom filters, manifest, flushing & compaction
- [ ] **Phase 3 — Replication:** Three-node Raft group, FSM, snapshots, leader redirection, HTTP API
- [ ] **Phase 4 — Reliability & Benchmarks:** Crash/partition tests, race detector, fuzzing, real benchmarks
- [ ] **Phase 5 — Release:** CLI, Docker Compose, Prometheus/Grafana, technical report & `v1.0.0`

## Documentation

- [docs/HLD.md](docs/HLD.md) — High-level design & module boundaries
- [docs/LLD.md](docs/LLD.md) — Binary record, SSTable, Bloom filter & manifest formats
- [docs/CONSISTENCY.md](docs/CONSISTENCY.md) — Linearizability, durability modes & retry semantics
- [docs/FAILURE_MODEL.md](docs/FAILURE_MODEL.md) — Crash boundaries, corruption policy & non-goals
- [docs/adr/](docs/adr/) — Architecture decision records
