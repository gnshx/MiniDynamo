# MiniDynamo

A crash-recoverable, three-node replicated key-value database written in Go with a **custom LSM-tree storage engine** (WAL, MemTable, SSTables, Bloom filters, atomic manifest, k-way merge compaction) and **HashiCorp Raft consensus**.

[![CI](https://github.com/gnshx/MiniDynamo/actions/workflows/ci.yml/badge.svg)](https://github.com/gnshx/MiniDynamo/actions/workflows/ci.yml)

## Architecture

```text
Client (HTTP REST / dynamocli)
   │
   ▼
HTTP Server (307 leader redirect, bounds, timeouts, Prometheus /metrics)
   │
   ▼
Cluster Layer (HashiCorp Raft: Leader Election, Replicated Log, Snapshots)
   │  (only committed entries reach FSM.Apply)
   ▼
Custom LSM-Tree Storage Engine (built from scratch, zero embedded DB deps)
   ├── Binary WAL (CRC32C, sync/async/none durability, truncated-tail recovery)
   ├── Active MemTable + Immutable MemTable Queue (sequence numbers, tombstones)
   ├── SSTables (sorted blocks, sparse index, block CRC32C, Bloom filter, 64B footer)
   ├── Atomic Manifest (temp-write + fsync + rename + dir-fsync)
   └── Size-Tiered Compaction (min-heap k-way merge, safe tombstone dropping)
```

## Measured Benchmarks (Go 1.22.2, `linux/amd64`, 128B values)

Full report & raw JSON: [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | [benchmarks/results.json](benchmarks/results.json).

| Configuration | Workload | Ops/sec | P50 (µs) | P95 (µs) | P99 (µs) |
|---|---|---:|---:|---:|---:|
| `in_memory_map` | `seq_writes` | 1,369,818 | 0 | 2 | 6 |
| `wal_async` | `seq_writes` | 560,320 | 1 | 4 | 8 |
| `wal_sync` (`fsync`/write) | `seq_writes` | 526 | 1,759 | 2,204 | 3,093 |
| `lsm_sync` (flush + compact) | `seq_writes` | 542 | 1,716 | 3,020 | 3,416 |
| `lsm_sync` | `all_reads` | 97,103 | 7 | 13 | 30 |
| `raft_3node_sync` (3-node quorum) | `random_50_50` | 149 | 5,653 | 9,880 | 14,256 |

## Quick Start

```bash
# Run full test suite with race detector
go test -race ./...

# Reproduce benchmarks
go run ./cmd/benchmark -ops 500 -raft-ops 200 -output benchmarks/results.json

# Launch 3-node Raft cluster + Prometheus via Docker Compose
docker compose -f deployments/docker-compose.yml up --build

# Interact via CLI (follows 307 leader redirects automatically)
go run ./cmd/dynamocli -addr http://127.0.0.1:8081 put user-101 Ganesh
go run ./cmd/dynamocli -addr http://127.0.0.1:8082 get user-101
go run ./cmd/dynamocli -addr http://127.0.0.1:8083 -stale get user-101
go run ./cmd/dynamocli -addr http://127.0.0.1:8081 status
```

## Development Phases

- [x] **Phase 0 — Design & CI:** HLD, LLD, consistency, failure model, ADRs, Makefile, GitHub Actions CI
- [x] **Phase 1 — Storage Core:** Concurrent KV engine, CRC32C binary WAL, MemTable, replay & fuzz tests
- [x] **Phase 2 — LSM Storage:** Bloom filters, checksummed SSTables, atomic manifest, k-way compaction, WAL reclamation
- [x] **Phase 3 — Replication:** Three-node HashiCorp Raft, FSM with idempotent replay, snapshots, HTTP REST API
- [x] **Phase 4 — Reliability & Benchmarks:** Minority-quorum safety test, race detector, measured 5-config benchmark
- [x] **Phase 5 — Release:** `minidynamo` / `dynamocli` / `benchmark` binaries, Docker Compose + Prometheus, `v1.0.0`

## Documentation
- [docs/HLD.md](docs/HLD.md) | [docs/LLD.md](docs/LLD.md) | [docs/CONSISTENCY.md](docs/CONSISTENCY.md) | [docs/FAILURE_MODEL.md](docs/FAILURE_MODEL.md) | [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | [docs/adr/](docs/adr/)
