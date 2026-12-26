# MiniDynamo

A crash-recoverable, three-node replicated key-value database written in Go with a **custom LSM-tree storage engine** (WAL, MemTable, SSTables, Bloom filters, atomic manifest, k-way merge compaction) and **HashiCorp Raft consensus**.

[![CI](https://github.com/gnshx/MiniDynamo/actions/workflows/ci.yml/badge.svg)](https://github.com/gnshx/MiniDynamo/actions/workflows/ci.yml)

**What happens when the leader dies after acknowledging a write?** Two surviving replicas can elect a leader and serve the committed value. The [cluster tests](internal/cluster) exercise failover, loss of quorum, follower catch-up and invalid commands.

[Design](docs/HLD.md) · [Storage internals](docs/LLD.md) · [Consistency](docs/CONSISTENCY.md) · [Failure model](docs/FAILURE_MODEL.md) · [Decisions](docs/adr/)

## Try it locally

With Go 1.22+, Bash and curl, run `bash scripts/demo.sh`. It starts a temporary single-node cluster, writes a key, compares strong and stale reads, deletes the key and prints metrics. The script removes its temporary data on exit.

For three persistent replicas, run these commands from the repository root with Docker Compose. Wait for a leader before sending requests.

```bash
docker compose -f deployments/docker-compose.yml up -d --build
curl -fsS http://127.0.0.1:8081/readyz
go run ./cmd/dynamocli -addr http://127.0.0.1:8082 put demo quorum
go run ./cmd/dynamocli -addr http://127.0.0.1:8083 get demo
go run ./cmd/dynamocli -addr http://127.0.0.1:8081 -stale get demo
```

The strong read should return `"value":"quorum"` and `"stale":false`. A local read can lag. Check the leader ID at `/readyz`. To test failover, stop that service with `docker compose -f deployments/docker-compose.yml stop node-1` (substitute the elected node), then repeat the strong read against a survivor after election. Restart the stopped node with `start`.

[Prometheus](http://127.0.0.1:9090) scrapes all three nodes. Import the [dashboard](deployments/grafana/minidynamo-dashboard.json) into Grafana with Prometheus as its default data source. Run `docker compose -f deployments/docker-compose.yml down` to stop the stack and retain volumes.

## Architecture

```text
Client (HTTP REST / dynamocli)
   │
   ▼
HTTP Server (307 leader redirect, bounds, timeouts, Prometheus /metrics)
   │
   ▼
Cluster Layer (HashiCorp Raft + BoltDB log store: Leader Election, Replicated Log, Snapshots)
   │  (only committed entries reach FSM.Apply)
   ▼
Custom LSM-Tree Storage Engine (Go)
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

## Verify the implementation

```bash
make fmt vet race
mkdir -p artifacts
go run ./cmd/benchmark -ops 500 -raft-ops 200 -output artifacts/results.json
```

The table reports separate workloads. Strong reads pay for a replicated log entry, so the local LSM read rate does not predict cluster throughput. The short samples are useful for comparing configurations on the same host. Rerun with more operations before sizing a deployment.

## Operating boundaries

- One Raft group tolerates one unavailable voter. Losing quorum stalls writes and strong reads.
- A timeout can leave the client uncertain about commit status. There is no durable request deduplication.
- Sync durability depends on the filesystem and device honoring flushes. Async mode can lose recent writes after power loss.
- The Compose ports bind to loopback. Keep the HTTP and Raft listeners on a trusted network. The demo provides no client authentication or transport encryption.
