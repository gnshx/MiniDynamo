# MiniDynamo — Reproducible Benchmark Report

Raw JSON output: [benchmarks/results.json](../benchmarks/results.json) (PRNG seed `42`, value size `128` bytes, `500` ops per storage workload, `200` ops for 3-node Raft).

## Reproduce

```bash
go run ./cmd/benchmark -ops 500 -raft-ops 200 -val-size 128 -seed 42 -output benchmarks/results.json
```

## Measured Results (Single Linux Laptop, Go 1.22.2, `linux/amd64`)

| Configuration | Workload | Ops/sec | P50 (µs) | P95 (µs) | P99 (µs) |
|---|---|---:|---:|---:|---:|
| `in_memory_map` (no WAL) | `seq_writes` | 1,369,818.0 | 0.0 | 2.0 | 6.0 |
| `wal_async` (OS page cache) | `seq_writes` | 560,320.1 | 1.0 | 4.0 | 8.0 |
| `wal_sync` (`fsync` per write) | `seq_writes` | 525.7 | 1,759.0 | 2,204.0 | 3,093.0 |
| `lsm_sync` (flush + compaction) | `seq_writes` | 542.1 | 1,716.0 | 3,020.0 | 3,416.0 |
| `in_memory_map` | `random_50_50` | 502,337.4 | 1.0 | 2.0 | 12.0 |
| `wal_async` | `random_50_50` | 274,900.0 | 3.0 | 9.0 | 19.0 |
| `wal_sync` | `random_50_50` | 1,163.1 | 14.0 | 1,886.0 | 2,094.0 |
| `lsm_sync` | `random_50_50` | 1,102.9 | 54.0 | 1,917.0 | 3,249.0 |
| `in_memory_map` | `read_95` | 755,830.5 | 1.0 | 1.0 | 2.0 |
| `wal_async` | `read_95` | 79,927.9 | 8.0 | 21.0 | 129.0 |
| `wal_sync` | `read_95` | 10,860.5 | 7.0 | 236.0 | 1,632.0 |
| `lsm_sync` | `read_95` | 9,955.8 | 8.0 | 235.0 | 1,825.0 |
| `in_memory_map` | `all_reads` | 890,717.8 | 0.0 | 1.0 | 1.0 |
| `wal_async` | `all_reads` | 103,811.0 | 7.0 | 12.0 | 68.0 |
| `wal_sync` | `all_reads` | 72,356.7 | 9.0 | 23.0 | 114.0 |
| `lsm_sync` | `all_reads` | 97,103.4 | 7.0 | 13.0 | 30.0 |
| **`raft_3node_sync`** (strong GET + PUT) | `random_50_50` | **149.4** | **5,653.0** | **9,880.0** | **14,256.0** |

## What the Numbers Demonstrate

1. **Cost of honest durability:** Moving from OS page cache (`wal_async`, `560K ops/s`) to per-write `fsync()` (`wal_sync`, `526 ops/s`) drops sequential write throughput by ~1,000× (`~1.7 ms` per `fsync` barrier). Production engines recover throughput using group commit.
2. **Cost of Raft consensus + linearizable reads:** Three-node replication (`149.4 ops/s`, `p50=5.65 ms`) pays for quorum RTT, Raft BoltDB persistence, **and** local LSM WAL persistence on both `PUT` and replicated `GET`. Implementing ReadIndex/leader-lease reads would eliminate log writes on `GET`.
3. **Limitations:** Single-threaded benchmark client, small sample count (`500`/`200` ops), and warm OS page cache for SSTable reads (`all_reads`). Results are not comparable to multi-client YCSB runs on dedicated hardware.
