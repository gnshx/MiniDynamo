# MiniDynamo — Consistency & Durability Guarantees

## 1. Durability Modes (Storage Engine)

| Mode | Behavior | Guarantee on `PUT`/`DELETE` OK |
|---|---|---|
| `sync` (default) | WAL append + `fsync()` before acknowledging | Survives process crash (`SIGKILL`) and OS crash (assuming honest storage) |
| `async` | WAL append into OS page cache (no periodic background `fsync()` ticker in v1.0.x); synced only on flush/close | Survives process crash if kernel flushes; recent writes may be lost on sudden power loss |
| `none` | In-memory MemTable only (no WAL) | Upper-bound performance reference only; **no durability** |

Disk-write or `fsync()` errors are **always propagated** to the caller; a failed WAL write is never applied to the MemTable or acknowledged.

## 2. Distributed Consistency (Cluster Mode)

- **Writes (`PUT`, `DELETE`, `BATCH`):** Serialized through HashiCorp Raft. Only entries committed by a majority quorum (`2` of `3` nodes) reach `FSM.Apply`. A minority partition cannot commit new writes.
- **Strong reads (`GET`, default):** Issued through Raft log application (`FSM.Apply` of a `GET` command) so they observe all previously committed writes in linearizable order without relying on leader lease timing.
- **Stale reads (`GET ?stale=true`):** Served from the local node's storage engine without Raft coordination. Explicitly labeled `"stale": true` in JSON and `X-Read-Consistency: stale` in HTTP headers.
- **Leader discovery:** Followers do not execute writes or strong reads; they respond with HTTP `307 Temporary Redirect` to the known leader address (or `503 Service Unavailable` if no leader is currently elected).

## 3. Interaction Between Raft Log and Storage WAL

- **Raft's persistent log store** (separate BoltDB / log store) is the authoritative replicated history.
- **Storage engine's WAL** protects the local LSM-tree between SSTable flushes.
- **Applied index tracking:** `FSM` records the last applied Raft index in a durable metadata file (`applied_index`) and inside snapshots.
- **Recovery / replay:** On node restart, HashiCorp Raft restores the latest snapshot (if any) and replays committed log entries with `index > snapshot.Index`. If a command is replayed with `index <= local_applied_index`, `FSM.Apply` skips mutating the storage engine so replay is idempotent.

## 4. Duplicate Client Retries

Without a client-supplied idempotency token, retried `PUT` or `DELETE` requests may execute twice (e.g., if a leader commits a write and crashes before replying). `PUT(k, v)` and `DELETE(k)` are state-idempotent under a single writer, though concurrent retries with interleaved mutations can reorder values. **We do not claim exactly-once RPC semantics.**

## 5. Batch Atomicity

`POST /v1/batch` executes inside a single Raft log entry in cluster mode (all-or-nothing commit across quorum). In the storage WAL, multi-record batches (`len(ops) > 1`) are framed inside a single CRC32C-protected **`MDBT`** envelope (`BatchMagic=0x4D444254`), so a crash at any byte boundary inside the batch recovers either the **entire batch or none** of it (verified byte-by-byte in `TestBatchAtomicityAtEveryByteBoundary`).
