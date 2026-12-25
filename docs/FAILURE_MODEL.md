# MiniDynamo — Failure Model & Non-Goals

## 1. Handled Failure Modes

| Failure Scenario | Expected Behavior |
|---|---|
| Process crash (`SIGKILL`) after acknowledged `sync` write | WAL replay restores the mutation deterministically |
| Crash mid-WAL-append (partial trailing record or partial multi-record batch) | Tail truncation safely drops the incomplete trailing `MDWL` record or entire incomplete `MDBT` batch envelope; prior complete entries recover |
| Snapshot restore interrupted mid-way | New SSTable is staged first, `MANIFEST.json` is atomically swapped with `LastFlushedSeq >= max(oldSeq, snapSeq)`, `wal.log` is atomically replaced + dir-fsync'd, and old SSTables are retired only afterward via reference counting |
| Concurrent read during compaction | `*sstable.Table` uses atomic `Retain()`/`Release()` ref-counting with `MarkDeleteOnClose()`, keeping file descriptors valid until in-flight readers complete |
| Raft FSM storage write or `applied_index.bin` fsync fails | Replica marks `FSM` sticky-unhealthy (`minidynamo_fsm_healthy=0`), `/readyz` returns `HTTP 503`, `appliedIndex` does not advance past the failed index, and subsequent committed entries are rejected loudly |
| Bit rot / corruption in a complete WAL record | Explicit `ErrCorruptWAL`; engine refuses to open silently |
| Bit rot / corruption in an SSTable block or footer | Explicit `ErrCorruptSSTable` returned on read/open |
| Crash during MemTable flush before manifest rename | Orphan `.sst` file is unreferenced and ignored/cleaned on recovery; data remains in WAL |
| Crash during compaction before manifest rename | Old SSTables remain listed in `MANIFEST.json`; previously committed state is intact |
| `DELETE` followed by compaction | Tombstone preserved unless compacting into bottommost tier with no older overlapping tables; key never resurrects |
| Disk write / `fsync()` error | Error returned to client; mutation is NOT applied to MemTable |
| Follower crash (1 of 3 nodes down) | Remaining 2 nodes retain quorum; reads and writes continue |
| Leader crash after acknowledged write | Remaining 2 nodes elect a new leader; acknowledged write remains readable |
| Network partition isolating 1 node | Minority node cannot commit writes; majority side continues; minority catches up on heal |
| Snapshot restoration on lagging node | Restores full KV state atomically and replays subsequent committed Raft entries |

## 2. Explicit Non-Goals (v1.0)

- **Byzantine fault tolerance:** Nodes are assumed crash-stop / crash-recovery, not malicious.
- **Multi-shard / multi-Raft partitioning:** v1 uses a single 3-node Raft group (P2 future work).
- **Custom Raft protocol:** Uses HashiCorp Raft rather than hand-rolling consensus alongside a custom LSM-tree.
- **Zero-downtime rolling schema migrations:** Single binary record format v1 with explicit version byte for future upgrades.
- **Exactly-once network delivery:** No global deduplication table in v1.
- **SSD/kernel lie tolerance:** `sync` mode relies on OS `fsync()` honoring write barriers.
