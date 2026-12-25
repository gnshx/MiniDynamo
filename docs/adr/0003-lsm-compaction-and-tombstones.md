# ADR-0003: Size-Tiered Compaction and Safe Tombstone Reclamation

## Status
Accepted

## Decision
Start with size-tiered compaction using a min-heap `k`-way merge (`O(N log k)`), publishing output tables through an atomic `MANIFEST.json` swap (`write temp -> fsync -> rename -> dir fsync`) before deleting obsolete SSTables or WAL segments.

Drop tombstones **only** when no older SSTables outside the compaction set overlap the tombstone's key (e.g., compacting down to the bottommost level with all older tables included).

## Consequences
- Simple, verifiable merge algorithm with predictable space reclamation.
- Guarantees deleted keys never resurrect after compaction or crash recovery.
- Higher temporary disk amplification than leveled compaction (acceptable trade-off for v1 simplicity).
