# ADR-0002: Binary WAL Record Format and Strict Corruption Policy

## Status
Accepted

## Decision
Use a fixed-header, little-endian binary WAL frame with magic bytes (`0x4D44574C`), version byte, operation byte, `uint64` sequence number, length-prefixed key/value, and trailing CRC32C (Castagnoli).

On recovery:
- Safely ignore a **truncated trailing record** (incomplete final frame caused by crash mid-write).
- **Fail loudly** (`ErrCorruptWAL`) on any mid-log corruption, invalid magic, bad length, or CRC32C mismatch.

## Consequences
- Hardware-accelerated CRC32C checks catch torn/flipped bytes reliably.
- Never masks silent data corruption in previously committed records.
