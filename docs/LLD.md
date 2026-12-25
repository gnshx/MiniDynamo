# MiniDynamo — Low-Level Design (LLD)

## 1. Binary WAL Record Format

All multi-byte integers are **little-endian**.

| Field | Size (bytes) | Purpose |
|---|---:|---|
| `magic` | 4 | Constant `0x4D44574C` (`"MDWL"`) identifying valid record |
| `version` | 1 | Format version (`0x01`) |
| `op` | 1 | `0x01` = `PUT`, `0x02` = `DELETE` |
| `seq` | 8 | Monotonic `uint64` sequence number |
| `key_len` | 4 | `uint32` byte length of key (`1 <= key_len <= MaxKeySize`) |
| `val_len` | 4 | `uint32` byte length of value (`0 <= val_len <= MaxValueSize`; `0` for `DELETE`) |
| `key` | `key_len` | Raw key bytes |
| `value` | `val_len` | Raw value bytes |
| `crc32c` | 4 | Castagnoli CRC32C over all preceding bytes `[magic .. value]` |

Header size = `22` bytes; trailer CRC size = `4` bytes; total = `26 + key_len + val_len`.

### Recovery Distinction
- **Clean EOF at record boundary:** Recovery complete.
- **Truncated trailing record** (EOF occurs inside header, payload, or CRC of the final record with zero bytes remaining afterward): Safely ignored (typical crash mid-append); optionally truncated back to last valid offset.
- **Invalid magic, unsupported version, out-of-bounds lengths, or CRC32C mismatch with trailing bytes (or mismatch on a complete record):** Explicit `ErrCorruptWAL` returned; **never silently discarded**.

## 2. SSTable File Format (`.sst`)

```text
[ Data Block 0 ] [ Data Block 1 ] ... [ Data Block N-1 ]
[ Sparse Index Section ]
[ Bloom Filter Section ]
[ Footer (48 bytes fixed) ]
```

### Data Block
- Target uncompressed size: `4 KiB` (default, configurable).
- Records stored sorted by `(key ASC, seq DESC)`.
- Each entry: `[seq:8][op:1][key_len:4][val_len:4][key][value]`.
- Trailing block checksum: `[crc32c:4]` over all entry bytes in the block.

### Sparse Index Section
- One entry per Data Block: `[first_key_len:4][first_key][offset:8][length:4]`.
- Read uses binary search (`sort.Search`) over `first_key` to locate the single candidate Data Block.

### Bloom Filter Section
- `[k:4][bitset_len:4][bitset_bytes]`
- Uses double hashing (`h1 = fnv64a(key)`, `h2 = crc64/mixed(key)`): `pos_i = (h1 + i*h2) % m`.
- Default target FPR: `1%` (`0.01`).

### Fixed Footer (48 bytes)
| Field | Size | Value |
|---|---:|---|
| `index_offset` | 8 | Byte offset of Sparse Index |
| `index_size` | 8 | Byte length of Sparse Index |
| `bloom_offset` | 8 | Byte offset of Bloom Filter |
| `bloom_size` | 8 | Byte length of Bloom Filter |
| `min_seq` | 8 | Smallest sequence number in table |
| `max_seq` | 8 | Largest sequence number in table |
| `footer_crc32c` | 4 | CRC32C over bytes `[0..40]`? Wait: `index_off(8)+index_sz(8)+bloom_off(8)+bloom_sz(8)+min_seq(8)+max_seq(8)` = 48 bytes -> use 64 bytes footer (`+ count:8 + magic:4 + crc:4`) |

Let's finalize the exact **64-byte footer** used in `internal/storage/sstable`:
- `index_offset` (8)
- `index_size` (8)
- `bloom_offset` (8)
- `bloom_size` (8)
- `min_seq` (8)
- `max_seq` (8)
- `entry_count` (8)
- `magic` (4) = `0x4D445354` (`"MDST"`)
- `crc32c` (4) over first `60` bytes
Total = `64` bytes.

## 3. Atomic Manifest (`MANIFEST.json`)

Tracks:
- `version`: schema version (`1`)
- `next_table_id`: monotonic SSTable ID counter
- `last_flushed_seq`: highest sequence durably captured in SSTables (WAL records `<= last_flushed_seq` may be reclaimed)
- `tables`: metadata slice (`id`, `level`, `size_bytes`, `min_key`, `max_key`, `min_seq`, `max_seq`, `entry_count`)

Updates write `MANIFEST.json.tmp`, `fsync()` the temp file, `os.Rename()` onto `MANIFEST.json`, and `fsync()` the parent directory.

## 4. Size-Tiered Compaction & Safe Tombstones

- Trigger: When `level 0` (or same tier) accumulates `>= CompactionThreshold` (default `4`) tables.
- Algorithm: Min-heap `k`-way merge (`container/heap`) ordered by `(key ASC, seq DESC)`. Complexity: `O(N log k)`.
- Deduplication: Retain only the **highest `seq`** entry per distinct key.
- **Tombstone dropping rule:** Drop a `DELETE` tombstone **only if** the compaction includes all older tiers/tables whose key range could contain `key` (i.e., compacting into the bottommost tier with no older overlapping SSTables). Otherwise preserve the tombstone so an older `PUT` can never resurrect.

## 5. Limits & Defaults

- `MaxKeySize`: `4 KiB` (`4096` bytes)
- `MaxValueSize`: `1 MiB` (`1048576` bytes)
- `MemTableMaxBytes`: `4 MiB` (configurable smaller for tests/flushing)
- `WALSegmentMaxBytes`: `16 MiB`
- `BlockSize`: `4 KiB`
- `BloomFPR`: `0.01` (`1%`)
