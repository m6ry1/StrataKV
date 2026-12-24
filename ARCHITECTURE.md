# StrataKV Architecture & Binary Specification

## 1. Internal Key Ordering & MVCC Model

Every record stored in MemTables and SSTables uses an `InternalKey(user_key: bytes, seq: int)` ordered by:

```text
user_key ASC,  seq DESC
```

Because newer sequence numbers sort *before* older ones, a point read at snapshot `read_seq` simply scans forward until it finds the first entry matching `user_key` with `entry.seq <= read_seq`. Deletes are written as an explicit sentinel (`TOMBSTONE`) so they mask older versions across lower SSTable levels until garbage collected during compaction at the bottommost level.

## 2. Write-Ahead Log (WAL) Binary Frame

Little-endian framing (`stratakv/wal.py`):

```text
+------------+-----------+---------+----------+-----------+----------+-----------+
| crc32 (4B) | type (1B) | seq (8B)| klen (4B)| key bytes | vlen (4B)| val bytes |
+------------+-----------+---------+----------+-----------+----------+-----------+
```

- `crc32` covers everything from `type` through `val bytes`.
- `type`: `1 = PUT`, `2 = DELETE`.
- On recovery (`strict=False`), any truncated frame or checksum mismatch halts replay and `truncate_corrupt_tail()` strips trailing torn bytes cleanly.

## 3. SSTable Binary Layout

Little-endian layout (`stratakv/sstable.py`):

```text
[ Prefix-Compressed Data Block 0 ][ CRC32 (4B) ]
[ Prefix-Compressed Data Block 1 ][ CRC32 (4B) ]
...
[ Serialized Bloom Filter Block  ][ CRC32 (4B) ]
[ Sparse Index Block             ][ CRC32 (4B) ]
[ Footer (56 bytes)              ]
```

Each entry inside a Data Block uses **front-coding** against the previous key in that block:

```text
+-------------+-----------------+---------+----------+-------------+-----------+
| shared (2B) | suffix_len (2B) | seq (8B)| vlen (4B)| suffix      | value     |
+-------------+-----------------+---------+----------+-------------+-----------+
```

Footer (`<QQQQQQ8s`, 56 bytes):
- `bloom_offset` (uint64)
- `bloom_size` (uint64)
- `index_offset` (uint64)
- `index_size` (uint64)
- `entry_count` (uint64)
- `max_seq` (uint64)
- `magic` (`b"STRATA01"`)

All SSTables are written to `*.tmp` and finalized with an atomic POSIX `replace()` rename.

## 4. Bloom Filter Format

Double hashing (`h(i, x) = (h1(x) + i * h2(x)) mod m`) using a 16-byte `BLAKE2b` digest split into two 64-bit integers (`h2` forced odd to maintain full cycle coverage).

```text
+-----------+-------------+----------------+---------------+---------------+
| "BLMF"(4B)| version (4B)| num_hashes (4B)| num_bits (8B) | bit array ... |
+-----------+-------------+----------------+---------------+---------------+
```

## 5. Leveled Compaction Invariants

- **L0:** Flushed directly from MemTables; key ranges **may overlap**. Reads scan L0 newest-to-oldest.
- **L1+:** Strictly **non-overlapping** sorted key ranges within each level.
- **Size Limits:** `level_max_bytes(L) = base_level_bytes * multiplier^(L - 1)`.
- **Tombstone GC:** Executed only at the bottommost non-empty level when no active MVCC snapshot pins an older sequence number.

## 6. Raft Consensus Safety

Implemented in `stratakv/raft.py`:
- **Election Safety:** At most one leader elected per term (`quorum = ⌊N/2⌋ + 1`).
- **Up-to-Date Log Check:** Voters compare `(last_log_term, last_log_index)` lexicographically.
- **Log Matching & Rollback:** Conflicting follower suffixes are truncated on `prev_log_term` mismatch until matching prefix converges.
- **Commit Rule:** Leaders advance `commit_index` only for entries replicated to a majority *from the leader's current term*.
