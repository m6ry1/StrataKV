"""Unified StrataKV LSM-Tree Storage Engine.

Integrates:
  - CRC32 Write-Ahead Log (durability & crash recovery)
  - SkipList MemTable (fast sorted in-memory write buffer)
  - Immutable Prefix-Compressed SSTables with Bloom Filters
  - Leveled Compaction (L0 -> L1 -> L2...) with tombstone GC
  - MVCC Snapshot Isolation with optimistic write-write conflict detection
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Iterator

from .compaction import LeveledCompactor
from .exceptions import DatabaseClosedError, TransactionConflictError
from .memtable import MemTable, TOMBSTONE
from .mvcc import Transaction
from .sstable import SSTableBuilder, SSTableReader
from .wal import RecordType, WriteAheadLog


class StrataKV:
    """Crash-safe, MVCC, LSM-Tree embedded key-value storage engine."""

    def __init__(
        self,
        data_dir: str | Path,
        *,
        memtable_max_bytes: int = 32 * 1024,
        l0_compaction_trigger: int = 4,
        level_size_multiplier: int = 4,
        base_level_bytes: int = 64 * 1024,
        target_sstable_bytes: int = 32 * 1024,
        bloom_fp_rate: float = 0.01,
        sync_on_write: bool = True,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._manifest_path = self.data_dir / "MANIFEST.json"
        self._wal_path = self.data_dir / "active.wal"

        self.memtable_max_bytes = memtable_max_bytes
        self.bloom_fp_rate = bloom_fp_rate
        self._lock = threading.RLock()
        self._closed = False

        self._next_seq = 1
        self._next_file_id = 1
        self._levels: list[list[SSTableReader]] = [[]]
        self._memtable = MemTable()
        self._active_snapshots: dict[int, int] = {}
        # Tracks last commit seq per key for optimistic write-write conflict detection.
        self._write_versions: dict[bytes, int] = {}

        self._compactor = LeveledCompactor(
            self.data_dir,
            next_file_id=self._alloc_file_id,
            l0_compaction_trigger=l0_compaction_trigger,
            level_size_multiplier=level_size_multiplier,
            base_level_bytes=base_level_bytes,
            target_sstable_bytes=target_sstable_bytes,
            bloom_fp_rate=bloom_fp_rate,
        )

        # Metrics counters
        self.total_puts = 0
        self.total_deletes = 0
        self.total_gets = 0
        self.total_flushes = 0
        self.bloom_skips = 0

        self._load_manifest()
        self._wal = WriteAheadLog(self._wal_path, sync_on_write=sync_on_write)
        self._recover_from_wal()

    def _alloc_file_id(self) -> int:
        fid = self._next_file_id
        self._next_file_id += 1
        return fid

    def _ensure_open(self) -> None:
        if self._closed:
            raise DatabaseClosedError("StrataKV instance is closed")

    def _load_manifest(self) -> None:
        if not self._manifest_path.exists():
            return
        meta = json.loads(self._manifest_path.read_text(encoding="utf-8"))
        self._next_seq = int(meta.get("next_seq", 1))
        self._next_file_id = int(meta.get("next_file_id", 1))
        loaded_levels: list[list[SSTableReader]] = []
        for lvl_files in meta.get("levels", [[]]):
            readers: list[SSTableReader] = []
            for fname in lvl_files:
                path = self.data_dir / fname
                if path.exists():
                    readers.append(SSTableReader(path))
            loaded_levels.append(readers)
        self._levels = loaded_levels if loaded_levels else [[]]

    def _save_manifest(self) -> None:
        meta = {
            "next_seq": self._next_seq,
            "next_file_id": self._next_file_id,
            "levels": [[t.path.name for t in lvl] for lvl in self._levels],
        }
        tmp = self._manifest_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(meta, indent=2), encoding="utf-8")
        tmp.replace(self._manifest_path)

    def _recover_from_wal(self) -> None:
        records = self._wal.replay(strict=False)
        max_seq = 0
        for rec in records:
            if rec.record_type == RecordType.PUT:
                self._memtable.put(rec.key, rec.seq, rec.value)
            elif rec.record_type == RecordType.DELETE:
                self._memtable.delete(rec.key, rec.seq)
            self._write_versions[rec.key] = max(self._write_versions.get(rec.key, 0), rec.seq)
            if rec.seq > max_seq:
                max_seq = rec.seq
        if max_seq >= self._next_seq:
            self._next_seq = max_seq + 1
        # Clean up any partial torn tail left by an abrupt process crash.
        self._wal.truncate_corrupt_tail()

    def put(self, key: bytes, value: bytes) -> int:
        with self._lock:
            self._ensure_open()
            seq = self._next_seq
            self._next_seq += 1
            self._wal.append(RecordType.PUT, seq, key, value)
            self._memtable.put(key, seq, value)
            self._write_versions[key] = seq
            self.total_puts += 1
            if self._memtable.size_bytes >= self.memtable_max_bytes:
                self.flush()
            return seq

    def delete(self, key: bytes) -> int:
        with self._lock:
            self._ensure_open()
            seq = self._next_seq
            self._next_seq += 1
            self._wal.append(RecordType.DELETE, seq, key, b"")
            self._memtable.delete(key, seq)
            self._write_versions[key] = seq
            self.total_deletes += 1
            if self._memtable.size_bytes >= self.memtable_max_bytes:
                self.flush()
            return seq

    def get(self, key: bytes) -> bytes | None:
        with self._lock:
            self._ensure_open()
            self.total_gets += 1
            return self._get_at_seq(key, self._next_seq - 1)

    def _get_at_seq(self, key: bytes, read_seq: int) -> bytes | None:
        val = self._memtable.get(key, read_seq)
        if val is not None:
            return None if val == TOMBSTONE else val

        # L0 tables may overlap, so search newest -> oldest.
        if self._levels:
            for table in reversed(self._levels[0]):
                if not table.might_contain(key):
                    self.bloom_skips += 1
                    continue
                val = table.get(key, read_seq)
                if val is not None:
                    return None if val == TOMBSTONE else val

        # L1+ tables have disjoint sorted ranges.
        for lvl in self._levels[1:]:
            for table in lvl:
                if not table.might_contain(key):
                    self.bloom_skips += 1
                    continue
                val = table.get(key, read_seq)
                if val is not None:
                    return None if val == TOMBSTONE else val
        return None

    def scan(self, start_key: bytes = b"", end_key: bytes | None = None, *, read_seq: int | None = None) -> Iterator[tuple[bytes, bytes]]:
        """Yield visible (key, value) pairs in ascending key order."""
        with self._lock:
            self._ensure_open()
            snapshot_seq = self._next_seq - 1 if read_seq is None else read_seq
            latest: dict[bytes, tuple[int, bytes]] = {}

            def _consider(ukey: bytes, seq: int, val: bytes) -> None:
                if ukey < start_key:
                    return
                if end_key is not None and ukey >= end_key:
                    return
                if seq > snapshot_seq:
                    return
                prev = latest.get(ukey)
                if prev is None or seq > prev[0]:
                    latest[ukey] = (seq, val)

            for ikey, val in self._memtable.iter_range(start_key, end_key):
                _consider(ikey.user_key, ikey.seq, val)

            for lvl in self._levels:
                for table in lvl:
                    if end_key is not None and table.min_key is not None and table.min_key >= end_key:
                        continue
                    if table.max_key is not None and table.max_key < start_key:
                        continue
                    for ikey, val in table.iter_all():
                        _consider(ikey.user_key, ikey.seq, val)

            for key in sorted(latest):
                _, val = latest[key]
                if val != TOMBSTONE:
                    yield key, val

    def begin(self) -> Transaction:
        """Start a new Snapshot-Isolation MVCC transaction."""
        with self._lock:
            self._ensure_open()
            read_seq = self._next_seq - 1
            self._active_snapshots[read_seq] = self._active_snapshots.get(read_seq, 0) + 1
            return Transaction(self, read_seq)

    def _release_snapshot(self, read_seq: int) -> None:
        with self._lock:
            count = self._active_snapshots.get(read_seq, 0)
            if count <= 1:
                self._active_snapshots.pop(read_seq, None)
            else:
                self._active_snapshots[read_seq] = count - 1

    def _min_active_seq(self) -> int:
        if not self._active_snapshots:
            return 0
        return min(self._active_snapshots)

    def _commit_transaction(self, read_seq: int, writes: dict[bytes, bytes]) -> int:
        with self._lock:
            self._ensure_open()
            # First-committer-wins write-write conflict detection.
            for key in writes:
                if self._write_versions.get(key, 0) > read_seq:
                    raise TransactionConflictError(
                        f"Write-write conflict on key {key!r}: modified after snapshot seq={read_seq}"
                    )

            commit_seq = self._next_seq
            self._next_seq += 1
            for key, val in writes.items():
                if val == TOMBSTONE:
                    self._wal.append(RecordType.DELETE, commit_seq, key, b"")
                    self._memtable.delete(key, commit_seq)
                    self.total_deletes += 1
                else:
                    self._wal.append(RecordType.PUT, commit_seq, key, val)
                    self._memtable.put(key, commit_seq, val)
                    self.total_puts += 1
                self._write_versions[key] = commit_seq

            if self._memtable.size_bytes >= self.memtable_max_bytes:
                self.flush()
            return commit_seq

    def flush(self) -> SSTableReader | None:
        """Flush active MemTable to an immutable L0 SSTable and trigger compaction if needed."""
        with self._lock:
            if len(self._memtable) == 0:
                return None
            fid = self._alloc_file_id()
            sst_path = self.data_dir / f"L0_{fid:06d}.sst"
            builder = SSTableBuilder(
                sst_path,
                bloom_fp_rate=self.bloom_fp_rate,
                expected_entries=len(self._memtable),
            )
            for ikey, val in self._memtable.iter_all():
                builder.add(ikey, val)
            reader = builder.finish()

            self._levels[0].append(reader)
            self._memtable = MemTable()
            self._wal.clear()
            self.total_flushes += 1

            self._compactor.compact(self._levels, min_active_seq=self._min_active_seq())
            self._save_manifest()
            return reader

    def compact(self) -> bool:
        """Force leveled compaction evaluation and persist updated manifest."""
        with self._lock:
            self._ensure_open()
            ran = self._compactor.compact(self._levels, min_active_seq=self._min_active_seq())
            if ran:
                self._save_manifest()
            return ran

    def stats(self) -> dict[str, object]:
        with self._lock:
            return {
                "next_seq": self._next_seq,
                "memtable_entries": len(self._memtable),
                "memtable_bytes": self._memtable.size_bytes,
                "wal_bytes": self._wal.size_bytes,
                "total_puts": self.total_puts,
                "total_deletes": self.total_deletes,
                "total_gets": self.total_gets,
                "total_flushes": self.total_flushes,
                "bloom_skips": self.bloom_skips,
                "active_snapshots": len(self._active_snapshots),
                "levels": [
                    {
                        "level": i,
                        "sstables": len(lvl),
                        "bytes": sum(t.size_bytes for t in lvl),
                    }
                    for i, lvl in enumerate(self._levels)
                ],
                "compaction": {
                    "runs": self._compactor.stats.compactions_run,
                    "bytes_read": self._compactor.stats.bytes_read,
                    "bytes_written": self._compactor.stats.bytes_written,
                    "write_amplification": round(self._compactor.stats.write_amplification, 3),
                    "records_dropped": self._compactor.stats.records_dropped,
                    "tombstones_gc": self._compactor.stats.tombstones_gc,
                },
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._save_manifest()
            self._wal.close()
            self._closed = True

    def __enter__(self) -> StrataKV:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()
