"""Leveled Compaction Engine (L0 -> L1 -> L2 -> ...) with tombstone garbage collection.

Compaction invariants:
- L0 tables may have overlapping key ranges (flushed directly from MemTables).
- L1+ tables within a level have strictly non-overlapping key ranges.
- Compaction merges overlapping tables via a deterministic min-heap merge,
  preserving MVCC versions newer than the active snapshot watermark and
  dropping obsolete overwritten versions and tombstones at the bottommost level.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from .memtable import InternalKey, TOMBSTONE
from .sstable import SSTableBuilder, SSTableReader


@dataclass
class CompactionStats:
    compactions_run: int = 0
    bytes_read: int = 0
    bytes_written: int = 0
    records_dropped: int = 0
    tombstones_gc: int = 0
    per_level_compactions: dict[int, int] = field(default_factory=dict)

    @property
    def write_amplification(self) -> float:
        if self.bytes_read == 0:
            return 1.0
        return self.bytes_written / self.bytes_read


class LeveledCompactor:
    """Executes RocksDB-style leveled compaction across SSTable tiers."""

    def __init__(
        self,
        data_dir: Path,
        next_file_id: Callable[[], int],
        *,
        l0_compaction_trigger: int = 4,
        level_size_multiplier: int = 4,
        base_level_bytes: int = 64 * 1024,
        target_sstable_bytes: int = 32 * 1024,
        bloom_fp_rate: float = 0.01,
    ) -> None:
        self.data_dir = data_dir
        self._next_file_id = next_file_id
        self.l0_compaction_trigger = l0_compaction_trigger
        self.level_size_multiplier = level_size_multiplier
        self.base_level_bytes = base_level_bytes
        self.target_sstable_bytes = target_sstable_bytes
        self.bloom_fp_rate = bloom_fp_rate
        self.stats = CompactionStats()

    def level_max_bytes(self, level: int) -> int:
        return self.base_level_bytes * (self.level_size_multiplier ** max(0, level - 1))

    def should_compact(self, levels: list[list[SSTableReader]]) -> int | None:
        """Return the lowest level index needing compaction, or None."""
        if not levels:
            return None
        if len(levels[0]) >= self.l0_compaction_trigger:
            return 0
        for lvl in range(1, len(levels)):
            total_bytes = sum(t.size_bytes for t in levels[lvl])
            if total_bytes > self.level_max_bytes(lvl):
                return lvl
        return None

    def compact(
        self,
        levels: list[list[SSTableReader]],
        *,
        min_active_seq: int = 0,
    ) -> bool:
        """Run leveled compaction passes until all levels satisfy size invariants."""
        ran_any = False
        while True:
            lvl = self.should_compact(levels)
            if lvl is None:
                break
            self._compact_level(levels, lvl, min_active_seq=min_active_seq)
            ran_any = True
        return ran_any

    def _compact_level(
        self,
        levels: list[list[SSTableReader]],
        lvl: int,
        *,
        min_active_seq: int,
    ) -> None:
        target_lvl = lvl + 1
        while len(levels) <= target_lvl:
            levels.append([])

        if lvl == 0:
            src_tables = list(levels[0])
        else:
            # Pick the oldest/first table from level >= 1 to push down.
            src_tables = [levels[lvl][0]]

        if not src_tables:
            return

        min_keys = [t.min_key for t in src_tables if t.min_key is not None]
        max_keys = [t.max_key for t in src_tables if t.max_key is not None]
        if not min_keys or not max_keys:
            for t in src_tables:
                levels[lvl].remove(t)
                t.path.unlink(missing_ok=True)
            return

        range_min = min(min_keys)
        range_max = max(max_keys)

        overlapping_next = [t for t in levels[target_lvl] if t.overlaps(range_min, range_max)]
        inputs = src_tables + overlapping_next
        bytes_read = sum(t.size_bytes for t in inputs)

        is_bottommost = all(len(levels[k]) == 0 for k in range(target_lvl + 1, len(levels)))
        # Multi-way merge sort across all input SSTables in (user_key ASC, seq DESC) order.
        heap: list[tuple[bytes, int, int, bytes, object]] = []
        for idx, table in enumerate(inputs):
            it = iter(table.iter_all())
            try:
                ikey, val = next(it)
                heapq.heappush(heap, (ikey.user_key, -ikey.seq, idx, val, it))
            except StopIteration:
                continue

        merged: list[tuple[InternalKey, bytes]] = []
        last_user_key: bytes | None = None
        seen_visible_for_key = False

        while heap:
            user_key, neg_seq, idx, val, it = heapq.heappop(heap)
            seq = -neg_seq
            try:
                n_ikey, n_val = next(it)  # type: ignore[arg-type]
                heapq.heappush(heap, (n_ikey.user_key, -n_ikey.seq, idx, n_val, it))
            except StopIteration:
                pass

            if user_key != last_user_key:
                last_user_key = user_key
                seen_visible_for_key = False

            # Preserve versions needed by active snapshots; collapse older versions.
            if seq <= min_active_seq or min_active_seq == 0:
                if seen_visible_for_key:
                    self.stats.records_dropped += 1
                    continue
                seen_visible_for_key = True
                if is_bottommost and val == TOMBSTONE:
                    self.stats.tombstones_gc += 1
                    continue

            merged.append((InternalKey(user_key=user_key, seq=seq), val))

        # Write output SSTables split by target_sstable_bytes.
        new_tables: list[SSTableReader] = []
        bytes_written = 0
        chunk: list[tuple[InternalKey, bytes]] = []
        chunk_bytes = 0

        def _flush_chunk(items: list[tuple[InternalKey, bytes]]) -> None:
            nonlocal bytes_written
            if not items:
                return
            fid = self._next_file_id()
            out_path = self.data_dir / f"L{target_lvl}_{fid:06d}.sst"
            builder = SSTableBuilder(
                out_path,
                bloom_fp_rate=self.bloom_fp_rate,
                expected_entries=len(items),
            )
            for ik, v in items:
                builder.add(ik, v)
            reader = builder.finish()
            new_tables.append(reader)
            bytes_written += reader.size_bytes

        for ikey, val in merged:
            est = len(ikey.user_key) + len(val) + 16
            if chunk and chunk_bytes + est > self.target_sstable_bytes:
                _flush_chunk(chunk)
                chunk = []
                chunk_bytes = 0
            chunk.append((ikey, val))
            chunk_bytes += est
        _flush_chunk(chunk)

        # Swap out old SSTables atomically in memory & remove old files.
        src_set = {t.path for t in src_tables}
        next_set = {t.path for t in overlapping_next}
        levels[lvl] = [t for t in levels[lvl] if t.path not in src_set]
        levels[target_lvl] = [t for t in levels[target_lvl] if t.path not in next_set] + new_tables
        levels[target_lvl].sort(key=lambda t: t.min_key or b"")

        for t in inputs:
            t.path.unlink(missing_ok=True)

        self.stats.compactions_run += 1
        self.stats.bytes_read += bytes_read
        self.stats.bytes_written += bytes_written
        self.stats.per_level_compactions[target_lvl] = (
            self.stats.per_level_compactions.get(target_lvl, 0) + 1
        )
