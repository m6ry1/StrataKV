"""Immutable binary SSTable (Sorted String Table) with prefix compression & Bloom filters.

File layout:
    [ Data Block 0 ][ CRC32(4) ]
    [ Data Block 1 ][ CRC32(4) ]
    ...
    [ Bloom Filter Block ][ CRC32(4) ]
    [ Sparse Index Block ][ CRC32(4) ]
    [ Footer (48 bytes):
        bloom_offset(8), bloom_size(8),
        index_offset(8), index_size(8),
        min_seq(8), max_seq(8) -> wait, packed below with magic & entry_count
      ]

Each Data Block uses front-coding (prefix compression) against the previous
user key in the block to cut storage footprint on sorted/hierarchical keys.
"""

from __future__ import annotations

import bisect
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from .bloom import BloomFilter
from .exceptions import CorruptionError
from .memtable import InternalKey

_FOOTER_MAGIC = b"STRATA01"
_FOOTER_FMT = "<QQQQQQ8s"  # bloom_off, bloom_sz, idx_off, idx_sz, entry_cnt, max_seq, magic
_FOOTER_SIZE = struct.calcsize(_FOOTER_FMT)
_CRC_FMT = "<I"
_CRC_SIZE = 4


def _shared_prefix_len(a: bytes, b: bytes) -> int:
    limit = min(len(a), len(b))
    i = 0
    while i < limit and a[i] == b[i]:
        i += 1
    return i


@dataclass(frozen=True, slots=True)
class IndexEntry:
    first_key: bytes
    offset: int
    size: int


class SSTableBuilder:
    """Writes sorted (InternalKey, value) entries into an immutable SSTable file."""

    def __init__(
        self,
        path: str | Path,
        *,
        block_target_bytes: int = 4096,
        bloom_fp_rate: float = 0.01,
        expected_entries: int = 1024,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._block_target = block_target_bytes
        self._bloom = BloomFilter(expected_items=max(16, expected_entries), false_positive_rate=bloom_fp_rate)
        self._blocks: list[bytes] = []
        self._index: list[IndexEntry] = []
        self._cur_buf = bytearray()
        self._cur_first_key: bytes | None = None
        self._prev_key: bytes = b""
        self._offset = 0
        self._entry_count = 0
        self._max_seq = 0
        self._min_user_key: bytes | None = None
        self._max_user_key: bytes | None = None

    def add(self, ikey: InternalKey, value: bytes) -> None:
        if self._cur_first_key is None:
            self._cur_first_key = ikey.user_key
            self._prev_key = b""

        shared = _shared_prefix_len(self._prev_key, ikey.user_key)
        suffix = ikey.user_key[shared:]
        self._cur_buf.extend(struct.pack("<HHQI", shared, len(suffix), ikey.seq, len(value)))
        self._cur_buf.extend(suffix)
        self._cur_buf.extend(value)
        self._prev_key = ikey.user_key

        self._bloom.add(ikey.user_key)
        self._entry_count += 1
        if ikey.seq > self._max_seq:
            self._max_seq = ikey.seq
        if self._min_user_key is None or ikey.user_key < self._min_user_key:
            self._min_user_key = ikey.user_key
        if self._max_user_key is None or ikey.user_key > self._max_user_key:
            self._max_user_key = ikey.user_key

        if len(self._cur_buf) >= self._block_target:
            self._flush_block()

    def _flush_block(self) -> None:
        if not self._cur_buf or self._cur_first_key is None:
            return
        raw = bytes(self._cur_buf)
        crc = zlib.crc32(raw) & 0xFFFFFFFF
        framed = raw + struct.pack(_CRC_FMT, crc)
        self._blocks.append(framed)
        self._index.append(IndexEntry(first_key=self._cur_first_key, offset=self._offset, size=len(raw)))
        self._offset += len(framed)
        self._cur_buf.clear()
        self._cur_first_key = None
        self._prev_key = b""

    def finish(self) -> SSTableReader:
        self._flush_block()

        bloom_raw = self._bloom.serialize()
        bloom_crc = struct.pack(_CRC_FMT, zlib.crc32(bloom_raw) & 0xFFFFFFFF)
        bloom_off = self._offset
        bloom_sz = len(bloom_raw)
        self._offset += bloom_sz + _CRC_SIZE

        idx_buf = bytearray()
        idx_buf.extend(struct.pack("<I", len(self._index)))
        for entry in self._index:
            idx_buf.extend(struct.pack("<IQQ", len(entry.first_key), entry.offset, entry.size))
            idx_buf.extend(entry.first_key)
        idx_raw = bytes(idx_buf)
        idx_crc = struct.pack(_CRC_FMT, zlib.crc32(idx_raw) & 0xFFFFFFFF)
        idx_off = self._offset
        idx_sz = len(idx_raw)
        self._offset += idx_sz + _CRC_SIZE

        footer = struct.pack(
            _FOOTER_FMT,
            bloom_off,
            bloom_sz,
            idx_off,
            idx_sz,
            self._entry_count,
            self._max_seq,
            _FOOTER_MAGIC,
        )

        # Atomic temp-file write + rename ensures SSTables are never half-written.
        tmp_path = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp_path, "wb") as f:
            for block in self._blocks:
                f.write(block)
            f.write(bloom_raw)
            f.write(bloom_crc)
            f.write(idx_raw)
            f.write(idx_crc)
            f.write(footer)
        tmp_path.replace(self.path)
        return SSTableReader(self.path)


class SSTableReader:
    """Immutable reader for a finalized SSTable with CRC32 verification."""

    def __init__(self, path: str | Path, *, verify_footer_blocks: bool = True) -> None:
        self.path = Path(path)
        self._data = self.path.read_bytes()
        if len(self._data) < _FOOTER_SIZE:
            raise CorruptionError(f"SSTable {self.path} is truncated ({len(self._data)} bytes)")

        footer = self._data[-_FOOTER_SIZE:]
        (
            bloom_off,
            bloom_sz,
            idx_off,
            idx_sz,
            self.entry_count,
            self.max_seq,
            magic,
        ) = struct.unpack(_FOOTER_FMT, footer)

        if magic != _FOOTER_MAGIC:
            raise CorruptionError(f"Invalid SSTable magic in {self.path}: {magic!r}")

        bloom_raw = self._read_checked(bloom_off, bloom_sz, "bloom", verify=verify_footer_blocks)
        self.bloom = BloomFilter.deserialize(bloom_raw)

        idx_raw = self._read_checked(idx_off, idx_sz, "index", verify=verify_footer_blocks)
        self.index: list[IndexEntry] = self._parse_index(idx_raw)
        self._index_keys = [e.first_key for e in self.index]

        self.size_bytes = len(self._data)
        self.min_key: bytes | None = None
        self.max_key: bytes | None = None
        if self.index:
            self.min_key = self.index[0].first_key
            last_entries = list(self._decode_block(self.index[-1]))
            if last_entries:
                self.max_key = last_entries[-1][0].user_key

    def _read_checked(self, offset: int, size: int, label: str, *, verify: bool = True) -> bytes:
        end = offset + size
        if end + _CRC_SIZE > len(self._data):
            raise CorruptionError(f"Truncated {label} block in {self.path}")
        raw = self._data[offset:end]
        if verify:
            (stored_crc,) = struct.unpack_from(_CRC_FMT, self._data, end)
            computed = zlib.crc32(raw) & 0xFFFFFFFF
            if stored_crc != computed:
                raise CorruptionError(
                    f"CRC32 mismatch in {label} block of {self.path}: stored={stored_crc:#x}, computed={computed:#x}"
                )
        return raw

    @staticmethod
    def _parse_index(raw: bytes) -> list[IndexEntry]:
        if len(raw) < 4:
            raise CorruptionError("Truncated SSTable index block")
        (count,) = struct.unpack_from("<I", raw, 0)
        pos = 4
        entries: list[IndexEntry] = []
        for _ in range(count):
            klen, offset, size = struct.unpack_from("<IQQ", raw, pos)
            pos += 20
            key = raw[pos : pos + klen]
            pos += klen
            entries.append(IndexEntry(first_key=key, offset=offset, size=size))
        return entries

    def _decode_block(self, entry: IndexEntry) -> Iterator[tuple[InternalKey, bytes]]:
        raw = self._read_checked(entry.offset, entry.size, "data", verify=True)
        pos = 0
        total = len(raw)
        prev_key = b""
        while pos < total:
            shared, suffix_len, seq, vlen = struct.unpack_from("<HHQI", raw, pos)
            pos += 16
            suffix = raw[pos : pos + suffix_len]
            pos += suffix_len
            value = raw[pos : pos + vlen]
            pos += vlen
            user_key = prev_key[:shared] + suffix
            prev_key = user_key
            yield InternalKey(user_key=user_key, seq=seq), value

    def might_contain(self, user_key: bytes) -> bool:
        if self.min_key is not None and user_key < self.min_key:
            return False
        if self.max_key is not None and user_key > self.max_key:
            return False
        return self.bloom.might_contain(user_key)

    def overlaps(self, min_key: bytes, max_key: bytes) -> bool:
        if self.min_key is None or self.max_key is None:
            return False
        return not (self.max_key < min_key or self.min_key > max_key)

    def get(self, user_key: bytes, read_seq: int) -> bytes | None:
        """Look up newest visible version of user_key with seq <= read_seq."""
        if not self.index or not self.might_contain(user_key):
            return None

        # Find the rightmost block whose first_key <= user_key, then scan forward
        # in case multiple blocks share the same boundary user_key across MVCC versions.
        pos = bisect.bisect_right(self._index_keys, user_key) - 1
        start_idx = max(0, pos)

        # Step back if preceding block could also contain earlier versions of user_key.
        while start_idx > 0 and self._index_keys[start_idx] == user_key:
            start_idx -= 1

        for bidx in range(start_idx, len(self.index)):
            entry = self.index[bidx]
            if bidx > start_idx and entry.first_key > user_key:
                break
            for ikey, value in self._decode_block(entry):
                if ikey.user_key > user_key:
                    return None
                if ikey.user_key == user_key and ikey.seq <= read_seq:
                    return value
        return None

    def iter_all(self) -> Iterator[tuple[InternalKey, bytes]]:
        for entry in self.index:
            yield from self._decode_block(entry)

    def verify_integrity(self) -> bool:
        """Force full CRC32 verification across every data block."""
        for _ in self.iter_all():
            pass
        return True
