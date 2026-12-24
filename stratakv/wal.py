"""Crash-safe Write-Ahead Log (WAL) with CRC32 framing and torn-write recovery.

Binary record format (little-endian):
    +----------+----------+----------+---------+-----------+---------+-----------+
    | crc32(4) | type(1)  | seq(8)   | klen(4) | key bytes | vlen(4) | val bytes |
    +----------+----------+----------+---------+-----------+---------+-----------+
    crc32 covers: type || seq || klen || key || vlen || val
"""

from __future__ import annotations

import os
import struct
import threading
import zlib
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Iterator

from .exceptions import CorruptionError


class RecordType(IntEnum):
    PUT = 1
    DELETE = 2


_CRC_FMT = "<I"
_CRC_SIZE = 4
_META_FMT = "<BQI"  # type (1), seq (8), klen (4)
_META_SIZE = struct.calcsize(_META_FMT)
_VLEN_FMT = "<I"
_VLEN_SIZE = 4


@dataclass(frozen=True, slots=True)
class WALRecord:
    record_type: RecordType
    seq: int
    key: bytes
    value: bytes


class WriteAheadLog:
    """Append-only durable log supporting strict and tolerant crash recovery."""

    def __init__(self, path: str | Path, *, sync_on_write: bool = True) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._sync_on_write = sync_on_write
        self._lock = threading.Lock()
        self._file = open(self.path, "ab+", buffering=0)
        self._size = self.path.stat().st_size if self.path.exists() else 0

    @property
    def size_bytes(self) -> int:
        return self._size

    @staticmethod
    def _encode(record_type: RecordType, seq: int, key: bytes, value: bytes) -> bytes:
        meta = struct.pack(_META_FMT, int(record_type), seq, len(key))
        vlen = struct.pack(_VLEN_FMT, len(value))
        payload = meta + key + vlen + value
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        return struct.pack(_CRC_FMT, crc) + payload

    def append(self, record_type: RecordType, seq: int, key: bytes, value: bytes = b"") -> int:
        frame = self._encode(record_type, seq, key, value)
        with self._lock:
            self._file.write(frame)
            if self._sync_on_write:
                os.fsync(self._file.fileno())
            self._size += len(frame)
        return len(frame)

    def replay(self, *, strict: bool = False) -> list[WALRecord]:
        return list(self.iter_records(strict=strict))

    def iter_records(self, *, strict: bool = False) -> Iterator[WALRecord]:
        """Iterate valid WAL records from offset 0.

        When strict=False (default crash-recovery mode), a torn or corrupted
        tail record stops replay gracefully. When strict=True, CorruptionError
        is raised immediately on any checksum or framing anomaly.
        """
        if not self.path.exists():
            return
        data = self.path.read_bytes()
        offset = 0
        total = len(data)
        while offset < total:
            if offset + _CRC_SIZE + _META_SIZE > total:
                if strict:
                    raise CorruptionError(f"Truncated WAL header at offset {offset}")
                break

            (stored_crc,) = struct.unpack_from(_CRC_FMT, data, offset)
            payload_start = offset + _CRC_SIZE
            rtype_raw, seq, klen = struct.unpack_from(_META_FMT, data, payload_start)

            key_start = payload_start + _META_SIZE
            key_end = key_start + klen
            if key_end + _VLEN_SIZE > total:
                if strict:
                    raise CorruptionError(f"Truncated WAL key at offset {offset}")
                break

            key = data[key_start:key_end]
            (vlen,) = struct.unpack_from(_VLEN_FMT, data, key_end)
            val_start = key_end + _VLEN_SIZE
            val_end = val_start + vlen
            if val_end > total:
                if strict:
                    raise CorruptionError(f"Truncated WAL value at offset {offset}")
                break

            value = data[val_start:val_end]
            payload = data[payload_start:val_end]
            computed_crc = zlib.crc32(payload) & 0xFFFFFFFF
            if computed_crc != stored_crc:
                if strict:
                    raise CorruptionError(
                        f"WAL CRC32 mismatch at offset {offset}: stored={stored_crc:#x}, computed={computed_crc:#x}"
                    )
                break

            try:
                rtype = RecordType(rtype_raw)
            except ValueError as exc:
                if strict:
                    raise CorruptionError(f"Unknown WAL record type {rtype_raw} at offset {offset}") from exc
                break

            yield WALRecord(record_type=rtype, seq=seq, key=key, value=value)
            offset = val_end

    def truncate_corrupt_tail(self) -> int:
        """Physically truncate any invalid trailing bytes after the last valid record."""
        if not self.path.exists():
            return 0
        valid_records = self.replay(strict=False)
        rebuilt = b"".join(self._encode(r.record_type, r.seq, r.key, r.value) for r in valid_records)
        with self._lock:
            self._file.close()
            dropped = max(0, self.path.stat().st_size - len(rebuilt))
            self.path.write_bytes(rebuilt)
            self._file = open(self.path, "ab+", buffering=0)
            self._size = len(rebuilt)
        return dropped

    def clear(self) -> None:
        with self._lock:
            self._file.close()
            self.path.write_bytes(b"")
            self._file = open(self.path, "ab+", buffering=0)
            self._size = 0

    def close(self) -> None:
        with self._lock:
            if not self._file.closed:
                self._file.close()
