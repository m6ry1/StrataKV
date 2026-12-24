"""Space-efficient Bloom filter using Kirsch-Mitzenmacher double hashing.

Provides O(k) probabilistic membership testing with configurable false-positive
rate, optimal bit-array sizing, and deterministic binary serialization for
embedding directly into SSTable filter blocks.
"""

from __future__ import annotations

import hashlib
import math
import struct

_MAGIC = b"BLMF"
_HEADER_FMT = "<4sIIQ"  # magic, version, num_hashes, num_bits
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)
_VERSION = 1


class BloomFilter:
    """Probabilistic set membership filter backed by a compact bytearray."""

    __slots__ = ("_num_bits", "_num_hashes", "_bits", "_count")

    def __init__(
        self,
        expected_items: int = 1024,
        false_positive_rate: float = 0.01,
        *,
        _num_bits: int | None = None,
        _num_hashes: int | None = None,
        _bits: bytearray | None = None,
    ) -> None:
        if _num_bits is not None and _num_hashes is not None and _bits is not None:
            self._num_bits = _num_bits
            self._num_hashes = _num_hashes
            self._bits = _bits
            self._count = 0
            return

        n = max(1, expected_items)
        p = min(max(false_positive_rate, 1e-9), 0.5)
        m = max(64, int(math.ceil(-(n * math.log(p)) / (math.log(2) ** 2))))
        k = max(1, int(round((m / n) * math.log(2))))

        self._num_bits = m
        self._num_hashes = k
        self._bits = bytearray((m + 7) // 8)
        self._count = 0

    @property
    def num_bits(self) -> int:
        return self._num_bits

    @property
    def num_hashes(self) -> int:
        return self._num_hashes

    @property
    def size_bytes(self) -> int:
        return len(self._bits)

    @property
    def estimated_false_positive_rate(self) -> float:
        if self._count == 0:
            return 0.0
        exponent = -(self._num_hashes * self._count) / self._num_bits
        return (1.0 - math.exp(exponent)) ** self._num_hashes

    @staticmethod
    def _hash_pair(key: bytes) -> tuple[int, int]:
        """Compute two independent 64-bit hashes via BLAKE2b (stdlib C impl)."""
        digest = hashlib.blake2b(key, digest_size=16).digest()
        h1, h2 = struct.unpack("<QQ", digest)
        # Ensure h2 is odd so double-hashing explores full cycle on power-of-2 sizes.
        return h1, (h2 | 1)

    def add(self, key: bytes) -> None:
        h1, h2 = self._hash_pair(key)
        m = self._num_bits
        bits = self._bits
        for i in range(self._num_hashes):
            idx = (h1 + i * h2) % m
            bits[idx >> 3] |= 1 << (idx & 7)
        self._count += 1

    def __contains__(self, key: bytes) -> bool:
        return self.might_contain(key)

    def might_contain(self, key: bytes) -> bool:
        h1, h2 = self._hash_pair(key)
        m = self._num_bits
        bits = self._bits
        for i in range(self._num_hashes):
            idx = (h1 + i * h2) % m
            if not (bits[idx >> 3] & (1 << (idx & 7))):
                return False
        return True

    def serialize(self) -> bytes:
        header = struct.pack(_HEADER_FMT, _MAGIC, _VERSION, self._num_hashes, self._num_bits)
        return header + bytes(self._bits)

    @classmethod
    def deserialize(cls, data: bytes) -> BloomFilter:
        if len(data) < _HEADER_SIZE:
            raise ValueError("Truncated BloomFilter header")
        magic, version, num_hashes, num_bits = struct.unpack(_HEADER_FMT, data[:_HEADER_SIZE])
        if magic != _MAGIC or version != _VERSION:
            raise ValueError(f"Invalid BloomFilter header: magic={magic!r}, version={version}")
        expected_bytes = (num_bits + 7) // 8
        payload = data[_HEADER_SIZE:]
        if len(payload) != expected_bytes:
            raise ValueError(f"BloomFilter payload mismatch: got {len(payload)}, expected {expected_bytes}")
        return cls(_num_bits=num_bits, _num_hashes=num_hashes, _bits=bytearray(payload))
