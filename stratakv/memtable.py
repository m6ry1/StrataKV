"""Probabilistic SkipList MemTable supporting MVCC versioned keys.

Internal keys are ordered by:
    (user_key ASC, seq DESC)
so the newest version of any key is always encountered first during lookups
and range scans, enabling O(log N) MVCC point reads without scanning history.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Iterator

TOMBSTONE = b"\x00__STRATA_TOMBSTONE__\x00"


@dataclass(frozen=True, order=False, slots=True)
class InternalKey:
    user_key: bytes
    seq: int

    def __lt__(self, other: InternalKey) -> bool:
        if self.user_key != other.user_key:
            return self.user_key < other.user_key
        # Higher sequence numbers sort BEFORE lower sequence numbers.
        return self.seq > other.seq

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, InternalKey):
            return NotImplemented
        return self.user_key == other.user_key and self.seq == other.seq


class _SkipNode:
    __slots__ = ("key", "value", "forward")

    def __init__(self, key: InternalKey | None, value: bytes, level: int) -> None:
        self.key = key
        self.value = value
        self.forward: list[_SkipNode | None] = [None] * (level + 1)


class MemTable:
    """In-memory sorted write buffer implemented as a randomized SkipList."""

    def __init__(self, max_level: int = 16, p: float = 0.5, *, seed: int | None = None) -> None:
        self._max_level = max_level
        self._p = p
        self._rng = random.Random(seed)
        self._level = 0
        self._head = _SkipNode(None, b"", max_level)
        self._count = 0
        self._size_bytes = 0

    def __len__(self) -> int:
        return self._count

    @property
    def size_bytes(self) -> int:
        return self._size_bytes

    @property
    def max_level_used(self) -> int:
        return self._level

    def _random_level(self) -> int:
        lvl = 0
        while lvl < self._max_level and self._rng.random() < self._p:
            lvl += 1
        return lvl

    def put(self, user_key: bytes, seq: int, value: bytes) -> None:
        ikey = InternalKey(user_key, seq)
        update: list[_SkipNode | None] = [None] * (self._max_level + 1)
        curr = self._head
        for i in range(self._level, -1, -1):
            nxt = curr.forward[i]
            while nxt is not None and nxt.key is not None and nxt.key < ikey:
                curr = nxt
                nxt = curr.forward[i]
            update[i] = curr

        nxt = curr.forward[0]
        if nxt is not None and nxt.key == ikey:
            self._size_bytes += len(value) - len(nxt.value)
            nxt.value = value
            return

        new_lvl = self._random_level()
        if new_lvl > self._level:
            for i in range(self._level + 1, new_lvl + 1):
                update[i] = self._head
            self._level = new_lvl

        node = _SkipNode(ikey, value, new_lvl)
        for i in range(new_lvl + 1):
            prev = update[i]
            assert prev is not None
            node.forward[i] = prev.forward[i]
            prev.forward[i] = node

        self._count += 1
        self._size_bytes += len(user_key) + len(value) + 16 + (new_lvl + 1) * 8

    def delete(self, user_key: bytes, seq: int) -> None:
        self.put(user_key, seq, TOMBSTONE)

    def get(self, user_key: bytes, read_seq: int) -> bytes | None:
        """Return the latest value for user_key with seq <= read_seq, or None if missing.

        Returns TOMBSTONE if the most recent visible record is a deletion.
        """
        target = InternalKey(user_key, read_seq)
        curr = self._head
        for i in range(self._level, -1, -1):
            nxt = curr.forward[i]
            while nxt is not None and nxt.key is not None and nxt.key < target:
                curr = nxt
                nxt = curr.forward[i]

        candidate = curr.forward[0]
        if candidate is not None and candidate.key is not None and candidate.key.user_key == user_key:
            return candidate.value
        return None

    def iter_all(self) -> Iterator[tuple[InternalKey, bytes]]:
        curr = self._head.forward[0]
        while curr is not None:
            assert curr.key is not None
            yield curr.key, curr.value
            curr = curr.forward[0]

    def iter_range(self, start_key: bytes, end_key: bytes | None = None) -> Iterator[tuple[InternalKey, bytes]]:
        target = InternalKey(start_key, 1 << 62)
        curr = self._head
        for i in range(self._level, -1, -1):
            nxt = curr.forward[i]
            while nxt is not None and nxt.key is not None and nxt.key < target:
                curr = nxt
                nxt = curr.forward[i]

        candidate = curr.forward[0]
        while candidate is not None and candidate.key is not None:
            if end_key is not None and candidate.key.user_key >= end_key:
                break
            yield candidate.key, candidate.value
            candidate = candidate.forward[0]
