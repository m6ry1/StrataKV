"""MVCC (Multi-Version Concurrency Control) transactions with Snapshot Isolation.

Each transaction captures a consistent read snapshot `read_seq` at begin time,
buffers mutations in a private write set (providing read-your-own-writes), and
validates against concurrent write-write conflicts before atomically committing
its batch under a new monotonic sequence number.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .exceptions import TransactionConflictError, TransactionStateError
from .memtable import TOMBSTONE

if TYPE_CHECKING:
    from .engine import StrataKV


class Transaction:
    """Optimistic Snapshot-Isolation transaction over a StrataKV engine."""

    def __init__(self, engine: StrataKV, read_seq: int) -> None:
        self._engine = engine
        self.read_seq = read_seq
        self._writes: dict[bytes, bytes] = {}
        self._active = True
        self.committed = False
        self.commit_seq: int | None = None

    def _ensure_active(self) -> None:
        if not self._active:
            raise TransactionStateError("Transaction is no longer active")

    def get(self, key: bytes) -> bytes | None:
        self._ensure_active()
        if key in self._writes:
            val = self._writes[key]
            return None if val == TOMBSTONE else val
        return self._engine._get_at_seq(key, self.read_seq)

    def put(self, key: bytes, value: bytes) -> None:
        self._ensure_active()
        self._writes[key] = value

    def delete(self, key: bytes) -> None:
        self._ensure_active()
        self._writes[key] = TOMBSTONE

    def commit(self) -> int:
        """Atomically commit buffered writes if no write-write conflict occurred."""
        self._ensure_active()
        if not self._writes:
            self._active = False
            self.committed = True
            self._engine._release_snapshot(self.read_seq)
            self.commit_seq = self.read_seq
            return self.read_seq

        try:
            commit_seq = self._engine._commit_transaction(self.read_seq, self._writes)
        except TransactionConflictError:
            self._active = False
            self._engine._release_snapshot(self.read_seq)
            raise

        self._active = False
        self.committed = True
        self.commit_seq = commit_seq
        self._engine._release_snapshot(self.read_seq)
        return commit_seq

    def rollback(self) -> None:
        if not self._active:
            return
        self._writes.clear()
        self._active = False
        self._engine._release_snapshot(self.read_seq)

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None:
            self.rollback()
        elif self._active:
            self.commit()
