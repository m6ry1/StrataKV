"""Typed exception hierarchy for StrataKV."""


class StrataKVError(Exception):
    """Base exception for all StrataKV storage and consensus errors."""


class CorruptionError(StrataKVError):
    """Raised when a WAL record, SSTable block, or footer fails integrity checks."""


class TransactionConflictError(StrataKVError):
    """Raised when an MVCC write-write conflict is detected at commit time."""


class TransactionStateError(StrataKVError):
    """Raised when an operation is attempted on a closed/aborted transaction."""


class DatabaseClosedError(StrataKVError):
    """Raised when operating on a closed StrataKV engine instance."""


class RaftNotLeaderError(StrataKVError):
    """Raised when a client write is submitted to a non-leader Raft node."""

    def __init__(self, leader_id: str | None = None) -> None:
        self.leader_id = leader_id
        msg = f"Not leader; current known leader is {leader_id!r}" if leader_id else "Not leader; leader unknown"
        super().__init__(msg)
