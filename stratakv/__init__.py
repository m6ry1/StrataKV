"""StrataKV: A Distributed, Crash-Safe, MVCC LSM-Tree Storage Engine."""

from .bloom import BloomFilter
from .compaction import CompactionStats, LeveledCompactor
from .engine import StrataKV
from .exceptions import (
    CorruptionError,
    DatabaseClosedError,
    RaftNotLeaderError,
    StrataKVError,
    TransactionConflictError,
    TransactionStateError,
)
from .memtable import InternalKey, MemTable, TOMBSTONE
from .mvcc import Transaction
from .raft import LogEntry, RaftCluster, RaftNode, Role
from .sstable import SSTableBuilder, SSTableReader
from .wal import RecordType, WALRecord, WriteAheadLog

__version__ = "1.0.0"

__all__ = [
    "BloomFilter",
    "CompactionStats",
    "CorruptionError",
    "DatabaseClosedError",
    "InternalKey",
    "LeveledCompactor",
    "LogEntry",
    "MemTable",
    "RaftCluster",
    "RaftNode",
    "RaftNotLeaderError",
    "RecordType",
    "Role",
    "SSTableBuilder",
    "SSTableReader",
    "StrataKV",
    "StrataKVError",
    "TOMBSTONE",
    "Transaction",
    "TransactionConflictError",
    "TransactionStateError",
    "WALRecord",
    "WriteAheadLog",
    "__version__",
]
