<div align="center">

<img src="assets/banner.jpg" alt="StrataKV — Distributed LSM-Tree & MVCC Storage Engine" width="100%" />

# StrataKV

**A Zero-Dependency, Crash-Safe, MVCC, LSM-Tree Distributed Key-Value Storage Engine with Leveled Compaction, Prefix-Compressed SSTables, Bloom Filters, and Raft Consensus.**

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-22D3EE.svg?style=flat-square)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-10B981.svg?style=flat-square)](pyproject.toml)
[![Dependencies: Zero](https://img.shields.io/badge/Dependencies-Zero-A78BFA.svg?style=flat-square)](#-installation)
[![Tests: 9/9 Passing](https://img.shields.io/badge/Tests-9%2F9_Passing-10B981.svg?style=flat-square)](tests/test_stratakv.py)
[![Consensus: Raft](https://img.shields.io/badge/Consensus-Raft-22D3EE.svg?style=flat-square)](stratakv/raft.py)
[![Isolation: MVCC Snapshot](https://img.shields.io/badge/Isolation-MVCC_Snapshot-F59E0B.svg?style=flat-square)](stratakv/mvcc.py)

[Architecture](#-architecture) • [Benchmarks](#-live-benchmarks) • [Quickstart](#-quickstart) • [Raft Failover Demo](#-raft-consensus--failover) • [Internals](ARCHITECTURE.md)

</div>

---

## Why StrataKV?

Most educational key-value stores stop at an in-memory dictionary or a single append-only file. **StrataKV** implements the full vertical stack of a modern distributed storage engine — modeled after **RocksDB**, **LevelDB**, and **etcd/TiKV** — in clean, typed, zero-dependency Python 3:

| Subsystem | Implementation | Guarantees & Design |
| :--- | :--- | :--- |
| **Durability (WAL)** | `stratakv/wal.py` | CRC32-framed append-only log with strict/tolerant replay and automatic torn-tail truncation after abrupt power loss. |
| **Write Buffer (MemTable)** | `stratakv/memtable.py` | Randomized SkipList ordered by `(user_key ASC, seq DESC)` for O(log N) MVCC point reads and sorted range scans. |
| **On-Disk Storage (SSTable)** | `stratakv/sstable.py` | Immutable binary files featuring front-coded (prefix-compressed) data blocks, sparse indexes, magic-number footers, atomic temp-file rename, and per-block CRC32 checksums. |
| **Read Acceleration (Bloom)** | `stratakv/bloom.py` | Kirsch–Mitzenmacher double-hashed Bloom filters (BLAKE2b) embedded directly into every SSTable footer for near-instant negative lookups. |
| **Background Maintenance** | `stratakv/compaction.py` | RocksDB-style **Leveled Compaction** (`L0 → L1 → L2 → ...`) using a deterministic min-heap multi-way merge, snapshot-aware version retention, and bottommost tombstone GC. |
| **Transactions (MVCC)** | `stratakv/mvcc.py` | Optimistic **Snapshot Isolation** with private write buffers (read-your-own-writes), monotonic commit sequences, and first-committer-wins write-write conflict detection. |
| **Consensus (Raft)** | `stratakv/raft.py` | Fault-injectable 5-node Raft cluster with leader election, `RequestVote` / `AppendEntries`, log matching & conflict rollback, network partition isolation, and automatic failover. |

---

## 🏗 Architecture

<p align="center">
  <img src="assets/architecture.jpg" alt="StrataKV System Architecture" width="100%" />
</p>

Every write follows a strict durability-first pipeline:

1. **Consensus Layer (Cluster Mode):** Client mutations enter the elected Raft leader, replicate across a majority quorum (`⌊N/2⌋ + 1`), and advance `commit_index` before applying to each node's local `StrataKV` state machine.
2. **WAL & MemTable:** Mutations are serialized with a CRC32 checksum to `active.wal` and inserted into the in-memory SkipList under a monotonic sequence number.
3. **Immutable Flush:** Once the MemTable crosses `memtable_max_bytes`, it flushes atomically into a prefix-compressed `L0` SSTable complete with a serialized Bloom filter and sparse block index.
4. **Leveled Compaction:** When `L0` hits `l0_compaction_trigger` or any `Li` exceeds its byte budget, overlapping SSTables are merged down into disjoint sorted ranges while preserving versions pinned by active MVCC snapshots.

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for exact byte-level wire formats and compaction invariants.

---

## 📊 Live Benchmarks

All figures below were measured directly on **Python 3.11.2 (zero external runtime dependencies)** using `python3 benchmarks/run_benchmarks.py` with `memtable_max_bytes=24 KiB` and `sync_on_write=False`:

<p align="center">
  <img src="assets/benchmarks.png" alt="StrataKV Benchmark Results and Bloom Filter Accuracy" width="100%" />
</p>

| Dataset Size | Sequential Writes | Point Reads (Hit) | Point Reads (Miss + Bloom) | Bloom Skip Rate | Write Amp |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **1,000 keys** | **132,790 ops/s** | 30,385 ops/s | **890,275 ops/s** | 100.0% | 1.000× |
| **2,500 keys** | **87,374 ops/s** | 31,079 ops/s | **710,317 ops/s** | 100.0% | 0.999× |
| **5,000 keys** | **68,987 ops/s** | 30,658 ops/s | **510,020 ops/s** | 100.0% | 1.000× |

### Double-Hashed Bloom Filter Accuracy (n = 2,000 keys, 10,000 negative probes)

| Target FP Rate | Measured FP Rate | Memory Budget |
| :---: | :---: | :---: |
| 10.00% | 10.11% | 4.79 bits/key |
| 5.00% | 4.70% | 6.24 bits/key |
| 2.00% | 2.02% | 8.14 bits/key |
| 1.00% | **0.98%** | **9.59 bits/key** |
| 0.50% | 0.63% | 11.03 bits/key |
| 0.10% | **0.10%** | **14.38 bits/key** |

---

## ⚡ Quickstart

### Installation

No external packages required — just Python 3.10+.

```bash
git clone https://github.com/<your-username>/StrataKV.git
cd StrataKV
```

### Embedded Python API & MVCC Transactions

```python
from stratakv import StrataKV, TransactionConflictError

with StrataKV("./my_db", memtable_max_bytes=64 * 1024) as db:
    # Basic durable writes
    db.put(b"account:alice", b"1000")
    db.put(b"account:bob", b"500")

    # Snapshot-Isolated MVCC Transactions
    tx1 = db.begin()
    tx2 = db.begin()

    tx1.put(b"account:alice", b"850")
    assert tx1.get(b"account:alice") == b"850"   # Read-your-own-writes
    assert tx2.get(b"account:alice") == b"1000"  # Isolated snapshot!
    tx1.commit()

    # Concurrent write to same key triggers optimistic abort
    tx2.put(b"account:alice", b"999")
    try:
        tx2.commit()
    except TransactionConflictError:
        print("Conflict detected & aborted cleanly — no lost update!")

    # Sorted range scan
    for key, val in db.scan(b"account:", b"account:\xff"):
        print(key.decode(), "=>", val.decode())
```

### CLI Usage

```bash
# Key-value operations
python3 -m stratakv.cli put --data-dir ./db user:101 "alice"
python3 -m stratakv.cli get --data-dir ./db user:101
python3 -m stratakv.cli scan --data-dir ./db --start user:
python3 -m stratakv.cli stats --data-dir ./db

# Built-in throughput benchmark
python3 -m stratakv.cli bench -n 5000

# 5-node Raft consensus & leader failover demo
python3 -m stratakv.cli cluster-demo
```

---

## 🛡 Raft Consensus & Failover

StrataKV includes a deterministic, fault-injectable **Raft** cluster engine where each node can mount its own persistent `StrataKV` instance:

```text
== Phase 1: Initial leader election (5-node cluster) ==
Elected: True, leader=node-1, term=1

== Phase 2: Replicated writes across quorum ==
PUT user:1 -> committed=True, log_index=1
PUT user:2 -> committed=True, log_index=2
PUT user:3 -> committed=True, log_index=3

== Phase 3: Simulating leader crash (node-1) & failover ==
Failover elected=True, new_leader=node-2, term=2
PUT failover:key -> committed=True, log_index=4

== Phase 4: Restarting node-1 & healing catch-up ==
Re-synced acks=5/5 | node-1 reads failover:key = b'survived-leader-crash'
```

During split-brain network partitions, our chaos test suite verifies that:
- Minority leaders **cannot** commit writes (`committed=False`).
- Majority partitions elect a new leader in a strictly higher term.
- Upon partition heal, stale leaders **step down automatically**, roll back uncommitted divergent entries, and converge to the exact committed state machine log.

---

## 🧪 Verification & Chaos Testing

```bash
# Run unit, integration, CRC tamper, WAL torn-tail, MVCC conflict & Raft partition tests
python3 -m unittest discover -s tests -v

# Reproduce benchmark numbers & regenerate assets/benchmarks.png
python3 benchmarks/run_benchmarks.py
```

---

## 🗂 Repository Structure

```text
StrataKV/
├── .github/workflows/ci.yml   # GitHub Actions CI matrix (Python 3.10–3.12)
├── assets/
│   ├── banner.jpg             # Hero banner
│   ├── architecture.jpg       # End-to-end storage & consensus diagram
│   └── benchmarks.png         # Live matplotlib benchmark & Bloom curve charts
├── stratakv/
│   ├── bloom.py               # Double-hashed Bloom filter + serialization
│   ├── wal.py                 # CRC32 Write-Ahead Log + torn-tail recovery
│   ├── memtable.py            # Probabilistic SkipList MemTable (MVCC-ordered)
│   ├── sstable.py             # Prefix-compressed SSTable builder & reader
│   ├── compaction.py          # Leveled Compaction + tombstone GC + write-amp stats
│   ├── mvcc.py                # Snapshot Isolation Transaction Manager
│   ├── engine.py              # Unified StrataKV LSM-Tree storage engine
│   ├── raft.py                # Fault-injectable Raft consensus cluster
│   ├── cli.py                 # Command-line interface
│   └── exceptions.py          # Typed exception hierarchy
├── benchmarks/
│   └── run_benchmarks.py      # Reproducible benchmark + chart generator
├── tests/
│   └── test_stratakv.py       # Unit, integration & chaos test suite
├── ARCHITECTURE.md            # Binary formats & subsystem specification
├── CONTRIBUTING.md            # Contributor guidelines
├── SECURITY.md                # Security disclosure policy
├── Makefile                   # Developer shortcuts
├── pyproject.toml             # Zero-dependency packaging metadata
└── LICENSE                    # Apache License 2.0
```

---

## 🗺 Roadmap

- [ ] **Async TCP RPC Transport** for multi-process Raft deployment across physical hosts
- [ ] **Raft Log Snapshotting** (`InstallSnapshot` RPC) for bounded log growth
- [ ] **Block Cache (LRU/Clock)** to reduce SSTable decompression overhead on hot point reads
- [ ] **Zstd / LZ4 Pluggable Compression** for cold `L2+` SSTable tiers
- [ ] **Deterministic Jepsen-Style Linearizability Checker** (Wing & Gong / Porcupine-style history verification)

---

## 📄 License

Released under the **[Apache License 2.0](LICENSE)**. Free for commercial, academic, and open-source use.
