# Contributing to StrataKV

Thank you for your interest in contributing to **StrataKV**!

## Development Setup

```bash
git clone https://github.com/<your-username>/StrataKV.git
cd StrataKV
make test
```

## Engineering Guidelines

1. **Zero Runtime Dependencies:** Core modules inside `stratakv/` must rely strictly on the Python 3.10+ standard library.
2. **Type Annotations:** All new functions, methods, and dataclasses must carry clean Python type hints (`from __future__ import annotations`).
3. **Correctness & Chaos First:** Any change to `wal.py`, `sstable.py`, `compaction.py`, `mvcc.py`, or `raft.py` must include unit tests covering both the happy path and failure/corruption modes.
4. **Atomic Persistence:** Never mutate existing SSTables in place; write to a temporary file and atomically rename.

## Pull Request Checklist

- [ ] `python3 -m unittest discover -s tests -v` passes with zero errors
- [ ] `python3 -m stratakv.cli cluster-demo` runs cleanly
- [ ] Documentation (`README.md` / `ARCHITECTURE.md`) updated if formats or invariants change
