# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 1.0.x   | Yes       |

## Reporting a Vulnerability

If you discover a security vulnerability, data-corruption edge case, or consensus safety violation in **StrataKV**, please open a private security advisory via GitHub Security Advisories rather than filing a public issue.

Please include:
- A minimal deterministic reproduction script or failing test case
- The affected subsystem (`wal`, `sstable`, `compaction`, `mvcc`, or `raft`)
- Expected invariant vs. observed behavior
