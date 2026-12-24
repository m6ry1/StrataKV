"""Command-line interface for StrataKV storage engine & Raft cluster demos."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time

from .engine import StrataKV
from .raft import RaftCluster


def _cmd_put(args: argparse.Namespace) -> int:
    with StrataKV(args.data_dir) as db:
        seq = db.put(args.key.encode("utf-8"), args.value.encode("utf-8"))
        print(f"OK (seq={seq})")
    return 0


def _cmd_get(args: argparse.Namespace) -> int:
    with StrataKV(args.data_dir) as db:
        val = db.get(args.key.encode("utf-8"))
        if val is None:
            print("(nil)")
            return 1
        print(val.decode("utf-8", errors="replace"))
    return 0


def _cmd_delete(args: argparse.Namespace) -> int:
    with StrataKV(args.data_dir) as db:
        seq = db.delete(args.key.encode("utf-8"))
        print(f"DELETED (seq={seq})")
    return 0


def _cmd_scan(args: argparse.Namespace) -> int:
    with StrataKV(args.data_dir) as db:
        start = args.start.encode("utf-8") if args.start else b""
        end = args.end.encode("utf-8") if args.end else None
        for k, v in db.scan(start, end):
            print(f"{k.decode('utf-8', errors='replace')} => {v.decode('utf-8', errors='replace')}")
    return 0


def _cmd_stats(args: argparse.Namespace) -> int:
    with StrataKV(args.data_dir) as db:
        print(json.dumps(db.stats(), indent=2))
    return 0


def _cmd_cluster_demo(args: argparse.Namespace) -> int:
    with tempfile.TemporaryDirectory() as tmp:
        cluster = RaftCluster(base_dir=tmp)
        try:
            print("== Phase 1: Initial leader election (5-node cluster) ==")
            elected = cluster.start_election("node-1")
            leader = cluster.get_leader()
            print(f"Elected: {elected}, leader={leader.node_id if leader else None}, term={leader.current_term if leader else None}")

            print("\n== Phase 2: Replicated writes across quorum ==")
            for i in range(1, 4):
                ok, idx = cluster.submit("PUT", f"user:{i}".encode(), f"active-{i}".encode())
                print(f"PUT user:{i} -> committed={ok}, log_index={idx}")

            print("\n== Phase 3: Simulating leader crash (node-1) & failover ==")
            cluster.kill_node("node-1")
            elected2 = cluster.start_election("node-2")
            leader2 = cluster.get_leader()
            print(f"Failover elected={elected2}, new_leader={leader2.node_id if leader2 else None}, term={leader2.current_term if leader2 else None}")

            ok, idx = cluster.submit("PUT", b"failover:key", b"survived-leader-crash")
            print(f"PUT failover:key -> committed={ok}, log_index={idx}")

            print("\n== Phase 4: Restarting node-1 & healing catch-up ==")
            cluster.restart_node("node-1")
            acks = cluster.replicate_all()
            print(f"Re-synced acks={acks}/5 | node-1 reads failover:key = {cluster.nodes['node-1'].get(b'failover:key')!r}")

            print("\n== Cluster State ==")
            print(json.dumps(cluster.status(), indent=2))
        finally:
            cluster.close()
    return 0


def _cmd_quick_bench(args: argparse.Namespace) -> int:
    n = args.count
    with tempfile.TemporaryDirectory() as tmp:
        with StrataKV(tmp, sync_on_write=False, memtable_max_bytes=16 * 1024) as db:
            t0 = time.perf_counter()
            for i in range(n):
                db.put(f"key:{i:06d}".encode(), f"payload-{i:06d}-stratakv-benchmark".encode())
            t_write = time.perf_counter() - t0
            db.flush()

            t1 = time.perf_counter()
            hits = 0
            for i in range(n):
                if db.get(f"key:{i:06d}".encode()) is not None:
                    hits += 1
            t_read = time.perf_counter() - t1

            t2 = time.perf_counter()
            for i in range(n):
                _ = db.get(f"missing:{i:06d}".encode())
            t_miss = time.perf_counter() - t2

            stats = db.stats()
            print(f"Benchmark ({n:,} keys, zero-dep pure Python):")
            print(f"  Sequential Write : {n / t_write:,.0f} ops/sec ({t_write:.3f}s)")
            print(f"  Point Read (hit) : {n / t_read:,.0f} ops/sec ({hits}/{n} hits, {t_read:.3f}s)")
            print(f"  Point Read (miss): {n / t_miss:,.0f} ops/sec (bloom skips={stats['bloom_skips']}, {t_miss:.3f}s)")
            print(f"  Levels           : {stats['levels']}")
            print(f"  Compaction       : {stats['compaction']}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stratakv", description="StrataKV Distributed LSM-Tree & MVCC Storage Engine")
    sub = parser.add_subparsers(dest="command", required=True)

    for name in ("put", "get", "delete", "scan", "stats"):
        p = sub.add_parser(name)
        p.add_argument("--data-dir", default="./stratakv_data", help="Path to database directory")
        if name == "put":
            p.add_argument("key")
            p.add_argument("value")
            p.set_defaults(func=_cmd_put)
        elif name == "get":
            p.add_argument("key")
            p.set_defaults(func=_cmd_get)
        elif name == "delete":
            p.add_argument("key")
            p.set_defaults(func=_cmd_delete)
        elif name == "scan":
            p.add_argument("--start", default="")
            p.add_argument("--end", default=None)
            p.set_defaults(func=_cmd_scan)
        elif name == "stats":
            p.set_defaults(func=_cmd_stats)

    pc = sub.add_parser("cluster-demo", help="Run a 5-node Raft consensus & failover simulation")
    pc.set_defaults(func=_cmd_cluster_demo)

    pb = sub.add_parser("bench", help="Run a quick throughput benchmark")
    pb.add_argument("-n", "--count", type=int, default=2000)
    pb.set_defaults(func=_cmd_quick_bench)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
