"""Comprehensive unit, integration, and chaos tests for StrataKV."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from stratakv import (
    BloomFilter,
    CorruptionError,
    DatabaseClosedError,
    InternalKey,
    MemTable,
    RaftCluster,
    RaftNotLeaderError,
    RecordType,
    Role,
    SSTableBuilder,
    SSTableReader,
    StrataKV,
    TOMBSTONE,
    TransactionConflictError,
    TransactionStateError,
    WriteAheadLog,
)


class TestBloomFilter(unittest.TestCase):
    def test_zero_false_negatives_and_low_fp_rate(self) -> None:
        bf = BloomFilter(expected_items=1000, false_positive_rate=0.01)
        for i in range(1000):
            bf.add(f"key:{i}".encode())
        # Zero false negatives invariant
        for i in range(1000):
            self.assertIn(f"key:{i}".encode(), bf)
        # Measure empirical FP rate on disjoint set
        fps = sum(1 for i in range(5000) if f"absent:{i}".encode() in bf)
        self.assertLess(fps / 5000, 0.03)

    def test_roundtrip_serialization(self) -> None:
        bf = BloomFilter(expected_items=256, false_positive_rate=0.01)
        for i in range(100):
            bf.add(f"item-{i}".encode())
        restored = BloomFilter.deserialize(bf.serialize())
        for i in range(100):
            self.assertIn(f"item-{i}".encode(), restored)


class TestWAL(unittest.TestCase):
    def test_append_replay_and_torn_tail_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.wal"
            wal = WriteAheadLog(path, sync_on_write=False)
            wal.append(RecordType.PUT, 1, b"alpha", b"1")
            wal.append(RecordType.PUT, 2, b"beta", b"2")
            wal.append(RecordType.DELETE, 3, b"alpha", b"")
            wal.close()

            # Inject a torn tail simulating mid-write power loss.
            with open(path, "ab") as f:
                f.write(b"\xDE\xAD\xBE\xEF\x01\x00")

            wal2 = WriteAheadLog(path, sync_on_write=False)
            with self.assertRaises(CorruptionError):
                wal2.replay(strict=True)

            recovered = wal2.replay(strict=False)
            self.assertEqual(len(recovered), 3)
            self.assertEqual(recovered[0].key, b"alpha")
            self.assertEqual(recovered[2].record_type, RecordType.DELETE)

            dropped = wal2.truncate_corrupt_tail()
            self.assertEqual(dropped, 6)
            self.assertEqual(len(wal2.replay(strict=True)), 3)
            wal2.close()


class TestMemTable(unittest.TestCase):
    def test_mvcc_version_ordering_and_range_scan(self) -> None:
        mt = MemTable(seed=42)
        mt.put(b"a", 1, b"v1")
        mt.put(b"a", 5, b"v5")
        mt.put(b"b", 2, b"b2")
        mt.delete(b"b", 7)
        mt.put(b"c", 3, b"c3")

        self.assertIsNone(mt.get(b"a", 0))
        self.assertEqual(mt.get(b"a", 1), b"v1")
        self.assertEqual(mt.get(b"a", 4), b"v1")
        self.assertEqual(mt.get(b"a", 5), b"v5")
        self.assertEqual(mt.get(b"b", 6), b"b2")
        self.assertEqual(mt.get(b"b", 7), TOMBSTONE)
        keys = [ik.user_key for ik, _ in mt.iter_range(b"a", b"c")]
        self.assertIn(b"a", keys)
        self.assertIn(b"b", keys)
        self.assertNotIn(b"c", keys)


class TestSSTable(unittest.TestCase):
    def test_prefix_compression_bloom_and_crc_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sst_path = Path(tmp) / "L0_000001.sst"
            builder = SSTableBuilder(sst_path, block_target_bytes=256, expected_entries=100)
            for i in range(100):
                k = f"tenant:acme:user:{i:04d}".encode()
                v = f"profile-value-{i:04d}".encode()
                builder.add(InternalKey(k, i + 1), v)
            reader = builder.finish()

            self.assertTrue(reader.verify_integrity())
            self.assertEqual(reader.get(b"tenant:acme:user:0042", 100), b"profile-value-0042")
            self.assertIsNone(reader.get(b"tenant:acme:user:0042", 10))
            self.assertIsNone(reader.get(b"tenant:other:user:0001", 100))

            # Flip a single byte inside the first data block -> must detect CorruptionError.
            raw = bytearray(sst_path.read_bytes())
            raw[10] ^= 0xFF
            corrupted = Path(tmp) / "corrupted.sst"
            corrupted.write_bytes(bytes(raw))
            corrupted_reader = SSTableReader(corrupted)
            with self.assertRaises(CorruptionError):
                corrupted_reader.verify_integrity()


class TestEngineAndMVCC(unittest.TestCase):
    def test_persistence_flush_compaction_and_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with StrataKV(
                tmp,
                memtable_max_bytes=2048,
                l0_compaction_trigger=3,
                base_level_bytes=4096,
                target_sstable_bytes=2048,
                sync_on_write=False,
            ) as db:
                for i in range(300):
                    db.put(f"k:{i:04d}".encode(), f"v:{i:04d}-{'x' * 24}".encode())
                # Overwrite subset and delete subset
                for i in range(50):
                    db.put(f"k:{i:04d}".encode(), b"updated")
                for i in range(50, 80):
                    db.delete(f"k:{i:04d}".encode())
                db.flush()
                db.compact()
                stats = db.stats()
                self.assertGreater(stats["compaction"]["runs"], 0)

            # Reopen from disk and verify exact durability.
            with StrataKV(tmp, sync_on_write=False) as db2:
                self.assertEqual(db2.get(b"k:0010"), b"updated")
                self.assertIsNone(db2.get(b"k:0060"))
                self.assertEqual(db2.get(b"k:0250"), f"v:0250-{'x' * 24}".encode())
                scanned = dict(db2.scan(b"k:0048", b"k:0052"))
                self.assertEqual(scanned, {b"k:0048": b"updated", b"k:0049": b"updated"})

    def test_mvcc_snapshot_isolation_and_write_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with StrataKV(tmp, sync_on_write=False) as db:
                db.put(b"balance", b"100")

                tx1 = db.begin()
                tx2 = db.begin()

                self.assertEqual(tx1.get(b"balance"), b"100")
                tx1.put(b"balance", b"150")
                # Read-your-own-writes inside tx1
                self.assertEqual(tx1.get(b"balance"), b"150")
                # tx2 still sees snapshot before tx1 commits
                self.assertEqual(tx2.get(b"balance"), b"100")
                tx1.commit()
                self.assertEqual(tx2.get(b"balance"), b"100")

                # Concurrent write on same key must abort tx2
                tx2.put(b"balance", b"200")
                with self.assertRaises(TransactionConflictError):
                    tx2.commit()
                self.assertEqual(db.get(b"balance"), b"150")

                with self.assertRaises(TransactionStateError):
                    tx2.get(b"balance")

    def test_closed_engine_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = StrataKV(tmp, sync_on_write=False)
            db.close()
            with self.assertRaises(DatabaseClosedError):
                db.get(b"a")


class TestRaftConsensusAndChaos(unittest.TestCase):
    def test_election_replication_partition_and_failover(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cluster = RaftCluster(base_dir=tmp)
            try:
                self.assertTrue(cluster.start_election("node-1"))
                leader = cluster.get_leader()
                self.assertIsNotNone(leader)
                self.assertEqual(leader.node_id, "node-1")

                # Non-leader rejects writes.
                with self.assertRaises(RaftNotLeaderError):
                    cluster.submit("PUT", b"x", b"1", target_node_id="node-3")

                ok, idx = cluster.submit("PUT", b"account:1", b"500")
                self.assertTrue(ok)
                self.assertEqual(idx, 1)
                for n in cluster.nodes.values():
                    self.assertEqual(n.get(b"account:1"), b"500")

                # Network partition isolates old leader (minority: node-1, node-2) from majority (node-3,4,5)
                cluster.partition({"node-1", "node-2"}, {"node-3", "node-4", "node-5"})
                # Majority elects node-3 in a higher term
                self.assertTrue(cluster.start_election("node-3"))
                self.assertEqual(cluster.nodes["node-3"].role, Role.LEADER)
                self.assertGreater(cluster.nodes["node-3"].current_term, cluster.nodes["node-1"].current_term)

                # Minority cannot commit new writes
                ok_min, _ = cluster.submit("PUT", b"stale", b"bad", target_node_id="node-1")
                self.assertFalse(ok_min)

                # Majority commits new write cleanly
                ok_maj, _ = cluster.submit("PUT", b"account:1", b"900", target_node_id="node-3")
                self.assertTrue(ok_maj)
                self.assertEqual(cluster.nodes["node-4"].get(b"account:1"), b"900")

                # Heal partition -> stale leader steps down and uncommitted entry is rolled back!
                cluster.heal_partitions()
                acks = cluster.replicate_all("node-3")
                self.assertEqual(acks, 5)
                self.assertEqual(cluster.nodes["node-1"].role, Role.FOLLOWER)
                self.assertEqual(cluster.nodes["node-1"].get(b"account:1"), b"900")
                self.assertIsNone(cluster.nodes["node-1"].get(b"stale"))
            finally:
                cluster.close()


if __name__ == "__main__":
    unittest.main()
