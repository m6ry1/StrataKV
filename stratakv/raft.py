"""Deterministic Raft Consensus Engine driving replicated StrataKV state machines.

Implements the core safety guarantees of Ongaro & Ousterhout (2014):
  - Election Safety: at most one leader per term.
  - Log Matching: identical index & term implies identical prefix.
  - Leader Append-Only & Commit Index Advancement on quorum replication.
  - Network Partitioning, Node Crash/Restart, and automatic Leader Failover.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from .engine import StrataKV
from .exceptions import RaftNotLeaderError


class Role(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True, slots=True)
class LogEntry:
    term: int
    index: int
    op: str  # "PUT" | "DELETE" | "NOOP"
    key: bytes
    value: bytes = b""


@dataclass
class RequestVoteArgs:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass
class AppendEntriesArgs:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesReply:
    term: int
    success: bool
    match_index: int


@dataclass
class RaftNode:
    """Single Raft replica optionally backed by a persistent StrataKV engine."""

    node_id: str
    peers: list[str]
    storage: StrataKV | None = None

    current_term: int = 0
    voted_for: str | None = None
    role: Role = Role.FOLLOWER
    log: list[LogEntry] = field(default_factory=list)
    commit_index: int = 0
    last_applied: int = 0
    leader_id: str | None = None
    alive: bool = True

    # Leader volatile state
    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)

    # Local fallback state machine when no StrataKV directory is attached.
    _kv: dict[bytes, bytes] = field(default_factory=dict)

    def last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _term_at(self, index: int) -> int:
        if index <= 0:
            return 0
        if index > len(self.log):
            return -1
        return self.log[index - 1].term

    def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteReply:
        if not self.alive:
            return RequestVoteReply(term=self.current_term, vote_granted=False)

        if args.term > self.current_term:
            self.current_term = args.term
            self.voted_for = None
            self.role = Role.FOLLOWER
            self.leader_id = None

        if args.term < self.current_term:
            return RequestVoteReply(term=self.current_term, vote_granted=False)

        can_vote = self.voted_for in (None, args.candidate_id)
        up_to_date = (args.last_log_term, args.last_log_index) >= (
            self.last_log_term(),
            self.last_log_index(),
        )
        if can_vote and up_to_date:
            self.voted_for = args.candidate_id
            return RequestVoteReply(term=self.current_term, vote_granted=True)
        return RequestVoteReply(term=self.current_term, vote_granted=False)

    def handle_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply:
        if not self.alive:
            return AppendEntriesReply(term=self.current_term, success=False, match_index=0)

        if args.term < self.current_term:
            return AppendEntriesReply(term=self.current_term, success=False, match_index=0)

        if args.term > self.current_term or self.role != Role.FOLLOWER:
            self.current_term = args.term
            self.role = Role.FOLLOWER
            self.voted_for = None

        self.leader_id = args.leader_id

        # Log Matching property check.
        if args.prev_log_index > 0:
            if args.prev_log_index > len(self.log):
                return AppendEntriesReply(
                    term=self.current_term, success=False, match_index=len(self.log)
                )
            if self._term_at(args.prev_log_index) != args.prev_log_term:
                # Roll back conflicting suffix.
                self.log = self.log[: args.prev_log_index - 1]
                return AppendEntriesReply(
                    term=self.current_term, success=False, match_index=len(self.log)
                )

        # Append any new entries not already present; overwrite conflicts.
        for entry in args.entries:
            if entry.index <= len(self.log):
                if self.log[entry.index - 1].term != entry.term:
                    self.log = self.log[: entry.index - 1]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        if args.leader_commit > self.commit_index:
            self.commit_index = min(args.leader_commit, self.last_log_index())
            self._apply_committed()

        return AppendEntriesReply(
            term=self.current_term, success=True, match_index=self.last_log_index()
        )

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            if entry.op == "PUT":
                if self.storage is not None:
                    self.storage.put(entry.key, entry.value)
                else:
                    self._kv[entry.key] = entry.value
            elif entry.op == "DELETE":
                if self.storage is not None:
                    self.storage.delete(entry.key)
                else:
                    self._kv.pop(entry.key, None)

    def get(self, key: bytes) -> bytes | None:
        if self.storage is not None:
            return self.storage.get(key)
        return self._kv.get(key)


class RaftCluster:
    """In-process fault-injectable Raft cluster for consensus verification & demos."""

    def __init__(
        self,
        node_ids: list[str] | None = None,
        *,
        base_dir: str | Path | None = None,
    ) -> None:
        ids = node_ids or [f"node-{i}" for i in range(1, 6)]
        self.nodes: dict[str, RaftNode] = {}
        self._blocked_links: set[tuple[str, str]] = set()
        for nid in ids:
            storage = None
            if base_dir is not None:
                storage = StrataKV(Path(base_dir) / nid, sync_on_write=False)
            self.nodes[nid] = RaftNode(
                node_id=nid,
                peers=[p for p in ids if p != nid],
                storage=storage,
            )

    @property
    def quorum_size(self) -> int:
        return (len(self.nodes) // 2) + 1

    def _can_reach(self, src: str, dst: str) -> bool:
        if not self.nodes[src].alive or not self.nodes[dst].alive:
            return False
        return (src, dst) not in self._blocked_links and (dst, src) not in self._blocked_links

    def partition(self, group_a: set[str], group_b: set[str]) -> None:
        """Bi-directionally isolate two sets of node IDs."""
        for a in group_a:
            for b in group_b:
                self._blocked_links.add((a, b))
                self._blocked_links.add((b, a))

    def heal_partitions(self) -> None:
        self._blocked_links.clear()

    def kill_node(self, node_id: str) -> None:
        node = self.nodes[node_id]
        node.alive = False
        if node.role == Role.LEADER:
            node.role = Role.FOLLOWER

    def restart_node(self, node_id: str) -> None:
        node = self.nodes[node_id]
        node.alive = True
        node.role = Role.FOLLOWER

    def get_leader(self) -> RaftNode | None:
        leaders = [n for n in self.nodes.values() if n.alive and n.role == Role.LEADER]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term)

    def start_election(self, candidate_id: str) -> bool:
        """Trigger a Raft election from candidate_id and return True if elected."""
        cand = self.nodes[candidate_id]
        if not cand.alive:
            return False

        cand.current_term += 1
        cand.role = Role.CANDIDATE
        cand.voted_for = cand.node_id
        votes = 1

        args = RequestVoteArgs(
            term=cand.current_term,
            candidate_id=cand.node_id,
            last_log_index=cand.last_log_index(),
            last_log_term=cand.last_log_term(),
        )
        for peer_id in cand.peers:
            if not self._can_reach(cand.node_id, peer_id):
                continue
            reply = self.nodes[peer_id].handle_request_vote(args)
            if reply.term > cand.current_term:
                cand.current_term = reply.term
                cand.role = Role.FOLLOWER
                cand.voted_for = None
                return False
            if reply.vote_granted:
                votes += 1

        if votes >= self.quorum_size:
            cand.role = Role.LEADER
            cand.leader_id = cand.node_id
            next_idx = cand.last_log_index() + 1
            cand.next_index = {p: next_idx for p in cand.peers}
            cand.match_index = {p: 0 for p in cand.peers}
            # Demote any reachable stale leaders from older terms.
            for peer_id in cand.peers:
                if self._can_reach(cand.node_id, peer_id):
                    self.replicate_to(cand.node_id, peer_id)
            return True

        cand.role = Role.FOLLOWER
        return False

    def replicate_to(self, leader_id: str, peer_id: str) -> bool:
        leader = self.nodes[leader_id]
        if not self._can_reach(leader_id, peer_id) or leader.role != Role.LEADER:
            return False
        peer = self.nodes[peer_id]

        while True:
            ni = leader.next_index.get(peer_id, leader.last_log_index() + 1)
            prev_idx = ni - 1
            prev_term = leader._term_at(prev_idx)
            entries = leader.log[prev_idx:]

            args = AppendEntriesArgs(
                term=leader.current_term,
                leader_id=leader.node_id,
                prev_log_index=prev_idx,
                prev_log_term=prev_term,
                entries=entries,
                leader_commit=leader.commit_index,
            )
            reply = peer.handle_append_entries(args)
            if reply.term > leader.current_term:
                leader.current_term = reply.term
                leader.role = Role.FOLLOWER
                leader.voted_for = None
                return False
            if reply.success:
                leader.match_index[peer_id] = reply.match_index
                leader.next_index[peer_id] = reply.match_index + 1
                return True
            leader.next_index[peer_id] = max(1, min(ni - 1, reply.match_index + 1))

    def replicate_all(self, leader_id: str | None = None) -> int:
        leader = self.nodes[leader_id] if leader_id else self.get_leader()
        if leader is None or not leader.alive or leader.role != Role.LEADER:
            return 0
        acks = 1
        for peer_id in leader.peers:
            if self.replicate_to(leader.node_id, peer_id):
                acks += 1
        self._advance_commit_index(leader)
        # Propagate updated leader_commit to followers.
        for peer_id in leader.peers:
            if self._can_reach(leader.node_id, peer_id):
                self.replicate_to(leader.node_id, peer_id)
        return acks

    def _advance_commit_index(self, leader: RaftNode) -> None:
        match_values = [leader.last_log_index()] + [leader.match_index.get(p, 0) for p in leader.peers]
        match_values.sort(reverse=True)
        majority_idx = match_values[self.quorum_size - 1]
        if majority_idx > leader.commit_index and leader._term_at(majority_idx) == leader.current_term:
            leader.commit_index = majority_idx
            leader._apply_committed()

    def submit(self, op: str, key: bytes, value: bytes = b"", *, target_node_id: str | None = None) -> tuple[bool, int]:
        """Submit a client write to the leader (or target_node_id)."""
        node = self.nodes[target_node_id] if target_node_id else self.get_leader()
        if node is None or not node.alive or node.role != Role.LEADER:
            raise RaftNotLeaderError(leader_id=node.leader_id if node else None)

        entry = LogEntry(
            term=node.current_term,
            index=node.last_log_index() + 1,
            op=op.upper(),
            key=key,
            value=value,
        )
        node.log.append(entry)
        acks = self.replicate_all(node.node_id)
        committed = node.commit_index >= entry.index and acks >= self.quorum_size
        return committed, entry.index

    def status(self) -> list[dict[str, Any]]:
        return [
            {
                "node_id": n.node_id,
                "alive": n.alive,
                "role": n.role.value,
                "term": n.current_term,
                "log_len": len(n.log),
                "commit_index": n.commit_index,
                "last_applied": n.last_applied,
            }
            for n in self.nodes.values()
        ]

    def close(self) -> None:
        for n in self.nodes.values():
            if n.storage is not None:
                n.storage.close()
