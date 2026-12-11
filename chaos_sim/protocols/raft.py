"""Simulated Raft consensus cluster verifying election safety and log replication."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple

from chaos_sim.scheduler.fiber import ExecutionContext, Fiber
from chaos_sim.world import SimulationWorld


class RaftRole(str, Enum):
    """Consensus node role."""

    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"


@dataclass
class LogEntry:
    """Replicated Raft log entry."""

    term: int
    index: int
    command: Any


@dataclass
class RaftNodeState:
    """Per-node Raft persistent & volatile state."""

    node_id: str
    peers: List[str]
    role: RaftRole = RaftRole.FOLLOWER
    current_term: int = 0
    voted_for: Optional[str] = None
    log: List[LogEntry] = field(default_factory=list)
    commit_index: int = 0
    votes_received: Set[str] = field(default_factory=set)
    election_deadline: int = 4
    heartbeat_interval: int = 2
    next_heartbeat_tick: int = 0
    next_index: Dict[str, int] = field(default_factory=dict)
    match_index: Dict[str, int] = field(default_factory=dict)
    leaders_observed_per_term: Dict[int, Set[str]] = field(default_factory=dict)


class RaftCluster:
    """Attaches a deterministic multi-node Raft protocol to SimulationWorld."""

    def __init__(
        self,
        world: SimulationWorld,
        node_ids: Optional[List[str]] = None,
        min_timeout: int = 6,
        max_timeout: int = 14,
    ) -> None:
        """Initialize Raft fibers and state across cluster nodes."""
        self.world = world
        self.node_ids = node_ids or list(world.router.topology.nodes)
        self.min_timeout = min_timeout
        self.max_timeout = max_timeout
        self.nodes: Dict[str, RaftNodeState] = {}
        self.leaders_by_term: Dict[int, Set[str]] = {}
        self.committed_history: Dict[int, Tuple[int, Any]] = {}

        for nid in self.node_ids:
            peers = [p for p in self.node_ids if p != nid]
            deadline = world.rng.randint(min_timeout, max_timeout)
            self.nodes[nid] = RaftNodeState(
                node_id=nid,
                peers=peers,
                election_deadline=deadline,
            )

        world.app_state["raft"] = self.nodes
        world.app_state["raft_leaders_by_term"] = self.leaders_by_term
        world.app_state["raft_committed_history"] = self.committed_history
        world.app_summary_fn = self._summary

        world.scheduler.register_handler("raft_node", self._step_node)
        for nid in self.node_ids:
            world.scheduler.spawn(f"raft:{nid}", nid, "raft_node", priority=1)

    def _reset_deadline(self, st: RaftNodeState, tick: int) -> None:
        """Assign a randomized election timeout on the virtual tick clock."""
        st.election_deadline = tick + self.world.rng.randint(self.min_timeout, self.max_timeout)

    def _quorum(self) -> int:
        """Return strict majority cluster size."""
        return (len(self.node_ids) // 2) + 1

    def _step_node(self, fiber: Fiber, ctx: ExecutionContext) -> None:
        """Execute one deterministic Raft fiber turn for fiber.node_id."""
        # Re-bind from world.app_state so time-travel restore stays authoritative.
        self.nodes = self.world.app_state["raft"]
        self.leaders_by_term = self.world.app_state["raft_leaders_by_term"]
        self.committed_history = self.world.app_state["raft_committed_history"]

        nid = fiber.node_id
        st = self.nodes[nid]
        tick = ctx.tick
        fiber.pc += 1

        # 1. Process all incoming Raft RPC packets delivered to nid
        for pkt in self.world.router.drain_inbox(nid):
            if not isinstance(pkt.payload, dict):
                continue
            self._handle_rpc(st, pkt.src_node, pkt.kind, pkt.payload, tick)

        # 2. Role-specific timer progression
        if st.role == RaftRole.LEADER:
            if tick >= st.next_heartbeat_tick:
                self._broadcast_append_entries(st, tick)
                st.next_heartbeat_tick = tick + st.heartbeat_interval
        else:
            if tick >= st.election_deadline:
                self._start_election(st, tick)

        # 3. Record committed index invariants
        for entry in st.log:
            if entry.index <= st.commit_index:
                self.committed_history.setdefault(entry.index, (entry.term, entry.command))

    def _start_election(self, st: RaftNodeState, tick: int) -> None:
        """Transition node to CANDIDATE, increment term, vote for self, and send RequestVote."""
        st.role = RaftRole.CANDIDATE
        st.current_term += 1
        st.voted_for = st.node_id
        st.votes_received = {st.node_id}
        self._reset_deadline(st, tick)

        last_idx = len(st.log)
        last_term = st.log[-1].term if st.log else 0
        for peer in st.peers:
            self.world.router.send(
                src=st.node_id,
                dst=peer,
                kind="RAFT_RV",
                payload={
                    "term": st.current_term,
                    "candidate": st.node_id,
                    "last_idx": last_idx,
                    "last_term": last_term,
                },
                tick=tick,
                lamport_ts=self.world.clocks.lamport[st.node_id].tick(),
            )

    def _become_leader(self, st: RaftNodeState, tick: int) -> None:
        """Promote candidate to LEADER for st.current_term."""
        st.role = RaftRole.LEADER
        self.leaders_by_term.setdefault(st.current_term, set()).add(st.node_id)
        st.leaders_observed_per_term.setdefault(st.current_term, set()).add(st.node_id)
        next_idx = len(st.log) + 1
        for p in st.peers:
            st.next_index[p] = next_idx
            st.match_index[p] = 0
        self._broadcast_append_entries(st, tick)
        st.next_heartbeat_tick = tick + st.heartbeat_interval

    def _broadcast_append_entries(self, st: RaftNodeState, tick: int) -> None:
        """Send AppendEntries (heartbeat or log entries) to all peers."""
        for peer in st.peers:
            nxt = st.next_index.get(peer, len(st.log) + 1)
            prev_idx = max(0, nxt - 1)
            prev_term = st.log[prev_idx - 1].term if prev_idx > 0 and prev_idx <= len(st.log) else 0
            entries = [
                {"term": e.term, "index": e.index, "command": e.command}
                for e in st.log[prev_idx : prev_idx + 4]
            ]
            self.world.router.send(
                src=st.node_id,
                dst=peer,
                kind="RAFT_AE",
                payload={
                    "term": st.current_term,
                    "leader": st.node_id,
                    "prev_idx": prev_idx,
                    "prev_term": prev_term,
                    "entries": entries,
                    "leader_commit": st.commit_index,
                },
                tick=tick,
                lamport_ts=self.world.clocks.lamport[st.node_id].tick(),
            )

    def _handle_rpc(
        self, st: RaftNodeState, src: str, kind: str, msg: Dict[str, Any], tick: int
    ) -> None:
        """Handle RequestVote, RequestVoteResp, AppendEntries, and AppendEntriesResp."""
        term = int(msg.get("term", 0))
        if term > st.current_term:
            st.current_term = term
            st.role = RaftRole.FOLLOWER
            st.voted_for = None
            st.votes_received.clear()

        if kind == "RAFT_RV":
            last_idx = len(st.log)
            last_term = st.log[-1].term if st.log else 0
            cand_last_term = int(msg.get("last_term", 0))
            cand_last_idx = int(msg.get("last_idx", 0))
            up_to_date = (cand_last_term > last_term) or (
                cand_last_term == last_term and cand_last_idx >= last_idx
            )
            granted = (
                term == st.current_term
                and up_to_date
                and st.voted_for in (None, msg.get("candidate"))
            )
            if granted:
                st.voted_for = str(msg.get("candidate"))
                self._reset_deadline(st, tick)
            self.world.router.send(
                src=st.node_id,
                dst=src,
                kind="RAFT_RV_RESP",
                payload={"term": st.current_term, "granted": granted},
                tick=tick,
            )

        elif kind == "RAFT_RV_RESP":
            if st.role == RaftRole.CANDIDATE and term == st.current_term and msg.get("granted"):
                st.votes_received.add(src)
                if len(st.votes_received) >= self._quorum():
                    self._become_leader(st, tick)

        elif kind == "RAFT_AE":
            if term < st.current_term:
                self.world.router.send(
                    src=st.node_id,
                    dst=src,
                    kind="RAFT_AE_RESP",
                    payload={"term": st.current_term, "success": False, "match_idx": 0},
                    tick=tick,
                )
                return

            st.role = RaftRole.FOLLOWER
            self._reset_deadline(st, tick)
            prev_idx = int(msg.get("prev_idx", 0))
            prev_term = int(msg.get("prev_term", 0))

            if prev_idx > len(st.log) or (prev_idx > 0 and st.log[prev_idx - 1].term != prev_term):
                self.world.router.send(
                    src=st.node_id,
                    dst=src,
                    kind="RAFT_AE_RESP",
                    payload={"term": st.current_term, "success": False, "match_idx": 0},
                    tick=tick,
                )
                return

            # Truncate conflicting suffix and append new entries
            entries = msg.get("entries", [])
            insert_pos = prev_idx
            for raw_e in entries:
                idx = int(raw_e["index"])
                eterm = int(raw_e["term"])
                if insert_pos < len(st.log):
                    if st.log[insert_pos].term != eterm:
                        st.log = st.log[:insert_pos]
                        st.log.append(LogEntry(term=eterm, index=idx, command=raw_e["command"]))
                else:
                    st.log.append(LogEntry(term=eterm, index=idx, command=raw_e["command"]))
                insert_pos += 1

            leader_commit = int(msg.get("leader_commit", 0))
            if leader_commit > st.commit_index:
                st.commit_index = min(leader_commit, len(st.log))

            self.world.router.send(
                src=st.node_id,
                dst=src,
                kind="RAFT_AE_RESP",
                payload={"term": st.current_term, "success": True, "match_idx": len(st.log)},
                tick=tick,
            )

        elif kind == "RAFT_AE_RESP":
            if st.role != RaftRole.LEADER or term != st.current_term:
                return
            if msg.get("success"):
                match_idx = int(msg.get("match_idx", 0))
                st.match_index[src] = max(st.match_index.get(src, 0), match_idx)
                st.next_index[src] = st.match_index[src] + 1
                self._advance_commit_index(st)
            else:
                st.next_index[src] = max(1, st.next_index.get(src, 1) - 1)

    def _advance_commit_index(self, st: RaftNodeState) -> None:
        """Advance leader commit_index if a majority replicated an entry from current_term."""
        for idx in range(len(st.log), st.commit_index, -1):
            if st.log[idx - 1].term != st.current_term:
                continue
            replicated = 1 + sum(1 for p in st.peers if st.match_index.get(p, 0) >= idx)
            if replicated >= self._quorum():
                st.commit_index = idx
                break

    def submit_command(self, command: Any) -> Optional[str]:
        """Append a client command to the current leader (returns leader node_id or None)."""
        self.nodes = self.world.app_state["raft"]
        leaders = [
            st for st in self.nodes.values()
            if st.role == RaftRole.LEADER and st.node_id in self.world.router.up_nodes
        ]
        if not leaders:
            return None
        leader = max(leaders, key=lambda s: s.current_term)
        idx = len(leader.log) + 1
        leader.log.append(LogEntry(term=leader.current_term, index=idx, command=command))
        leader.next_heartbeat_tick = min(leader.next_heartbeat_tick, max(0, self.world.current_tick + 1))
        return leader.node_id

    def current_leaders(self) -> List[str]:
        """Return currently active leader node IDs."""
        self.nodes = self.world.app_state["raft"]
        return sorted(
            nid
            for nid, st in self.nodes.items()
            if st.role == RaftRole.LEADER and nid in self.world.router.up_nodes
        )

    def check_election_safety(self) -> bool:
        """Verify Raft Election Safety: at most one leader was ever elected per term."""
        leaders_map = self.world.app_state["raft_leaders_by_term"]
        return all(len(leaders) <= 1 for leaders in leaders_map.values())

    def check_log_safety(self) -> bool:
        """Verify State Machine Safety: no two nodes commit different commands at same index."""
        self.nodes = self.world.app_state["raft"]
        committed_at: Dict[int, Tuple[int, Any]] = {}
        for st in self.nodes.values():
            for i in range(min(st.commit_index, len(st.log))):
                entry = st.log[i]
                prev = committed_at.get(entry.index)
                pair = (entry.term, entry.command)
                if prev is not None and prev != pair:
                    return False
                committed_at[entry.index] = pair
        return True

    def _summary(self, world: SimulationWorld) -> Dict[str, Any]:
        """Produce deterministic serializable summary for time-travel diffs."""
        nodes = world.app_state.get("raft", {})
        return {
            nid: {
                "role": st.role.value,
                "term": st.current_term,
                "log_len": len(st.log),
                "commit": st.commit_index,
            }
            for nid, st in sorted(nodes.items())
        }
