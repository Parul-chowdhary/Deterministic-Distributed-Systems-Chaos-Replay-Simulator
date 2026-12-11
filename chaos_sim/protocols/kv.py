"""Quorum replicated Key-Value store with read-repair, hinted handoff, and CRDT counters."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from chaos_sim.scheduler.fiber import ExecutionContext, Fiber
from chaos_sim.world import SimulationWorld


@dataclass
class VersionedValue:
    """LWW + VectorClock versioned key-value record."""

    value: Any
    lamport: int
    writer: str
    vclock: Dict[str, int] = field(default_factory=dict)

    def sort_key(self) -> Tuple[int, str]:
        """Deterministic total-order tie-breaker for LWW resolution."""
        return (self.lamport, self.writer)


@dataclass
class KVNodeState:
    """Per-replica KV storage, hinted handoff queue, and CRDT G-Counter."""

    node_id: str
    store: Dict[str, VersionedValue] = field(default_factory=dict)
    hints: List[Tuple[str, str, VersionedValue]] = field(default_factory=list)
    g_counter: Dict[str, int] = field(default_factory=dict)
    reads_served: int = 0
    writes_applied: int = 0
    repairs_sent: int = 0


class QuorumKVCluster:
    """Configurable (N, W, R) quorum KV cluster with anti-entropy and stale-read tracking."""

    def __init__(
        self,
        world: SimulationWorld,
        node_ids: Optional[List[str]] = None,
        write_quorum: int = 2,
        read_quorum: int = 2,
        anti_entropy_interval: int = 4,
    ) -> None:
        """Initialize QuorumKVCluster fibers on SimulationWorld."""
        self.world = world
        self.node_ids = node_ids or list(world.router.topology.nodes)
        self.write_quorum = write_quorum
        self.read_quorum = read_quorum
        self.anti_entropy_interval = anti_entropy_interval
        self.nodes: Dict[str, KVNodeState] = {nid: KVNodeState(node_id=nid) for nid in self.node_ids}
        self.ground_truth_latest: Dict[str, VersionedValue] = {}
        self.stale_reads_observed: int = 0
        self.linearizable_reads_observed: int = 0
        self._op_seq: int = 0

        world.app_state["kv"] = self.nodes
        world.app_state["kv_truth"] = self.ground_truth_latest
        world.app_state["kv_stats"] = {"stale": 0, "fresh": 0, "seq": 0}
        world.app_summary_fn = self._summary

        world.scheduler.register_handler("kv_node", self._step_node)
        for nid in self.node_ids:
            world.scheduler.spawn(f"kv:{nid}", nid, "kv_node", priority=1)

    def _step_node(self, fiber: Fiber, ctx: ExecutionContext) -> None:
        """Process incoming KV replication/anti-entropy messages and flush hinted handoffs."""
        self.nodes = self.world.app_state["kv"]
        nid = fiber.node_id
        st = self.nodes[nid]
        tick = ctx.tick
        fiber.pc += 1

        for pkt in self.world.router.drain_inbox(nid):
            if not isinstance(pkt.payload, dict):
                continue
            self._handle_message(st, pkt.src_node, pkt.kind, pkt.payload, tick)

        # Periodically flush hinted handoffs and gossip anti-entropy digests
        if st.hints and tick % 2 == 0:
            remaining: List[Tuple[str, str, VersionedValue]] = []
            for target, key, ver in st.hints:
                if target in self.world.router.up_nodes:
                    self.world.router.send(
                        src=nid,
                        dst=target,
                        kind="KV_PUT",
                        payload={
                            "key": key,
                            "value": ver.value,
                            "lamport": ver.lamport,
                            "writer": ver.writer,
                            "vclock": dict(ver.vclock),
                        },
                        tick=tick,
                    )
                else:
                    remaining.append((target, key, ver))
            st.hints = remaining

        if tick % self.anti_entropy_interval == 0 and len(self.node_ids) > 1:
            peer = self.world.rng.choice([p for p in self.node_ids if p != nid])
            digest = {k: (v.lamport, v.writer) for k, v in st.store.items()}
            self.world.router.send(
                src=nid,
                dst=peer,
                kind="KV_DIGEST",
                payload={"digest": digest, "g_counter": dict(st.g_counter)},
                tick=tick,
            )

    def _merge_record(self, st: KVNodeState, key: str, incoming: VersionedValue) -> bool:
        """Apply incoming VersionedValue if strictly newer by LWW order."""
        current = st.store.get(key)
        if current is None or incoming.sort_key() > current.sort_key():
            st.store[key] = VersionedValue(
                value=incoming.value,
                lamport=incoming.lamport,
                writer=incoming.writer,
                vclock=dict(incoming.vclock),
            )
            st.writes_applied += 1
            return True
        return False

    def _handle_message(
        self, st: KVNodeState, src: str, kind: str, msg: Dict[str, Any], tick: int
    ) -> None:
        """Handle replication puts, anti-entropy digests, and read-repair messages."""
        if kind == "KV_PUT":
            ver = VersionedValue(
                value=msg["value"],
                lamport=int(msg["lamport"]),
                writer=str(msg["writer"]),
                vclock=dict(msg.get("vclock", {})),
            )
            self._merge_record(st, str(msg["key"]), ver)

        elif kind == "KV_DIGEST":
            remote_g = msg.get("g_counter", {})
            for r_node, r_val in remote_g.items():
                st.g_counter[r_node] = max(st.g_counter.get(r_node, 0), int(r_val))

            remote_digest = msg.get("digest", {})
            for key, local_v in st.store.items():
                r_pair = tuple(remote_digest[key]) if key in remote_digest else (-1, "")
                if local_v.sort_key() > r_pair:
                    st.repairs_sent += 1
                    self.world.router.send(
                        src=st.node_id,
                        dst=src,
                        kind="KV_PUT",
                        payload={
                            "key": key,
                            "value": local_v.value,
                            "lamport": local_v.lamport,
                            "writer": local_v.writer,
                            "vclock": dict(local_v.vclock),
                        },
                        tick=tick,
                    )

    def client_put(self, coordinator: str, key: str, value: Any, tick: int) -> Tuple[bool, int]:
        """Issue a quorum write via coordinator; returns (quorum_met, acked_replicas)."""
        self.nodes = self.world.app_state["kv"]
        self.ground_truth_latest = self.world.app_state["kv_truth"]
        if coordinator not in self.world.router.up_nodes:
            return False, 0

        self.world.app_state["kv_stats"]["seq"] += 1
        l_ts = self.world.clocks.lamport[coordinator].tick()
        vc = self.world.clocks.vector[coordinator].tick()
        ver = VersionedValue(value=value, lamport=l_ts, writer=coordinator, vclock=vc)

        acked = 0
        for nid in self.node_ids:
            if nid == coordinator:
                self._merge_record(self.nodes[nid], key, ver)
                acked += 1
            elif nid in self.world.router.up_nodes and self.world.router.routing_tables.get(coordinator, {}).get(nid):
                self.world.router.send(
                    src=coordinator,
                    dst=nid,
                    kind="KV_PUT",
                    payload={
                        "key": key,
                        "value": value,
                        "lamport": l_ts,
                        "writer": coordinator,
                        "vclock": vc,
                    },
                    tick=tick,
                    lamport_ts=l_ts,
                    vector_ts=vc,
                )
                acked += 1
            else:
                self.nodes[coordinator].hints.append((nid, key, ver))

        quorum_ok = acked >= self.write_quorum
        if quorum_ok:
            prev_truth = self.ground_truth_latest.get(key)
            if prev_truth is None or ver.sort_key() > prev_truth.sort_key():
                self.ground_truth_latest[key] = ver
        return quorum_ok, acked

    def client_get(self, coordinator: str, key: str, tick: int) -> Tuple[bool, Optional[Any], bool]:
        """Execute a quorum read with synchronous read-repair; returns (ok, value, is_fresh)."""
        self.nodes = self.world.app_state["kv"]
        self.ground_truth_latest = self.world.app_state["kv_truth"]
        if coordinator not in self.world.router.up_nodes:
            return False, None, False

        reachable = [coordinator] + [
            nid
            for nid in self.node_ids
            if nid != coordinator
            and nid in self.world.router.up_nodes
            and bool(self.world.router.routing_tables.get(coordinator, {}).get(nid))
        ]
        if len(reachable) < self.read_quorum:
            return False, None, False

        sampled = reachable[: self.read_quorum]
        candidates: List[VersionedValue] = []
        for nid in sampled:
            self.nodes[nid].reads_served += 1
            rec = self.nodes[nid].store.get(key)
            if rec is not None:
                candidates.append(rec)

        if not candidates:
            truth = self.ground_truth_latest.get(key)
            is_fresh = truth is None
            self.world.app_state["kv_stats"]["fresh" if is_fresh else "stale"] += 1
            return True, None, is_fresh

        winner = max(candidates, key=lambda r: r.sort_key())
        # Synchronous read-repair to sampled replicas that are behind
        for nid in sampled:
            cur = self.nodes[nid].store.get(key)
            if cur is None or cur.sort_key() < winner.sort_key():
                self._merge_record(self.nodes[nid], key, winner)

        truth = self.ground_truth_latest.get(key)
        is_fresh = truth is None or winner.sort_key() >= truth.sort_key()
        self.world.app_state["kv_stats"]["fresh" if is_fresh else "stale"] += 1
        return True, winner.value, is_fresh

    def increment_crdt(self, node_id: str, delta: int = 1) -> int:
        """Increment node's local G-Counter CRDT shard."""
        self.nodes = self.world.app_state["kv"]
        st = self.nodes[node_id]
        st.g_counter[node_id] = st.g_counter.get(node_id, 0) + delta
        return sum(st.g_counter.values())

    def crdt_value(self, node_id: str) -> int:
        """Return node's current G-Counter CRDT total."""
        self.nodes = self.world.app_state["kv"]
        return sum(self.nodes[node_id].g_counter.values())

    def _summary(self, world: SimulationWorld) -> Dict[str, Any]:
        """Produce deterministic serializable KV summary for time-travel diffs."""
        nodes = world.app_state.get("kv", {})
        return {
            nid: {
                "keys": {k: (v.value, v.lamport) for k, v in sorted(st.store.items())},
                "hints": len(st.hints),
                "crdt": sum(st.g_counter.values()),
            }
            for nid, st in sorted(nodes.items())
        }
