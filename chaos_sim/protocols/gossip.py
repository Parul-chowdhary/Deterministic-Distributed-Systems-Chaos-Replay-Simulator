"""SWIM-inspired epidemic gossip membership & failure detector workload."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple

from chaos_sim.scheduler.fiber import ExecutionContext, Fiber
from chaos_sim.world import SimulationWorld


class MemberStatus(str, Enum):
    """SWIM membership status."""

    ALIVE = "ALIVE"
    SUSPECT = "SUSPECT"
    DEAD = "DEAD"


@dataclass
class MemberEntry:
    """Node's local belief about a peer's membership state."""

    status: MemberStatus = MemberStatus.ALIVE
    incarnation: int = 0
    suspect_since_tick: int = -1


@dataclass
class GossipNodeState:
    """Per-node SWIM membership table and probing timers."""

    node_id: str
    incarnation: int = 0
    members: Dict[str, MemberEntry] = field(default_factory=dict)
    pending_acks: Dict[str, int] = field(default_factory=dict)
    indirect_probed: Set[str] = field(default_factory=set)
    probes_sent: int = 0
    false_suspicions: int = 0


class GossipCluster:
    """Deterministic SWIM gossip failure detector running atop SimulationWorld."""

    def __init__(
        self,
        world: SimulationWorld,
        node_ids: Optional[List[str]] = None,
        ack_timeout: int = 3,
        suspect_timeout: int = 5,
    ) -> None:
        """Initialize SWIM gossip state and fibers across nodes."""
        self.world = world
        self.node_ids = node_ids or list(world.router.topology.nodes)
        self.ack_timeout = ack_timeout
        self.suspect_timeout = suspect_timeout
        self.nodes: Dict[str, GossipNodeState] = {}

        for nid in self.node_ids:
            members = {m: MemberEntry() for m in self.node_ids}
            self.nodes[nid] = GossipNodeState(node_id=nid, members=members)

        world.app_state["gossip"] = self.nodes
        world.app_summary_fn = self._summary
        world.scheduler.register_handler("gossip_node", self._step_node)
        for nid in self.node_ids:
            world.scheduler.spawn(f"gossip:{nid}", nid, "gossip_node", priority=1)

    def _step_node(self, fiber: Fiber, ctx: ExecutionContext) -> None:
        """Run one deterministic SWIM probe/gossip/suspicion tick."""
        self.nodes = self.world.app_state["gossip"]
        nid = fiber.node_id
        st = self.nodes[nid]
        tick = ctx.tick
        fiber.pc += 1

        # 1. Process incoming SWIM packets
        for pkt in self.world.router.drain_inbox(nid):
            if isinstance(pkt.payload, dict):
                self._handle_packet(st, pkt.src_node, pkt.kind, pkt.payload, tick)

        # 2. Check timed-out direct probes -> mark SUSPECT & send PING_REQ
        for target, sent_at in list(st.pending_acks.items()):
            if tick - sent_at >= self.ack_timeout:
                st.pending_acks.pop(target, None)
                entry = st.members[target]
                if entry.status == MemberStatus.ALIVE:
                    entry.status = MemberStatus.SUSPECT
                    entry.suspect_since_tick = tick
                    if target in self.world.router.up_nodes:
                        st.false_suspicions += 1
                # Ask up to 2 indirect helpers to probe target
                helpers = [
                    p
                    for p in self.node_ids
                    if p not in (nid, target) and st.members[p].status == MemberStatus.ALIVE
                ]
                self.world.rng.shuffle(helpers)
                for h in helpers[:2]:
                    self.world.router.send(
                        src=nid,
                        dst=h,
                        kind="SWIM_PING_REQ",
                        payload={"target": target, "origin": nid},
                        tick=tick,
                    )

        # 3. Promote expired SUSPECT entries to DEAD
        for peer, entry in st.members.items():
            if peer == nid:
                continue
            if entry.status == MemberStatus.SUSPECT and entry.suspect_since_tick >= 0:
                if tick - entry.suspect_since_tick >= self.suspect_timeout:
                    entry.status = MemberStatus.DEAD

        # 4. Pick a peer to PING with piggybacked membership digest
        candidates = [p for p in self.node_ids if p != nid]
        if candidates:
            target = self.world.rng.choice(candidates)
            st.probes_sent += 1
            st.pending_acks[target] = tick
            self.world.router.send(
                src=nid,
                dst=target,
                kind="SWIM_PING",
                payload={"digest": self._encode_digest(st)},
                tick=tick,
            )

    def _encode_digest(self, st: GossipNodeState) -> Dict[str, Tuple[str, int]]:
        """Serialize local membership views for gossip piggybacking."""
        return {m: (e.status.value, e.incarnation) for m, e in st.members.items()}

    def _merge_digest(self, st: GossipNodeState, digest: Dict[str, Any], tick: int) -> None:
        """Merge piggybacked SWIM updates respecting incarnation precedence."""
        order = {MemberStatus.ALIVE.value: 0, MemberStatus.SUSPECT.value: 1, MemberStatus.DEAD.value: 2}
        for peer, raw in digest.items():
            if peer not in st.members:
                continue
            r_status_str, r_inc = str(raw[0]), int(raw[1])
            r_status = MemberStatus(r_status_str)
            local = st.members[peer]

            # Self-refutation if another node suspects/kills us!
            if peer == st.node_id and r_status != MemberStatus.ALIVE and r_inc >= st.incarnation:
                st.incarnation = r_inc + 1
                local.status = MemberStatus.ALIVE
                local.incarnation = st.incarnation
                local.suspect_since_tick = -1
                continue

            if r_inc > local.incarnation or (
                r_inc == local.incarnation and order[r_status.value] > order[local.status.value]
            ):
                local.status = r_status
                local.incarnation = r_inc
                local.suspect_since_tick = tick if r_status == MemberStatus.SUSPECT else -1

    def _handle_packet(
        self, st: GossipNodeState, src: str, kind: str, msg: Dict[str, Any], tick: int
    ) -> None:
        """Handle SWIM_PING, SWIM_ACK, and SWIM_PING_REQ messages."""
        if "digest" in msg:
            self._merge_digest(st, msg["digest"], tick)

        if kind == "SWIM_PING":
            self.world.router.send(
                src=st.node_id,
                dst=src,
                kind="SWIM_ACK",
                payload={"about": st.node_id, "digest": self._encode_digest(st)},
                tick=tick,
            )
        elif kind == "SWIM_ACK":
            about = str(msg.get("about", src))
            st.pending_acks.pop(about, None)
            entry = st.members.get(about)
            if entry is not None:
                entry.status = MemberStatus.ALIVE
                entry.suspect_since_tick = -1
            if "relay_to" in msg:
                self.world.router.send(
                    src=st.node_id,
                    dst=str(msg["relay_to"]),
                    kind="SWIM_ACK",
                    payload={"about": about, "digest": self._encode_digest(st)},
                    tick=tick,
                )
        elif kind == "SWIM_PING_REQ":
            target = str(msg["target"])
            origin = str(msg["origin"])
            self.world.router.send(
                src=st.node_id,
                dst=target,
                kind="SWIM_INDIRECT_PING",
                payload={"relay_to": origin, "digest": self._encode_digest(st)},
                tick=tick,
            )
        elif kind == "SWIM_INDIRECT_PING":
            self.world.router.send(
                src=st.node_id,
                dst=src,
                kind="SWIM_ACK",
                payload={
                    "about": st.node_id,
                    "relay_to": msg["relay_to"],
                    "digest": self._encode_digest(st),
                },
                tick=tick,
            )

    def alive_view(self, observer: str) -> Set[str]:
        """Return set of nodes observer currently believes are ALIVE."""
        self.nodes = self.world.app_state["gossip"]
        return {
            m
            for m, e in self.nodes[observer].members.items()
            if e.status == MemberStatus.ALIVE
        }

    def _summary(self, world: SimulationWorld) -> Dict[str, Any]:
        """Produce deterministic serializable SWIM summary for time-travel diffs."""
        nodes = world.app_state.get("gossip", {})
        return {
            nid: {
                m: (e.status.value, e.incarnation)
                for m, e in sorted(st.members.items())
            }
            for nid, st in sorted(nodes.items())
        }
