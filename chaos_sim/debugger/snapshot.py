"""Structural snapshots, state diffing, and causal lineage indexing."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class CausalEdge:
    """Directed causal dependency between packets, fibers, or fault events."""

    tick: int
    src_entity: str
    dst_entity: str
    relation: str
    detail: str = ""


@dataclass
class Snapshot:
    """Complete immutable checkpoint of simulation world state at end of tick."""

    tick: int
    rng_snap: Any
    clocks_snap: Dict[str, Any]
    router_snap: Dict[str, Any]
    transport_snap: Dict[Any, Any]
    scheduler_snap: Dict[str, Any]
    faults_snap: Dict[str, Any]
    app_snap: Any
    summary: Dict[str, Any] = field(default_factory=dict)


@dataclass
class StateDiff:
    """Structured difference report between two simulation snapshots."""

    from_tick: int
    to_tick: int
    node_up_changes: Dict[str, Tuple[bool, bool]]
    link_cut_changes: Dict[Tuple[str, str], Tuple[bool, bool]]
    fiber_state_changes: Dict[str, Tuple[str, str]]
    app_state_changes: Dict[str, Tuple[Any, Any]]
    in_flight_delta: int
    dropped_delta: int
    delivered_delta: int


class SnapshotStore:
    """Stores per-tick world snapshots, causal edges, and computes state diffs."""

    def __init__(self, max_snapshots: Optional[int] = None) -> None:
        """Initialize snapshot store with optional ring retention limit."""
        self.max_snapshots = max_snapshots
        self.snapshots: Dict[int, Snapshot] = {}
        self.causal_edges: List[CausalEdge] = []

    def put(self, snap: Snapshot) -> None:
        """Store or overwrite snapshot for snap.tick."""
        self.snapshots[snap.tick] = snap
        if self.max_snapshots is not None and len(self.snapshots) > self.max_snapshots:
            oldest = min(self.snapshots.keys())
            if oldest != snap.tick:
                self.snapshots.pop(oldest, None)

    def get(self, tick: int) -> Snapshot:
        """Retrieve recorded snapshot at tick."""
        if tick not in self.snapshots:
            raise KeyError(f"No snapshot recorded for tick {tick}")
        return self.snapshots[tick]

    def truncate_after(self, tick: int) -> None:
        """Discard snapshots strictly after tick when branching a new timeline."""
        for k in [t for t in self.snapshots if t > tick]:
            self.snapshots.pop(k, None)
        self.causal_edges = [e for e in self.causal_edges if e.tick <= tick]

    def add_causal_edge(self, edge: CausalEdge) -> None:
        """Record a causal lineage edge at edge.tick."""
        self.causal_edges.append(edge)

    def available_ticks(self) -> List[int]:
        """Return sorted list of captured snapshot ticks."""
        return sorted(self.snapshots.keys())

    def diff(self, tick_a: int, tick_b: int) -> StateDiff:
        """Compute structural diff between snapshots at tick_a and tick_b."""
        sa = self.get(tick_a)
        sb = self.get(tick_b)

        up_a = set(sa.router_snap.get("up_nodes", set()))
        up_b = set(sb.router_snap.get("up_nodes", set()))
        all_nodes = sorted(up_a | up_b | set(sa.summary.get("nodes", [])) | set(sb.summary.get("nodes", [])))
        node_up_changes: Dict[str, Tuple[bool, bool]] = {}
        for nid in all_nodes:
            a_up = nid in up_a
            b_up = nid in up_b
            if a_up != b_up:
                node_up_changes[nid] = (a_up, b_up)

        links_a = sa.router_snap.get("links", {})
        links_b = sb.router_snap.get("links", {})
        link_cut_changes: Dict[Tuple[str, str], Tuple[bool, bool]] = {}
        for lk in sorted(set(links_a.keys()) | set(links_b.keys())):
            ea = bool(links_a[lk]["profile"].enabled) if lk in links_a else False
            eb = bool(links_b[lk]["profile"].enabled) if lk in links_b else False
            if ea != eb:
                link_cut_changes[lk] = (ea, eb)

        fibers_a = sa.scheduler_snap.get("fibers", {})
        fibers_b = sb.scheduler_snap.get("fibers", {})
        fiber_state_changes: Dict[str, Tuple[str, str]] = {}
        for fid in sorted(set(fibers_a.keys()) | set(fibers_b.keys())):
            fa = f"{fibers_a[fid].state.value}@pc={fibers_a[fid].pc}" if fid in fibers_a else "ABSENT"
            fb = f"{fibers_b[fid].state.value}@pc={fibers_b[fid].pc}" if fid in fibers_b else "ABSENT"
            if fa != fb:
                fiber_state_changes[fid] = (fa, fb)

        app_a = sa.summary.get("app", {})
        app_b = sb.summary.get("app", {})
        app_state_changes: Dict[str, Tuple[Any, Any]] = {}
        for key in sorted(set(app_a.keys()) | set(app_b.keys())):
            va = app_a.get(key)
            vb = app_b.get(key)
            if va != vb:
                app_state_changes[key] = (copy.deepcopy(va), copy.deepcopy(vb))

        return StateDiff(
            from_tick=tick_a,
            to_tick=tick_b,
            node_up_changes=node_up_changes,
            link_cut_changes=link_cut_changes,
            fiber_state_changes=fiber_state_changes,
            app_state_changes=app_state_changes,
            in_flight_delta=len(sb.router_snap.get("in_flight", [])) - len(sa.router_snap.get("in_flight", [])),
            dropped_delta=int(sb.router_snap.get("dropped_packets", 0)) - int(sa.router_snap.get("dropped_packets", 0)),
            delivered_delta=int(sb.router_snap.get("delivered_packets", 0))
            - int(sa.router_snap.get("delivered_packets", 0)),
        )
