"""Interactive and programmatic time-travel state debugger with branching and replay."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

from chaos_sim.debugger.snapshot import CausalEdge, Snapshot, SnapshotStore, StateDiff
from chaos_sim.faults.rules import FaultRule


@dataclass
class Breakpoint:
    """Conditional watchpoint evaluated after every simulation tick."""

    name: str
    condition: Callable[[Any, int], bool]
    enabled: bool = True
    hit_ticks: List[int] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.hit_ticks is None:
            self.hit_ticks = []


class TimeTravelDebugger:
    """Controls execution, time-travel navigation, breakpoints, diffing, and what-if forks."""

    def __init__(self, world: Any, max_snapshots: Optional[int] = None) -> None:
        """Bind debugger to a SimulationWorld and capture initial tick=-1 baseline."""
        self.world = world
        self.store = SnapshotStore(max_snapshots=max_snapshots)
        self.breakpoints: List[Breakpoint] = []
        self.cursor_tick: int = -1
        self._capture_snapshot(-1)

    def _capture_snapshot(self, tick: int) -> Snapshot:
        """Serialize complete world state into SnapshotStore at tick."""
        app_snap = self.world.snapshot_app() if hasattr(self.world, "snapshot_app") else {}
        app_summary = self.world.app_summary() if hasattr(self.world, "app_summary") else {}
        snap = Snapshot(
            tick=tick,
            rng_snap=self.world.rng.snapshot(),
            clocks_snap=self.world.clocks.snapshot(),
            router_snap=self.world.router.snapshot(),
            transport_snap=self.world.transport.snapshot(),
            scheduler_snap=self.world.scheduler.snapshot(),
            faults_snap=self.world.faults.snapshot(),
            app_snap=copy.deepcopy(app_snap),
            summary={
                "nodes": list(self.world.router.topology.nodes),
                "up_nodes": sorted(self.world.router.up_nodes),
                "in_flight": len(self.world.router.in_flight),
                "dropped": self.world.router.dropped_packets,
                "delivered": self.world.router.delivered_packets,
                "app": copy.deepcopy(app_summary),
            },
        )
        self.store.put(snap)
        return snap

    def add_breakpoint(self, name: str, condition: Callable[[Any, int], bool]) -> Breakpoint:
        """Register a conditional breakpoint evaluated after each tick."""
        bp = Breakpoint(name=name, condition=condition)
        self.breakpoints.append(bp)
        return bp

    def step(self) -> Tuple[int, List[str]]:
        """Execute one deterministic tick and record its time-travel snapshot."""
        next_tick = self.cursor_tick + 1
        # If stepping from an earlier cursor tick, discard stale future snapshots.
        self.store.truncate_after(self.cursor_tick)

        self.world.step_tick(next_tick)
        self.cursor_tick = next_tick
        self._capture_snapshot(next_tick)

        # Record causal edges for packets delivered this tick.
        for rec in self.world.router.pcap_trace:
            if rec.tick == next_tick and rec.event == "RX":
                self.store.add_causal_edge(
                    CausalEdge(
                        tick=next_tick,
                        src_entity=rec.src,
                        dst_entity=rec.dst,
                        relation="DELIVER",
                        detail=f"{rec.kind}:{rec.packet_id}",
                    )
                )

        hit_bps: List[str] = []
        for bp in self.breakpoints:
            if bp.enabled and bp.condition(self.world, next_tick):
                bp.hit_ticks.append(next_tick)
                hit_bps.append(bp.name)
        return next_tick, hit_bps

    def run(self, num_ticks: int, stop_on_breakpoint: bool = True) -> List[Tuple[int, List[str]]]:
        """Run up to num_ticks steps, halting early if a breakpoint triggers."""
        results: List[Tuple[int, List[str]]] = []
        for _ in range(num_ticks):
            tick, hits = self.step()
            results.append((tick, hits))
            if stop_on_breakpoint and hits:
                break
        return results

    def goto(self, tick: int) -> Snapshot:
        """Time-travel to any captured snapshot tick (backward or forward)."""
        snap = self.store.get(tick)
        self.world.rng.restore(snap.rng_snap)
        self.world.clocks.restore(snap.clocks_snap)
        self.world.router.restore(snap.router_snap)
        self.world.transport.restore(snap.transport_snap)
        self.world.scheduler.restore(snap.scheduler_snap)
        self.world.faults.restore(snap.faults_snap)
        if hasattr(self.world, "restore_app"):
            self.world.restore_app(copy.deepcopy(snap.app_snap))
        self.cursor_tick = tick
        return snap

    def step_back(self, steps: int = 1) -> Snapshot:
        """Rewind simulation state backward by `steps` ticks."""
        target = max(-1, self.cursor_tick - steps)
        return self.goto(target)

    def step_forward(self, steps: int = 1) -> Snapshot:
        """Advance along recorded history if available, otherwise execute new ticks."""
        target = self.cursor_tick + steps
        if target in self.store.snapshots:
            return self.goto(target)
        for _ in range(steps):
            self.step()
        return self.store.get(self.cursor_tick)

    def inspect(self, tick: Optional[int] = None) -> Dict[str, Any]:
        """Return a structured inspection dictionary for tick (default: cursor_tick)."""
        t = self.cursor_tick if tick is None else tick
        snap = self.store.get(t)
        return {
            "tick": snap.tick,
            "summary": copy.deepcopy(snap.summary),
            "in_flight_packets": [
                {
                    "eta": eta,
                    "hop": hop,
                    "src": pkt.src_node,
                    "dst": pkt.dst_node,
                    "kind": pkt.kind,
                    "id": pkt.packet_id,
                }
                for eta, _, hop, _, pkt in snap.router_snap.get("in_flight", [])
            ],
            "disabled_links": [
                lk
                for lk, info in sorted(snap.router_snap.get("links", {}).items())
                if not info["profile"].enabled
            ],
            "fibers": {
                fid: {"state": f.state.value, "pc": f.pc, "steps": f.steps_executed}
                for fid, f in sorted(snap.scheduler_snap.get("fibers", {}).items())
            },
        }

    def diff(self, tick_a: int, tick_b: int) -> StateDiff:
        """Compare two captured simulation ticks."""
        return self.store.diff(tick_a, tick_b)

    def branch_from(
        self,
        tick: int,
        injected_rules: Optional[Dict[int, List[FaultRule]]] = None,
        steps: int = 10,
    ) -> List[Snapshot]:
        """Rewind to tick, inject alternate fault rules, and simulate a what-if branch."""
        self.goto(tick)
        self.store.truncate_after(tick)
        if injected_rules:
            for t, rules in injected_rules.items():
                for r in rules:
                    self.world.faults.campaign.at_tick(t, r)
        out: List[Snapshot] = []
        for _ in range(steps):
            new_t, _ = self.step()
            out.append(self.store.get(new_t))
        return out

    def verify_deterministic_replay(self, from_tick: int, until_tick: int) -> bool:
        """Verify rewinding to from_tick and stepping to until_tick matches original summaries."""
        expected = {t: copy.deepcopy(self.store.get(t).summary) for t in range(from_tick + 1, until_tick + 1)}
        self.goto(from_tick)
        for t in range(from_tick + 1, until_tick + 1):
            stepped_t, _ = self.step()
            if stepped_t != t:
                return False
            actual = self.store.get(t).summary
            if actual != expected[t]:
                return False
        return True
