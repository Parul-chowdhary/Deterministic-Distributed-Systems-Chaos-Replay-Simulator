"""Unified deterministic SimulationWorld combining clocks, network, scheduler, and faults."""

from __future__ import annotations

import copy
from typing import Any, Callable, Dict, List, Optional

from chaos_sim.clock import ClockCluster
from chaos_sim.debugger.debugger import TimeTravelDebugger
from chaos_sim.faults.engine import ChaosMonkeyConfig, FaultCampaign, FaultEngine, FaultEvent
from chaos_sim.network.router import NetworkTopology, VirtualRouter
from chaos_sim.network.transport import TransportManager
from chaos_sim.rng import DeterministicRNG
from chaos_sim.scheduler.engine import DeterministicScheduler, SchedulerPolicy


class SimulationWorld:
    """Deterministic simulation environment tying together all four chaos subsystems."""

    def __init__(
        self,
        topology: NetworkTopology,
        seed: int = 42,
        tick_ms: int = 10,
        policy: SchedulerPolicy = SchedulerPolicy.RANDOMIZED,
        campaign: Optional[FaultCampaign] = None,
        monkey: Optional[ChaosMonkeyConfig] = None,
        starvation_threshold: int = 8,
    ) -> None:
        """Construct a deterministic SimulationWorld over a NetworkTopology."""
        self.rng = DeterministicRNG(seed=seed)
        self.clocks = ClockCluster(tick_ms=tick_ms)
        for nid in topology.nodes:
            self.clocks.register_node(nid)

        self.router = VirtualRouter(topology=topology, rng=self.rng)
        self.transport = TransportManager(router=self.router)
        self.scheduler = DeterministicScheduler(
            rng=self.rng,
            policy=policy,
            starvation_threshold=starvation_threshold,
        )
        self.faults = FaultEngine(rng=self.rng, campaign=campaign, monkey=monkey)
        self.app_state: Dict[str, Any] = {}
        self.app_summary_fn: Optional[Callable[["SimulationWorld"], Dict[str, Any]]] = None
        self.tick_hooks: List[Callable[["SimulationWorld", int], None]] = []
        self.fault_history: List[FaultEvent] = []
        self.current_tick: int = -1

    def step_tick(self, tick: int) -> None:
        """Execute one deterministic virtual tick across all subsystems."""
        self.current_tick = tick
        if tick > 0:
            self.clocks.advance(1)
        events = self.faults.step_tick(self, tick)
        self.fault_history.extend(events)
        self.router.deliver_ready(tick)
        self.transport.step(tick)
        self.scheduler.step_tick(tick)
        for hook in self.tick_hooks:
            hook(self, tick)

    def snapshot_app(self) -> Dict[str, Any]:
        """Return deep copy of registered application state."""
        return copy.deepcopy(self.app_state)

    def restore_app(self, snap: Any) -> None:
        """Restore application state from snapshot."""
        self.app_state = copy.deepcopy(snap) if isinstance(snap, dict) else {}

    def app_summary(self) -> Dict[str, Any]:
        """Return concise JSON-like summary of application state for diffs and inspection."""
        if self.app_summary_fn is not None:
            return self.app_summary_fn(self)
        return copy.deepcopy(self.app_state)

    def attach_debugger(self, max_snapshots: Optional[int] = None) -> TimeTravelDebugger:
        """Attach a TimeTravelDebugger to this SimulationWorld."""
        return TimeTravelDebugger(self, max_snapshots=max_snapshots)
