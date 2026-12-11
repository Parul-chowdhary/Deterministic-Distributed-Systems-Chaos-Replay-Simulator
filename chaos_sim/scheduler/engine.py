"""Deterministic thread/fiber scheduler with preemption, starvation, and timer wakes."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, List, Optional, Tuple

from chaos_sim.rng import DeterministicRNG
from chaos_sim.scheduler.fiber import (
    ExecutionContext,
    Fiber,
    FiberState,
    FiberStepFn,
    Mutex,
    Semaphore,
    WaitQueue,
    detect_mutex_deadlocks,
)


class SchedulerPolicy(str, Enum):
    """Thread interleaving strategies supported by the deterministic scheduler."""

    ROUND_ROBIN = "ROUND_ROBIN"
    PRIORITY = "PRIORITY"
    RANDOMIZED = "RANDOMIZED"
    STARVATION_CHAOS = "STARVATION_CHAOS"


@dataclass(frozen=True)
class ScheduleEvent:
    """Recorded execution trace entry for one fiber quantum."""

    tick: int
    fiber_id: str
    node_id: str
    pc_before: int
    pc_after: int
    state_after: str


class DeterministicScheduler:
    """Seed-deterministic cooperative thread scheduler with deadlock and starvation checks."""

    def __init__(
        self,
        rng: DeterministicRNG,
        policy: SchedulerPolicy = SchedulerPolicy.RANDOMIZED,
        max_quanta_per_tick: Optional[int] = None,
        starvation_threshold: int = 8,
    ) -> None:
        """Initialize deterministic scheduler with policy and RNG."""
        self.rng = rng
        self.policy = policy
        self.max_quanta_per_tick = max_quanta_per_tick
        self.starvation_threshold = starvation_threshold

        self.fibers: Dict[str, Fiber] = {}
        self.handlers: Dict[str, FiberStepFn] = {}
        self.mutexes: Dict[str, Mutex] = {}
        self.semaphores: Dict[str, Semaphore] = {}
        self.wait_queues: Dict[str, WaitQueue] = {}
        self.rr_cursor: int = 0
        self.trace: List[ScheduleEvent] = []
        self.starvation_warnings: List[Tuple[int, str, int]] = []
        self.deadlocks_detected: List[Tuple[int, List[List[str]]]] = []

    def register_handler(self, name: str, fn: FiberStepFn) -> None:
        """Register a named step function executable by fibers."""
        self.handlers[name] = fn

    def spawn(
        self,
        fiber_id: str,
        node_id: str,
        handler_name: str,
        priority: int = 0,
        locals_init: Optional[Dict[str, object]] = None,
    ) -> Fiber:
        """Spawn a new cooperative fiber in READY state."""
        if handler_name not in self.handlers:
            raise KeyError(f"Unknown fiber handler: {handler_name}")
        fiber = Fiber(
            fiber_id=fiber_id,
            node_id=node_id,
            handler_name=handler_name,
            priority=priority,
            locals=dict(locals_init) if locals_init else {},
        )
        self.fibers[fiber_id] = fiber
        return fiber

    def get_mutex(self, name: str) -> Mutex:
        """Get or create a named virtual mutex."""
        if name not in self.mutexes:
            self.mutexes[name] = Mutex(name=name)
        return self.mutexes[name]

    def get_semaphore(self, name: str, permits: int = 1) -> Semaphore:
        """Get or create a named counting semaphore."""
        if name not in self.semaphores:
            self.semaphores[name] = Semaphore(name=name, permits=permits)
        return self.semaphores[name]

    def get_wait_queue(self, name: str) -> WaitQueue:
        """Get or create a named wait queue."""
        if name not in self.wait_queues:
            self.wait_queues[name] = WaitQueue(name=name)
        return self.wait_queues[name]

    def pause_node(self, node_id: str) -> None:
        """Pause all READY/SLEEPING fibers belonging to node_id (SIGSTOP)."""
        for fiber in self.fibers.values():
            if fiber.node_id == node_id and fiber.state in (FiberState.READY, FiberState.SLEEPING):
                fiber.state = FiberState.PAUSED

    def resume_node(self, node_id: str) -> None:
        """Resume PAUSED fibers belonging to node_id (SIGCONT)."""
        for fiber in self.fibers.values():
            if fiber.node_id == node_id and fiber.state == FiberState.PAUSED:
                fiber.state = FiberState.READY

    def crash_node(self, node_id: str) -> None:
        """Crash all fibers on node_id and release locks held by them."""
        for fiber in self.fibers.values():
            if fiber.node_id == node_id:
                for lock_name in list(fiber.held_locks):
                    mtx = self.mutexes.get(lock_name)
                    if mtx:
                        mtx.release(fiber, self.fibers)
                fiber.state = FiberState.CRASHED
                fiber.blocked_on = None

    def reboot_node(self, node_id: str, reset_pc: bool = False) -> None:
        """Recover crashed fibers on node_id back to READY state."""
        for fiber in self.fibers.values():
            if fiber.node_id == node_id and fiber.state == FiberState.CRASHED:
                if reset_pc:
                    fiber.pc = 0
                fiber.state = FiberState.READY
                fiber.ticks_since_run = 0

    def _wake_timers(self, tick: int) -> None:
        """Transition SLEEPING fibers whose wake_tick <= tick to READY."""
        for fid in sorted(self.fibers.keys()):
            fiber = self.fibers[fid]
            if fiber.state == FiberState.SLEEPING and tick >= fiber.wake_tick:
                fiber.state = FiberState.READY

    def _select_run_order(self) -> List[str]:
        """Determine exact deterministic fiber execution order for this tick."""
        ready = sorted(fid for fid, f in self.fibers.items() if f.state == FiberState.READY)
        if not ready:
            return []

        if self.policy == SchedulerPolicy.ROUND_ROBIN:
            offset = self.rr_cursor % len(ready)
            ordered = ready[offset:] + ready[:offset]
            self.rr_cursor = (self.rr_cursor + 1) % max(1, len(ready))
        elif self.policy == SchedulerPolicy.PRIORITY:
            ordered = sorted(
                ready,
                key=lambda fid: (-self.fibers[fid].priority, fid),
            )
        elif self.policy == SchedulerPolicy.STARVATION_CHAOS:
            # Repeatedly sample with replacement to emulate unfair OS preemption.
            k = self.max_quanta_per_tick or len(ready)
            ordered = [self.rng.choice(ready) for _ in range(k)]
        else:
            ordered = list(ready)
            self.rng.shuffle(ordered)

        if self.max_quanta_per_tick is not None and self.policy != SchedulerPolicy.STARVATION_CHAOS:
            ordered = ordered[: self.max_quanta_per_tick]
        return ordered

    def step_tick(self, tick: int) -> List[ScheduleEvent]:
        """Run one deterministic scheduler tick across eligible fibers."""
        self._wake_timers(tick)
        order = self._select_run_order()
        ran_this_tick: set[str] = set()
        events: List[ScheduleEvent] = []

        for fid in order:
            fiber = self.fibers[fid]
            if fiber.state != FiberState.READY:
                continue
            ran_this_tick.add(fid)
            fiber.ticks_since_run = 0
            pc_before = fiber.pc
            fiber.state = FiberState.RUNNING
            ctx = ExecutionContext(tick=tick, scheduler=self, fiber=fiber)
            self.handlers[fiber.handler_name](fiber, ctx)
            if fiber.state == FiberState.RUNNING:
                fiber.state = FiberState.READY
            fiber.steps_executed += 1
            ev = ScheduleEvent(
                tick=tick,
                fiber_id=fid,
                node_id=fiber.node_id,
                pc_before=pc_before,
                pc_after=fiber.pc,
                state_after=fiber.state.value,
            )
            events.append(ev)
            self.trace.append(ev)

        # Starvation & deadlock checks
        for fid in sorted(self.fibers.keys()):
            fiber = self.fibers[fid]
            if fid not in ran_this_tick and fiber.state == FiberState.READY:
                fiber.ticks_since_run += 1
                if fiber.ticks_since_run >= self.starvation_threshold:
                    self.starvation_warnings.append((tick, fid, fiber.ticks_since_run))

        cycles = detect_mutex_deadlocks(self.fibers, self.mutexes)
        if cycles:
            self.deadlocks_detected.append((tick, cycles))

        return events

    def snapshot(self) -> Dict[str, object]:
        """Capture deterministic scheduler state for time-travel rewind."""
        return {
            "policy": self.policy,
            "max_quanta_per_tick": self.max_quanta_per_tick,
            "starvation_threshold": self.starvation_threshold,
            "fibers": {fid: f.copy() for fid, f in self.fibers.items()},
            "mutexes": {k: m.copy() for k, m in self.mutexes.items()},
            "semaphores": {k: s.copy() for k, s in self.semaphores.items()},
            "wait_queues": {k: w.copy() for k, w in self.wait_queues.items()},
            "rr_cursor": self.rr_cursor,
            "trace_len": len(self.trace),
            "starvation_len": len(self.starvation_warnings),
            "deadlocks_len": len(self.deadlocks_detected),
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore scheduler state from a captured snapshot."""
        self.policy = snap["policy"]  # type: ignore[assignment]
        self.max_quanta_per_tick = snap["max_quanta_per_tick"]  # type: ignore[assignment]
        self.starvation_threshold = int(snap["starvation_threshold"])  # type: ignore[arg-type]
        self.fibers = {fid: f.copy() for fid, f in snap["fibers"].items()}  # type: ignore[union-attr]
        self.mutexes = {k: m.copy() for k, m in snap["mutexes"].items()}  # type: ignore[union-attr]
        self.semaphores = {k: s.copy() for k, s in snap["semaphores"].items()}  # type: ignore[union-attr]
        self.wait_queues = {k: w.copy() for k, w in snap["wait_queues"].items()}  # type: ignore[union-attr]
        self.rr_cursor = int(snap["rr_cursor"])  # type: ignore[arg-type]
        self.trace = self.trace[: int(snap["trace_len"])]  # type: ignore[arg-type]
        self.starvation_warnings = self.starvation_warnings[: int(snap["starvation_len"])]  # type: ignore[arg-type]
        self.deadlocks_detected = self.deadlocks_detected[: int(snap["deadlocks_len"])]  # type: ignore[arg-type]
