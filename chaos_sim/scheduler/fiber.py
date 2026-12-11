"""Snapshotable cooperative fibers, mutexes, semaphores, wait queues, and deadlock detector."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


class FiberState(str, Enum):
    """Lifecycle states of a simulated deterministic thread/fiber."""

    READY = "READY"
    RUNNING = "RUNNING"
    BLOCKED_MUTEX = "BLOCKED_MUTEX"
    BLOCKED_SEM = "BLOCKED_SEM"
    BLOCKED_WAITQ = "BLOCKED_WAITQ"
    SLEEPING = "SLEEPING"
    PAUSED = "PAUSED"
    CRASHED = "CRASHED"
    COMPLETED = "COMPLETED"


@dataclass
class Fiber:
    """Explicitly snapshotable cooperative thread with program counter and local state."""

    fiber_id: str
    node_id: str
    handler_name: str
    priority: int = 0
    pc: int = 0
    state: FiberState = FiberState.READY
    wake_tick: int = 0
    blocked_on: Optional[str] = None
    held_locks: List[str] = field(default_factory=list)
    locals: Dict[str, Any] = field(default_factory=dict)
    steps_executed: int = 0
    ticks_since_run: int = 0

    def is_runnable(self, tick: int) -> bool:
        """Return True when the fiber is eligible for scheduling at tick."""
        if self.state == FiberState.READY:
            return True
        if self.state == FiberState.SLEEPING and tick >= self.wake_tick:
            return True
        return False

    def copy(self) -> "Fiber":
        """Capture an exact independent copy of fiber execution state."""
        return Fiber(
            fiber_id=self.fiber_id,
            node_id=self.node_id,
            handler_name=self.handler_name,
            priority=self.priority,
            pc=self.pc,
            state=self.state,
            wake_tick=self.wake_tick,
            blocked_on=self.blocked_on,
            held_locks=list(self.held_locks),
            locals=copy.deepcopy(self.locals),
            steps_executed=self.steps_executed,
            ticks_since_run=self.ticks_since_run,
        )


@dataclass
class Mutex:
    """Deterministic virtual mutex with FIFO waiter queue and ownership tracking."""

    name: str
    owner: Optional[str] = None
    waiters: List[str] = field(default_factory=list)
    acquisitions: int = 0
    contentions: int = 0

    def try_acquire(self, fiber: Fiber) -> bool:
        """Acquire mutex immediately if free, else block fiber in waiter queue."""
        if self.owner is None or self.owner == fiber.fiber_id:
            if self.owner is None:
                self.owner = fiber.fiber_id
                fiber.held_locks.append(self.name)
            self.acquisitions += 1
            return True
        if fiber.fiber_id not in self.waiters:
            self.waiters.append(fiber.fiber_id)
        fiber.state = FiberState.BLOCKED_MUTEX
        fiber.blocked_on = self.name
        self.contentions += 1
        return False

    def release(self, fiber: Fiber, fibers: Dict[str, Fiber]) -> Optional[str]:
        """Release mutex and wake the next non-crashed waiter."""
        if self.owner != fiber.fiber_id:
            return None
        self.owner = None
        if self.name in fiber.held_locks:
            fiber.held_locks.remove(self.name)
        while self.waiters:
            nxt_id = self.waiters.pop(0)
            nxt = fibers.get(nxt_id)
            if nxt is not None and nxt.state != FiberState.CRASHED:
                self.owner = nxt_id
                nxt.held_locks.append(self.name)
                nxt.blocked_on = None
                nxt.state = FiberState.READY
                self.acquisitions += 1
                return nxt_id
        return None

    def copy(self) -> "Mutex":
        """Capture independent snapshot copy."""
        return Mutex(
            name=self.name,
            owner=self.owner,
            waiters=list(self.waiters),
            acquisitions=self.acquisitions,
            contentions=self.contentions,
        )


@dataclass
class Semaphore:
    """Counting semaphore for bounded concurrency inside virtual nodes."""

    name: str
    permits: int
    waiters: List[str] = field(default_factory=list)
    holders: Dict[str, int] = field(default_factory=dict)

    def acquire(self, fiber: Fiber) -> bool:
        """Consume a permit if available, else block fiber."""
        if self.permits > 0:
            self.permits -= 1
            self.holders[fiber.fiber_id] = self.holders.get(fiber.fiber_id, 0) + 1
            return True
        if fiber.fiber_id not in self.waiters:
            self.waiters.append(fiber.fiber_id)
        fiber.state = FiberState.BLOCKED_SEM
        fiber.blocked_on = self.name
        return False

    def release(self, fibers: Dict[str, Fiber], releaser_id: Optional[str] = None) -> Optional[str]:
        """Return a permit and wake one waiting fiber if present."""
        if releaser_id and self.holders.get(releaser_id, 0) > 0:
            self.holders[releaser_id] -= 1
            if self.holders[releaser_id] == 0:
                del self.holders[releaser_id]
        self.permits += 1
        while self.waiters:
            nxt_id = self.waiters.pop(0)
            nxt = fibers.get(nxt_id)
            if nxt is not None and nxt.state != FiberState.CRASHED:
                self.permits -= 1
                self.holders[nxt_id] = self.holders.get(nxt_id, 0) + 1
                nxt.blocked_on = None
                nxt.state = FiberState.READY
                return nxt_id
        return None

    def copy(self) -> "Semaphore":
        """Capture independent snapshot copy."""
        return Semaphore(
            name=self.name,
            permits=self.permits,
            waiters=list(self.waiters),
            holders=dict(self.holders),
        )


@dataclass
class WaitQueue:
    """Condition-variable style deterministic wait queue."""

    name: str
    waiters: List[str] = field(default_factory=list)

    def wait(self, fiber: Fiber) -> None:
        """Park fiber until notified."""
        if fiber.fiber_id not in self.waiters:
            self.waiters.append(fiber.fiber_id)
        fiber.state = FiberState.BLOCKED_WAITQ
        fiber.blocked_on = self.name

    def notify_one(self, fibers: Dict[str, Fiber]) -> Optional[str]:
        """Wake the oldest waiting fiber."""
        while self.waiters:
            fid = self.waiters.pop(0)
            f = fibers.get(fid)
            if f is not None and f.state != FiberState.CRASHED:
                f.blocked_on = None
                f.state = FiberState.READY
                return fid
        return None

    def notify_all(self, fibers: Dict[str, Fiber]) -> List[str]:
        """Wake all waiting non-crashed fibers."""
        woken: List[str] = []
        while self.waiters:
            fid = self.waiters.pop(0)
            f = fibers.get(fid)
            if f is not None and f.state != FiberState.CRASHED:
                f.blocked_on = None
                f.state = FiberState.READY
                woken.append(fid)
        return woken

    def copy(self) -> "WaitQueue":
        """Capture independent snapshot copy."""
        return WaitQueue(name=self.name, waiters=list(self.waiters))


def detect_mutex_deadlocks(fibers: Dict[str, Fiber], mutexes: Dict[str, Mutex]) -> List[List[str]]:
    """Detect cycles in the fiber wait-for graph across held mutexes."""
    wait_for: Dict[str, str] = {}
    for fid, fiber in fibers.items():
        if fiber.state == FiberState.BLOCKED_MUTEX and fiber.blocked_on:
            mtx = mutexes.get(fiber.blocked_on)
            if mtx and mtx.owner and mtx.owner != fid:
                wait_for[fid] = mtx.owner

    cycles: List[List[str]] = []
    visited: Set[str] = set()
    for start in sorted(wait_for.keys()):
        if start in visited:
            continue
        path: List[str] = []
        index_in_path: Dict[str, int] = {}
        curr: Optional[str] = start
        while curr is not None and curr not in visited:
            if curr in index_in_path:
                cycles.append(path[index_in_path[curr] :] + [curr])
                break
            index_in_path[curr] = len(path)
            path.append(curr)
            curr = wait_for.get(curr)
        visited.update(path)
    return cycles


FiberStepFn = Callable[[Fiber, "ExecutionContext"], None]


@dataclass
class ExecutionContext:
    """Runtime execution handle exposed to cooperative fibers during a step."""

    tick: int
    scheduler: Any
    fiber: Fiber

    def sleep(self, ticks: int) -> None:
        """Suspend current fiber for at least `ticks` virtual ticks."""
        self.fiber.wake_tick = self.tick + max(1, ticks)
        self.fiber.state = FiberState.SLEEPING

    def yield_turn(self) -> None:
        """Yield back to the scheduler keeping READY state."""
        self.fiber.state = FiberState.READY

    def complete(self) -> None:
        """Mark fiber execution as completed."""
        self.fiber.state = FiberState.COMPLETED
