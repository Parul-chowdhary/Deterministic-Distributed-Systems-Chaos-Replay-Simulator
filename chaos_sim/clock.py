"""Virtual clocks, drift/skew models, Lamport, HLC, and Vector Clocks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple


@dataclass
class LamportClock:
    """Scalar Lamport logical clock for causal event ordering."""

    node_id: str
    counter: int = 0

    def tick(self) -> int:
        """Advance logical clock for a local or send event."""
        self.counter += 1
        return self.counter

    def update(self, remote_counter: int) -> int:
        """Merge remote logical timestamp on message receipt."""
        self.counter = max(self.counter, remote_counter) + 1
        return self.counter

    def stamp(self) -> Tuple[int, str]:
        """Return a total-order tie-broken timestamp (counter, node_id)."""
        return (self.counter, self.node_id)

    def copy(self) -> "LamportClock":
        """Create an independent snapshot copy."""
        return LamportClock(node_id=self.node_id, counter=self.counter)


@dataclass
class VectorClock:
    """Per-node vector clock supporting partial causal ordering and concurrency detection."""

    node_id: str
    versions: Dict[str, int] = field(default_factory=dict)

    def tick(self) -> Dict[str, int]:
        """Increment local component and return a copy of the vector."""
        self.versions[self.node_id] = self.versions.get(self.node_id, 0) + 1
        return dict(self.versions)

    def merge(self, other: Mapping[str, int]) -> Dict[str, int]:
        """Element-wise maximum merge followed by local increment."""
        for key, val in other.items():
            if val > self.versions.get(key, 0):
                self.versions[key] = val
        return self.tick()

    @staticmethod
    def compare(a: Mapping[str, int], b: Mapping[str, int]) -> str:
        """Compare two vectors: 'equal', 'before', 'after', or 'concurrent'."""
        keys = set(a.keys()) | set(b.keys())
        less = any(a.get(k, 0) < b.get(k, 0) for k in keys)
        greater = any(a.get(k, 0) > b.get(k, 0) for k in keys)
        if not less and not greater:
            return "equal"
        if less and not greater:
            return "before"
        if greater and not less:
            return "after"
        return "concurrent"

    def happens_before(self, other: "VectorClock") -> bool:
        """Return True iff self strictly happened before other."""
        return self.compare(self.versions, other.versions) == "before"

    def is_concurrent(self, other: "VectorClock") -> bool:
        """Return True iff self and other are causally incomparable."""
        return self.compare(self.versions, other.versions) == "concurrent"

    def copy(self) -> "VectorClock":
        """Create an independent snapshot copy."""
        return VectorClock(node_id=self.node_id, versions=dict(self.versions))


@dataclass
class HybridLogicalClock:
    """Hybrid Logical Clock (physical_ms, logical_c) bounded by physical drift."""

    node_id: str
    physical_ms: int = 0
    logical: int = 0

    def now(self, wall_ms: int) -> Tuple[int, int, str]:
        """Generate an HLC timestamp for a local or outgoing event."""
        prev_pt = self.physical_ms
        self.physical_ms = max(prev_pt, wall_ms)
        if self.physical_ms == prev_pt:
            self.logical += 1
        else:
            self.logical = 0
        return (self.physical_ms, self.logical, self.node_id)

    def receive(self, wall_ms: int, remote_pt: int, remote_logical: int) -> Tuple[int, int, str]:
        """Update HLC upon receiving a message carrying remote HLC state."""
        prev_pt = self.physical_ms
        self.physical_ms = max(prev_pt, remote_pt, wall_ms)
        if self.physical_ms == prev_pt == remote_pt:
            self.logical = max(self.logical, remote_logical) + 1
        elif self.physical_ms == prev_pt:
            self.logical += 1
        elif self.physical_ms == remote_pt:
            self.logical = remote_logical + 1
        else:
            self.logical = 0
        return (self.physical_ms, self.logical, self.node_id)

    def copy(self) -> "HybridLogicalClock":
        """Create an independent snapshot copy."""
        return HybridLogicalClock(
            node_id=self.node_id,
            physical_ms=self.physical_ms,
            logical=self.logical,
        )


@dataclass
class ClockSkewModel:
    """Physical clock model with offset, ppm drift, step jumps, and freezes."""

    node_id: str
    offset_ms: int = 0
    drift_ppm: int = 0
    frozen: bool = False
    frozen_at_ms: int = 0
    jump_history: List[Tuple[int, int]] = field(default_factory=list)

    def read_wall_ms(self, true_sim_ms: int) -> int:
        """Compute node-perceived wall-clock milliseconds given true simulator time."""
        if self.frozen:
            return self.frozen_at_ms
        drift_delta = (true_sim_ms * self.drift_ppm) // 1_000_000
        return true_sim_ms + self.offset_ms + drift_delta

    def apply_jump(self, true_sim_ms: int, delta_ms: int) -> None:
        """Inject a sudden forward or backward NTP/VM clock step."""
        self.offset_ms += delta_ms
        self.jump_history.append((true_sim_ms, delta_ms))

    def freeze(self, true_sim_ms: int) -> None:
        """Freeze wall clock progression (simulating VM pause / GC stall)."""
        if not self.frozen:
            self.frozen_at_ms = self.read_wall_ms(true_sim_ms)
            self.frozen = True

    def unfreeze(self, true_sim_ms: int) -> None:
        """Resume wall clock progression after a pause."""
        if self.frozen:
            self.frozen = False

    def copy(self) -> "ClockSkewModel":
        """Create an independent snapshot copy."""
        return ClockSkewModel(
            node_id=self.node_id,
            offset_ms=self.offset_ms,
            drift_ppm=self.drift_ppm,
            frozen=self.frozen,
            frozen_at_ms=self.frozen_at_ms,
            jump_history=list(self.jump_history),
        )


class ClockCluster:
    """Coordinates true virtual simulation time alongside per-node skewed/logical clocks."""

    def __init__(self, tick_ms: int = 10) -> None:
        """Initialize virtual cluster time with configurable milliseconds per tick."""
        self.tick = 0
        self.tick_ms = tick_ms
        self.skew_models: Dict[str, ClockSkewModel] = {}
        self.lamport: Dict[str, LamportClock] = {}
        self.vector: Dict[str, VectorClock] = {}
        self.hlc: Dict[str, HybridLogicalClock] = {}

    @property
    def true_ms(self) -> int:
        """Return true global virtual time in milliseconds."""
        return self.tick * self.tick_ms

    def register_node(self, node_id: str, offset_ms: int = 0, drift_ppm: int = 0) -> None:
        """Register clock models for a virtual node."""
        self.skew_models[node_id] = ClockSkewModel(
            node_id=node_id, offset_ms=offset_ms, drift_ppm=drift_ppm
        )
        self.lamport[node_id] = LamportClock(node_id=node_id)
        self.vector[node_id] = VectorClock(node_id=node_id)
        self.hlc[node_id] = HybridLogicalClock(node_id=node_id)

    def advance(self, ticks: int = 1) -> int:
        """Advance global virtual simulation time."""
        self.tick += ticks
        return self.tick

    def wall_ms(self, node_id: str) -> int:
        """Return node's local skewed wall clock time in milliseconds."""
        return self.skew_models[node_id].read_wall_ms(self.true_ms)

    def max_skew_ms(self) -> int:
        """Measure maximum wall-clock divergence across all registered nodes."""
        if len(self.skew_models) < 2:
            return 0
        readings = [self.wall_ms(nid) for nid in self.skew_models]
        return max(readings) - min(readings)

    def inject_jump(self, node_id: str, delta_ms: int) -> None:
        """Apply a clock jump fault on a specific node."""
        self.skew_models[node_id].apply_jump(self.true_ms, delta_ms)

    def snapshot(self) -> Dict[str, object]:
        """Capture deterministic snapshot of all cluster clocks."""
        return {
            "tick": self.tick,
            "tick_ms": self.tick_ms,
            "skew": {k: v.copy() for k, v in self.skew_models.items()},
            "lamport": {k: v.copy() for k, v in self.lamport.items()},
            "vector": {k: v.copy() for k, v in self.vector.items()},
            "hlc": {k: v.copy() for k, v in self.hlc.items()},
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore cluster clocks from a captured snapshot."""
        self.tick = int(snap["tick"])  # type: ignore[arg-type]
        self.tick_ms = int(snap["tick_ms"])  # type: ignore[arg-type]
        self.skew_models = {k: v.copy() for k, v in snap["skew"].items()}  # type: ignore[union-attr]
        self.lamport = {k: v.copy() for k, v in snap["lamport"].items()}  # type: ignore[union-attr]
        self.vector = {k: v.copy() for k, v in snap["vector"].items()}  # type: ignore[union-attr]
        self.hlc = {k: v.copy() for k, v in snap["hlc"].items()}  # type: ignore[union-attr]
