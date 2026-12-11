"""Composable fault-injection rules for partitions, asymmetric links, crashes, and clock skew."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Set, Tuple


class FaultRule(ABC):
    """Base interface for declarative fault-injection actions."""

    name: str = "FaultRule"

    @abstractmethod
    def apply(self, world: Any, tick: int) -> str:
        """Apply fault mutation to the simulation world and return description."""


@dataclass(frozen=True)
class LinkCutRule(FaultRule):
    """Sever a bidirectional virtual link between two nodes."""

    src: str
    dst: str
    bidirectional: bool = True

    def apply(self, world: Any, tick: int) -> str:
        """Disable link(s) and recompute routing tables."""
        world.router.cut_link(self.src, self.dst, bidirectional=self.bidirectional)
        world.router.recompute_routes(tick)
        return f"CUT {self.src}<->{self.dst}" if self.bidirectional else f"CUT {self.src}->{self.dst}"


@dataclass(frozen=True)
class LinkHealRule(FaultRule):
    """Restore a previously cut virtual link."""

    src: str
    dst: str
    bidirectional: bool = True

    def apply(self, world: Any, tick: int) -> str:
        """Re-enable link(s) and recompute routing tables."""
        world.router.heal_link(self.src, self.dst, bidirectional=self.bidirectional)
        world.router.recompute_routes(tick)
        return f"HEAL {self.src}<->{self.dst}" if self.bidirectional else f"HEAL {self.src}->{self.dst}"


@dataclass(frozen=True)
class AsymmetricCutRule(FaultRule):
    """Create an asymmetric link fault: src->dst degrades or drops while reverse stays up."""

    src: str
    dst: str
    drop_prob: float = 1.0
    extra_latency: int = 0

    def apply(self, world: Any, tick: int) -> str:
        """Apply one-way degradation or packet blackhole on src->dst."""
        link = world.router.topology.links.get((self.src, self.dst))
        if link is None:
            return f"ASYM_NOOP {self.src}->{self.dst}"
        if self.drop_prob >= 1.0:
            link.profile.enabled = False
            world.router.recompute_routes(tick)
        else:
            link.profile.drop_prob = self.drop_prob
            link.profile.base_latency += self.extra_latency
        return f"ASYM {self.src}->{self.dst} drop={self.drop_prob} +lat={self.extra_latency}"


@dataclass(frozen=True)
class PartitionIslandRule(FaultRule):
    """Isolate group_a from group_b or heal all partitions."""

    group_a: Set[str] = field(default_factory=set)
    group_b: Set[str] = field(default_factory=set)
    heal: bool = False

    def apply(self, world: Any, tick: int) -> str:
        """Partition group_a from group_b or restore full connectivity."""
        if self.heal:
            world.router.heal_all_links()
            world.router.recompute_routes(tick)
            return "PARTITION_HEAL_ALL"
        world.router.partition_groups(self.group_a, self.group_b)
        world.router.recompute_routes(tick)
        return f"PARTITION {sorted(self.group_a)} | {sorted(self.group_b)}"


@dataclass(frozen=True)
class NodeCrashRule(FaultRule):
    """Simulate sudden power-off / SIGKILL of a virtual node."""

    node_id: str

    def apply(self, world: Any, tick: int) -> str:
        """Bring down virtual NIC and crash node fibers."""
        world.router.set_node_up(self.node_id, False)
        world.scheduler.crash_node(self.node_id)
        return f"CRASH {self.node_id}"


@dataclass(frozen=True)
class NodeRecoverRule(FaultRule):
    """Recover a crashed node back to healthy running state."""

    node_id: str
    reset_pc: bool = False

    def apply(self, world: Any, tick: int) -> str:
        """Restore node NIC and reboot crashed fibers."""
        world.router.set_node_up(self.node_id, True)
        world.scheduler.reboot_node(self.node_id, reset_pc=self.reset_pc)
        return f"RECOVER {self.node_id}"


@dataclass(frozen=True)
class NodePauseRule(FaultRule):
    """Simulate a VM/GC pause (SIGSTOP + frozen wall clock)."""

    node_id: str
    resume: bool = False

    def apply(self, world: Any, tick: int) -> str:
        """Pause or resume node fibers and wall clock."""
        if self.resume:
            world.scheduler.resume_node(self.node_id)
            world.clocks.skew_models[self.node_id].unfreeze(world.clocks.true_ms)
            return f"RESUME {self.node_id}"
        world.scheduler.pause_node(self.node_id)
        world.clocks.skew_models[self.node_id].freeze(world.clocks.true_ms)
        return f"PAUSE {self.node_id}"


@dataclass(frozen=True)
class ClockJumpRule(FaultRule):
    """Inject a forward or backward NTP/wall-clock jump on a virtual node."""

    node_id: str
    delta_ms: int

    def apply(self, world: Any, tick: int) -> str:
        """Shift local wall clock by delta_ms."""
        world.clocks.inject_jump(self.node_id, self.delta_ms)
        return f"CLOCK_JUMP {self.node_id} {self.delta_ms:+d}ms"


@dataclass(frozen=True)
class PacketCorruptionRule(FaultRule):
    """Enable or adjust wire byte-corruption and packet duplication on a link."""

    src: str
    dst: str
    corrupt_prob: float = 0.25
    duplicate_prob: float = 0.25
    reorder_prob: float = 0.25

    def apply(self, world: Any, tick: int) -> str:
        """Mutate target VirtualLink corruption/duplication/reorder rates."""
        link = world.router.topology.links.get((self.src, self.dst))
        if link is None:
            return f"CORRUPT_NOOP {self.src}->{self.dst}"
        link.profile.corrupt_prob = self.corrupt_prob
        link.profile.duplicate_prob = self.duplicate_prob
        link.profile.reorder_prob = self.reorder_prob
        return (
            f"CHAOS_LINK {self.src}->{self.dst} "
            f"corrupt={self.corrupt_prob} dup={self.duplicate_prob} reorder={self.reorder_prob}"
        )


@dataclass(frozen=True)
class DNSPoisonRule(FaultRule):
    """Poison or flush a requester node's virtual DNS cache."""

    requester: str
    hostname: str
    target_node: str = ""
    target_ip: str = ""
    ttl_ticks: int = 10
    flush: bool = False

    def apply(self, world: Any, tick: int) -> str:
        """Inject poisoned DNS record or flush stale cache."""
        if self.flush:
            world.router.dns.flush_cache(self.requester)
            return f"DNS_FLUSH {self.requester}"
        world.router.dns.inject_poison(
            requester=self.requester,
            hostname=self.hostname,
            target_node=self.target_node,
            target_ip=self.target_ip,
            ttl_ticks=self.ttl_ticks,
            tick=tick,
        )
        return f"DNS_POISON {self.requester}:{self.hostname}->{self.target_node}"


@dataclass(frozen=True)
class ThrottleLinkRule(FaultRule):
    """Constrain link bandwidth and MTU to induce queuing and fragmentation."""

    src: str
    dst: str
    bandwidth_bytes_per_tick: int = 128
    mtu_bytes: int = 128

    def apply(self, world: Any, tick: int) -> str:
        """Update link bandwidth and MTU."""
        link = world.router.topology.links.get((self.src, self.dst))
        if link is None:
            return f"THROTTLE_NOOP {self.src}->{self.dst}"
        link.profile.bandwidth_bytes_per_tick = self.bandwidth_bytes_per_tick
        link.profile.mtu_bytes = self.mtu_bytes
        return f"THROTTLE {self.src}->{self.dst} bw={self.bandwidth_bytes_per_tick} mtu={self.mtu_bytes}"
