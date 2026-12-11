"""Virtual link physics: asymmetric latency, jitter, burst loss, bandwidth, corruption."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from chaos_sim.network.packet import Packet
from chaos_sim.rng import DeterministicRNG


@dataclass
class GilbertElliottChannel:
    """Two-state Markov burst-loss channel model (GOOD/BAD states)."""

    p_good_to_bad: float = 0.0
    p_bad_to_good: float = 0.5
    loss_in_good: float = 0.0
    loss_in_bad: float = 0.75
    in_bad_state: bool = False

    def step_and_should_drop(self, rng: DeterministicRNG) -> bool:
        """Transition channel Markov state and return True if the packet drops."""
        if self.in_bad_state:
            if rng.bernoulli(self.p_bad_to_good):
                self.in_bad_state = False
        else:
            if rng.bernoulli(self.p_good_to_bad):
                self.in_bad_state = True
        loss_p = self.loss_in_bad if self.in_bad_state else self.loss_in_good
        return rng.bernoulli(loss_p)

    def copy(self) -> "GilbertElliottChannel":
        """Create an independent snapshot copy."""
        return GilbertElliottChannel(
            p_good_to_bad=self.p_good_to_bad,
            p_bad_to_good=self.p_bad_to_good,
            loss_in_good=self.loss_in_good,
            loss_in_bad=self.loss_in_bad,
            in_bad_state=self.in_bad_state,
        )


@dataclass
class LinkProfile:
    """Directional physical & policy parameters for a virtual network link."""

    base_latency: int = 1
    jitter_max: int = 2
    pareto_tail_prob: float = 0.05
    drop_prob: float = 0.0
    duplicate_prob: float = 0.0
    corrupt_prob: float = 0.0
    reorder_prob: float = 0.0
    bandwidth_bytes_per_tick: int = 4096
    mtu_bytes: int = 1500
    enabled: bool = True
    cost: float = 1.0
    blocked_kinds: Set[str] = field(default_factory=set)

    def copy(self) -> "LinkProfile":
        """Create an independent copy of this profile."""
        return LinkProfile(
            base_latency=self.base_latency,
            jitter_max=self.jitter_max,
            pareto_tail_prob=self.pareto_tail_prob,
            drop_prob=self.drop_prob,
            duplicate_prob=self.duplicate_prob,
            corrupt_prob=self.corrupt_prob,
            reorder_prob=self.reorder_prob,
            bandwidth_bytes_per_tick=self.bandwidth_bytes_per_tick,
            mtu_bytes=self.mtu_bytes,
            enabled=self.enabled,
            cost=self.cost,
            blocked_kinds=set(self.blocked_kinds),
        )


@dataclass
class LinkStats:
    """Per-link transmission and fault telemetry."""

    sent: int = 0
    dropped_cut: int = 0
    dropped_acl: int = 0
    dropped_loss: int = 0
    dropped_queue: int = 0
    duplicated: int = 0
    corrupted: int = 0
    reordered: int = 0
    bytes_forwarded: int = 0

    def copy(self) -> "LinkStats":
        """Create an independent snapshot copy."""
        return LinkStats(
            sent=self.sent,
            dropped_cut=self.dropped_cut,
            dropped_acl=self.dropped_acl,
            dropped_loss=self.dropped_loss,
            dropped_queue=self.dropped_queue,
            duplicated=self.duplicated,
            corrupted=self.corrupted,
            reordered=self.reordered,
            bytes_forwarded=self.bytes_forwarded,
        )


@dataclass
class LinkTransmitResult:
    """Result of transmitting a packet across a single virtual hop."""

    packets: List[Packet]
    reason: str


class VirtualLink:
    """Simulates a directional virtual physical link with queuing and fault models."""

    def __init__(
        self,
        src: str,
        dst: str,
        profile: Optional[LinkProfile] = None,
        burst_channel: Optional[GilbertElliottChannel] = None,
        max_queue_bytes: int = 65536,
    ) -> None:
        """Initialize directional link src -> dst."""
        self.src = src
        self.dst = dst
        self.profile = profile or LinkProfile()
        self.burst_channel = burst_channel or GilbertElliottChannel()
        self.max_queue_bytes = max_queue_bytes
        self.tokens_bytes = self.profile.bandwidth_bytes_per_tick * 2
        self.backlog_bytes = 0
        self.last_refill_tick = -1
        self.stats = LinkStats()

    def _refill_tokens(self, tick: int) -> None:
        """Refill token bucket and drain backlog as virtual ticks advance."""
        if tick <= self.last_refill_tick:
            return
        elapsed = tick - max(0, self.last_refill_tick)
        if self.last_refill_tick < 0:
            elapsed = 1
        cap = self.profile.bandwidth_bytes_per_tick * 4
        self.tokens_bytes = min(cap, self.tokens_bytes + elapsed * self.profile.bandwidth_bytes_per_tick)
        drained = elapsed * self.profile.bandwidth_bytes_per_tick
        self.backlog_bytes = max(0, self.backlog_bytes - drained)
        self.last_refill_tick = tick

    def _compute_delay(self, pkt: Packet, rng: DeterministicRNG) -> Tuple[int, bool]:
        """Compute virtual transit ticks including congestion, jitter, and reordering."""
        delay = max(1, self.profile.base_latency)
        if self.profile.jitter_max > 0:
            delay += rng.randint(0, self.profile.jitter_max)
        if rng.bernoulli(self.profile.pareto_tail_prob):
            delay += int(rng.pareto_latency(scale=1.5, alpha=1.8, cap=12.0))
        if self.backlog_bytes > self.profile.bandwidth_bytes_per_tick:
            congestion_ticks = self.backlog_bytes // max(1, self.profile.bandwidth_bytes_per_tick)
            delay += congestion_ticks
        reordered = False
        if rng.bernoulli(self.profile.reorder_prob):
            # Either sprint ahead or lag behind to induce packet reordering.
            if delay > 1 and rng.bernoulli(0.5):
                delay = max(1, delay - 1)
            else:
                delay += rng.randint(2, 4)
            reordered = True
        return delay, reordered

    def transmit(self, pkt: Packet, tick: int, rng: DeterministicRNG) -> LinkTransmitResult:
        """Attempt to forward a packet across this link at the given tick."""
        self._refill_tokens(tick)
        self.stats.sent += 1

        if not self.profile.enabled:
            self.stats.dropped_cut += 1
            return LinkTransmitResult(packets=[], reason="LINK_CUT")

        if pkt.kind in self.profile.blocked_kinds:
            self.stats.dropped_acl += 1
            return LinkTransmitResult(packets=[], reason=f"ACL_BLOCK:{pkt.kind}")

        if self.backlog_bytes + pkt.size_bytes > self.max_queue_bytes:
            self.stats.dropped_queue += 1
            return LinkTransmitResult(packets=[], reason="QUEUE_OVERFLOW")

        if rng.bernoulli(self.profile.drop_prob) or self.burst_channel.step_and_should_drop(rng):
            self.stats.dropped_loss += 1
            return LinkTransmitResult(packets=[], reason="PACKET_LOSS")

        # Update token bucket / queuing backlog
        if self.tokens_bytes >= pkt.size_bytes:
            self.tokens_bytes -= pkt.size_bytes
        else:
            deficit = pkt.size_bytes - self.tokens_bytes
            self.tokens_bytes = 0
            self.backlog_bytes += deficit

        delay, reordered = self._compute_delay(pkt, rng)
        if reordered:
            self.stats.reordered += 1

        # MTU fragmentation happens before wire corruption/duplication.
        frags = pkt.fragment(self.profile.mtu_bytes, frag_id=rng.randint(1, 65000))
        emitted: List[Packet] = []

        for idx, frag in enumerate(frags):
            frag.deliver_tick = tick + delay + (idx if len(frags) > 1 and reordered else 0)
            frag.trace_hops.append(f"{self.src}->{self.dst}@{frag.deliver_tick}")

            if rng.bernoulli(self.profile.corrupt_prob):
                frag.corrupt_byte(offset=rng.randint(0, max(0, len(frag.raw_bytes) - 1)), mask=0x5A)
                self.stats.corrupted += 1

            emitted.append(frag)
            self.stats.bytes_forwarded += frag.size_bytes

            if rng.bernoulli(self.profile.duplicate_prob):
                dup = frag.clone(f"{frag.packet_id}~dup{rng.hex_id(4)}", duplicate_flag=True)
                dup.deliver_tick = frag.deliver_tick + rng.randint(0, 2)
                dup.trace_hops.append(f"DUP@{dup.deliver_tick}")
                emitted.append(dup)
                self.stats.duplicated += 1

        return LinkTransmitResult(packets=emitted, reason="FORWARDED")

    def snapshot(self) -> Dict[str, object]:
        """Capture deterministic state snapshot of the link."""
        return {
            "src": self.src,
            "dst": self.dst,
            "profile": self.profile.copy(),
            "burst": self.burst_channel.copy(),
            "max_queue_bytes": self.max_queue_bytes,
            "tokens_bytes": self.tokens_bytes,
            "backlog_bytes": self.backlog_bytes,
            "last_refill_tick": self.last_refill_tick,
            "stats": self.stats.copy(),
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore link state from snapshot."""
        self.profile = snap["profile"].copy()  # type: ignore[union-attr]
        self.burst_channel = snap["burst"].copy()  # type: ignore[union-attr]
        self.max_queue_bytes = int(snap["max_queue_bytes"])  # type: ignore[arg-type]
        self.tokens_bytes = int(snap["tokens_bytes"])  # type: ignore[arg-type]
        self.backlog_bytes = int(snap["backlog_bytes"])  # type: ignore[arg-type]
        self.last_refill_tick = int(snap["last_refill_tick"])  # type: ignore[arg-type]
        self.stats = snap["stats"].copy()  # type: ignore[union-attr]
