"""Fault-injection orchestrator with scheduled campaigns, chaos monkeys, and ledger."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from chaos_sim.faults.rules import (
    ClockJumpRule,
    FaultRule,
    LinkCutRule,
    LinkHealRule,
    NodeCrashRule,
    NodeRecoverRule,
    PartitionIslandRule,
)
from chaos_sim.rng import DeterministicRNG


@dataclass(frozen=True)
class FaultEvent:
    """Recorded execution of an injected fault at a given tick."""

    tick: int
    source: str
    description: str


@dataclass
class FaultCampaign:
    """Declarative schedule mapping ticks and conditions to FaultRules."""

    scheduled: Dict[int, List[FaultRule]] = field(default_factory=lambda: defaultdict(list))
    conditional: List[Tuple[str, Callable[[Any, int], bool], FaultRule, bool]] = field(default_factory=list)
    fired_conditional: set[str] = field(default_factory=set)

    def at_tick(self, tick: int, rule: FaultRule) -> "FaultCampaign":
        """Schedule a FaultRule at an exact simulation tick."""
        self.scheduled[tick].append(rule)
        return self

    def when(
        self,
        tag: str,
        predicate: Callable[[Any, int], bool],
        rule: FaultRule,
        once: bool = True,
    ) -> "FaultCampaign":
        """Register an invariant- or state-triggered fault rule."""
        self.conditional.append((tag, predicate, rule, once))
        return self

    def copy(self) -> "FaultCampaign":
        """Create a mutable copy of scheduled rules for timeline branching."""
        new_sched: Dict[int, List[FaultRule]] = defaultdict(list)
        for t, rules in self.scheduled.items():
            new_sched[t] = list(rules)
        return FaultCampaign(
            scheduled=new_sched,
            conditional=list(self.conditional),
            fired_conditional=set(self.fired_conditional),
        )


@dataclass
class ChaosMonkeyConfig:
    """Probabilistic background chaos configuration driven by DeterministicRNG."""

    enabled: bool = False
    partition_prob: float = 0.0
    heal_prob: float = 0.25
    crash_prob: float = 0.0
    recover_prob: float = 0.35
    clock_jump_prob: float = 0.0
    max_clock_jump_ms: int = 250


class FaultEngine:
    """Executes deterministic scheduled, conditional, and stochastic fault injections."""

    def __init__(
        self,
        rng: DeterministicRNG,
        campaign: Optional[FaultCampaign] = None,
        monkey: Optional[ChaosMonkeyConfig] = None,
    ) -> None:
        """Initialize fault engine with RNG, campaign schedule, and optional chaos monkey."""
        self.rng = rng
        self.campaign = campaign or FaultCampaign()
        self.monkey = monkey or ChaosMonkeyConfig()
        self.ledger: List[FaultEvent] = []

    def step_tick(self, world: Any, tick: int) -> List[FaultEvent]:
        """Inject all scheduled, conditional, and stochastic faults for tick."""
        events: List[FaultEvent] = []

        for rule in self.campaign.scheduled.get(tick, []):
            desc = rule.apply(world, tick)
            ev = FaultEvent(tick=tick, source="SCHEDULE", description=desc)
            events.append(ev)
            self.ledger.append(ev)

        for tag, pred, rule, once in self.campaign.conditional:
            if once and tag in self.campaign.fired_conditional:
                continue
            if pred(world, tick):
                self.campaign.fired_conditional.add(tag)
                desc = rule.apply(world, tick)
                ev = FaultEvent(tick=tick, source=f"COND:{tag}", description=desc)
                events.append(ev)
                self.ledger.append(ev)

        if self.monkey.enabled:
            events.extend(self._run_chaos_monkey(world, tick))

        return events

    def _run_chaos_monkey(self, world: Any, tick: int) -> List[FaultEvent]:
        """Apply deterministic random link/node/clock faults."""
        emitted: List[FaultEvent] = []
        nodes = sorted(world.router.topology.nodes)
        if len(nodes) >= 2 and self.rng.bernoulli(self.monkey.partition_prob):
            split_idx = self.rng.randint(1, len(nodes) - 1)
            shuffled = list(nodes)
            self.rng.shuffle(shuffled)
            ga = set(shuffled[:split_idx])
            gb = set(shuffled[split_idx:])
            desc = PartitionIslandRule(group_a=ga, group_b=gb).apply(world, tick)
            ev = FaultEvent(tick=tick, source="MONKEY", description=desc)
            emitted.append(ev)
            self.ledger.append(ev)

        disabled_links = [
            k for k, lk in sorted(world.router.topology.links.items()) if not lk.profile.enabled
        ]
        if disabled_links and self.rng.bernoulli(self.monkey.heal_prob):
            src, dst = self.rng.choice(disabled_links)
            desc = LinkHealRule(src=src, dst=dst, bidirectional=True).apply(world, tick)
            ev = FaultEvent(tick=tick, source="MONKEY", description=desc)
            emitted.append(ev)
            self.ledger.append(ev)

        up_nodes = sorted(world.router.up_nodes)
        down_nodes = sorted(set(nodes) - world.router.up_nodes)

        if len(up_nodes) > 1 and self.rng.bernoulli(self.monkey.crash_prob):
            target = self.rng.choice(up_nodes)
            desc = NodeCrashRule(node_id=target).apply(world, tick)
            ev = FaultEvent(tick=tick, source="MONKEY", description=desc)
            emitted.append(ev)
            self.ledger.append(ev)

        if down_nodes and self.rng.bernoulli(self.monkey.recover_prob):
            target = self.rng.choice(down_nodes)
            desc = NodeRecoverRule(node_id=target).apply(world, tick)
            ev = FaultEvent(tick=tick, source="MONKEY", description=desc)
            emitted.append(ev)
            self.ledger.append(ev)

        if nodes and self.rng.bernoulli(self.monkey.clock_jump_prob):
            target = self.rng.choice(nodes)
            delta = self.rng.randint(-self.monkey.max_clock_jump_ms, self.monkey.max_clock_jump_ms)
            if delta != 0:
                desc = ClockJumpRule(node_id=target, delta_ms=delta).apply(world, tick)
                ev = FaultEvent(tick=tick, source="MONKEY", description=desc)
                emitted.append(ev)
                self.ledger.append(ev)

        return emitted

    def snapshot(self) -> Dict[str, object]:
        """Capture fault engine state for time-travel rewind."""
        return {
            "campaign": self.campaign.copy(),
            "ledger_len": len(self.ledger),
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore fault engine state from snapshot."""
        self.campaign = snap["campaign"].copy()  # type: ignore[union-attr]
        self.ledger = self.ledger[: int(snap["ledger_len"])]  # type: ignore[arg-type]
