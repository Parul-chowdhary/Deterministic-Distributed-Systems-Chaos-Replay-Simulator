"""Scenario runner, multi-seed chaos fuzzer, and interactive CLI time-travel debugger."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from chaos_sim.faults.engine import ChaosMonkeyConfig, FaultCampaign
from chaos_sim.faults.rules import LinkCutRule, LinkHealRule, NodeCrashRule, NodeRecoverRule, PartitionIslandRule
from chaos_sim.network.link import LinkProfile
from chaos_sim.network.router import NetworkTopology
from chaos_sim.protocols.gossip import GossipCluster
from chaos_sim.protocols.kv import QuorumKVCluster
from chaos_sim.protocols.raft import RaftCluster
from chaos_sim.scenarios.catalog import SCENARIO_CATALOG, get_preset, list_preset_names
from chaos_sim.scheduler.engine import SchedulerPolicy
from chaos_sim.world import SimulationWorld


@dataclass
class ScenarioReport:
    """Summary metrics and safety assertions produced by running a chaos scenario."""

    name: str
    seed: int
    ticks: int
    workload: str
    delivered_packets: int
    dropped_packets: int
    corrupted_rejected: int
    faults_injected: int
    replay_verified: bool
    safety_passed: bool
    details: Dict[str, Any] = field(default_factory=dict)


def build_default_topology(kind: str, node_count: int = 5, drop_prob: float = 0.05) -> NetworkTopology:
    """Build one of the built-in virtual network topologies."""
    nodes = [f"N{i}" for i in range(node_count)]
    prof = LinkProfile(base_latency=1, jitter_max=2, drop_prob=drop_prob, reorder_prob=0.1)
    if kind == "ring":
        return NetworkTopology.ring(nodes, profile=prof)
    if kind == "star":
        return NetworkTopology.star(nodes[0], nodes[1:], profile=prof)
    if kind == "multi_az":
        mid = max(1, node_count // 2)
        return NetworkTopology.multi_az([nodes[:mid], nodes[mid:]], intra_latency=1, cross_latency=3, cross_drop=drop_prob)
    return NetworkTopology.full_mesh(nodes, profile=prof)


def run_scenario(
    name: str = "default",
    workload: str = "raft",
    topology_kind: str = "mesh",
    node_count: int = 5,
    seed: int = 42,
    ticks: int = 40,
    drop_prob: float = 0.05,
    policy: SchedulerPolicy = SchedulerPolicy.RANDOMIZED,
    campaign: Optional[FaultCampaign] = None,
    monkey: Optional[ChaosMonkeyConfig] = None,
    verify_rewind_tick: Optional[int] = None,
) -> ScenarioReport:
    """Execute a complete chaos scenario and optionally verify deterministic time-travel replay."""
    topo = build_default_topology(topology_kind, node_count=node_count, drop_prob=drop_prob)
    if campaign is None:
        campaign = FaultCampaign()
        if node_count >= 3:
            split = {topo.nodes[0], topo.nodes[1]}
            rest = set(topo.nodes[2:])
            campaign.at_tick(ticks // 4, PartitionIslandRule(group_a=split, group_b=rest))
            campaign.at_tick(ticks // 2, NodeCrashRule(topo.nodes[-1]))
            campaign.at_tick((3 * ticks) // 4, NodeRecoverRule(topo.nodes[-1]))
            campaign.at_tick((3 * ticks) // 4, PartitionIslandRule(heal=True))

    world = SimulationWorld(
        topology=topo,
        seed=seed,
        policy=policy,
        campaign=campaign,
        monkey=monkey,
    )

    safety_passed = True
    details: Dict[str, Any] = {}

    if workload == "raft":
        cluster = RaftCluster(world)

        def _raft_hook(w: SimulationWorld, t: int) -> None:
            if t % 3 == 0:
                cluster.submit_command(f"cmd@{t}")

        world.tick_hooks.append(_raft_hook)
        dbg = world.attach_debugger()
        dbg.run(ticks)
        safety_passed = cluster.check_election_safety() and cluster.check_log_safety()
        details = {
            "leaders": cluster.current_leaders(),
            "committed": len(cluster.committed_history),
        }
    elif workload == "kv":
        kv = QuorumKVCluster(world, write_quorum=max(1, (node_count // 2) + 1), read_quorum=max(1, (node_count // 2) + 1))

        def _kv_hook(w: SimulationWorld, t: int) -> None:
            if t % 4 == 0:
                coord = w.rng.choice(topo.nodes)
                kv.client_put(coord, f"k{t % 3}", f"v{t}", t)
            if t % 6 == 3:
                coord = w.rng.choice(topo.nodes)
                kv.client_get(coord, f"k{t % 3}", t)

        world.tick_hooks.append(_kv_hook)
        dbg = world.attach_debugger()
        dbg.run(ticks)
        details = dict(world.app_state.get("kv_stats", {}))
    else:
        gossip = GossipCluster(world)
        dbg = world.attach_debugger()
        dbg.run(ticks)
        details = {
            "alive_views": {nid: sorted(gossip.alive_view(nid)) for nid in topo.nodes},
        }

    rewind_t = verify_rewind_tick if verify_rewind_tick is not None else max(0, ticks // 3)
    replay_ok = dbg.verify_deterministic_replay(from_tick=rewind_t, until_tick=ticks - 1)

    if workload == "raft":
        safety_passed = cluster.check_election_safety() and cluster.check_log_safety()

    return ScenarioReport(
        name=name,
        seed=seed,
        ticks=ticks,
        workload=workload,
        delivered_packets=world.router.delivered_packets,
        dropped_packets=world.router.dropped_packets,
        corrupted_rejected=world.router.corrupted_rejected,
        faults_injected=len(world.faults.ledger),
        replay_verified=replay_ok,
        safety_passed=safety_passed,
        details=details,
    )


def fuzz_seeds(
    seeds: Sequence[int],
    workload: str = "raft",
    topology_kind: str = "mesh",
    ticks: int = 35,
) -> List[ScenarioReport]:
    """Run deterministic chaos fuzzing across multiple seeds."""
    monkey = ChaosMonkeyConfig(
        enabled=True,
        partition_prob=0.1,
        heal_prob=0.35,
        crash_prob=0.08,
        recover_prob=0.4,
        clock_jump_prob=0.15,
    )
    reports: List[ScenarioReport] = []
    for s in seeds:
        reports.append(
            run_scenario(
                name=f"fuzz-{workload}-seed{s}",
                workload=workload,
                topology_kind=topology_kind,
                seed=s,
                ticks=ticks,
                drop_prob=0.08,
                monkey=monkey,
            )
        )
    return reports


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint for running chaos scenarios and verifying deterministic replay."""
    parser = argparse.ArgumentParser(description="Deterministic Distributed Systems Chaos Simulator")
    parser.add_argument("--scenario", type=str, default=None, help="Named preset from SCENARIO_CATALOG")
    parser.add_argument("--list-scenarios", action="store_true", help="List available catalog scenarios")
    parser.add_argument("--workload", choices=["raft", "kv", "gossip"], default="raft")
    parser.add_argument("--topology", choices=["mesh", "ring", "star", "multi_az"], default="mesh")
    parser.add_argument("--nodes", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--ticks", type=int, default=40)
    parser.add_argument("--drop", type=float, default=0.05)
    parser.add_argument("--rewind", type=int, default=12)
    args = parser.parse_args(argv)

    if args.list_scenarios:
        for name in list_preset_names():
            print(f"{name}: {SCENARIO_CATALOG[name].description}")
        return 0

    if args.scenario:
        preset = get_preset(args.scenario)
        args.workload = preset.workload
        args.topology = preset.topology_kind
        args.nodes = preset.node_count
        args.seed = preset.seed
        args.ticks = preset.ticks
        args.drop = preset.drop_prob

    rep = run_scenario(
        name=args.scenario or "cli-run",
        workload=args.workload,
        topology_kind=args.topology,
        node_count=args.nodes,
        seed=args.seed,
        ticks=args.ticks,
        drop_prob=args.drop,
        verify_rewind_tick=min(args.rewind, max(0, args.ticks - 2)),
    )
    print(
        f"[{rep.workload}/{args.topology}] seed={rep.seed} ticks={rep.ticks} "
        f"rx={rep.delivered_packets} drop={rep.dropped_packets} faults={rep.faults_injected} "
        f"replay={rep.replay_verified} safety={rep.safety_passed} details={rep.details}"
    )
    return 0 if (rep.replay_verified and rep.safety_passed) else 1
