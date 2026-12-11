"""Extensive virtualized network tests: asymmetric links, multi-hop ECMP, DNS, partitions."""

from __future__ import annotations

import unittest

from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import (
    AsymmetricCutRule,
    DNSPoisonRule,
    LinkHealRule,
    PartitionIslandRule,
)
from chaos_sim.network.link import LinkProfile
from chaos_sim.network.router import NetworkTopology
from chaos_sim.world import SimulationWorld


class TestAsymmetricRoutesMatrix(unittest.TestCase):
    """Matrix tests for asymmetric cuts, ECMP multi-path routing, and partition recovery."""

    def test_asym_reroute_001_mesh_n4_c1_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_002_mesh_n5_c1_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_003_mesh_n6_c1_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_004_mesh_n4_c1_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_005_mesh_n5_c1_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_006_mesh_n6_c1_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_007_mesh_n4_c1_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_008_mesh_n5_c1_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_009_mesh_n6_c1_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_010_mesh_n4_c1_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_011_mesh_n5_c1_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_012_mesh_n6_c1_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_013_mesh_n4_c1_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_014_mesh_n5_c1_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_015_mesh_n6_c1_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_016_mesh_n4_c1_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_017_mesh_n5_c1_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_018_mesh_n6_c1_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_019_mesh_n4_c1_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_020_mesh_n5_c1_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_021_mesh_n6_c1_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_022_mesh_n4_c1_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_023_mesh_n5_c1_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_024_mesh_n6_c1_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_025_mesh_n4_c1_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_026_mesh_n5_c1_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_027_mesh_n6_c1_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_028_mesh_n4_c1_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_029_mesh_n5_c1_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_030_mesh_n6_c1_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_031_mesh_n4_c1_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_032_mesh_n5_c1_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_033_mesh_n6_c1_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_034_mesh_n4_c1_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_035_mesh_n5_c1_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_036_mesh_n6_c1_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_037_mesh_n4_c1_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_038_mesh_n5_c1_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_039_mesh_n6_c1_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_040_mesh_n4_c1_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_041_mesh_n5_c1_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_042_mesh_n6_c1_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_043_mesh_n4_c1_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_044_mesh_n5_c1_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_045_mesh_n6_c1_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_046_mesh_n4_c1_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_047_mesh_n5_c1_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_048_mesh_n6_c1_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_049_mesh_n4_c1_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_050_mesh_n5_c1_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_051_mesh_n6_c1_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_052_mesh_n4_c1_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_053_mesh_n5_c1_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_054_mesh_n6_c1_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_055_mesh_n4_c1_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_056_mesh_n5_c1_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_057_mesh_n6_c1_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_058_mesh_n4_c1_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_059_mesh_n5_c1_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_060_mesh_n6_c1_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_061_mesh_n4_c1_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_062_mesh_n5_c1_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_063_mesh_n6_c1_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_064_mesh_n4_c1_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_065_mesh_n5_c1_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_066_mesh_n6_c1_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_067_mesh_n4_c1_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_068_mesh_n5_c1_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_069_mesh_n6_c1_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_070_mesh_n4_c1_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_071_mesh_n5_c1_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_072_mesh_n6_c1_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(1, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_asym_reroute_073_mesh_n4_c2_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_074_mesh_n5_c2_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_075_mesh_n6_c2_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_076_mesh_n4_c2_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_077_mesh_n5_c2_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_078_mesh_n6_c2_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_079_mesh_n4_c2_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_080_mesh_n5_c2_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_081_mesh_n6_c2_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_082_mesh_n4_c2_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_083_mesh_n5_c2_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_084_mesh_n6_c2_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_085_mesh_n4_c2_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_086_mesh_n5_c2_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_087_mesh_n6_c2_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_088_mesh_n4_c2_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_089_mesh_n5_c2_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_090_mesh_n6_c2_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_091_mesh_n4_c2_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_092_mesh_n5_c2_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_093_mesh_n6_c2_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_094_mesh_n4_c2_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_095_mesh_n5_c2_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_096_mesh_n6_c2_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_097_mesh_n4_c2_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_098_mesh_n5_c2_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_099_mesh_n6_c2_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_100_mesh_n4_c2_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_101_mesh_n5_c2_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_102_mesh_n6_c2_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_103_mesh_n4_c2_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_104_mesh_n5_c2_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_105_mesh_n6_c2_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_106_mesh_n4_c2_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_107_mesh_n5_c2_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_108_mesh_n6_c2_h7_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_109_mesh_n4_c2_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_110_mesh_n5_c2_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_111_mesh_n6_c2_h7_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_112_mesh_n4_c2_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_113_mesh_n5_c2_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_114_mesh_n6_c2_h7_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_115_mesh_n4_c2_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_116_mesh_n5_c2_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_117_mesh_n6_c2_h7_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_118_mesh_n4_c2_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_119_mesh_n5_c2_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_120_mesh_n6_c2_h7_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(19)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_121_mesh_n4_c2_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_122_mesh_n5_c2_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_123_mesh_n6_c2_h9_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_124_mesh_n4_c2_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_125_mesh_n5_c2_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_126_mesh_n6_c2_h9_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_127_mesh_n4_c2_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_128_mesh_n5_c2_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_129_mesh_n6_c2_h9_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_130_mesh_n4_c2_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_131_mesh_n5_c2_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_132_mesh_n6_c2_h9_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_133_mesh_n4_c2_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_134_mesh_n5_c2_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_135_mesh_n6_c2_h9_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_136_mesh_n4_c2_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_137_mesh_n5_c2_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_138_mesh_n6_c2_h9_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_139_mesh_n4_c2_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_140_mesh_n5_c2_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_141_mesh_n6_c2_h9_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_142_mesh_n4_c2_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_143_mesh_n5_c2_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_144_mesh_n6_c2_h9_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(9, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 11:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(21)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_asym_reroute_145_mesh_n4_c3_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_146_mesh_n5_c3_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_147_mesh_n6_c3_h5_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_148_mesh_n4_c3_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_149_mesh_n5_c3_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_150_mesh_n6_c3_h5_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_151_mesh_n4_c3_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_152_mesh_n5_c3_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_153_mesh_n6_c3_h5_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_154_mesh_n4_c3_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_155_mesh_n5_c3_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_156_mesh_n6_c3_h5_l1_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(14)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_157_mesh_n4_c3_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_158_mesh_n5_c3_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_159_mesh_n6_c3_h5_l2_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_160_mesh_n4_c3_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_161_mesh_n5_c3_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_162_mesh_n6_c3_h5_l2_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_163_mesh_n4_c3_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_164_mesh_n5_c3_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_165_mesh_n6_c3_h5_l2_s47(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_166_mesh_n4_c3_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_167_mesh_n5_c3_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_168_mesh_n6_c3_h5_l2_s83(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=2, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(5, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=83, campaign=camp)
        def hook(w, t):
            if t == 7:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(17)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_169_mesh_n4_c3_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_170_mesh_n5_c3_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_171_mesh_n6_c3_h7_l1_s11(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=11, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_172_mesh_n4_c3_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_173_mesh_n5_c3_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_174_mesh_n6_c3_h7_l1_s29(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=29, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_asym_reroute_175_mesh_n4_c3_h7_l1_s47(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0)
        topo = NetworkTopology.full_mesh(nodes, profile=prof)
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule("N0", "N1", drop_prob=1.0))
        camp.at_tick(7, LinkHealRule("N0", "N1", bidirectional=False))
        world = SimulationWorld(topo, seed=47, campaign=camp)
        def hook(w, t):
            if t == 9:
                w.router.send('N0', 'N1', 'PROBE', {'seq': 1}, tick=t)
                w.router.send('N1', 'N0', 'PROBE_REV', {'seq': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        self.assertTrue(any(p.kind == 'PROBE' for p in world.router.inboxes['N1']))
        self.assertTrue(any(p.kind == 'PROBE_REV' for p in world.router.inboxes['N0']))
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_partition_dns_poison_001(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=501, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_002(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=502, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_003(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=503, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_004(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=504, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_005(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=505, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_006(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=506, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_007(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=507, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_008(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=508, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_009(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=509, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_010(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=510, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_011(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=511, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_012(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=512, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_013(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=513, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_014(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=514, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_015(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=515, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_016(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=516, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_017(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=517, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_018(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=518, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_019(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=519, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_020(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=520, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_021(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=521, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_022(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=522, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_023(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=523, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_024(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=524, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_025(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=525, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_026(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=526, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_027(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=527, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_028(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=528, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_029(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=529, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_030(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=530, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_031(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=531, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_032(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=3))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=532, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_033(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=4))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=533, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_034(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=5))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=534, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_partition_dns_poison_035(self) -> None:
        nodes = [f"N{i}" for i in range(6)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=0))
        camp = FaultCampaign()
        camp.at_tick(1, PartitionIslandRule(group_a={'N0'}, group_b=set(nodes[1:])))
        camp.at_tick(2, DNSPoisonRule('N1', 'N0.local', target_node='N2', target_ip=topo.ips['N2'], ttl_ticks=6))
        camp.at_tick(5, PartitionIslandRule(heal=True))
        world = SimulationWorld(topo, seed=535, campaign=camp)
        def hook(w, t):
            if t == 3:
                w.router.send('N0', 'N1', 'CUT_DROP', {'k': 1}, tick=t)
                w.router.send('N1', 'N0.local', 'POISONED', {'k': 2}, tick=t)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(8)
        self.assertGreater(world.router.dropped_packets, 0)
        self.assertTrue(any(p.kind == 'POISONED' for p in world.router.inboxes['N2']))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))
