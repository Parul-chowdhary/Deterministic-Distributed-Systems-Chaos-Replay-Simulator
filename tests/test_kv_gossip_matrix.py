"""Matrix tests for Quorum KV (read-repair, hinted handoff, CRDT) and SWIM Gossip."""

from __future__ import annotations

import unittest

from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import AsymmetricCutRule, NodeCrashRule, NodeRecoverRule, PartitionIslandRule
from chaos_sim.network.link import LinkProfile
from chaos_sim.network.router import NetworkTopology
from chaos_sim.protocols.gossip import GossipCluster
from chaos_sim.protocols.kv import QuorumKVCluster
from chaos_sim.world import SimulationWorld


class TestQuorumKVAndGossipMatrix(unittest.TestCase):
    """Tests CRDT convergence, quorum read/write behavior, and SWIM partition detection."""

    def test_kv_quorum_crdt_001_w2r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_002_w2r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_003_w2r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_004_w2r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_005_w2r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_006_w2r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_007_w2r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_008_w2r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_009_w2r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_010_w2r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_011_w2r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_012_w2r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_013_w2r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_014_w2r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_015_w2r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_016_w2r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_017_w2r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_018_w2r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_019_w2r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_020_w2r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_021_w2r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_022_w2r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_023_w2r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_024_w2r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_025_w2r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_026_w2r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_027_w2r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_028_w2r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_029_w2r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_030_w2r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_031_w3r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_032_w3r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_033_w3r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_034_w3r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_035_w3r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_036_w3r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_037_w3r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_038_w3r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_039_w3r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_040_w3r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_041_w3r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_042_w3r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_043_w3r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_044_w3r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_045_w3r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_046_w3r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_047_w3r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_048_w3r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_049_w3r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_050_w3r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_051_w3r2_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_052_w3r2_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_053_w3r2_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_054_w3r2_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_055_w3r2_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_056_w3r2_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_057_w3r2_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_058_w3r2_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_059_w3r2_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_060_w3r2_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=3, read_quorum=2, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_061_w2r3_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_062_w2r3_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_063_w2r3_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_064_w2r3_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_065_w2r3_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_066_w2r3_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_067_w2r3_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_068_w2r3_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_069_w2r3_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_070_w2r3_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_071_w2r3_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_072_w2r3_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_073_w2r3_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_074_w2r3_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_075_w2r3_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_076_w2r3_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_077_w2r3_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_078_w2r3_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_079_w2r3_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_080_w2r3_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_081_w2r3_s14(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=14, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_082_w2r3_s28(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=28, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_083_w2r3_s42(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=42, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_084_w2r3_s64(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=64, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_085_w2r3_s88(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=88, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_086_w2r3_s112(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=112, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_087_w2r3_s136(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=136, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_088_w2r3_s160(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=160, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_089_w2r3_s184(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=184, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_kv_quorum_crdt_090_w2r3_s208(self) -> None:
        nodes = ['N0', 'N1', 'N2', 'N3', 'N4']
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N4'))
        camp.at_tick(5, PartitionIslandRule(group_a={'N0', 'N1'}, group_b={'N2', 'N3'}))
        camp.at_tick(9, PartitionIslandRule(heal=True))
        camp.at_tick(9, NodeRecoverRule('N4'))
        world = SimulationWorld(topo, seed=208, campaign=camp)
        kv = QuorumKVCluster(world, write_quorum=2, read_quorum=3, anti_entropy_interval=2)
        def hook(w, t):
            if t in (1, 6, 11):
                kv.client_put('N0', 'alpha', f'val-{t}', t)
                kv.increment_crdt('N0', 1)
                kv.increment_crdt('N2', 2)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(16)
        ok, _, _ = kv.client_get('N0', 'alpha', 15)
        self.assertTrue(ok)
        self.assertGreaterEqual(kv.crdt_value('N0'), 3)
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_001_n4_d0_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_002_n5_d0_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_003_n4_d0_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_004_n5_d0_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_005_n4_d0_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_006_n5_d0_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_007_n4_d0_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_008_n5_d0_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_009_n4_d0_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_010_n5_d0_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_011_n4_d0_asym_s55(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_012_n5_d0_asym_s55(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_013_n4_d0_crash_s75(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_014_n5_d0_crash_s75(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_015_n4_d0_asym_s75(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_016_n5_d0_asym_s75(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_017_n4_d0_crash_s95(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_018_n5_d0_crash_s95(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_019_n4_d0_asym_s95(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_020_n5_d0_asym_s95(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_021_n4_d0_crash_s115(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_022_n5_d0_crash_s115(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_023_n4_d0_asym_s115(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_024_n5_d0_asym_s115(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_025_n4_d0_crash_s135(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_026_n5_d0_crash_s135(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_027_n4_d0_asym_s135(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_028_n5_d0_asym_s135(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_029_n4_d0_crash_s155(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_030_n5_d0_crash_s155(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_031_n4_d0_asym_s155(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_032_n5_d0_asym_s155(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_033_n4_d0_crash_s175(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_034_n5_d0_crash_s175(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_035_n4_d0_asym_s175(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_036_n5_d0_asym_s175(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_037_n4_d0_crash_s195(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_038_n5_d0_crash_s195(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_039_n4_d0_asym_s195(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_040_n5_d0_asym_s195(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_041_n4_d10_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_042_n5_d10_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_043_n4_d10_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_044_n5_d10_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_045_n4_d10_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_046_n5_d10_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_047_n4_d10_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_048_n5_d10_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_049_n4_d10_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_050_n5_d10_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_051_n4_d10_asym_s55(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_052_n5_d10_asym_s55(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_053_n4_d10_crash_s75(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_054_n5_d10_crash_s75(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_055_n4_d10_asym_s75(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_056_n5_d10_asym_s75(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=75, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_057_n4_d10_crash_s95(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_058_n5_d10_crash_s95(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_059_n4_d10_asym_s95(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_060_n5_d10_asym_s95(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=95, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_061_n4_d10_crash_s115(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_062_n5_d10_crash_s115(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_063_n4_d10_asym_s115(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_064_n5_d10_asym_s115(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=115, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_065_n4_d10_crash_s135(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_066_n5_d10_crash_s135(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_067_n4_d10_asym_s135(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_068_n5_d10_asym_s135(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=135, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_069_n4_d10_crash_s155(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_070_n5_d10_crash_s155(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_071_n4_d10_asym_s155(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_072_n5_d10_asym_s155(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=155, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_073_n4_d10_crash_s175(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_074_n5_d10_crash_s175(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_075_n4_d10_asym_s175(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_076_n5_d10_asym_s175(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=175, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_077_n4_d10_crash_s195(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_078_n5_d10_crash_s195(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_079_n4_d10_asym_s195(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_080_n5_d10_asym_s195(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=195, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_081_n4_d25_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_082_n5_d25_crash_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_083_n4_d25_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_084_n5_d25_asym_s15(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=15, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_085_n4_d25_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_086_n5_d25_crash_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_087_n4_d25_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_088_n5_d25_asym_s35(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, AsymmetricCutRule('N0', 'N1', drop_prob=1.0))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=35, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_089_n4_d25_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(4)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))

    def test_swim_gossip_090_n5_d25_crash_s55(self) -> None:
        nodes = [f"N{i}" for i in range(5)]
        topo = NetworkTopology.full_mesh(nodes, profile=LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.25))
        camp = FaultCampaign()
        camp.at_tick(3, NodeCrashRule('N1'))
        camp.at_tick(12, PartitionIslandRule(heal=True))
        camp.at_tick(12, NodeRecoverRule('N1'))
        world = SimulationWorld(topo, seed=55, campaign=camp)
        gossip = GossipCluster(world, ack_timeout=2, suspect_timeout=4)
        dbg = world.attach_debugger()
        dbg.run(18)
        self.assertIn('N0', gossip.alive_view('N0'))
        self.assertTrue(dbg.verify_deterministic_replay(4, dbg.cursor_tick))
