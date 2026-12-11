"""Matrix tests for wire byte corruption, Gilbert-Elliott burst loss, and duplication."""

from __future__ import annotations

import unittest

from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import PacketCorruptionRule
from chaos_sim.network.link import GilbertElliottChannel, LinkProfile
from chaos_sim.network.router import NetworkTopology
from chaos_sim.world import SimulationWorld


class TestCorruptionAndBurstLossMatrix(unittest.TestCase):
    """Validates CRC rejection, Markov burst-loss transitions, and duplicate tracking."""

    def test_burst_corrupt_001_g2_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_002_g2_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_003_g2_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_004_g2_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_005_g2_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_006_g2_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_007_g2_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_008_g2_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_009_g2_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_010_g2_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_011_g2_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_012_g2_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_013_g2_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_014_g2_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_015_g2_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_016_g2_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_017_g2_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_018_g2_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_019_g2_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_020_g2_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_021_g2_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_022_g2_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_023_g2_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_024_g2_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_025_g2_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_026_g2_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_027_g2_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_028_g2_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_029_g2_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_030_g2_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_031_g2_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_032_g2_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_033_g2_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_034_g2_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_035_g2_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_036_g2_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_037_g2_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_038_g2_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_039_g2_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_040_g2_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_041_g2_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_042_g2_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_043_g2_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_044_g2_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_045_g2_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_046_g2_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_047_g2_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_048_g2_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_049_g2_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_050_g2_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_051_g2_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_052_g2_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_053_g2_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_054_g2_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_055_g2_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_056_g2_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_057_g2_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_058_g2_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_059_g2_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_060_g2_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.2, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_061_g4_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_062_g4_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_063_g4_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_064_g4_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_065_g4_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_066_g4_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_067_g4_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_068_g4_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_069_g4_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_070_g4_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_071_g4_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_072_g4_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_073_g4_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_074_g4_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_075_g4_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_076_g4_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_077_g4_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_078_g4_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_079_g4_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_080_g4_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_081_g4_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_082_g4_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_083_g4_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_084_g4_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_085_g4_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_086_g4_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_087_g4_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_088_g4_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_089_g4_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_090_g4_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_091_g4_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_092_g4_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_093_g4_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_094_g4_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_095_g4_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_096_g4_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_097_g4_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_098_g4_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_099_g4_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_100_g4_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_101_g4_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_102_g4_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_103_g4_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_104_g4_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_105_g4_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_106_g4_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_107_g4_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_108_g4_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_109_g4_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_110_g4_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_111_g4_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_112_g4_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_113_g4_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_114_g4_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_115_g4_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_116_g4_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_117_g4_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_118_g4_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_119_g4_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_120_g4_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.4, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_121_g6_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_122_g6_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_123_g6_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_124_g6_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_125_g6_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_126_g6_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_127_g6_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_128_g6_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_129_g6_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_130_g6_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_131_g6_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_132_g6_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_133_g6_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_134_g6_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_135_g6_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_136_g6_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_137_g6_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_138_g6_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_139_g6_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_140_g6_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_141_g6_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_142_g6_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_143_g6_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_144_g6_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_145_g6_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_146_g6_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_147_g6_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_148_g6_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_149_g6_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_150_g6_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.3, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_151_g6_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_152_g6_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_153_g6_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_154_g6_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_155_g6_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_156_g6_c15_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_157_g6_c15_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_158_g6_c15_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_159_g6_c15_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_160_g6_c15_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.15, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.15, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_161_g6_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_162_g6_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_163_g6_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_164_g6_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_165_g6_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_166_g6_c35_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_167_g6_c35_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_168_g6_c35_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_169_g6_c35_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_170_g6_c35_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.35, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.35, duplicate_prob=0.3, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_171_g6_c50_s17(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=17, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_172_g6_c50_s41(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=41, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_173_g6_c50_s67(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=67, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_174_g6_c50_s97(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=97, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_burst_corrupt_175_g6_c50_s149(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            'A', 'B',
            profile=LinkProfile(base_latency=1, jitter_max=1, corrupt_prob=0.5, duplicate_prob=0.1),
            burst=GilbertElliottChannel(p_good_to_bad=0.6, p_bad_to_good=0.5, loss_in_good=0.02, loss_in_bad=0.85),
            bidirectional=True,
        )
        camp = FaultCampaign()
        camp.at_tick(2, PacketCorruptionRule('A', 'B', corrupt_prob=0.5, duplicate_prob=0.1, reorder_prob=0.25))
        world = SimulationWorld(topo, seed=149, campaign=camp)
        world.tick_hooks.append(lambda w, t: w.router.send('A', 'B', 'FRAME', {'seq': t}, tick=t) if t < 10 else None)
        dbg = world.attach_debugger()
        dbg.run(12)
        stats = topo.links[('A', 'B')].stats
        self.assertEqual(stats.sent, 10)
        self.assertGreaterEqual(world.router.corrupted_rejected + world.router.dropped_packets + world.router.delivered_packets + len(world.router.in_flight), 10)
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))
