"""Matrix tests for jitter, Pareto tail latency, bandwidth throttling, MTU, and TCP AIMD."""

from __future__ import annotations

import unittest

from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import ThrottleLinkRule
from chaos_sim.network.link import LinkProfile
from chaos_sim.network.packet import Packet
from chaos_sim.network.router import NetworkTopology
from chaos_sim.world import SimulationWorld


class TestJitterCongestionAndTransportMatrix(unittest.TestCase):
    """Stress tests for virtualized queuing, fragmentation, jitter, and reliable TCP."""

    def test_tcp_congestion_mtu_001_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_002_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_003_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_004_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_005_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_006_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_007_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_008_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_009_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_010_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_011_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_012_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_013_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_014_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_015_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_016_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_017_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_018_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_019_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_020_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_021_m80_b128_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_022_m80_b128_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_023_m80_b128_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_024_m80_b128_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_025_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_026_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_027_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_028_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_029_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_030_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_031_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_032_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_033_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_034_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_035_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_036_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_037_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_038_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_039_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_040_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_041_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_042_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_043_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_044_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_045_m80_b128_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_046_m80_b128_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_047_m80_b128_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_048_m80_b128_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_049_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_050_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_051_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_052_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_053_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_054_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_055_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_056_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_057_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_058_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_059_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_060_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_061_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_062_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_063_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_064_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_065_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_066_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_067_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_068_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_069_m80_b128_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_070_m80_b128_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_071_m80_b128_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_072_m80_b128_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=128, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=64, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_073_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_074_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_075_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_076_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_077_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_078_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_079_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_080_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_081_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_082_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_083_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_084_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_085_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_086_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_087_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_088_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_089_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_090_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_091_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_092_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_093_m80_b256_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_094_m80_b256_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_095_m80_b256_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_096_m80_b256_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_097_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_098_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_099_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_100_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_101_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_102_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_103_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_104_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_105_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_106_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_107_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_108_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_109_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_110_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_111_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_112_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_113_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_114_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_115_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_116_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_117_m80_b256_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_118_m80_b256_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_119_m80_b256_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_120_m80_b256_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_121_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_122_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_123_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_124_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_125_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_126_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_127_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_128_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_129_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_130_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_131_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_132_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_133_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_134_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_135_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_136_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_137_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_138_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_139_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_140_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_141_m80_b256_j3_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_142_m80_b256_j3_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_143_m80_b256_j3_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_144_m80_b256_j3_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=3, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=256, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=128, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_145_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_146_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_147_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_148_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_149_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_150_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_151_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_152_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_153_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_154_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_155_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_156_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_157_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_158_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_159_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_160_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.1, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_161_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_162_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_163_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_164_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_165_m80_b512_j0_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_166_m80_b512_j0_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_167_m80_b512_j0_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_168_m80_b512_j0_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.2, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_169_m80_b512_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_170_m80_b512_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_171_m80_b512_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_172_m80_b512_j1_s109(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.0, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=109, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_173_m80_b512_j1_s13(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=13, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_174_m80_b512_j1_s37(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=37, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_tcp_congestion_mtu_175_m80_b512_j1_s73(self) -> None:
        prof = LinkProfile(base_latency=1, jitter_max=1, drop_prob=0.0, reorder_prob=0.35, bandwidth_bytes_per_tick=512, mtu_bytes=80)
        topo = NetworkTopology.full_mesh(['A', 'B'], profile=prof)
        camp = FaultCampaign()
        camp.at_tick(2, ThrottleLinkRule('A', 'B', bandwidth_bytes_per_tick=256, mtu_bytes=80))
        world = SimulationWorld(topo, seed=73, campaign=camp)
        def hook(w, t):
            if t == 0:
                tx = w.transport.get_socket('A', 'B', 7000, 8000)
                for seq_i in range(5):
                    tx.send('STREAM', {'idx': seq_i, 'pad': 'D' * 80}, w.router, tick=0)
        world.tick_hooks.append(hook)
        dbg = world.attach_debugger()
        dbg.run(55)
        rx = world.transport.get_socket('B', 'A', 8000, 7000)
        msgs = [m[1]['idx'] for m in rx.pop_messages()]
        self.assertEqual(msgs, sorted(msgs))
        self.assertGreater(len(msgs), 0)
        self.assertTrue(dbg.verify_deterministic_replay(3, dbg.cursor_tick))

    def test_fragment_reassembly_matrix_001_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-1', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 157}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1001)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_002_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-2', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 164}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1002)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_003_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-3', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 171}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1003)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_004_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-4', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 178}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1004)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_005_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-5', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 185}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1005)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_006_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-6', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 192}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1006)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_007_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-7', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 199}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1007)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_008_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-8', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 206}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1008)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_009_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-9', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 213}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1009)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_010_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-10', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 220}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1010)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_011_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-11', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 227}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1011)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_012_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-12', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 234}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1012)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_013_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-13', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 241}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1013)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_014_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-14', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 248}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1014)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_015_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-15', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 255}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1015)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_016_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-16', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 262}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1016)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_017_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-17', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 269}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1017)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_018_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-18', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 276}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1018)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_019_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-19', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 283}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1019)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_020_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-20', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 290}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1020)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_021_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-21', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 297}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1021)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_022_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-22', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 304}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1022)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_023_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-23', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 311}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1023)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_024_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-24', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 318}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1024)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_025_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-25', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 325}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1025)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_026_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-26', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 332}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1026)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_027_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-27', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 339}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1027)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_028_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-28', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 346}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1028)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_029_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-29', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 353}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1029)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_030_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-30', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 360}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1030)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_031_mtu88(self) -> None:
        pkt = Packet(packet_id='fp-31', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 367}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=88, frag_id=1031)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_032_mtu112(self) -> None:
        pkt = Packet(packet_id='fp-32', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 374}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=112, frag_id=1032)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_033_mtu136(self) -> None:
        pkt = Packet(packet_id='fp-33', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 381}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=136, frag_id=1033)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_034_mtu160(self) -> None:
        pkt = Packet(packet_id='fp-34', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 388}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=160, frag_id=1034)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

    def test_fragment_reassembly_matrix_035_mtu64(self) -> None:
        pkt = Packet(packet_id='fp-35', src_node='A', dst_node='B', kind='CHUNK', payload={'blob': 'K' * 395}, created_tick=0)
        frags = pkt.fragment(mtu_bytes=64, frag_id=1035)
        self.assertGreaterEqual(len(frags), 1)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)
