"""Matrix tests for clock skew/HLC/VectorClocks and deterministic scheduler policies."""

from __future__ import annotations

import unittest

from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import ClockJumpRule, NodeCrashRule, NodePauseRule, NodeRecoverRule
from chaos_sim.network.router import NetworkTopology
from chaos_sim.scheduler.engine import SchedulerPolicy
from chaos_sim.world import SimulationWorld


class TestClockSkewAndSchedulerMatrix(unittest.TestCase):
    """Verifies HLC monotonicity under backward jumps and deterministic fiber scheduling."""

    def test_sched_clock_001_jm500_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_002_jm500_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_003_jm500_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_004_jm500_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_005_jm500_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_006_jm500_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_007_jm500_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_008_jm500_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_009_jm500_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_010_jm500_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_011_jm500_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_012_jm500_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_013_jm50_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_014_jm50_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_015_jm50_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_016_jm50_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_017_jm50_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_018_jm50_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_019_jm50_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_020_jm50_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_021_jm50_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_022_jm50_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_023_jm50_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_024_jm50_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_025_j0_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_026_j0_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_027_j0_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_028_j0_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_029_j0_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_030_j0_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_031_j0_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_032_j0_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_033_j0_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_034_j0_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_035_j0_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_036_j0_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_037_j250_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_038_j250_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_039_j250_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_040_j250_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_041_j250_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_042_j250_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_043_j250_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_044_j250_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_045_j250_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_046_j250_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_047_j250_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_048_j250_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_049_j1200_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_050_j1200_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_051_j1200_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_052_j1200_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_053_j1200_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_054_j1200_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_055_j1200_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_056_j1200_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_057_j1200_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_058_j1200_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_059_j1200_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_060_j1200_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.ROUND_ROBIN, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_061_jm500_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_062_jm500_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_063_jm500_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_064_jm500_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_065_jm500_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_066_jm500_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_067_jm500_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_068_jm500_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_069_jm500_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_070_jm500_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_071_jm500_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_072_jm500_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_073_jm50_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_074_jm50_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_075_jm50_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_076_jm50_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_077_jm50_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_078_jm50_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_079_jm50_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_080_jm50_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_081_jm50_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_082_jm50_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_083_jm50_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_084_jm50_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_085_j0_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_086_j0_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_087_j0_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_088_j0_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_089_j0_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_090_j0_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_091_j0_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_092_j0_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_093_j0_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_094_j0_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_095_j0_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_096_j0_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_097_j250_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_098_j250_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_099_j250_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_100_j250_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_101_j250_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_102_j250_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_103_j250_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_104_j250_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_105_j250_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_106_j250_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_107_j250_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_108_j250_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_109_j1200_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_110_j1200_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_111_j1200_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_112_j1200_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_113_j1200_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_114_j1200_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_115_j1200_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_116_j1200_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_117_j1200_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_118_j1200_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_119_j1200_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_120_j1200_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.PRIORITY, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_121_jm500_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_122_jm500_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_123_jm500_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_124_jm500_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_125_jm500_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_126_jm500_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_127_jm500_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_128_jm500_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_129_jm500_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_130_jm500_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_131_jm500_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_132_jm500_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -500))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_133_jm50_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_134_jm50_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_135_jm50_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_136_jm50_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_137_jm50_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_138_jm50_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_139_jm50_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_140_jm50_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_141_jm50_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_142_jm50_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_143_jm50_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_144_jm50_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', -50))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_145_j0_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_146_j0_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_147_j0_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_148_j0_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_149_j0_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_150_j0_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_151_j0_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_152_j0_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_153_j0_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_154_j0_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_155_j0_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_156_j0_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 0))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_157_j250_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_158_j250_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_159_j250_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_160_j250_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_161_j250_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_162_j250_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_163_j250_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_164_j250_d0_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_165_j250_d500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_166_j250_d500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_167_j250_d500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_168_j250_d500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 250))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_169_j1200_dm500_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_170_j1200_dm500_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_171_j1200_dm500_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_172_j1200_dm500_s89(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=89, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = -500
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_173_j1200_d0_s5(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=5, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_174_j1200_d0_s23(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=23, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_sched_clock_175_j1200_d0_s59(self) -> None:
        topo = NetworkTopology.full_mesh(['N0', 'N1', 'N2'])
        camp = FaultCampaign()
        camp.at_tick(2, ClockJumpRule('N0', 1200))
        camp.at_tick(3, NodePauseRule('N1', resume=False))
        camp.at_tick(5, NodePauseRule('N1', resume=True))
        camp.at_tick(6, NodeCrashRule('N2'))
        camp.at_tick(8, NodeRecoverRule('N2'))
        world = SimulationWorld(topo, seed=59, policy=SchedulerPolicy.RANDOMIZED, campaign=camp, starvation_threshold=3)
        world.clocks.skew_models['N0'].drift_ppm = 0
        world.scheduler.register_handler('worker', lambda f, c: setattr(f, 'pc', f.pc + 1))
        for idx, nid in enumerate(['N0', 'N1', 'N2']):
            world.scheduler.spawn(f'fib:{nid}', nid, 'worker', priority=idx)
        dbg = world.attach_debugger()
        dbg.run(12)
        hlc_ts = [world.clocks.hlc['N0'].now(world.clocks.wall_ms('N0')) for _ in range(3)]
        self.assertEqual(hlc_ts, sorted(hlc_ts))
        self.assertTrue(dbg.verify_deterministic_replay(2, dbg.cursor_tick))

    def test_semaphore_waitqueue_001_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=901, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_002_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=902, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_003_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=903, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_004_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=904, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_005_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=905, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_006_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=906, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_007_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=907, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_008_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=908, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_009_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=909, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_010_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=910, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_011_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=911, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_012_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=912, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_013_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=913, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_014_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=914, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_015_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=915, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_016_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=916, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_017_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=917, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_018_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=918, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_019_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=919, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_020_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=920, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_021_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=921, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_022_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=922, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_023_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=923, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_024_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=924, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_025_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=925, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_026_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=926, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_027_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=927, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_028_p2(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=928, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=2)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_029_p3(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=929, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=3)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))

    def test_semaphore_waitqueue_030_p1(self) -> None:
        topo = NetworkTopology.full_mesh(['A', 'B', 'C'])
        world = SimulationWorld(topo, seed=930, policy=SchedulerPolicy.RANDOMIZED)
        def worker(f, ctx):
            sem = ctx.scheduler.get_semaphore('POOL', permits=1)
            if f.pc == 0:
                f.pc = 1
                sem.acquire(f)
            elif f.pc == 1:
                sem.release(ctx.scheduler.fibers, f.fiber_id)
                f.pc = 2
        world.scheduler.register_handler('sem_w', worker)
        for nid in ['A', 'B', 'C']:
            world.scheduler.spawn(f's:{nid}', nid, 'sem_w')
        dbg = world.attach_debugger()
        dbg.run(12)
        self.assertTrue(all(f.pc == 2 for f in world.scheduler.fibers.values()))
        self.assertTrue(dbg.verify_deterministic_replay(1, dbg.cursor_tick))
