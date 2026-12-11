"""Core unit & integration tests covering RNG, virtual network, scheduler, faults, debugger, and protocols."""

from __future__ import annotations

import unittest

from chaos_sim.clock import ClockCluster, HybridLogicalClock, LamportClock, VectorClock
from chaos_sim.faults.engine import FaultCampaign
from chaos_sim.faults.rules import (
    AsymmetricCutRule,
    ClockJumpRule,
    DNSPoisonRule,
    LinkCutRule,
    LinkHealRule,
    NodeCrashRule,
    NodePauseRule,
    NodeRecoverRule,
    PacketCorruptionRule,
    PartitionIslandRule,
    ThrottleLinkRule,
)
from chaos_sim.network.link import GilbertElliottChannel, LinkProfile
from chaos_sim.network.packet import Packet, PacketFlags
from chaos_sim.network.router import NetworkTopology
from chaos_sim.protocols.gossip import GossipCluster, MemberStatus
from chaos_sim.protocols.kv import QuorumKVCluster
from chaos_sim.protocols.raft import RaftCluster
from chaos_sim.rng import DeterministicRNG
from chaos_sim.runner import fuzz_seeds, run_scenario
from chaos_sim.scheduler.engine import SchedulerPolicy
from chaos_sim.scheduler.fiber import FiberState
from chaos_sim.world import SimulationWorld


class TestRNGAndClocks(unittest.TestCase):
    def test_rng_snapshot_and_restore(self) -> None:
        rng = DeterministicRNG(12345)
        _ = [rng.randint(1, 100) for _ in range(10)]
        snap = rng.snapshot()
        seq1 = [rng.random() for _ in range(25)]
        rng.restore(snap)
        seq2 = [rng.random() for _ in range(25)]
        self.assertEqual(seq1, seq2)

    def test_vector_clock_and_hlc_causality(self) -> None:
        vc_a = VectorClock("A")
        vc_b = VectorClock("B")
        a1 = vc_a.tick()
        b1 = vc_b.tick()
        self.assertEqual(VectorClock.compare(a1, b1), "concurrent")
        b2 = vc_b.merge(a1)
        self.assertEqual(VectorClock.compare(a1, b2), "before")

        hlc = HybridLogicalClock("A")
        ts1 = hlc.now(100)
        ts2 = hlc.receive(95, 110, 3)
        self.assertEqual(ts2[0], 110)
        self.assertEqual(ts2[1], 4)
        self.assertLess(ts1, ts2)


class TestVirtualizedNetworkStack(unittest.TestCase):
    def test_fragmentation_reassembly_and_crc_corruption(self) -> None:
        pkt = Packet(
            packet_id="p1",
            src_node="A",
            dst_node="B",
            kind="BLOB",
            payload={"data": "X" * 400},
            created_tick=0,
        )
        frags = pkt.fragment(mtu_bytes=120, frag_id=99)
        self.assertGreater(len(frags), 2)
        ok, rebuilt = Packet.reassemble(list(reversed(frags)))
        self.assertTrue(ok)
        assert rebuilt is not None
        self.assertEqual(rebuilt.payload, pkt.payload)

        bad_frags = pkt.fragment(mtu_bytes=120, frag_id=100)
        bad_frags[0].corrupt_byte(3)
        self.assertFalse(bad_frags[0].verify_checksum())
        ok_bad, _ = Packet.reassemble(bad_frags)
        self.assertFalse(ok_bad)

    def test_asymmetric_link_and_dns_poison_and_reliable_tcp(self) -> None:
        topo = NetworkTopology.full_mesh(
            ["A", "B", "C"],
            profile=LinkProfile(base_latency=1, jitter_max=0, drop_prob=0.0, mtu_bytes=140),
        )
        campaign = FaultCampaign()
        campaign.at_tick(1, AsymmetricCutRule("A", "B", drop_prob=1.0))
        campaign.at_tick(4, LinkHealRule("A", "B", bidirectional=False))
        campaign.at_tick(2, DNSPoisonRule("C", "A.local", target_node="B", target_ip="10.0.0.2", ttl_ticks=3))
        world = SimulationWorld(topo, seed=77, campaign=campaign)
        dbg = world.attach_debugger()

        # Route via multi-hop C when direct A->B is asymmetrically cut!
        world.router.send("A", "B", "MSG", {"hello": 1}, tick=0)
        dbg.run(2)
        # At tick 1, A->B direct link is cut; run tick 2 so DNSPoisonRule fires first.
        dbg.step()  # runs tick 2 (DNSPoisonRule applied)
        world.router.send("A", "B", "REROUTE", {"data": "Z" * 180}, tick=2)
        world.router.send("C", "A.local", "DNS_TEST", {"x": 1}, tick=2)
        dbg.run(6)
        self.assertTrue(any(p.kind == "DNS_TEST" for p in world.router.inboxes["B"]))
        self.assertTrue(any(p.kind == "REROUTE" for p in world.router.inboxes["B"]))

        # Reliable TCP stream across flaky/reordering link
        topo2 = NetworkTopology.full_mesh(
            ["N0", "N1"],
            profile=LinkProfile(base_latency=1, jitter_max=2, drop_prob=0.2, reorder_prob=0.4),
        )
        w2 = SimulationWorld(topo2, seed=88)
        s_tx = w2.transport.get_socket("N0", "N1", 5000, 6000)
        for i in range(10):
            s_tx.send("SEQ", i, w2.router, tick=0)
        for t in range(40):
            w2.step_tick(t)
        s_rx = w2.transport.get_socket("N1", "N0", 6000, 5000)
        self.assertEqual([m[1] for m in s_rx.pop_messages()], list(range(10)))

    def test_gilbert_elliott_and_throttle_and_corruption(self) -> None:
        topo = NetworkTopology()
        topo.add_link(
            "A",
            "B",
            profile=LinkProfile(base_latency=1, jitter_max=0, corrupt_prob=0.3, duplicate_prob=0.3),
            burst=GilbertElliottChannel(p_good_to_bad=0.5, p_bad_to_good=0.5, loss_in_bad=0.9),
            bidirectional=True,
        )
        campaign = FaultCampaign()
        campaign.at_tick(1, ThrottleLinkRule("A", "B", bandwidth_bytes_per_tick=96, mtu_bytes=120))
        campaign.at_tick(2, PacketCorruptionRule("A", "B", corrupt_prob=0.5, duplicate_prob=0.4, reorder_prob=0.5))
        world = SimulationWorld(topo, seed=19, campaign=campaign)
        for t in range(12):
            world.router.send("A", "B", "DATA", {"payload": "Y" * 160, "i": t}, tick=t)
            world.step_tick(t)
        link = topo.links[("A", "B")]
        self.assertGreater(link.stats.sent, 0)
        self.assertGreater(world.router.corrupted_rejected + world.router.dropped_packets, 0)


class TestSchedulerAndDebuggerAndProtocols(unittest.TestCase):
    def test_mutex_deadlock_detection_and_pause_resume(self) -> None:
        topo = NetworkTopology.full_mesh(["N0", "N1"])
        world = SimulationWorld(topo, seed=11, policy=SchedulerPolicy.ROUND_ROBIN)

        def f_a(fiber, ctx):
            m1 = ctx.scheduler.get_mutex("M1")
            m2 = ctx.scheduler.get_mutex("M2")
            if fiber.pc == 0:
                if m1.try_acquire(fiber):
                    fiber.pc = 1
            elif fiber.pc == 1:
                if m2.try_acquire(fiber):
                    fiber.pc = 2

        def f_b(fiber, ctx):
            m1 = ctx.scheduler.get_mutex("M1")
            m2 = ctx.scheduler.get_mutex("M2")
            if fiber.pc == 0:
                if m2.try_acquire(fiber):
                    fiber.pc = 1
            elif fiber.pc == 1:
                if m1.try_acquire(fiber):
                    fiber.pc = 2

        world.scheduler.register_handler("fa", f_a)
        world.scheduler.register_handler("fb", f_b)
        world.scheduler.spawn("ta", "N0", "fa")
        world.scheduler.spawn("tb", "N1", "fb")
        for t in range(4):
            world.step_tick(t)
        self.assertTrue(len(world.scheduler.deadlocks_detected) > 0)

        # Pause/resume and clock jump
        w2 = SimulationWorld(NetworkTopology.full_mesh(["X"]), seed=3)
        w2.scheduler.register_handler("noop", lambda f, c: setattr(f, "pc", f.pc + 1))
        w2.scheduler.spawn("fx", "X", "noop")
        NodePauseRule("X", resume=False).apply(w2, 0)
        self.assertEqual(w2.scheduler.fibers["fx"].state, FiberState.PAUSED)
        NodePauseRule("X", resume=True).apply(w2, 1)
        ClockJumpRule("X", -500).apply(w2, 1)
        self.assertEqual(w2.scheduler.fibers["fx"].state, FiberState.READY)
        self.assertLess(w2.clocks.wall_ms("X"), 0)

    def test_time_travel_branching_and_diff(self) -> None:
        topo = NetworkTopology.full_mesh(["N0", "N1", "N2"], profile=LinkProfile(base_latency=1, jitter_max=1))
        campaign = FaultCampaign()
        campaign.at_tick(3, PartitionIslandRule(group_a={"N0"}, group_b={"N1", "N2"}))
        world = SimulationWorld(topo, seed=42, campaign=campaign)
        cluster = RaftCluster(world)
        dbg = world.attach_debugger()
        dbg.run(20)
        self.assertTrue(dbg.verify_deterministic_replay(5, 19))

        diff = dbg.diff(2, 6)
        self.assertTrue(len(diff.link_cut_changes) > 0)

        # What-if branch: heal partition early at tick 4
        branch_snaps = dbg.branch_from(
            3,
            injected_rules={4: [PartitionIslandRule(heal=True)]},
            steps=10,
        )
        self.assertEqual(len(branch_snaps), 10)
        self.assertTrue(cluster.check_election_safety())
        self.assertTrue(cluster.check_log_safety())

    def test_runner_workloads_and_fuzzing(self) -> None:
        for workload in ("raft", "kv", "gossip"):
            rep = run_scenario(
                name=f"core-{workload}",
                workload=workload,
                topology_kind="multi_az",
                node_count=5,
                seed=101,
                ticks=30,
            )
            self.assertTrue(rep.replay_verified)
            self.assertTrue(rep.safety_passed)

        fuzz_reports = fuzz_seeds([1, 2, 3, 4], workload="raft", ticks=25)
        self.assertTrue(all(r.replay_verified and r.safety_passed for r in fuzz_reports))

        raft_mesh = run_scenario(
            name="raft-mesh-commit",
            workload="raft",
            topology_kind="mesh",
            node_count=5,
            seed=7,
            ticks=50,
            drop_prob=0.0,
        )
        self.assertGreater(raft_mesh.details["committed"], 0)


if __name__ == "__main__":
    unittest.main()
