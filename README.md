# Deterministic Distributed Systems Chaos & Replay Simulator

A zero-external-API, pure Python 3.12 simulation framework for testing flaky distributed systems and network partitions across a virtualized network stack, deterministic cooperative thread scheduler, fault-injection engine, and time-travel state debugger.

## Project Layout

- `sim.py` (30 lines) — Standalone minimal 30-line simulator demonstrating all four subsystems and deterministic time-travel replay.
- `chaos_sim/` — Full modular simulation framework:
  - `rng.py` — Snapshotable Xoroshiro128++ deterministic PRNG (`DeterministicRNG`) with SplitMix64 seeding and heavy-tailed latency distributions.
  - `clock.py` — Virtual wall/monotonic clocks with ppm drift, NTP step jumps, VM freezes, Lamport clocks, Vector Clocks, and Hybrid Logical Clocks (`ClockCluster`, `HybridLogicalClock`, `VectorClock`).
  - `network/` — Full virtualized network stack:
    - `packet.py`: L2/L3/L4 headers (`FrameHeader`, `NetworkHeader`, `TransportHeader`), CRC32 integrity verification, wire byte corruption, and MTU fragmentation/reassembly (`Packet`).
    - `link.py`: Directional physical link physics with asymmetric latency, Pareto tail jitter, token-bucket bandwidth throttling, queue overflows, packet duplication, reordering, and Gilbert-Elliott Markov burst loss (`VirtualLink`, `LinkProfile`, `GilbertElliottChannel`).
    - `router.py`: Multi-hop topologies (`mesh`, `ring`, `star`, `multi_az`), Dijkstra/ECMP routing, TTL enforcement, `VirtualDNS` caching/poisoning, and pcap-style tracing (`VirtualRouter`, `NetworkTopology`).
    - `transport.py`: Reliable virtual TCP transport (`ReliableSocket`, `TransportManager`) with SYN/ACK/FIN handshake, AIMD congestion window, exponential backoff RTO, and ordered deduplicated delivery.
  - `scheduler/` — Snapshotable cooperative fibers (`Fiber`, `Mutex`, `Semaphore`, `WaitQueue`), wait-for deadlock cycle detector (`detect_mutex_deadlocks`), and `DeterministicScheduler` (`ROUND_ROBIN`, `PRIORITY`, `RANDOMIZED`, `STARVATION_CHAOS`).
  - `faults/` — Declarative fault rules (`AsymmetricCutRule`, `LinkCutRule`, `LinkHealRule`, `PartitionIslandRule`, `NodeCrashRule`, `NodeRecoverRule`, `NodePauseRule`, `ClockJumpRule`, `PacketCorruptionRule`, `DNSPoisonRule`, `ThrottleLinkRule`) and `FaultEngine` with `FaultCampaign` & `ChaosMonkeyConfig`.
  - `debugger/` — Per-tick snapshot store, structural `StateDiff`, `CausalEdge` log, conditional `Breakpoint`s, timeline branching (`branch_from`), and `verify_deterministic_replay` (`TimeTravelDebugger`, `SnapshotStore`).
  - `protocols/` — `RaftCluster` (election/log safety), `QuorumKVCluster` (read-repair, hinted handoff, G-Counter CRDT), and `GossipCluster` (SWIM indirect probing & incarnation refutation).
  - `scenarios/catalog.py` — 324 preset chaos scenarios (`SCENARIO_CATALOG`) runnable via `chaos_sim.runner`.
- `tests/` — Core unit/integration tests plus seven fault-matrix test suites covering 1,344 test cases.

## Running

```powershell
# Run the original 30-line simulator
python sim.py

# Run CLI scenarios from chaos_sim
python -m chaos_sim --list-scenarios
python -m chaos_sim --scenario raft_multi_az_n5_d5_s42
python -m chaos_sim --workload kv --topology ring --ticks 30

# Run all 1,344 tests
python -m unittest discover -s tests
```
