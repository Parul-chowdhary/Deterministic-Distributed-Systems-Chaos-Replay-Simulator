"""Multi-hop virtual router, topology builders, virtual DNS, and pcap tracing."""

from __future__ import annotations

import heapq
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from chaos_sim.network.link import GilbertElliottChannel, LinkProfile, VirtualLink
from chaos_sim.network.packet import FrameHeader, NetworkHeader, Packet, PacketFlags, TransportHeader
from chaos_sim.rng import DeterministicRNG


@dataclass(frozen=True)
class RouteEntry:
    """Routing table entry with next-hop and path metric."""

    destination: str
    next_hop: str
    cost: float
    hop_count: int


@dataclass
class DNSRecord:
    """Virtual DNS A-record with TTL expiration and optional poisoned target."""

    hostname: str
    node_id: str
    ip: str
    expires_at_tick: int
    poisoned: bool = False

    def copy(self) -> "DNSRecord":
        """Create an independent snapshot copy."""
        return DNSRecord(
            hostname=self.hostname,
            node_id=self.node_id,
            ip=self.ip,
            expires_at_tick=self.expires_at_tick,
            poisoned=self.poisoned,
        )


class VirtualDNS:
    """Simulates authoritative DNS plus per-node TTL caches and stale-cache faults."""

    def __init__(self, default_ttl: int = 20) -> None:
        """Initialize empty virtual DNS registry."""
        self.default_ttl = default_ttl
        self.authoritative: Dict[str, Tuple[str, str]] = {}
        self.caches: Dict[str, Dict[str, DNSRecord]] = defaultdict(dict)

    def register(self, hostname: str, node_id: str, ip: str) -> None:
        """Register authoritative mapping hostname -> (node_id, ip)."""
        self.authoritative[hostname] = (node_id, ip)

    def resolve(self, requester: str, hostname: str, tick: int) -> Optional[Tuple[str, str]]:
        """Resolve hostname via local cache if fresh, else query authoritative store."""
        cached = self.caches[requester].get(hostname)
        if cached is not None and tick < cached.expires_at_tick:
            return cached.node_id, cached.ip
        auth = self.authoritative.get(hostname)
        if auth is None:
            return None
        node_id, ip = auth
        self.caches[requester][hostname] = DNSRecord(
            hostname=hostname,
            node_id=node_id,
            ip=ip,
            expires_at_tick=tick + self.default_ttl,
        )
        return node_id, ip

    def inject_poison(
        self, requester: str, hostname: str, target_node: str, target_ip: str, ttl_ticks: int, tick: int
    ) -> None:
        """Inject a poisoned/stale DNS cache entry on a specific requester node."""
        self.caches[requester][hostname] = DNSRecord(
            hostname=hostname,
            node_id=target_node,
            ip=target_ip,
            expires_at_tick=tick + ttl_ticks,
            poisoned=True,
        )

    def flush_cache(self, requester: Optional[str] = None) -> None:
        """Clear local DNS cache for one node or all nodes."""
        if requester is None:
            self.caches.clear()
        else:
            self.caches.pop(requester, None)

    def snapshot(self) -> Dict[str, object]:
        """Capture deterministic DNS snapshot."""
        return {
            "default_ttl": self.default_ttl,
            "auth": dict(self.authoritative),
            "caches": {
                req: {h: rec.copy() for h, rec in table.items()}
                for req, table in self.caches.items()
            },
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore DNS state from snapshot."""
        self.default_ttl = int(snap["default_ttl"])  # type: ignore[arg-type]
        self.authoritative = dict(snap["auth"])  # type: ignore[arg-type]
        self.caches = defaultdict(dict)
        for req, table in snap["caches"].items():  # type: ignore[union-attr]
            self.caches[req] = {h: rec.copy() for h, rec in table.items()}


class NetworkTopology:
    """Directed graph of virtual nodes, IP/MAC assignments, and VirtualLinks."""

    def __init__(self) -> None:
        """Initialize an empty virtual topology."""
        self.nodes: List[str] = []
        self.ips: Dict[str, str] = {}
        self.macs: Dict[str, str] = {}
        self.links: Dict[Tuple[str, str], VirtualLink] = {}
        self.adjacency: Dict[str, List[str]] = defaultdict(list)

    def add_node(self, node_id: str, ip: Optional[str] = None, mac: Optional[str] = None) -> None:
        """Register a node with deterministic virtual IP and MAC."""
        if node_id in self.ips:
            return
        idx = len(self.nodes) + 1
        self.nodes.append(node_id)
        self.ips[node_id] = ip or f"10.0.{idx // 250}.{(idx % 250) + 1}"
        self.macs[node_id] = mac or f"02:00:00:00:{idx // 256:02x}:{idx % 256:02x}"
        self.adjacency.setdefault(node_id, [])

    def add_link(
        self,
        src: str,
        dst: str,
        profile: Optional[LinkProfile] = None,
        burst: Optional[GilbertElliottChannel] = None,
        bidirectional: bool = False,
        reverse_profile: Optional[LinkProfile] = None,
    ) -> None:
        """Add directional (or bidirectional asymmetric) virtual link."""
        self.add_node(src)
        self.add_node(dst)
        self.links[(src, dst)] = VirtualLink(src, dst, profile=profile, burst_channel=burst)
        if dst not in self.adjacency[src]:
            self.adjacency[src].append(dst)
        if bidirectional:
            rev = reverse_profile or (profile.copy() if profile else LinkProfile())
            self.links[(dst, src)] = VirtualLink(dst, src, profile=rev)
            if src not in self.adjacency[dst]:
                self.adjacency[dst].append(src)

    @classmethod
    def full_mesh(
        cls,
        node_ids: List[str],
        profile: Optional[LinkProfile] = None,
    ) -> "NetworkTopology":
        """Construct a fully connected bidirectional virtual mesh."""
        topo = cls()
        for n in node_ids:
            topo.add_node(n)
        for i, a in enumerate(node_ids):
            for b in node_ids[i + 1 :]:
                p1 = profile.copy() if profile else LinkProfile()
                p2 = profile.copy() if profile else LinkProfile()
                topo.add_link(a, b, profile=p1, bidirectional=True, reverse_profile=p2)
        return topo

    @classmethod
    def ring(cls, node_ids: List[str], profile: Optional[LinkProfile] = None) -> "NetworkTopology":
        """Construct a bidirectional ring topology requiring multi-hop routing."""
        topo = cls()
        for n in node_ids:
            topo.add_node(n)
        for i, a in enumerate(node_ids):
            b = node_ids[(i + 1) % len(node_ids)]
            topo.add_link(
                a,
                b,
                profile=profile.copy() if profile else LinkProfile(),
                bidirectional=True,
                reverse_profile=profile.copy() if profile else LinkProfile(),
            )
        return topo

    @classmethod
    def star(
        cls, hub_id: str, leaf_ids: List[str], profile: Optional[LinkProfile] = None
    ) -> "NetworkTopology":
        """Construct a hub-and-spoke star topology."""
        topo = cls()
        topo.add_node(hub_id)
        for leaf in leaf_ids:
            topo.add_link(
                hub_id,
                leaf,
                profile=profile.copy() if profile else LinkProfile(),
                bidirectional=True,
                reverse_profile=profile.copy() if profile else LinkProfile(),
            )
        return topo

    @classmethod
    def multi_az(
        cls,
        az_groups: List[List[str]],
        intra_latency: int = 1,
        cross_latency: int = 4,
        cross_drop: float = 0.02,
    ) -> "NetworkTopology":
        """Build a multi-availability-zone topology with fast intra-AZ and slower cross-AZ links."""
        topo = cls()
        for az in az_groups:
            for n in az:
                topo.add_node(n)
            for i, a in enumerate(az):
                for b in az[i + 1 :]:
                    topo.add_link(
                        a,
                        b,
                        profile=LinkProfile(base_latency=intra_latency, jitter_max=1),
                        bidirectional=True,
                        reverse_profile=LinkProfile(base_latency=intra_latency, jitter_max=1),
                    )
        # Connect AZ gateways (first node of each AZ) across WAN links
        gateways = [az[0] for az in az_groups if az]
        for i, g1 in enumerate(gateways):
            for g2 in gateways[i + 1 :]:
                topo.add_link(
                    g1,
                    g2,
                    profile=LinkProfile(base_latency=cross_latency, jitter_max=2, drop_prob=cross_drop),
                    bidirectional=True,
                    reverse_profile=LinkProfile(base_latency=cross_latency, jitter_max=2, drop_prob=cross_drop),
                )
        return topo


@dataclass
class TraceRecord:
    """Pcap-style virtual wire event log record."""

    tick: int
    event: str
    packet_id: str
    src: str
    dst: str
    kind: str
    detail: str


class VirtualRouter:
    """Multi-hop virtual switching fabric with Dijkstra/ECMP routing, wire queue, and trace."""

    def __init__(
        self,
        topology: NetworkTopology,
        rng: DeterministicRNG,
        route_recompute_interval: int = 1,
    ) -> None:
        """Initialize the virtual router over a NetworkTopology."""
        self.topology = topology
        self.rng = rng
        self.route_recompute_interval = max(1, route_recompute_interval)
        self.dns = VirtualDNS()
        for nid in topology.nodes:
            self.dns.register(f"{nid}.local", nid, topology.ips[nid])

        self.in_flight: List[Tuple[int, int, str, str, Packet]] = []
        self._seq_counter = 0
        self.inboxes: Dict[str, List[Packet]] = defaultdict(list)
        self.frag_buffers: Dict[Tuple[str, int], List[Packet]] = defaultdict(list)
        self.up_nodes: Set[str] = set(topology.nodes)
        self.routing_tables: Dict[str, Dict[str, List[RouteEntry]]] = {}
        self.pcap_trace: List[TraceRecord] = []
        self.dropped_packets: int = 0
        self.delivered_packets: int = 0
        self.corrupted_rejected: int = 0
        self.last_route_tick: int = -1
        self.recompute_routes(0)

    def set_node_up(self, node_id: str, is_up: bool) -> None:
        """Mark a virtual node NIC as up or down (crashed)."""
        if is_up:
            self.up_nodes.add(node_id)
        else:
            self.up_nodes.discard(node_id)

    def cut_link(self, src: str, dst: str, bidirectional: bool = False) -> None:
        """Disable a physical link (simulating cable pull / firewall drop)."""
        if (src, dst) in self.topology.links:
            self.topology.links[(src, dst)].profile.enabled = False
        if bidirectional and (dst, src) in self.topology.links:
            self.topology.links[(dst, src)].profile.enabled = False

    def heal_link(self, src: str, dst: str, bidirectional: bool = False) -> None:
        """Re-enable a cut physical link."""
        if (src, dst) in self.topology.links:
            self.topology.links[(src, dst)].profile.enabled = True
        if bidirectional and (dst, src) in self.topology.links:
            self.topology.links[(dst, src)].profile.enabled = True

    def partition_groups(self, group_a: Set[str], group_b: Set[str]) -> None:
        """Sever all links crossing between group_a and group_b."""
        for (a, b), link in self.topology.links.items():
            if (a in group_a and b in group_b) or (a in group_b and b in group_a):
                link.profile.enabled = False

    def heal_all_links(self) -> None:
        """Restore all topology links."""
        for link in self.topology.links.values():
            link.profile.enabled = True

    def recompute_routes(self, tick: int) -> None:
        """Run Dijkstra per source node to build multi-path next-hop routing tables."""
        self.last_route_tick = tick
        tables: Dict[str, Dict[str, List[RouteEntry]]] = {}
        for src in self.topology.nodes:
            dist: Dict[str, float] = {src: 0.0}
            hops: Dict[str, int] = {src: 0}
            first_hops: Dict[str, List[str]] = defaultdict(list)
            pq: List[Tuple[float, str]] = [(0.0, src)]
            while pq:
                cur_d, u = heapq.heappop(pq)
                if cur_d > dist.get(u, float("inf")):
                    continue
                for v in sorted(self.topology.adjacency.get(u, [])):
                    link = self.topology.links.get((u, v))
                    if link is None or not link.profile.enabled:
                        continue
                    nd = cur_d + link.profile.cost
                    nh = hops[u] + 1
                    candidate_fh = [v] if u == src else first_hops[u]
                    if nd < dist.get(v, float("inf")):
                        dist[v] = nd
                        hops[v] = nh
                        first_hops[v] = list(candidate_fh)
                        heapq.heappush(pq, (nd, v))
                    elif abs(nd - dist.get(v, float("inf"))) < 1e-9:
                        for fh in candidate_fh:
                            if fh not in first_hops[v]:
                                first_hops[v].append(fh)
            node_table: Dict[str, List[RouteEntry]] = {}
            for dst, cost in dist.items():
                if dst == src:
                    continue
                node_table[dst] = [
                    RouteEntry(destination=dst, next_hop=fh, cost=cost, hop_count=hops[dst])
                    for fh in sorted(first_hops[dst])
                ]
            tables[src] = node_table
        self.routing_tables = tables

    def send(
        self,
        src: str,
        dst: str,
        kind: str,
        payload: object,
        tick: int,
        protocol: str = "RPC",
        src_port: int = 0,
        dst_port: int = 0,
        seq: int = 0,
        ack: int = 0,
        flags: PacketFlags = PacketFlags.NONE,
        lamport_ts: int = 0,
        vector_ts: Optional[Dict[str, int]] = None,
    ) -> Optional[Packet]:
        """Inject a new packet from src toward dst through the virtual router."""
        if src not in self.up_nodes:
            return None

        resolved_dst = dst
        if dst.endswith(".local"):
            res = self.dns.resolve(src, dst, tick)
            if res is None:
                self.dropped_packets += 1
                self.pcap_trace.append(TraceRecord(tick, "DNS_FAIL", "-", src, dst, kind, "NXDOMAIN"))
                return None
            resolved_dst = res[0]

        self._seq_counter += 1
        pid = f"pkt-{tick}-{self._seq_counter}"
        pkt = Packet(
            packet_id=pid,
            src_node=src,
            dst_node=resolved_dst,
            kind=kind,
            payload=payload,
            created_tick=tick,
            frame=FrameHeader(
                src_mac=self.topology.macs.get(src, "00:00:00:00:00:00"),
                dst_mac=self.topology.macs.get(resolved_dst, "ff:ff:ff:ff:ff:ff"),
            ),
            network=NetworkHeader(
                src_ip=self.topology.ips.get(src, "10.0.0.0"),
                dst_ip=self.topology.ips.get(resolved_dst, "10.0.0.0"),
            ),
            transport=TransportHeader(
                protocol=protocol,
                src_port=src_port,
                dst_port=dst_port,
                seq=seq,
                ack=ack,
                flags=flags,
            ),
            lamport_ts=lamport_ts,
            vector_ts=dict(vector_ts) if vector_ts else {},
        )

        if resolved_dst == src:
            pkt.deliver_tick = tick
            self.inboxes[src].append(pkt)
            self.delivered_packets += 1
            return pkt

        self._forward_hop(src, pkt, tick)
        return pkt

    def _forward_hop(self, current_node: str, pkt: Packet, tick: int) -> None:
        """Select ECMP next hop and schedule packet onto the VirtualLink."""
        if pkt.decrement_ttl() <= 0:
            self.dropped_packets += 1
            self.pcap_trace.append(
                TraceRecord(tick, "TTL_EXPIRED", pkt.packet_id, pkt.src_node, pkt.dst_node, pkt.kind, current_node)
            )
            return

        routes = self.routing_tables.get(current_node, {}).get(pkt.dst_node)
        if not routes:
            self.dropped_packets += 1
            self.pcap_trace.append(
                TraceRecord(tick, "NO_ROUTE", pkt.packet_id, pkt.src_node, pkt.dst_node, pkt.kind, current_node)
            )
            return

        chosen = self.rng.choice(routes)
        link = self.topology.links.get((current_node, chosen.next_hop))
        if link is None:
            self.dropped_packets += 1
            return

        res = link.transmit(pkt, tick, self.rng)
        if not res.packets:
            self.dropped_packets += 1
            self.pcap_trace.append(
                TraceRecord(
                    tick,
                    "DROP",
                    pkt.packet_id,
                    current_node,
                    chosen.next_hop,
                    pkt.kind,
                    res.reason,
                )
            )
            return

        for emitted in res.packets:
            self._seq_counter += 1
            heapq.heappush(
                self.in_flight,
                (emitted.deliver_tick, self._seq_counter, chosen.next_hop, emitted.packet_id, emitted),
            )
            self.pcap_trace.append(
                TraceRecord(
                    tick,
                    "TX",
                    emitted.packet_id,
                    current_node,
                    chosen.next_hop,
                    emitted.kind,
                    f"eta={emitted.deliver_tick}",
                )
            )

    def deliver_ready(self, tick: int) -> List[Packet]:
        """Advance wire queue, route intermediate hops, reassemble fragments, and fill RX inboxes."""
        if tick - self.last_route_tick >= self.route_recompute_interval:
            self.recompute_routes(tick)

        delivered_now: List[Packet] = []
        while self.in_flight and self.in_flight[0][0] <= tick:
            _, _, hop_node, _, pkt = heapq.heappop(self.in_flight)
            if hop_node not in self.up_nodes:
                self.dropped_packets += 1
                self.pcap_trace.append(
                    TraceRecord(tick, "NODE_DOWN_DROP", pkt.packet_id, pkt.src_node, hop_node, pkt.kind, "DOWN")
                )
                continue

            if hop_node != pkt.dst_node:
                self._forward_hop(hop_node, pkt, tick)
                continue

            if not pkt.verify_checksum():
                self.corrupted_rejected += 1
                self.dropped_packets += 1
                self.pcap_trace.append(
                    TraceRecord(tick, "CRC_DROP", pkt.packet_id, pkt.src_node, pkt.dst_node, pkt.kind, "BAD_CRC")
                )
                continue

            if pkt.transport and (pkt.transport.flags & PacketFlags.FRAGMENT) and pkt.network:
                key = (pkt.src_node, pkt.network.frag_id)
                self.frag_buffers[key].append(pkt)
                ok, full_pkt = Packet.reassemble(self.frag_buffers[key])
                if not ok or full_pkt is None:
                    continue
                self.frag_buffers.pop(key, None)
                pkt = full_pkt

            self.inboxes[hop_node].append(pkt)
            delivered_now.append(pkt)
            self.delivered_packets += 1
            self.pcap_trace.append(
                TraceRecord(tick, "RX", pkt.packet_id, pkt.src_node, hop_node, pkt.kind, "DELIVERED")
            )
        return delivered_now

    def drain_inbox(self, node_id: str) -> List[Packet]:
        """Pop all buffered packets delivered to node_id."""
        items = list(self.inboxes.get(node_id, []))
        self.inboxes[node_id] = []
        return items

    def snapshot(self) -> Dict[str, object]:
        """Capture exact snapshot of topology links, DNS, wire heap, and RX buffers."""
        return {
            "links": {k: v.snapshot() for k, v in self.topology.links.items()},
            "dns": self.dns.snapshot(),
            "in_flight": [
                (d, seq, hop, pid, pkt.clone(pkt.packet_id, duplicate_flag=False))
                for d, seq, hop, pid, pkt in self.in_flight
            ],
            "seq_counter": self._seq_counter,
            "inboxes": {
                k: [p.clone(p.packet_id, duplicate_flag=False) for p in v]
                for k, v in self.inboxes.items()
            },
            "frag_buffers": {
                k: [p.clone(p.packet_id, duplicate_flag=False) for p in v]
                for k, v in self.frag_buffers.items()
            },
            "up_nodes": set(self.up_nodes),
            "routing_tables": {
                s: {d: list(entries) for d, entries in tbl.items()}
                for s, tbl in self.routing_tables.items()
            },
            "pcap_len": len(self.pcap_trace),
            "dropped_packets": self.dropped_packets,
            "delivered_packets": self.delivered_packets,
            "corrupted_rejected": self.corrupted_rejected,
            "last_route_tick": self.last_route_tick,
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore virtual router state from snapshot."""
        for k, link_snap in snap["links"].items():  # type: ignore[union-attr]
            self.topology.links[k].restore(link_snap)
        self.dns.restore(snap["dns"])  # type: ignore[arg-type]
        self.in_flight = [
            (d, seq, hop, pid, pkt.clone(pkt.packet_id, duplicate_flag=False))
            for d, seq, hop, pid, pkt in snap["in_flight"]  # type: ignore[union-attr]
        ]
        heapq.heapify(self.in_flight)
        self._seq_counter = int(snap["seq_counter"])  # type: ignore[arg-type]
        self.inboxes = defaultdict(list)
        for k, pkts in snap["inboxes"].items():  # type: ignore[union-attr]
            self.inboxes[k] = [p.clone(p.packet_id, duplicate_flag=False) for p in pkts]
        self.frag_buffers = defaultdict(list)
        for k, pkts in snap["frag_buffers"].items():  # type: ignore[union-attr]
            self.frag_buffers[k] = [p.clone(p.packet_id, duplicate_flag=False) for p in pkts]
        self.up_nodes = set(snap["up_nodes"])  # type: ignore[arg-type]
        self.routing_tables = {
            s: {d: list(entries) for d, entries in tbl.items()}
            for s, tbl in snap["routing_tables"].items()  # type: ignore[union-attr]
        }
        pcap_len = int(snap["pcap_len"])  # type: ignore[arg-type]
        self.pcap_trace = self.pcap_trace[:pcap_len]
        self.dropped_packets = int(snap["dropped_packets"])  # type: ignore[arg-type]
        self.delivered_packets = int(snap["delivered_packets"])  # type: ignore[arg-type]
        self.corrupted_rejected = int(snap["corrupted_rejected"])  # type: ignore[arg-type]
        self.last_route_tick = int(snap["last_route_tick"])  # type: ignore[arg-type]
