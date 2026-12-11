"""Reliable virtual transport stack: sliding window, SYN/ACK/FIN, AIMD congestion, RTO."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from chaos_sim.network.packet import Packet, PacketFlags
from chaos_sim.network.router import VirtualRouter


class ConnectionState(str, Enum):
    """Virtual TCP-inspired connection state."""

    CLOSED = "CLOSED"
    SYN_SENT = "SYN_SENT"
    SYN_RECEIVED = "SYN_RECEIVED"
    ESTABLISHED = "ESTABLISHED"
    FIN_WAIT = "FIN_WAIT"
    RESET = "RESET"


@dataclass
class PendingSegment:
    """In-flight unacknowledged reliable transport segment with exponential backoff RTO."""

    seq: int
    kind: str
    payload: Any
    flags: PacketFlags
    sent_tick: int
    rto_ticks: int
    retries: int = 0

    def copy(self) -> "PendingSegment":
        """Create an independent snapshot copy."""
        return PendingSegment(
            seq=self.seq,
            kind=self.kind,
            payload=self.payload,
            flags=self.flags,
            sent_tick=self.sent_tick,
            rto_ticks=self.rto_ticks,
            retries=self.retries,
        )


@dataclass
class ReliableSocket:
    """Ordered, deduplicated reliable byte/message stream over VirtualRouter."""

    local_node: str
    remote_node: str
    local_port: int
    remote_port: int
    state: ConnectionState = ConnectionState.CLOSED
    next_seq: int = 1
    recv_next_seq: int = 1
    cwnd: int = 4
    ssthresh: int = 16
    base_rto: int = 3
    max_retries: int = 6
    unacked: Dict[int, PendingSegment] = field(default_factory=dict)
    send_buffer: List[Tuple[str, Any]] = field(default_factory=list)
    reorder_buffer: Dict[int, Packet] = field(default_factory=dict)
    delivered_app_msgs: List[Tuple[str, Any]] = field(default_factory=list)
    retransmissions: int = 0
    acks_received: int = 0
    duplicates_ignored: int = 0

    def connect(self, router: VirtualRouter, tick: int) -> None:
        """Initiate virtual 3-way handshake with SYN."""
        if self.state != ConnectionState.CLOSED:
            return
        self.state = ConnectionState.SYN_SENT
        seg = PendingSegment(
            seq=self.next_seq,
            kind="__SYN__",
            payload={"port": self.local_port},
            flags=PacketFlags.SYN,
            sent_tick=tick,
            rto_ticks=self.base_rto,
        )
        self.unacked[self.next_seq] = seg
        self.next_seq += 1
        self._transmit_segment(router, seg, tick)

    def send(self, kind: str, payload: Any, router: VirtualRouter, tick: int) -> bool:
        """Queue an application message and flush up to cwnd."""
        if self.state == ConnectionState.RESET:
            return False
        if self.state == ConnectionState.CLOSED:
            self.connect(router, tick)
        self.send_buffer.append((kind, payload))
        self.flush(router, tick)
        return True

    def close(self, router: VirtualRouter, tick: int) -> None:
        """Send FIN control segment to close stream gracefully."""
        if self.state not in (ConnectionState.ESTABLISHED, ConnectionState.SYN_SENT):
            return
        self.state = ConnectionState.FIN_WAIT
        seg = PendingSegment(
            seq=self.next_seq,
            kind="__FIN__",
            payload=None,
            flags=PacketFlags.FIN,
            sent_tick=tick,
            rto_ticks=self.base_rto,
        )
        self.unacked[self.next_seq] = seg
        self.next_seq += 1
        self._transmit_segment(router, seg, tick)

    def flush(self, router: VirtualRouter, tick: int) -> None:
        """Transmit buffered messages up to congestion window limit."""
        if self.state != ConnectionState.ESTABLISHED:
            return
        while self.send_buffer and len(self.unacked) < max(1, self.cwnd):
            kind, payload = self.send_buffer.pop(0)
            seg = PendingSegment(
                seq=self.next_seq,
                kind=kind,
                payload=payload,
                flags=PacketFlags.PSH,
                sent_tick=tick,
                rto_ticks=self.base_rto,
            )
            self.unacked[self.next_seq] = seg
            self.next_seq += 1
            self._transmit_segment(router, seg, tick)

    def _transmit_segment(self, router: VirtualRouter, seg: PendingSegment, tick: int) -> None:
        """Transmit a segment through VirtualRouter."""
        router.send(
            src=self.local_node,
            dst=self.remote_node,
            kind=seg.kind,
            payload=seg.payload,
            tick=tick,
            protocol="TCP",
            src_port=self.local_port,
            dst_port=self.remote_port,
            seq=seg.seq,
            ack=self.recv_next_seq,
            flags=seg.flags,
        )

    def _send_ack(self, router: VirtualRouter, tick: int, flags: PacketFlags = PacketFlags.ACK) -> None:
        """Emit cumulative ACK for highest contiguous received sequence number."""
        router.send(
            src=self.local_node,
            dst=self.remote_node,
            kind="__ACK__",
            payload=None,
            tick=tick,
            protocol="TCP",
            src_port=self.local_port,
            dst_port=self.remote_port,
            seq=self.next_seq,
            ack=self.recv_next_seq,
            flags=flags,
        )

    def on_packet(self, pkt: Packet, router: VirtualRouter, tick: int) -> None:
        """Process incoming transport segment, update state machine, and emit ACK."""
        tp = pkt.transport
        if tp is None or tp.protocol != "TCP":
            return

        if tp.flags & PacketFlags.RST:
            self.state = ConnectionState.RESET
            self.unacked.clear()
            return

        if tp.flags & PacketFlags.ACK:
            acked_seqs = [s for s in self.unacked if s < tp.ack]
            if acked_seqs:
                for s in acked_seqs:
                    self.unacked.pop(s, None)
                self.acks_received += len(acked_seqs)
                # AIMD congestion window growth
                if self.cwnd < self.ssthresh:
                    self.cwnd += 1
                elif len(acked_seqs) > 0:
                    self.cwnd += 1

        if (tp.flags & PacketFlags.SYN) and (tp.flags & PacketFlags.ACK):
            if self.state == ConnectionState.SYN_SENT:
                self.state = ConnectionState.ESTABLISHED
                self.recv_next_seq = max(self.recv_next_seq, tp.seq + 1)
                self._send_ack(router, tick)
                self.flush(router, tick)
            return

        if tp.flags & PacketFlags.SYN:
            if self.state in (ConnectionState.CLOSED, ConnectionState.SYN_SENT):
                self.state = ConnectionState.ESTABLISHED
                self.recv_next_seq = max(self.recv_next_seq, tp.seq + 1)
                self._send_ack(router, tick, flags=PacketFlags.SYN | PacketFlags.ACK)
                self.flush(router, tick)
            elif self.state == ConnectionState.ESTABLISHED and tp.seq + 1 <= self.recv_next_seq:
                # Re-send SYN|ACK when peer retransmits SYN after a dropped SYN|ACK.
                self._send_ack(router, tick, flags=PacketFlags.SYN | PacketFlags.ACK)
            return

        if tp.flags & PacketFlags.FIN:
            self.recv_next_seq = max(self.recv_next_seq, tp.seq + 1)
            self._send_ack(router, tick)
            self.state = ConnectionState.CLOSED
            return

        if tp.seq > 0 and pkt.kind != "__ACK__":
            if tp.seq < self.recv_next_seq or tp.seq in self.reorder_buffer:
                self.duplicates_ignored += 1
                self._send_ack(router, tick)
                return
            self.reorder_buffer[tp.seq] = pkt
            while self.recv_next_seq in self.reorder_buffer:
                ready_pkt = self.reorder_buffer.pop(self.recv_next_seq)
                self.delivered_app_msgs.append((ready_pkt.kind, ready_pkt.payload))
                self.recv_next_seq += 1
            self._send_ack(router, tick)

    def tick_timers(self, router: VirtualRouter, tick: int) -> None:
        """Retransmit expired unacknowledged segments with AIMD backoff."""
        if self.state == ConnectionState.RESET:
            return
        for seq in sorted(self.unacked.keys()):
            seg = self.unacked[seq]
            if tick - seg.sent_tick >= seg.rto_ticks:
                if seg.retries >= self.max_retries:
                    self.state = ConnectionState.RESET
                    self.unacked.clear()
                    return
                seg.retries += 1
                seg.sent_tick = tick
                seg.rto_ticks = min(32, seg.rto_ticks * 2)
                self.ssthresh = max(2, self.cwnd // 2)
                self.cwnd = 1
                self.retransmissions += 1
                self._transmit_segment(router, seg, tick)
        self.flush(router, tick)

    def pop_messages(self) -> List[Tuple[str, Any]]:
        """Retrieve and clear ordered application-level messages."""
        msgs = list(self.delivered_app_msgs)
        self.delivered_app_msgs.clear()
        return msgs

    def snapshot(self) -> Dict[str, object]:
        """Capture deterministic socket snapshot."""
        return {
            "state": self.state,
            "next_seq": self.next_seq,
            "recv_next_seq": self.recv_next_seq,
            "cwnd": self.cwnd,
            "ssthresh": self.ssthresh,
            "unacked": {k: v.copy() for k, v in self.unacked.items()},
            "send_buffer": list(self.send_buffer),
            "reorder_buffer": {
                k: p.clone(p.packet_id, duplicate_flag=False)
                for k, p in self.reorder_buffer.items()
            },
            "delivered_app_msgs": list(self.delivered_app_msgs),
            "retransmissions": self.retransmissions,
            "acks_received": self.acks_received,
            "duplicates_ignored": self.duplicates_ignored,
        }

    def restore(self, snap: Dict[str, object]) -> None:
        """Restore socket state from snapshot."""
        self.state = snap["state"]  # type: ignore[assignment]
        self.next_seq = int(snap["next_seq"])  # type: ignore[arg-type]
        self.recv_next_seq = int(snap["recv_next_seq"])  # type: ignore[arg-type]
        self.cwnd = int(snap["cwnd"])  # type: ignore[arg-type]
        self.ssthresh = int(snap["ssthresh"])  # type: ignore[arg-type]
        self.unacked = {k: v.copy() for k, v in snap["unacked"].items()}  # type: ignore[union-attr]
        self.send_buffer = list(snap["send_buffer"])  # type: ignore[arg-type]
        self.reorder_buffer = {
            k: p.clone(p.packet_id, duplicate_flag=False)
            for k, p in snap["reorder_buffer"].items()  # type: ignore[union-attr]
        }
        self.delivered_app_msgs = list(snap["delivered_app_msgs"])  # type: ignore[arg-type]
        self.retransmissions = int(snap["retransmissions"])  # type: ignore[arg-type]
        self.acks_received = int(snap["acks_received"])  # type: ignore[arg-type]
        self.duplicates_ignored = int(snap["duplicates_ignored"])  # type: ignore[arg-type]


class TransportManager:
    """Manages reliable virtual sockets across all nodes in a VirtualRouter."""

    def __init__(self, router: VirtualRouter) -> None:
        """Initialize transport manager bound to router."""
        self.router = router
        self.sockets: Dict[Tuple[str, str, int, int], ReliableSocket] = {}

    def get_socket(
        self, local_node: str, remote_node: str, local_port: int = 9000, remote_port: int = 9000
    ) -> ReliableSocket:
        """Get or create a ReliableSocket for (local_node, remote_node, ports)."""
        key = (local_node, remote_node, local_port, remote_port)
        if key not in self.sockets:
            self.sockets[key] = ReliableSocket(
                local_node=local_node,
                remote_node=remote_node,
                local_port=local_port,
                remote_port=remote_port,
            )
        return self.sockets[key]

    def step(self, tick: int) -> None:
        """Deliver incoming TCP segments to matching sockets and tick RTO timers."""
        for node_id in sorted(self.router.up_nodes):
            remaining: List[Packet] = []
            for pkt in self.router.drain_inbox(node_id):
                if pkt.transport and pkt.transport.protocol == "TCP":
                    sock = self.get_socket(
                        local_node=node_id,
                        remote_node=pkt.src_node,
                        local_port=pkt.transport.dst_port,
                        remote_port=pkt.transport.src_port,
                    )
                    sock.on_packet(pkt, self.router, tick)
                else:
                    remaining.append(pkt)
            self.router.inboxes[node_id] = remaining

        for key in sorted(self.sockets.keys()):
            if key[0] in self.router.up_nodes:
                self.sockets[key].tick_timers(self.router, tick)

    def snapshot(self) -> Dict[Tuple[str, str, int, int], Dict[str, object]]:
        """Capture snapshot of all sockets."""
        return {k: sock.snapshot() for k, sock in self.sockets.items()}

    def restore(self, snap: Dict[Tuple[str, str, int, int], Dict[str, object]]) -> None:
        """Restore all sockets from snapshot."""
        self.sockets = {}
        for key, s_snap in snap.items():
            sock = ReliableSocket(
                local_node=key[0],
                remote_node=key[1],
                local_port=key[2],
                remote_port=key[3],
            )
            sock.restore(s_snap)
            self.sockets[key] = sock
