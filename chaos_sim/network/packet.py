"""Virtualized L2/L3/L4 packet model with checksums, fragmentation, and corruption."""

from __future__ import annotations

import json
import zlib
from dataclasses import dataclass, field, replace
from enum import IntFlag
from typing import Any, Dict, List, Optional, Tuple


class PacketFlags(IntFlag):
    """Bitflags representing transport control signals and fault tags."""

    NONE = 0
    SYN = 1 << 0
    ACK = 1 << 1
    FIN = 1 << 2
    RST = 1 << 3
    PSH = 1 << 4
    DUPLICATE = 1 << 5
    CORRUPTED = 1 << 6
    FRAGMENT = 1 << 7


@dataclass(frozen=True)
class FrameHeader:
    """Virtual Data-Link (L2) header with MAC and VLAN tags."""

    src_mac: str
    dst_mac: str
    vlan_id: int = 1
    ethertype: int = 0x0800


@dataclass(frozen=True)
class NetworkHeader:
    """Virtual Network (L3) header with virtual IP, TTL, DSCP, and fragmentation."""

    src_ip: str
    dst_ip: str
    ttl: int = 64
    dscp: int = 0
    frag_id: int = 0
    frag_offset: int = 0
    more_fragments: bool = False


@dataclass(frozen=True)
class TransportHeader:
    """Virtual Transport (L4) header with ports, sequence/ACK numbers, and window."""

    protocol: str = "RPC"
    src_port: int = 0
    dst_port: int = 0
    seq: int = 0
    ack: int = 0
    window: int = 64
    flags: PacketFlags = PacketFlags.NONE


@dataclass
class Packet:
    """Complete virtual packet traversing the simulated network stack."""

    packet_id: str
    src_node: str
    dst_node: str
    kind: str
    payload: Any
    created_tick: int
    deliver_tick: int = 0
    frame: Optional[FrameHeader] = None
    network: Optional[NetworkHeader] = None
    transport: Optional[TransportHeader] = None
    checksum: int = 0
    raw_bytes: bytes = b""
    trace_hops: List[str] = field(default_factory=list)
    lamport_ts: int = 0
    vector_ts: Dict[str, int] = field(default_factory=dict)
    size_bytes: int = 64

    def __post_init__(self) -> None:
        """Compute canonical raw payload bytes and CRC32 checksum if unset."""
        if not self.raw_bytes:
            encoded = json.dumps(
                {"kind": self.kind, "payload": self.payload},
                sort_keys=True,
                default=str,
            ).encode("utf-8")
            self.raw_bytes = encoded
            self.size_bytes = max(64, 40 + len(encoded))
        if self.checksum == 0:
            self.checksum = zlib.crc32(self.raw_bytes) & 0xFFFFFFFF

    def verify_checksum(self) -> bool:
        """Verify payload integrity against recorded CRC32 checksum."""
        actual = zlib.crc32(self.raw_bytes) & 0xFFFFFFFF
        return actual == self.checksum

    def corrupt_byte(self, offset: int, mask: int = 0xFF) -> None:
        """Mutate raw_bytes at offset to simulate unmasked wire corruption."""
        if not self.raw_bytes:
            return
        idx = offset % len(self.raw_bytes)
        buf = bytearray(self.raw_bytes)
        buf[idx] ^= mask
        self.raw_bytes = bytes(buf)
        if self.transport is not None:
            self.transport = replace(
                self.transport,
                flags=self.transport.flags | PacketFlags.CORRUPTED,
            )

    def decrement_ttl(self) -> int:
        """Decrement virtual L3 TTL when traversing a router hop."""
        if self.network is None:
            return 64
        new_ttl = self.network.ttl - 1
        self.network = replace(self.network, ttl=new_ttl)
        return new_ttl

    def clone(self, new_packet_id: str, duplicate_flag: bool = True) -> "Packet":
        """Clone packet with independent mutable metadata for duplication or retransmission."""
        tp = self.transport
        if tp is not None and duplicate_flag:
            tp = replace(tp, flags=tp.flags | PacketFlags.DUPLICATE)
        return Packet(
            packet_id=new_packet_id,
            src_node=self.src_node,
            dst_node=self.dst_node,
            kind=self.kind,
            payload=json.loads(json.dumps(self.payload, default=str))
            if isinstance(self.payload, (dict, list))
            else self.payload,
            created_tick=self.created_tick,
            deliver_tick=self.deliver_tick,
            frame=self.frame,
            network=self.network,
            transport=tp,
            checksum=self.checksum,
            raw_bytes=self.raw_bytes,
            trace_hops=list(self.trace_hops),
            lamport_ts=self.lamport_ts,
            vector_ts=dict(self.vector_ts),
            size_bytes=self.size_bytes,
        )

    def fragment(self, mtu_bytes: int, frag_id: int) -> List["Packet"]:
        """Split packet raw bytes into MTU-sized virtual fragments."""
        header_overhead = 40
        max_chunk = max(16, mtu_bytes - header_overhead)
        if len(self.raw_bytes) <= max_chunk:
            return [self.clone(self.packet_id, duplicate_flag=False)]

        chunks: List[Packet] = []
        total = len(self.raw_bytes)
        offset = 0
        part = 0
        while offset < total:
            end = min(total, offset + max_chunk)
            chunk_bytes = self.raw_bytes[offset:end]
            more = end < total
            net = self.network or NetworkHeader(src_ip="10.0.0.1", dst_ip="10.0.0.2")
            frag_net = replace(
                net,
                frag_id=frag_id,
                frag_offset=offset,
                more_fragments=more,
            )
            tp = self.transport or TransportHeader()
            frag_tp = replace(tp, flags=tp.flags | PacketFlags.FRAGMENT)
            frag = Packet(
                packet_id=f"{self.packet_id}#f{part}",
                src_node=self.src_node,
                dst_node=self.dst_node,
                kind=self.kind,
                payload=self.payload,
                created_tick=self.created_tick,
                deliver_tick=self.deliver_tick,
                frame=self.frame,
                network=frag_net,
                transport=frag_tp,
                checksum=zlib.crc32(chunk_bytes) & 0xFFFFFFFF,
                raw_bytes=chunk_bytes,
                trace_hops=list(self.trace_hops),
                lamport_ts=self.lamport_ts,
                vector_ts=dict(self.vector_ts),
                size_bytes=header_overhead + len(chunk_bytes),
            )
            chunks.append(frag)
            offset = end
            part += 1
        return chunks

    @staticmethod
    def reassemble(fragments: List["Packet"]) -> Tuple[bool, Optional["Packet"]]:
        """Attempt to reassemble fragmented packets into the original packet."""
        if not fragments:
            return False, None
        ordered = sorted(
            fragments,
            key=lambda p: p.network.frag_offset if p.network else 0,
        )
        expected_offset = 0
        assembled = bytearray()
        for frag in ordered:
            if frag.network is None:
                return False, None
            if not frag.verify_checksum():
                return False, None
            if frag.network.frag_offset != expected_offset:
                return False, None
            assembled.extend(frag.raw_bytes)
            expected_offset += len(frag.raw_bytes)
        if ordered[-1].network and ordered[-1].network.more_fragments:
            return False, None
        head = ordered[0]
        raw = bytes(assembled)
        try:
            decoded = json.loads(raw.decode("utf-8"))
            kind = decoded.get("kind", head.kind)
            payload = decoded.get("payload", head.payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False, None
        rebuilt_net = (
            replace(head.network, frag_id=0, frag_offset=0, more_fragments=False)
            if head.network
            else None
        )
        rebuilt_tp = (
            replace(head.transport, flags=head.transport.flags & ~PacketFlags.FRAGMENT)
            if head.transport
            else None
        )
        pkt = Packet(
            packet_id=head.packet_id.split("#f")[0],
            src_node=head.src_node,
            dst_node=head.dst_node,
            kind=kind,
            payload=payload,
            created_tick=head.created_tick,
            deliver_tick=max(f.deliver_tick for f in ordered),
            frame=head.frame,
            network=rebuilt_net,
            transport=rebuilt_tp,
            checksum=zlib.crc32(raw) & 0xFFFFFFFF,
            raw_bytes=raw,
            trace_hops=list(ordered[-1].trace_hops),
            lamport_ts=head.lamport_ts,
            vector_ts=dict(head.vector_ts),
        )
        return True, pkt
