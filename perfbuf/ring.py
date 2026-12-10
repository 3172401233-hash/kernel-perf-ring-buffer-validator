"""Single-producer/single-consumer bounded ring buffer.

The ring mirrors the perf ``perf_event_ring_page`` layout at the level that
matters for correctness:

* fixed, pre-allocated memory (``capacity * slot_bytes``);
* a monotonically increasing producer sequence number assigned to *every*
  record attempt, so a consumer can prove gaps instead of guessing;
* two overflow policies, ``drop`` (PERF_RECORD_LOST semantics) and
  ``overwrite`` (writable/flight-recorder semantics);
* a checksum published last, modelling the NMI writer's memory barrier so a
  reader can detect a torn slot rather than consume a half-written record.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass
from enum import Enum

from .losses import LossKind, LossLedger


class RingPolicy(str, Enum):
    DROP = "drop"
    OVERWRITE = "overwrite"


POLICY_DROP = RingPolicy.DROP
POLICY_OVERWRITE = RingPolicy.OVERWRITE


class TornRecordError(RuntimeError):
    """Raised when checksum validation fails on a slot."""


@dataclass(frozen=True)
class Record:
    seq: int
    event_type: str
    cpu: int
    pid: int
    tid: int
    pid_token: int
    tid_token: int
    timestamp_ns: int
    generation: int
    stack: tuple[int, ...]
    payload: bytes
    checksum: int

    def fingerprint(self) -> bytes:
        """Bytes covered by the checksum (everything except the checksum)."""
        parts = [
            self.seq.to_bytes(8, "little", signed=False),
            self.event_type.encode("utf-8"),
            self.cpu.to_bytes(4, "little", signed=True),
            self.pid.to_bytes(4, "little", signed=True),
            self.tid.to_bytes(4, "little", signed=True),
            self.pid_token.to_bytes(8, "little", signed=False),
            self.tid_token.to_bytes(8, "little", signed=False),
            self.timestamp_ns.to_bytes(8, "little", signed=False),
            self.generation.to_bytes(4, "little", signed=False),
            b",".join(str(addr).encode("ascii") for addr in self.stack),
            self.payload,
        ]
        return b"|".join(parts)

    @staticmethod
    def compute_checksum(fingerprint: bytes) -> int:
        return zlib.crc32(fingerprint)


@dataclass(frozen=True)
class RingStats:
    event_type: str
    capacity: int
    slot_bytes: int
    policy: RingPolicy
    produced: int          # total produce() attempts
    enqueued: int          # records that occupied a slot
    consumed: int          # records successfully drained
    dropped: int           # drop-policy rejections
    overwritten: int       # unread records displaced in overwrite mode
    torn: int              # slots that failed checksum validation
    unconsumed: int        # records currently waiting in the ring
    read_cursor: int       # absolute logical read position
    write_cursor: int      # absolute logical write position

    @property
    def memory_bytes(self) -> int:
        return self.capacity * self.slot_bytes

    @property
    def utilization(self) -> float:
        return self.unconsumed / self.capacity


class RingBuffer:
    """Bounded SPSC ring with explicit loss accounting."""

    def __init__(self, event_type: str, capacity: int, slot_bytes: int,
                 policy: RingPolicy = RingPolicy.DROP,
                 ledger: LossLedger | None = None,
                 window_id: int = 0) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        if slot_bytes <= 0:
            raise ValueError("slot_bytes must be positive")
        self.event_type = event_type
        self.capacity = capacity
        self.slot_bytes = slot_bytes
        self.policy = policy
        self.ledger = ledger if ledger is not None else LossLedger()
        self.window_id = window_id

        self._slots: list[Record | None] = [None] * capacity
        # Absolute logical cursors; physical index is cursor % capacity.
        self._write_cursor = 0
        self._read_cursor = 0
        self._produced = 0
        self._enqueued = 0
        self._consumed = 0
        self._dropped = 0
        self._overwritten = 0
        self._torn = 0

    # ------------------------------------------------------------------ #
    # Producer side (NMI context): no allocation on the fast path beyond
    # building the record itself; never blocks.
    # ------------------------------------------------------------------ #
    def produce(self, *, event_type: str, cpu: int, pid: int, tid: int,
                pid_token: int, tid_token: int, timestamp_ns: int,
                generation: int, stack: tuple[int, ...] = (),
                payload: bytes = b"") -> Record | None:
        if len(payload) > self.slot_bytes:
            raise ValueError(
                f"payload {len(payload)} bytes exceeds slot_bytes {self.slot_bytes}"
            )
        seq = self._produced
        self._produced += 1
        record = self._build_record(
            seq, event_type, cpu, pid, tid, pid_token, tid_token,
            timestamp_ns, generation, stack, payload,
        )

        if self._is_full():
            if self.policy is RingPolicy.DROP:
                self._dropped += 1
                self.ledger.record(
                    LossKind.RING_DROP, event_type, seq, self.window_id,
                    reason=f"ring full at capacity {self.capacity}",
                )
                return None
            # Overwrite: displace the oldest unread record.
            victim = self._slots[self._read_cursor % self.capacity]
            assert victim is not None
            self._overwritten += 1
            self.ledger.record(
                LossKind.RING_OVERWRITE, event_type, victim.seq, self.window_id,
                reason=f"displaced by seq {seq}",
            )
            self._read_cursor += 1

        index = self._write_cursor % self.capacity
        # Payload lands first; the record (with checksum) is the publish point.
        self._slots[index] = record
        self._write_cursor += 1
        self._enqueued += 1
        return record

    @staticmethod
    def _build_record(seq, event_type, cpu, pid, tid, pid_token, tid_token,
                      timestamp_ns, generation, stack, payload) -> Record:
        provisional = Record(
            seq=seq, event_type=event_type, cpu=cpu, pid=pid, tid=tid,
            pid_token=pid_token, tid_token=tid_token,
            timestamp_ns=timestamp_ns, generation=generation,
            stack=tuple(stack), payload=bytes(payload), checksum=0,
        )
        checksum = Record.compute_checksum(provisional.fingerprint())
        return Record(
            seq=seq, event_type=event_type, cpu=cpu, pid=pid, tid=tid,
            pid_token=pid_token, tid_token=tid_token,
            timestamp_ns=timestamp_ns, generation=generation,
            stack=tuple(stack), payload=bytes(payload), checksum=checksum,
        )

    # ------------------------------------------------------------------ #
    # Consumer side
    # ------------------------------------------------------------------ #
    def drain(self, max_records: int | None = None) -> list[Record]:
        """Return the currently readable records in sequence order.

        A slot whose checksum does not match means an NMI write tore through
        the read; it is ledgered, counted and skipped, never silently merged
        into output.
        """
        out: list[Record] = []
        while self._read_cursor < self._write_cursor:
            if max_records is not None and len(out) >= max_records:
                break
            index = self._read_cursor % self.capacity
            record = self._slots[index]
            assert record is not None
            expected = Record.compute_checksum(record.fingerprint())
            if record.checksum != expected:
                self._torn += 1
                self.ledger.record(
                    LossKind.TORN_READ, record.event_type, record.seq,
                    self.window_id, reason="checksum mismatch",
                )
            else:
                out.append(record)
                self._consumed += 1
            # Release the slot before advancing, matching consumer head update.
            self._slots[index] = None
            self._read_cursor += 1
        return out

    def simulate_torn_slot(self) -> int:
        """Corrupt the next readable slot (fault injection for NMI races)."""
        if self._read_cursor >= self._write_cursor:
            raise RuntimeError("no readable slot to corrupt")
        index = self._read_cursor % self.capacity
        record = self._slots[index]
        assert record is not None
        object.__setattr__(record, "payload", b"\x00" + record.payload[1:])
        return record.seq

    # ------------------------------------------------------------------ #
    # Introspection / reconciliation
    # ------------------------------------------------------------------ #
    def _is_full(self) -> bool:
        return (self._write_cursor - self._read_cursor) >= self.capacity

    @property
    def unconsumed(self) -> int:
        return self._write_cursor - self._read_cursor

    @property
    def memory_bytes(self) -> int:
        return self.capacity * self.slot_bytes

    def stats(self) -> RingStats:
        return RingStats(
            event_type=self.event_type,
            capacity=self.capacity,
            slot_bytes=self.slot_bytes,
            policy=self.policy,
            produced=self._produced,
            enqueued=self._enqueued,
            consumed=self._consumed,
            dropped=self._dropped,
            overwritten=self._overwritten,
            torn=self._torn,
            unconsumed=self.unconsumed,
            read_cursor=self._read_cursor,
            write_cursor=self._write_cursor,
        )

    def reconcile(self) -> None:
        """Assert the sequence-number accounting closes.

        produced == consumed + dropped + overwritten + torn + unconsumed
        """
        accounted = (
            self._consumed + self._dropped + self._overwritten
            + self._torn + self.unconsumed
        )
        if accounted != self._produced:
            raise AssertionError(
                f"ring accounting mismatch: produced={self._produced} "
                f"accounted={accounted}"
            )
