"""Explicit loss ledger.

A sample may leave the pipeline at several well-defined points.  Each loss is
emitted as a :class:`LossEvent` instead of being silently dropped, so a window
report can reconcile producer sequence numbers against observed losses.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class LossKind(str, Enum):
    RING_DROP = "ring_drop"                 # drop policy: ring was full
    RING_OVERWRITE = "ring_overwrite"       # overwrite policy: unread record displaced
    TORN_READ = "torn_read"                 # checksum failed while NMI overwrote the slot
    SEQUENCE_GAP = "sequence_gap"           # consumer saw a discontinuity in seq numbers
    UNRESOLVED_IDENTITY = "unresolved_identity"  # pid/tid token unknown or evicted
    LATE_OUT_OF_WINDOW = "late_out_of_window"    # arrived after the ordering watermark
    STALE_GENERATION = "stale_generation"        # record from a previous sampling generation


@dataclass(frozen=True)
class LossEvent:
    kind: LossKind
    event_type: str
    seq: int
    window_id: int
    reason: str


@dataclass
class LossLedger:
    _events: list[LossEvent] = field(default_factory=list)

    def record(self, kind: LossKind, event_type: str, seq: int,
               window_id: int, reason: str) -> LossEvent:
        event = LossEvent(kind, event_type, seq, window_id, reason)
        self._events.append(event)
        return event

    def events(self) -> tuple[LossEvent, ...]:
        return tuple(self._events)

    def count(self, kind: LossKind) -> int:
        return sum(1 for event in self._events if event.kind == kind)

    def total(self) -> int:
        return len(self._events)

    def snapshot(self) -> tuple[LossEvent, ...]:
        return tuple(self._events)
