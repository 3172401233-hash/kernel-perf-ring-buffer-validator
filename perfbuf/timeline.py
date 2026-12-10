"""Cross-CPU timeline merging for a single sampling generation.

Per-CPU clocks are coherent on Linux (synchronized TSC / ktime) but NMI
deliveries can still appear out of order at the collector because CPUs drain
at different moments.  The merger holds each record for at most
``reorder_window_ns`` of observed timestamp range: once a record older than
``max_ts - reorder_window_ns`` is emitted, anything even older that shows up
later is *late* and ledgered rather than inserted under an already-published
watermark (which is what makes flame graphs drift).

Records whose generation differs from the active one are stale and rejected up
front, so a new generation never inherits a previous generation's stacks.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass

from .losses import LossKind, LossLedger
from .ring import Record


@dataclass
class TimelineStats:
    accepted: int = 0
    reordered: int = 0
    late: int = 0
    stale_generation: int = 0
    watermark_ns: int = 0
    buffered: int = 0


class TimelineMerger:
    def __init__(self, generation: int, reorder_window_ns: int,
                 max_buffered: int, ledger: LossLedger,
                 window_id: int = 0) -> None:
        if reorder_window_ns < 0:
            raise ValueError("reorder_window_ns must be non-negative")
        if max_buffered <= 0:
            raise ValueError("max_buffered must be positive")
        self.generation = generation
        self.reorder_window_ns = reorder_window_ns
        self.max_buffered = max_buffered
        self.ledger = ledger
        self.window_id = window_id
        self._heap: list[tuple[int, int, Record]] = []
        self._max_ts = 0
        self._tie = 0
        self.stats = TimelineStats()

    def push(self, record: Record) -> list[Record]:
        """Offer one record; return any records that become emit-ready."""
        if record.generation != self.generation:
            self.stats.stale_generation += 1
            self.ledger.record(
                LossKind.STALE_GENERATION, record.event_type, record.seq,
                self.window_id,
                reason=(
                    f"record generation {record.generation} != "
                    f"active {self.generation}"
                ),
            )
            return []

        watermark = self._max_ts - self.reorder_window_ns
        if record.timestamp_ns < watermark:
            self.stats.late += 1
            self.ledger.record(
                LossKind.LATE_OUT_OF_WINDOW, record.event_type, record.seq,
                self.window_id,
                reason=(
                    f"ts {record.timestamp_ns} below watermark {watermark}"
                ),
            )
            return []

        if record.timestamp_ns < self._max_ts:
            self.stats.reordered += 1
        if len(self._heap) >= self.max_buffered:
            # Bounded defense: force the oldest record out to make room.
            emitted = self._pop_ready_upto(record.timestamp_ns, force_one=True)
        else:
            emitted = []
        self._max_ts = max(self._max_ts, record.timestamp_ns)
        heapq.heappush(
            self._heap, (record.timestamp_ns, self._tie, record)
        )
        self._tie += 1
        self.stats.accepted += 1
        emitted.extend(self._drain_inside_window())
        return emitted

    def flush(self) -> list[Record]:
        """Emit everything still buffered (window close / generation end)."""
        out = [heapq.heappop(self._heap)[2] for _ in range(len(self._heap))]
        self.stats.buffered = 0
        return out

    def _drain_inside_window(self) -> list[Record]:
        watermark = self._max_ts - self.reorder_window_ns
        out: list[Record] = []
        while self._heap and self._heap[0][0] < watermark:
            out.append(heapq.heappop(self._heap)[2])
        self.stats.watermark_ns = watermark
        self.stats.buffered = len(self._heap)
        return out

    def _pop_ready_upto(self, incoming_ts: int,
                        force_one: bool = False) -> list[Record]:
        out: list[Record] = []
        if force_one and self._heap:
            out.append(heapq.heappop(self._heap)[2])
        return out

    @property
    def buffered(self) -> int:
        return len(self._heap)

    @property
    def watermark_ns(self) -> int:
        return self._max_ts - self.reorder_window_ns
