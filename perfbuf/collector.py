"""Top-level sampling collector.

One :class:`SamplingCollector` owns the whole bounded pipeline for one
sampling generation:

* one ring buffer per event type, so a flood of one event can never consume
  the capacity reserved for another;
* identity resolution with PID/TID token checks (no reuse misattribution);
* a cross-CPU timeline merger with an explicit reorder window;
* flame-graph folding keyed by the *unique* identity token rather than PID;
* per-window reports that reconcile producer sequence numbers against every
  observed loss and expose read progress.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from .budget import RECORD_BYTES, MemoryBudget, MemoryUsage
from .identity import ProcessRegistry
from .losses import LossKind, LossLedger
from .ring import (
    Record,
    RingBuffer,
    RingPolicy,
    RingStats,
)
from .symbols import SymbolResolver
from .timeline import TimelineMerger


@dataclass(frozen=True)
class EventConfig:
    ring_capacity: int
    slot_bytes: int
    policy: RingPolicy = RingPolicy.DROP


@dataclass(frozen=True)
class CollectorConfig:
    generation: int
    events: dict[str, EventConfig]
    reorder_window_ns: int = 1_000_000
    max_timeline_buffered: int = 4096
    max_processes: int = 4096
    max_threads: int = 16384
    max_symbols: int = 8192
    max_mmap_per_process: int = 256
    memory_budget_bytes: int | None = None


@dataclass
class EventWindowCounters:
    produced: int = 0
    consumed: int = 0
    dropped: int = 0
    overwritten: int = 0
    torn: int = 0
    sequence_gaps: int = 0
    unresolved: int = 0
    late: int = 0
    stale: int = 0
    first_seq: int | None = None
    last_seq: int | None = None
    read_cursor: int = 0
    write_cursor: int = 0

    @property
    def accounted_losses(self) -> int:
        return (
            self.dropped + self.overwritten + self.torn
            + self.sequence_gaps + self.unresolved + self.late + self.stale
        )


@dataclass
class WindowReport:
    window_id: int
    generation: int
    events: dict[str, EventWindowCounters]
    totals: dict[str, int]
    unconsumed: dict[str, int]
    memory: MemoryUsage
    memory_budget_bytes: int | None
    loss_events: tuple
    complete: bool
    completeness_problems: tuple[str, ...]
    folded_stacks: dict[str, int]

    def total(self, name: str) -> int:
        return self.totals.get(name, 0)


class SamplingCollector:
    def __init__(self, config: CollectorConfig) -> None:
        if not config.events:
            raise ValueError("at least one event type must be configured")
        self.config = config
        self.ledger = LossLedger()
        self.registry = ProcessRegistry(
            max_processes=config.max_processes,
            max_threads=config.max_threads,
        )
        self.symbols = SymbolResolver(
            max_symbols=config.max_symbols,
            max_mmap_per_process=config.max_mmap_per_process,
            max_processes=config.max_processes,
        )
        self._rings: dict[str, RingBuffer] = {}
        for name, event_config in config.events.items():
            self._rings[name] = RingBuffer(
                event_type=name,
                capacity=event_config.ring_capacity,
                slot_bytes=event_config.slot_bytes,
                policy=event_config.policy,
                ledger=self.ledger,
            )
        self.timeline = TimelineMerger(
            generation=config.generation,
            reorder_window_ns=config.reorder_window_ns,
            max_buffered=config.max_timeline_buffered,
            ledger=self.ledger,
        )
        self.budget = (
            MemoryBudget(config.memory_budget_bytes)
            if config.memory_budget_bytes is not None else None
        )
        self._window_id = 0
        self._reported_losses = 0
        self._prev_last_seq: dict[str, int] = {}
        self._ring_baseline: dict[str, RingStats] = {
            name: ring.stats() for name, ring in self._rings.items()
        }
        self._window_late = 0
        self._window_stale = 0
        self._folded: dict[str, int] = defaultdict(int)
        self._folded_meta: dict[str, tuple[int, int]] = {}

    # ------------------------------------------------------------------ #
    # Producer entry (NMI sampling path): never raises on overflow,
    # returns None when the record was ledgered as lost.
    # ------------------------------------------------------------------ #
    def on_sample(self, *, event_type: str, cpu: int, pid: int, tid: int,
                  pid_token: int, tid_token: int, timestamp_ns: int,
                  stack: tuple[int, ...] = (),
                  payload: bytes = b"") -> Record | None:
        ring = self._rings.get(event_type)
        if ring is None:
            raise KeyError(
                f"event type {event_type!r} is not configured; "
                f"known: {sorted(self._rings)}"
            )
        return ring.produce(
            event_type=event_type, cpu=cpu, pid=pid, tid=tid,
            pid_token=pid_token, tid_token=tid_token,
            timestamp_ns=timestamp_ns, generation=self.config.generation,
            stack=stack, payload=payload,
        )

    # ------------------------------------------------------------------ #
    # Consumer window
    # ------------------------------------------------------------------ #
    def consume_window(self, max_records_per_ring: int | None = None
                       ) -> WindowReport:
        self._window_id += 1
        window_id = self._window_id
        for ring in self._rings.values():
            ring.window_id = window_id
        self.timeline.window_id = window_id
        # Every unreported loss (including losses produced before the first
        # drain) belongs to this window.

        counters = {
            name: EventWindowCounters() for name in self._rings
        }

        for name, ring in self._rings.items():
            records = ring.drain(max_records_per_ring)
            counter = counters[name]
            stats = ring.stats()
            counter.read_cursor = stats.read_cursor
            counter.write_cursor = stats.write_cursor
            self._detect_sequence_gaps(name, records, counter, window_id)
            for record in records:
                emitted = self.timeline.push(record)
                for ordered in emitted:
                    self._attribute(ordered, counter, window_id)

        # Window close: everything still inside the reorder window is now
        # safe to emit, so window accounting covers all in-flight samples.
        for ordered in self.timeline.flush():
            event_counter = counters[ordered.event_type]
            self._attribute(ordered, event_counter, window_id)

        # Ring stats are cumulative; each window reports the delta against the
        # baseline captured at the previous window boundary.
        late_before = self.timeline.stats.late
        stale_before = self.timeline.stats.stale_generation
        for name, ring in self._rings.items():
            stats = ring.stats()
            base = self._ring_baseline[name]
            counter = counters[name]
            counter.produced = stats.produced - base.produced
            counter.consumed = stats.consumed - base.consumed
            counter.dropped = stats.dropped - base.dropped
            counter.overwritten = stats.overwritten - base.overwritten
            counter.torn = stats.torn - base.torn
            ring.reconcile()
        self._ring_baseline = {
            name: ring.stats() for name, ring in self._rings.items()
        }
        self._window_late = self.timeline.stats.late - late_before
        self._window_stale = self.timeline.stats.stale_generation - stale_before

        loss_events = self.ledger.events()[self._reported_losses:]
        self._reported_losses = len(self.ledger.events())
        report = self._build_report(
            counters, loss_events, window_id,
        )
        if self.budget is not None:
            self.budget.check(report.memory)
        return report

    def flush_timeline(self) -> list[Record]:
        return self.timeline.flush()

    # ------------------------------------------------------------------ #
    # Identity + flame-graph folding
    # ------------------------------------------------------------------ #
    def _attribute(self, record: Record,
                   counter: EventWindowCounters, window_id: int) -> None:
        resolution = self.registry.resolve(
            record.pid, record.tid,
            record.pid_token, record.tid_token,
        )
        if not resolution.ok:
            counter.unresolved += 1
            self.ledger.record(
                LossKind.UNRESOLVED_IDENTITY, record.event_type,
                record.seq, window_id,
                reason=f"identity resolution status {resolution.status.value}",
            )
            return

        process = resolution.process
        thread = resolution.thread
        assert process is not None and thread is not None
        frames = self._symbolize(process.token, record.stack)
        # Identity token in the key: a recycled PID gets a different key.
        key = f"pid={process.pid}tok={process.token};" + ";".join(frames)
        self._folded[key] += 1
        self._folded_meta[key] = (process.token, thread.token)

    def _symbolize(self, process_token: int,
                   stack: tuple[int, ...]) -> list[str]:
        frames: list[str] = []
        for address in stack:
            region, symbol = self.symbols.symbolize(process_token, address)
            if symbol is not None:
                frames.append(symbol.name)
            elif region is not None:
                frames.append(f"{region.object_path}+0x{address - region.start:x}")
            else:
                frames.append(f"0x{address:x}")
        return frames

    def _detect_sequence_gaps(self, name: str, records: list[Record],
                              counter: EventWindowCounters,
                              window_id: int) -> None:
        if not records:
            return
        counter.first_seq = records[0].seq
        counter.last_seq = records[-1].seq
        expected = self._prev_last_seq.get(name)
        for record in records:
            if expected is not None and record.seq != expected + 1:
                gap = record.seq - expected - 1
                # Diagnostic only: the missing seqs already carry RING_DROP /
                # RING_OVERWRITE / TORN_READ ledger entries, so recording them
                # again would double-count losses.
                counter.sequence_gaps += max(gap, 0)
            expected = record.seq
        self._prev_last_seq[name] = records[-1].seq

    # ------------------------------------------------------------------ #
    # Reporting
    # ------------------------------------------------------------------ #
    def _build_report(self, counters: dict[str, EventWindowCounters],
                      loss_events: tuple, window_id: int) -> WindowReport:
        totals = defaultdict(int)
        timeline_stats = self.timeline.stats
        unconsumed = {}
        problems: list[str] = []
        for name, counter in counters.items():
            ring = self._rings[name]
            unconsumed[name] = ring.unconsumed
            for field_name in (
                "produced", "consumed", "dropped", "overwritten", "torn",
                "sequence_gaps", "unresolved",
            ):
                totals[field_name] += getattr(counter, field_name)
            # Reconciliation: produced must be fully explained.
            stats = ring.stats()
            explained = (
                stats.consumed + stats.dropped + stats.overwritten
                + stats.torn + ring.unconsumed
            )
            if explained != stats.produced:
                problems.append(
                    f"{name}: produced {stats.produced} != explained {explained}"
                )
            # Every sequence discontinuity observed this window must map to a
            # ring-level loss mechanism; an unexplained gap means silent loss.
            window_ring_losses = (
                counter.dropped + counter.overwritten + counter.torn
            )
            if counter.sequence_gaps > window_ring_losses:
                problems.append(
                    f"{name}: {counter.sequence_gaps} sequence gaps but only "
                    f"{window_ring_losses} ledgered ring losses"
                )

        totals["accepted_timeline"] = timeline_stats.accepted
        totals["reordered"] = timeline_stats.reordered
        totals["late"] = self._window_late
        totals["stale"] = self._window_stale

        memory = self.memory_usage()
        if self.budget is not None and memory.total_bytes > self.budget.limit_bytes:
            problems.append(
                f"memory {memory.total_bytes} exceeds budget {self.budget.limit_bytes}"
            )

        complete = not problems
        return WindowReport(
            window_id=window_id,
            generation=self.config.generation,
            events=dict(counters),
            totals=dict(totals),
            unconsumed=dict(unconsumed),
            memory=memory,
            memory_budget_bytes=(
                self.budget.limit_bytes if self.budget is not None else None
            ),
            loss_events=loss_events,
            complete=complete,
            completeness_problems=tuple(problems),
            folded_stacks=dict(self._folded),
        )

    def memory_usage(self) -> MemoryUsage:
        ring_pages = sum(ring.memory_bytes for ring in self._rings.values())
        unconsumed_records = (
            sum(ring.unconsumed for ring in self._rings.values()) * RECORD_BYTES
        )
        return MemoryUsage(
            ring_pages_bytes=ring_pages,
            unconsumed_records_bytes=unconsumed_records,
            process_mappings_bytes=self.registry.memory_bytes,
            symbol_state_bytes=self.symbols.memory_bytes,
            timeline_buffered_bytes=self.timeline.buffered * RECORD_BYTES,
        )

    def ring_stats(self) -> dict[str, RingStats]:
        return {name: ring.stats() for name, ring in self._rings.items()}

    @property
    def folded_stacks(self) -> dict[str, int]:
        return dict(self._folded)
