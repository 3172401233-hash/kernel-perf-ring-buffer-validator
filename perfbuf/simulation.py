"""Deterministic NMI-producer / consumer interleaving driver.

Real NMIs are non-maskable and can land in the middle of a consumer read.
Threading tests cannot reliably reproduce that race; instead the driver
executes an explicit, replayable schedule of producer and consumer steps and
supports fault injection that tears a slot between the consumer's load and
validation.  Fuzz mode pseudo-randomly generates schedules so thousands of
interleavings can be checked for accounting closure.
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from .ring import Record, RingBuffer


@dataclass
class Step:
    kind: str          # "produce" | "drain" | "corrupt"
    index: int = 0     # producer index for deterministic payloads


@dataclass
class Trace:
    steps: list[Step]
    produced_records: list[Record]
    drained_records: list[Record]


class InterleaveDriver:
    """Drives one ring through a scripted or fuzzed produce/drain schedule."""

    def __init__(self, ring: RingBuffer, event_type: str = "cpu-clock",
                 cpu: int = 0, generation: int = 0) -> None:
        self.ring = ring
        self.event_type = event_type
        self.cpu = cpu
        self.generation = generation
        self._produced: list[Record] = []
        self._drained: list[Record] = []
        self._next_index = 0

    def produce(self, index: int | None = None,
                timestamp_ns: int | None = None) -> Record | None:
        if index is None:
            index = self._next_index
        self._next_index += 1
        record = self.ring.produce(
            event_type=self.event_type,
            cpu=self.cpu,
            pid=1000,
            tid=1000,
            pid_token=1,
            tid_token=1,
            timestamp_ns=timestamp_ns if timestamp_ns is not None else index * 100,
            generation=self.generation,
            stack=(0x1000 + index,),
            payload=f"sample-{index}".encode(),
        )
        if record is not None:
            self._produced.append(record)
        return record

    def corrupt_next(self) -> int:
        return self.ring.simulate_torn_slot()

    def drain(self, max_records: int | None = None) -> list[Record]:
        records = self.ring.drain(max_records)
        self._drained.extend(records)
        return records

    def run_schedule(self, steps: list[Step]) -> Trace:
        for step in steps:
            if step.kind == "produce":
                self.produce(step.index)
            elif step.kind == "drain":
                self.drain()
            elif step.kind == "corrupt":
                self.corrupt_next()
            else:
                raise ValueError(f"unknown step kind {step.kind!r}")
        return Trace(steps, list(self._produced), list(self._drained))


def fuzz_schedule(produces: int, drains: int, seed: int,
                  corruption_rate: float = 0.0) -> list[Step]:
    """Generate a pseudo-random but reproducible produce/drain schedule."""
    rng = random.Random(seed)
    steps: list[Step] = []
    remaining_produces = produces
    remaining_drains = drains
    index = 0
    while remaining_produces or remaining_drains:
        choices = []
        if remaining_produces:
            choices.append("produce")
        if remaining_drains:
            choices.append("drain")
        kind = rng.choice(choices)
        if kind == "produce":
            steps.append(Step("produce", index))
            index += 1
            remaining_produces -= 1
            if corruption_rate and rng.random() < corruption_rate:
                steps.append(Step("corrupt"))
        else:
            steps.append(Step("drain"))
            remaining_drains -= 1
    return steps


def assert_ring_accounting_closed(ring: RingBuffer) -> None:
    ring.reconcile()
    stats = ring.stats()
    ledger_losses = ring.ledger.total()
    observed = stats.consumed + stats.dropped + stats.overwritten + stats.torn
    # Every ledger entry in a standalone ring must map to a ring counter.
    assert ledger_losses == stats.dropped + stats.overwritten + stats.torn, (
        f"ledger {ledger_losses} != ring losses "
        f"{stats.dropped + stats.overwritten + stats.torn}"
    )
    assert observed + stats.unconsumed == stats.produced
