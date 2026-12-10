import pytest

from perfbuf.ring import POLICY_DROP, POLICY_OVERWRITE, RingBuffer
from perfbuf.simulation import (
    InterleaveDriver,
    Step,
    assert_ring_accounting_closed,
    fuzz_schedule,
)


def test_scripted_nmi_interleave_with_corruption():
    ring = RingBuffer("cpu-clock", capacity=4, slot_bytes=128)
    driver = InterleaveDriver(ring)
    schedule = [
        Step("produce", 0), Step("produce", 1),
        Step("corrupt"),
        Step("produce", 2), Step("produce", 3),
        Step("drain"),
        Step("produce", 4), Step("produce", 5),
        Step("drain"),
    ]
    trace = driver.run_schedule(schedule)
    assert ring.stats().torn == 1
    # No corrupted payload reached the consumer.
    assert all(record.payload.startswith(b"sample-")
               for record in trace.drained_records)
    assert_ring_accounting_closed(ring)


@pytest.mark.parametrize("seed", range(30))
def test_fuzz_drop_policy_accounting_always_closes(seed):
    ring = RingBuffer("cpu-clock", capacity=7, slot_bytes=128,
                      policy=POLICY_DROP)
    driver = InterleaveDriver(ring)
    schedule = fuzz_schedule(produces=60, drains=20, seed=seed)
    driver.run_schedule(schedule)
    ring.drain()
    assert_ring_accounting_closed(ring)


@pytest.mark.parametrize("seed", range(30))
def test_fuzz_overwrite_policy_accounting_always_closes(seed):
    ring = RingBuffer("cpu-clock", capacity=5, slot_bytes=128,
                      policy=POLICY_OVERWRITE)
    driver = InterleaveDriver(ring)
    schedule = fuzz_schedule(
        produces=60, drains=20, seed=seed, corruption_rate=0.15,
    )
    driver.run_schedule(schedule)
    ring.drain()
    assert_ring_accounting_closed(ring)
    stats = ring.stats()
    # Every consume-side outcome is explained by the ledger.
    ledger_total = ring.ledger.total()
    ring_losses = stats.dropped + stats.overwritten + stats.torn
    assert ledger_total == ring_losses


def test_schedule_is_deterministic_for_seed():
    first = fuzz_schedule(40, 10, seed=1234)
    second = fuzz_schedule(40, 10, seed=1234)
    assert first == second
