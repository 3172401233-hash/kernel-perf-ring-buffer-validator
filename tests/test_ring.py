import pytest

from perfbuf.losses import LossKind
from perfbuf.ring import (
    POLICY_DROP,
    POLICY_OVERWRITE,
    RingBuffer,
    RingPolicy,
)


def make_record_kwargs(seq_hint=0, timestamp_ns=None):
    return {
        "event_type": "cpu-clock",
        "cpu": 0,
        "pid": 100,
        "tid": 100,
        "pid_token": 1,
        "tid_token": 1,
        "timestamp_ns": timestamp_ns if timestamp_ns is not None else seq_hint * 10,
        "generation": 1,
        "stack": (0x1000,),
        "payload": b"sample",
    }


def test_ring_wraps_many_times_without_growth():
    ring = RingBuffer("cpu-clock", capacity=4, slot_bytes=64)
    for index in range(100):
        ring.produce(**make_record_kwargs(index))
    stats = ring.stats()
    assert stats.produced == 100
    assert stats.enqueued == 4
    assert stats.dropped == 96
    assert ring.unconsumed == 4
    assert ring.memory_bytes == 4 * 64
    ring.reconcile()


def test_drop_policy_ledgers_every_lost_sample():
    ring = RingBuffer("cpu-clock", capacity=2, slot_bytes=64,
                      policy=POLICY_DROP)
    accepted = [ring.produce(**make_record_kwargs(i)) for i in range(5)]
    assert sum(1 for item in accepted if item is not None) == 2
    losses = ring.ledger.events()
    assert len(losses) == 3
    assert all(event.kind is LossKind.RING_DROP for event in losses)
    # Sequence numbers remain monotonic and gap-free across produce attempts.
    drained = ring.drain()
    assert [record.seq for record in drained] == [0, 1]
    ring.reconcile()


def test_overwrite_policy_displaces_oldest_and_accounts():
    ring = RingBuffer("cpu-clock", capacity=3, slot_bytes=64,
                      policy=POLICY_OVERWRITE)
    for index in range(7):
        ring.produce(**make_record_kwargs(index))
    stats = ring.stats()
    assert stats.overwritten == 4
    drained = ring.drain()
    # Only the three newest records survive; none carries an old payload.
    assert [record.seq for record in drained] == [4, 5, 6]
    losses = ring.ledger.events()
    assert len(losses) == 4
    assert all(event.kind is LossKind.RING_OVERWRITE for event in losses)
    ring.reconcile()


def test_torn_slot_is_detected_never_consumed_silently():
    ring = RingBuffer("cpu-clock", capacity=4, slot_bytes=64)
    for index in range(3):
        ring.produce(**make_record_kwargs(index))
    torn_seq = ring.simulate_torn_slot()
    drained = ring.drain()
    assert torn_seq not in [record.seq for record in drained]
    stats = ring.stats()
    assert stats.torn == 1
    assert ring.ledger.count(LossKind.TORN_READ) == 1
    # The two intact records still come through in order.
    assert [record.seq for record in drained] == [1, 2]
    ring.reconcile()


def test_partial_drain_keeps_read_progress_and_bounded_memory():
    ring = RingBuffer("cpu-clock", capacity=8, slot_bytes=128)
    for index in range(8):
        ring.produce(**make_record_kwargs(index))
    first = ring.drain(max_records=3)
    assert [record.seq for record in first] == [0, 1, 2]
    assert ring.unconsumed == 5
    stats = ring.stats()
    assert stats.read_cursor == 3
    second = ring.drain()
    assert [record.seq for record in second] == [3, 4, 5, 6, 7]
    assert ring.unconsumed == 0
    ring.reconcile()


def test_payload_larger_than_slot_is_rejected():
    ring = RingBuffer("cpu-clock", capacity=2, slot_bytes=8)
    with pytest.raises(ValueError):
        ring.produce(**{**make_record_kwargs(), "payload": b"x" * 9})


def test_drain_during_concurrent_writes_keeps_accounting():
    # Interleaved produce/drain across many wraps, draining mid-burst.
    ring = RingBuffer("cpu-clock", capacity=5, slot_bytes=64)
    for round_index in range(20):
        for offset in range(3):
            ring.produce(**make_record_kwargs(round_index * 3 + offset))
        ring.drain(max_records=2)
    ring.drain()
    stats = ring.stats()
    assert stats.consumed + stats.dropped + stats.overwritten + stats.torn \
        + ring.unconsumed == stats.produced
    ring.reconcile()


def test_policy_enum_values():
    assert RingPolicy("drop") is POLICY_DROP
    assert RingPolicy("overwrite") is POLICY_OVERWRITE
