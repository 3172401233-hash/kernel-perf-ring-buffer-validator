"""Optional real-thread stress: one NMI-like writer, one reader.

The deterministic fuzz tests cover replayable interleavings; this test runs
actual OS threads to confirm the accounting invariants never break under
preemption.  The GIL makes individual operations atomic, which matches the
single-word publish semantics of the modelled ring.
"""

import threading

import pytest

from perfbuf.ring import POLICY_DROP, RingBuffer

pytestmark = pytest.mark.benchmark


def test_concurrent_producer_consumer_accounting_closes():
    ring = RingBuffer("cpu-clock", capacity=64, slot_bytes=128,
                      policy=POLICY_DROP)
    stop = threading.Event()
    produced_count = 50_000

    def producer():
        for index in range(produced_count):
            ring.produce(
                event_type="cpu-clock", cpu=index % 4,
                pid=1, tid=1, pid_token=1, tid_token=1,
                timestamp_ns=index * 10, generation=1,
                stack=(0x1000 + index % 8,),
                payload=f"nmi-{index}".encode(),
            )

    def consumer():
        while not stop.is_set():
            ring.drain(max_records=128)

    reader = threading.Thread(target=consumer)
    writer = threading.Thread(target=producer)
    reader.start()
    writer.start()
    writer.join()
    stop.set()
    reader.join()

    remaining = ring.drain()
    stats = ring.stats()
    assert stats.produced == produced_count
    assert stats.consumed + stats.dropped + stats.overwritten + stats.torn \
        + len(remaining) == produced_count
    assert ring.unconsumed == len(remaining)
    ring.reconcile()


def test_concurrent_writers_single_ring_is_contractually_spsc():
    # Documents the SPSC boundary: two producers are not a supported mode.
    # The ring still keeps bounded memory even under misuse; accounting may
    # interleave, but no allocation escapes the fixed page count.
    ring = RingBuffer("cpu-clock", capacity=32, slot_bytes=128)

    def worker(start):
        for index in range(5000):
            ring.produce(
                event_type="cpu-clock", cpu=0, pid=1, tid=1,
                pid_token=1, tid_token=1, timestamp_ns=(start + index) * 10,
                generation=1, payload=b"",
            )

    threads = [
        threading.Thread(target=worker, args=(offset,))
        for offset in (0, 100_000)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert ring.memory_bytes == 32 * 128
    assert ring.unconsumed <= 32
