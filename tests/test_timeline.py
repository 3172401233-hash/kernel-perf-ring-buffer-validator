
from perfbuf.losses import LossKind, LossLedger
from perfbuf.ring import Record
from perfbuf.timeline import TimelineMerger


def make_record(seq, timestamp_ns, generation=1, cpu=0, event_type="cpu-clock"):
    provisional = Record(
        seq=seq, event_type=event_type, cpu=cpu, pid=1, tid=1,
        pid_token=1, tid_token=1, timestamp_ns=timestamp_ns,
        generation=generation, stack=(), payload=b"", checksum=0,
    )
    return Record(
        seq=seq, event_type=event_type, cpu=cpu, pid=1, tid=1,
        pid_token=1, tid_token=1, timestamp_ns=timestamp_ns,
        generation=generation, stack=(), payload=b"",
        checksum=Record.compute_checksum(provisional.fingerprint()),
    )


def test_cross_cpu_records_emitted_in_timestamp_order():
    ledger = LossLedger()
    merger = TimelineMerger(
        generation=1, reorder_window_ns=100, max_buffered=64, ledger=ledger,
    )
    # Two CPUs interleaving out of order.
    emitted = []
    for record in (
        make_record(0, 1000, cpu=0),
        make_record(1, 1050, cpu=1),
        make_record(2, 1010, cpu=0),   # out of order, inside window
        make_record(3, 1300, cpu=1),   # pushes watermark past the first
    ):
        emitted.extend(merger.push(record))
    emitted.extend(merger.flush())
    timestamps = [record.timestamp_ns for record in emitted]
    assert timestamps == sorted(timestamps)
    assert merger.stats.reordered >= 1


def test_late_record_below_watermark_is_ledgered_not_inserted():
    ledger = LossLedger()
    merger = TimelineMerger(
        generation=1, reorder_window_ns=100, max_buffered=64, ledger=ledger,
    )
    merger.push(make_record(0, 1000))
    merger.push(make_record(1, 2000))   # watermark -> 1900
    late = make_record(2, 1500)        # below 1900
    emitted = merger.push(late)
    assert merger.stats.late == 1
    assert late not in emitted
    assert ledger.count(LossKind.LATE_OUT_OF_WINDOW) == 1
    flushed = merger.flush()
    assert late not in flushed


def test_stale_generation_records_are_rejected():
    ledger = LossLedger()
    merger = TimelineMerger(
        generation=2, reorder_window_ns=100, max_buffered=64, ledger=ledger,
    )
    merger.push(make_record(0, 1000, generation=2))
    merger.push(make_record(1, 1010, generation=1))  # previous generation
    assert merger.stats.stale_generation == 1
    assert ledger.count(LossKind.STALE_GENERATION) == 1
    flushed = merger.flush()
    assert all(record.generation == 2 for record in flushed)


def test_reorder_buffer_is_hard_bounded():
    ledger = LossLedger()
    merger = TimelineMerger(
        generation=1, reorder_window_ns=10_000, max_buffered=4, ledger=ledger,
    )
    for index in range(20):
        merger.push(make_record(index, index * 10))
    assert merger.buffered <= 4
    merger.flush()
    assert merger.buffered == 0


def test_ties_break_deterministically():
    ledger = LossLedger()
    merger = TimelineMerger(
        generation=1, reorder_window_ns=10, max_buffered=64, ledger=ledger,
    )
    merger.push(make_record(0, 500, cpu=3))
    merger.push(make_record(1, 500, cpu=1))
    merger.push(make_record(2, 500, cpu=2))
    emitted = merger.flush()
    # Equal timestamps resolve by insertion order, independent of cpu id.
    assert [record.seq for record in emitted] == [0, 1, 2]
    assert [record.cpu for record in emitted] == [3, 1, 2]
