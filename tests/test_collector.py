import pytest

from perfbuf.budget import MemoryBudgetExceeded
from perfbuf.collector import CollectorConfig, EventConfig, SamplingCollector
from perfbuf.losses import LossKind
from perfbuf.ring import POLICY_DROP, POLICY_OVERWRITE


def build_collector(**overrides):
    events = overrides.pop(
        "events",
        {
            "cpu-clock": EventConfig(8, 256, POLICY_DROP),
            "sched": EventConfig(4, 256, POLICY_DROP),
        },
    )
    config = CollectorConfig(
        generation=1,
        events=events,
        reorder_window_ns=1000,
        max_timeline_buffered=64,
        max_processes=16,
        max_threads=32,
        max_symbols=32,
        **overrides,
    )
    return SamplingCollector(config)


def register(collector, pid=100, tid=100):
    process = collector.registry.register_process(pid=pid, start_time_ns=0)
    thread = collector.registry.register_thread(process.token, tid, 0)
    return process, thread


def test_window_reports_real_drops_and_never_claims_complete_silently():
    collector = build_collector()
    process, thread = register(collector)
    for index in range(40):
        collector.on_sample(
            event_type="cpu-clock", cpu=index % 2, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10, stack=(0x1000,),
        )
    report = collector.consume_window()
    counter = report.events["cpu-clock"]
    assert counter.produced == 40
    assert counter.dropped == 32
    assert counter.consumed == 8
    assert report.total("dropped") == 32
    assert any(
        event.kind is LossKind.RING_DROP for event in report.loss_events
    )
    # Accounting closes -> complete is meaningful, not an assumption.
    assert report.complete is True


def test_window_deltas_are_per_window_not_cumulative():
    collector = build_collector()
    process, thread = register(collector)
    for index in range(10):
        collector.on_sample(
            event_type="sched", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    first = collector.consume_window()
    assert first.events["sched"].produced == 10
    for index in range(5):
        collector.on_sample(
            event_type="sched", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=1000 + index * 10,
        )
    second = collector.consume_window()
    assert second.events["sched"].produced == 5
    assert second.events["sched"].dropped == 1


def test_pid_reuse_keeps_flame_graphs_separate():
    collector = build_collector()
    old = collector.registry.register_process(pid=555, start_time_ns=0)
    old_thread = collector.registry.register_thread(old.token, 555, 0)
    for index in range(4):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=555, tid=555,
            pid_token=old.token, tid_token=old_thread.token,
            timestamp_ns=index * 10, stack=(0xA000,),
        )
    collector.consume_window()

    collector.registry.process_exit(old.token, end_time_ns=1000)
    new = collector.registry.register_process(pid=555, start_time_ns=2000)
    new_thread = collector.registry.register_thread(new.token, 555, 2000)
    # A delayed sample from the dead generation owner.
    collector.on_sample(
        event_type="cpu-clock", cpu=0, pid=555, tid=555,
        pid_token=old.token, tid_token=old_thread.token,
        timestamp_ns=2010, stack=(0xB000,),
    )
    # Samples from the new owner of pid 555.
    for index in range(3):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=555, tid=555,
            pid_token=new.token, tid_token=new_thread.token,
            timestamp_ns=2100 + index * 10, stack=(0xC000,),
        )
    report = collector.consume_window()

    assert report.total("unresolved") >= 1
    folded = report.folded_stacks
    old_keys = [key for key in folded if f"tok={old.token}" in key]
    new_keys = [key for key in folded if f"tok={new.token}" in key]
    assert old_keys and new_keys
    assert not any(f"tok={new.token}" in key and "0xb000" in key
                   for key in folded)


def test_event_isolation_keeps_unaffected_events_collecting():
    collector = build_collector()
    process, thread = register(collector)
    # Flood cpu-clock far beyond its ring capacity.
    for index in range(200):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    # sched traffic is served by its own ring and must stay intact.
    for index in range(4):
        collector.on_sample(
            event_type="sched", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10 + 5,
        )
    report = collector.consume_window()
    assert report.events["sched"].dropped == 0
    assert report.events["sched"].consumed == 4
    assert report.events["cpu-clock"].dropped > 0


def test_overwrite_ring_reports_overwrite_loss():
    events = {"cpu-clock": EventConfig(4, 256, POLICY_OVERWRITE)}
    collector = build_collector(events=events)
    process, thread = register(collector)
    for index in range(12):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    report = collector.consume_window()
    assert report.events["cpu-clock"].overwritten == 8
    assert any(
        event.kind is LossKind.RING_OVERWRITE for event in report.loss_events
    )


def test_memory_budget_enforced_and_bounded_everywhere():
    collector = build_collector(memory_budget_bytes=2048)
    process, thread = register(collector)
    with pytest.raises(MemoryBudgetExceeded):
        for index in range(200):
            collector.on_sample(
                event_type="cpu-clock", cpu=0, pid=100, tid=100,
                pid_token=process.token, tid_token=thread.token,
                timestamp_ns=index * 10,
            )
        collector.consume_window()
    # Structures remain within their individual hard caps regardless.
    collector.registry.assert_within_bounds()
    collector.symbols.assert_within_bounds()


def test_memory_usage_has_real_upper_bound():
    collector = build_collector()
    process, thread = register(collector)
    for index in range(32):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    report = collector.consume_window()
    assert report.memory.ring_pages_bytes == 8 * 256 + 4 * 256
    assert report.memory.process_mappings_bytes <= \
        collector.registry.memory_limit_bytes
    assert report.memory.symbol_state_bytes <= \
        collector.symbols.memory_limit_bytes
    assert report.memory_budget_bytes is None


def test_torn_sample_in_pipeline_is_ledgered():
    collector = build_collector()
    process, thread = register(collector)
    for index in range(4):
        collector.on_sample(
            event_type="sched", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    torn_seq = collector._rings["sched"].simulate_torn_slot()
    report = collector.consume_window()
    assert report.events["sched"].torn == 1
    assert any(
        event.kind is LossKind.TORN_READ and event.seq == torn_seq
        for event in report.loss_events
    )


def test_unknown_event_type_rejected():
    collector = build_collector()
    with pytest.raises(KeyError):
        collector.on_sample(
            event_type="tracepoint", cpu=0, pid=1, tid=1,
            pid_token=1, tid_token=1, timestamp_ns=0,
        )


def test_losses_are_not_double_counted_across_ledger_and_gaps():
    collector = build_collector()
    process, thread = register(collector)
    # First window: fill and overflow so RING_DROP entries exist.
    for index in range(40):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    first = collector.consume_window()
    ledger_drops = sum(
        1 for event in first.loss_events
        if event.kind is LossKind.RING_DROP
    )
    assert ledger_drops == first.events["cpu-clock"].dropped
    # No duplicate SEQUENCE_GAP entries for the same missing records.
    assert not any(
        event.kind is LossKind.SEQUENCE_GAP for event in first.loss_events
    )
    assert first.complete


def test_second_window_reconciles_against_cumulative_ring_state():
    collector = build_collector()
    process, thread = register(collector)
    for index in range(20):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    first = collector.consume_window()
    for index in range(20):
        collector.on_sample(
            event_type="cpu-clock", cpu=0, pid=100, tid=100,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=1000 + index * 10,
        )
    second = collector.consume_window()
    assert first.complete and second.complete
    # Window deltas sum back to the cumulative ring counters.
    stats = collector.ring_stats()["cpu-clock"]
    assert (
        first.events["cpu-clock"].produced
        + second.events["cpu-clock"].produced
    ) == stats.produced
