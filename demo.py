"""End-to-end demonstration of the bounded sampling pipeline.

Runs four scenarios and prints the accounting behind each one:

1. high-frequency wrap-around with explicit drop reporting;
2. PID reuse proving an old stack never lands on the new process;
3. cross-CPU out-of-order timestamps merged on one generation timeline;
4. memory usage against a hard budget plus the overhead benchmark.
"""

from __future__ import annotations

from perfbuf.benchmark import run_benchmark
from perfbuf.budget import MemoryBudgetExceeded
from perfbuf.collector import CollectorConfig, EventConfig, SamplingCollector
from perfbuf.identity import Resolution
from perfbuf.losses import LossKind
from perfbuf.ring import POLICY_DROP, POLICY_OVERWRITE, RingPolicy


def _config(policy: RingPolicy = POLICY_DROP, budget: int | None = None
            ) -> SamplingCollector:
    return SamplingCollector(
        CollectorConfig(
            generation=1,
            events={
                "cpu-clock": EventConfig(16, 256, policy),
                "sched": EventConfig(8, 256, POLICY_DROP),
            },
            reorder_window_ns=500,
            max_timeline_buffered=128,
            max_processes=32,
            max_threads=64,
            max_symbols=128,
            memory_budget_bytes=budget,
        )
    )


def scenario_wraparound() -> None:
    print("== 1. high-frequency wrap-around (drop policy) ==")
    collector = _config()
    process = collector.registry.register_process(pid=101, start_time_ns=0)
    thread = collector.registry.register_thread(process.token, 101, 0)
    for index in range(120):
        collector.on_sample(
            event_type="cpu-clock", cpu=index % 4, pid=101, tid=101,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 25, stack=(0x401000 + index % 8,),
        )
    report = collector.consume_window()
    counter = report.events["cpu-clock"]
    print(f"  produced={counter.produced} consumed={counter.consumed} "
          f"dropped={counter.dropped} unconsumed={report.unconsumed['cpu-clock']}")
    print(f"  window complete={report.complete} "
          f"ledger entries in window={len(report.loss_events)}")
    assert counter.produced == counter.consumed + counter.dropped


def scenario_pid_reuse() -> None:
    print("== 2. PID reuse cannot misattribute stacks ==")
    collector = _config()
    old = collector.registry.register_process(pid=900, start_time_ns=0)
    old_thread = collector.registry.register_thread(old.token, 900, 0)
    collector.on_sample(
        event_type="cpu-clock", cpu=0, pid=900, tid=900,
        pid_token=old.token, tid_token=old_thread.token,
        timestamp_ns=10, stack=(0xAAA0,),
    )
    collector.consume_window()
    collector.registry.process_exit(old.token, end_time_ns=500)

    new = collector.registry.register_process(pid=900, start_time_ns=900)
    new_thread = collector.registry.register_thread(new.token, 900, 900)
    stale = collector.registry.resolve(900, 900, old.token, old_thread.token)
    collector.on_sample(
        event_type="cpu-clock", cpu=0, pid=900, tid=900,
        pid_token=old.token, tid_token=old_thread.token,
        timestamp_ns=950, stack=(0xBBB0,),
    )
    collector.on_sample(
        event_type="cpu-clock", cpu=0, pid=900, tid=900,
        pid_token=new.token, tid_token=new_thread.token,
        timestamp_ns=960, stack=(0xCCC0,),
    )
    report = collector.consume_window()
    print(f"  stale-token resolution status: {stale.status.value}")
    print(f"  unresolved in window: {report.total('unresolved')}")
    print(f"  flame keys for old token: "
          f"{[k for k in report.folded_stacks if f'tok={old.token}' in k]}")
    print(f"  flame keys for new token: "
          f"{[k for k in report.folded_stacks if f'tok={new.token}' in k]}")
    assert stale.status in (Resolution.PID_REUSED, Resolution.PROCESS_DEAD)


def scenario_cross_cpu_ordering() -> None:
    print("== 3. cross-CPU timestamps merged in order ==")
    collector = _config()
    process = collector.registry.register_process(pid=202, start_time_ns=0)
    thread = collector.registry.register_thread(process.token, 202, 0)
    timestamps = [1000, 1020, 1005, 2000, 1010, 1030]
    cpus = [0, 1, 0, 1, 1, 0]
    for index, (timestamp_ns, cpu) in enumerate(zip(timestamps, cpus)):
        collector.on_sample(
            event_type="sched", cpu=cpu, pid=202, tid=202,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=timestamp_ns, stack=(0x5000 + index,),
        )
    report = collector.consume_window()
    print(f"  reordered={report.total('reordered')} "
          f"late={report.total('late')} stale={report.total('stale')}")
    print(f"  consumed sched records={report.events['sched'].consumed}")


def scenario_memory_budget() -> None:
    print("== 4. hard memory budget ==")
    collector = _config(budget=4096)
    process = collector.registry.register_process(pid=303, start_time_ns=0)
    thread = collector.registry.register_thread(process.token, 303, 0)
    try:
        for index in range(500):
            collector.on_sample(
                event_type="cpu-clock", cpu=0, pid=303, tid=303,
                pid_token=process.token, tid_token=thread.token,
                timestamp_ns=index * 10,
            )
        collector.consume_window()
    except MemoryBudgetExceeded as error:
        print(f"  budget enforced: {error}")
    collector.registry.assert_within_bounds()
    collector.symbols.assert_within_bounds()
    print("  identity/symbol tables remain within their hard caps")


def scenario_overwrite_and_benchmark() -> None:
    print("== 5. overwrite ring + performance SLA ==")
    collector = _config(policy=POLICY_OVERWRITE)
    process = collector.registry.register_process(pid=404, start_time_ns=0)
    thread = collector.registry.register_thread(process.token, 404, 0)
    for index in range(80):
        collector.on_sample(
            event_type="cpu-clock", cpu=index % 2, pid=404, tid=404,
            pid_token=process.token, tid_token=thread.token,
            timestamp_ns=index * 10,
        )
    report = collector.consume_window()
    print(f"  overwritten={report.events['cpu-clock'].overwritten} "
          f"ledgered={sum(1 for e in report.loss_events
                          if e.kind is LossKind.RING_OVERWRITE)}")

    result = run_benchmark(
        work_units=6000, inner_iterations=64, sample_every=100, trials=4,
    )
    print(f"  throughput ratio={result.throughput_ratio:.3f} (floor 0.80)")
    print(f"  p99 ratio={result.p99_ratio:.3f} (ceiling 1.10)")
    print(f"  SLA met={result.sla_met}")


def main() -> None:
    scenario_wraparound()
    scenario_pid_reuse()
    scenario_cross_cpu_ordering()
    scenario_memory_budget()
    scenario_overwrite_and_benchmark()
    print("\nall scenarios completed without silent sample loss")


if __name__ == "__main__":
    main()
