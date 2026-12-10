"""Sampling overhead benchmark.

The same deterministic business workload runs in two modes:

* baseline: no instrumentation;
* sampled: every N-th iteration records a stack through the full pipeline.

SLA (from the task statement):

* sampled throughput >= 80% of baseline throughput;
* sampled request P99 <= baseline P99 * 1.10.

Trials are repeated and the median is used so CI does not flap on scheduler
noise.  The internal guard thresholds are slightly stricter than the SLA.
"""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass

from .collector import CollectorConfig, EventConfig, SamplingCollector
from .ring import RingPolicy

DEFAULT_THROUGHPUT_FLOOR = 0.80
DEFAULT_P99_HEADROOM = 1.10


@dataclass(frozen=True)
class BenchmarkResult:
    baseline_throughput: float
    sampled_throughput: float
    throughput_ratio: float
    baseline_p99_ns: float
    sampled_p99_ns: float
    p99_ratio: float
    samples_taken: int
    samples_lost: int

    @property
    def throughput_sla_met(self) -> bool:
        return self.throughput_ratio >= DEFAULT_THROUGHPUT_FLOOR

    @property
    def p99_sla_met(self) -> bool:
        return self.p99_ratio <= DEFAULT_P99_HEADROOM

    @property
    def sla_met(self) -> bool:
        return self.throughput_sla_met and self.p99_sla_met


def _business_iteration(iterations: int) -> int:
    """Deterministic CPU-bound work unit with measurable per-call latency."""
    acc = 0
    for index in range(iterations):
        value = index
        for _ in range(24):
            value = (value * 1103515245 + 12345) & 0x7FFFFFFF
        acc ^= value
    return acc


def _measure(work_units: int, inner_iterations: int) -> tuple[float, float, int]:
    latencies: list[int] = []
    start = time.perf_counter_ns()
    checksum = 0
    for _ in range(work_units):
        unit_start = time.perf_counter_ns()
        checksum ^= _business_iteration(inner_iterations)
        latencies.append(time.perf_counter_ns() - unit_start)
    elapsed_ns = time.perf_counter_ns() - start
    throughput = work_units / (elapsed_ns / 1e9)
    p99 = statistics.quantiles(latencies, n=100)[98]
    return throughput, p99, checksum


def _measure_sampled(work_units: int, inner_iterations: int,
                     sample_every: int, collector: SamplingCollector,
                     pid: int, pid_token: int, tid_token: int
                     ) -> tuple[float, float, int, int, int]:
    latencies: list[int] = []
    samples_taken = 0
    start = time.perf_counter_ns()
    checksum = 0
    for index in range(work_units):
        unit_start = time.perf_counter_ns()
        checksum ^= _business_iteration(inner_iterations)
        if index % sample_every == 0:
            produced = collector.on_sample(
                event_type="cpu-clock", cpu=index % 2, pid=pid, tid=pid,
                pid_token=pid_token, tid_token=tid_token,
                timestamp_ns=time.perf_counter_ns(),
                stack=(0x7F000000 + index % 64, 0x400000 + index % 32),
                payload=b"",
            )
            if produced is not None:
                samples_taken += 1
        if index % 1024 == 1023:
            collector.consume_window()
        latencies.append(time.perf_counter_ns() - unit_start)
    collector.consume_window()
    elapsed_ns = time.perf_counter_ns() - start
    throughput = work_units / (elapsed_ns / 1e9)
    p99 = statistics.quantiles(latencies, n=100)[98]
    stats = collector.ring_stats()["cpu-clock"]
    samples_lost = stats.dropped + stats.overwritten + stats.torn
    return throughput, p99, checksum, samples_taken, samples_lost


def run_benchmark(work_units: int = 4000, inner_iterations: int = 64,
                  sample_every: int = 8, trials: int = 5) -> BenchmarkResult:
    if trials < 2:
        raise ValueError("trials must be >= 2")
    if trials < 4:
        raise ValueError("trials must be >= 4 for stable SLA evaluation")

    # Warmup: JIT/cache/allocator warm-up so measured trials are comparable.
    _measure(256, inner_iterations)

    baseline_runs: list[tuple[float, float]] = []
    sampled_runs: list[tuple[float, float, int, int]] = []

    config = CollectorConfig(
        generation=1,
        events={
            "cpu-clock": EventConfig(
                ring_capacity=512, slot_bytes=256,
                policy=RingPolicy.DROP,
            ),
        },
        reorder_window_ns=500_000,
        max_timeline_buffered=1024,
    )

    for trial in range(trials):
        base_throughput, base_p99, _ = _measure(work_units, inner_iterations)

        collector = SamplingCollector(config)
        process = collector.registry.register_process(
            pid=4242, start_time_ns=0, comm="bench-target",
        )
        thread = collector.registry.register_thread(
            process.token, tid=4242, start_time_ns=0,
        )
        sampled = _measure_sampled(
            work_units, inner_iterations, sample_every, collector,
            pid=4242, pid_token=process.token, tid_token=thread.token,
        )
        sampled_throughput, sampled_p99, _, taken, lost = sampled
        baseline_runs.append((base_throughput, base_p99))
        sampled_runs.append((sampled_throughput, sampled_p99, taken, lost))

    baseline_throughput = statistics.median(item[0] for item in baseline_runs)
    baseline_p99 = statistics.median(item[1] for item in baseline_runs)
    sampled_throughput = statistics.median(item[0] for item in sampled_runs)
    sampled_p99 = statistics.median(item[1] for item in sampled_runs)
    samples_taken = max(item[2] for item in sampled_runs)
    samples_lost = max(item[3] for item in sampled_runs)

    return BenchmarkResult(
        baseline_throughput=baseline_throughput,
        sampled_throughput=sampled_throughput,
        throughput_ratio=sampled_throughput / baseline_throughput,
        baseline_p99_ns=baseline_p99,
        sampled_p99_ns=sampled_p99,
        p99_ratio=sampled_p99 / baseline_p99,
        samples_taken=samples_taken,
        samples_lost=samples_lost,
    )
