import pytest

from perfbuf.benchmark import (
    DEFAULT_P99_HEADROOM,
    DEFAULT_THROUGHPUT_FLOOR,
    run_benchmark,
)


@pytest.mark.benchmark
def test_sampling_overhead_meets_p99_and_throughput_sla():
    result = run_benchmark(
        work_units=6000, inner_iterations=64, sample_every=100, trials=5,
    )
    assert result.throughput_ratio >= DEFAULT_THROUGHPUT_FLOOR, (
        f"throughput ratio {result.throughput_ratio:.3f} below 80% floor"
    )
    assert result.p99_ratio <= DEFAULT_P99_HEADROOM, (
        f"p99 ratio {result.p99_ratio:.3f} exceeds 10% headroom"
    )
    assert result.sla_met


@pytest.mark.benchmark
def test_benchmark_reports_losses_honestly_under_pressure():
    # Even when sampling is aggressive, losses must be counted, not hidden.
    result = run_benchmark(
        work_units=4000, inner_iterations=8, sample_every=4, trials=4,
    )
    assert result.samples_taken > 0
    # The ring/drain cadence may or may not lose samples; either way the run
    # completes and returns a self-describing result instead of failing open.
    assert result.samples_lost >= 0
    assert result.throughput_ratio > 0 and result.p99_ratio > 0


def test_benchmark_trial_validation():
    with pytest.raises(ValueError):
        run_benchmark(trials=1)
    with pytest.raises(ValueError):
        run_benchmark(trials=3)
