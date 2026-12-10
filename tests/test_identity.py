import pytest

from perfbuf.identity import (
    ProcessRegistry,
    RegistryCapacityError,
    Resolution,
)


def test_pid_reuse_gets_distinct_identity_token():
    registry = ProcessRegistry(max_processes=8, max_threads=8)
    first = registry.register_process(pid=777, start_time_ns=1)
    registry.process_exit(first.token, end_time_ns=500)
    second = registry.register_process(pid=777, start_time_ns=600)

    assert first.pid == second.pid
    assert first.token != second.token
    assert registry.reuse_events == 1

    # A sample taken by the first process resolves as a dead/reused identity,
    # never against the new owner of pid 777.
    stale = registry.resolve(pid=777, tid=777,
                             pid_token=first.token, tid_token=0)
    assert stale.status in (Resolution.PROCESS_DEAD, Resolution.PID_REUSED)
    assert not stale.ok

    live = registry.resolve(pid=777, tid=777,
                            pid_token=second.token, tid_token=0)
    # Tid token 0 unknown -> process itself still proves reuse protection.
    assert live.process is not None
    assert live.process.token == second.token


def test_thread_token_prevents_tid_reuse_misattribution():
    registry = ProcessRegistry()
    process = registry.register_process(pid=10, start_time_ns=0)
    thread_a = registry.register_thread(process.token, tid=20, start_time_ns=1)
    registry.thread_exit(thread_a.token, end_time_ns=100)
    thread_b = registry.register_thread(process.token, tid=20, start_time_ns=200)

    assert thread_a.token != thread_b.token
    stale = registry.resolve(10, 20, process.token, thread_a.token)
    assert stale.status is Resolution.TID_REUSED
    current = registry.resolve(10, 20, process.token, thread_b.token)
    assert current.ok


def test_old_stack_cannot_be_attributed_to_reused_pid():
    registry = ProcessRegistry()
    old = registry.register_process(pid=321, start_time_ns=0, comm="worker")
    old_thread = registry.register_thread(old.token, tid=321, start_time_ns=0)
    registry.process_exit(old.token, end_time_ns=900)
    new = registry.register_process(pid=321, start_time_ns=1000, comm="worker")
    new_thread = registry.register_thread(new.token, tid=321, start_time_ns=1000)

    stale_resolution = registry.resolve(
        pid=321, tid=321,
        pid_token=old.token, tid_token=old_thread.token,
    )
    assert not stale_resolution.ok
    assert stale_resolution.status in (
        Resolution.PID_REUSED, Resolution.PROCESS_DEAD,
    )

    fresh_resolution = registry.resolve(
        pid=321, tid=321,
        pid_token=new.token, tid_token=new_thread.token,
    )
    assert fresh_resolution.ok
    assert fresh_resolution.process.token == new.token


def test_live_pid_reregistration_is_rejected():
    registry = ProcessRegistry()
    registry.register_process(pid=1, start_time_ns=0)
    with pytest.raises(RuntimeError):
        registry.register_process(pid=1, start_time_ns=10)


def test_identity_tables_are_hard_bounded():
    registry = ProcessRegistry(max_processes=4, max_threads=4)
    tokens = [
        registry.register_process(pid=100 + i, start_time_ns=i).token
        for i in range(4)
    ]
    # All entries live: no eviction candidate.
    with pytest.raises(RegistryCapacityError):
        registry.register_process(pid=200, start_time_ns=99)

    # After the oldest dies its slot can be reused while state stays bounded.
    registry.process_exit(tokens[0], end_time_ns=50)
    replacement = registry.register_process(pid=200, start_time_ns=100)
    assert registry.process_count <= 4
    registry.assert_within_bounds()
    assert replacement.token != tokens[0]


def test_memory_usage_never_exceeds_declared_limit():
    registry = ProcessRegistry(max_processes=16, max_threads=32)
    for i in range(16):
        process = registry.register_process(pid=1000 + i, start_time_ns=i)
        for j in range(2):
            registry.register_thread(
                process.token, tid=2000 + i * 2 + j, start_time_ns=i,
            )
    registry.assert_within_bounds()
    assert registry.memory_bytes <= registry.memory_limit_bytes


def test_process_exit_dies_with_its_threads():
    registry = ProcessRegistry()
    process = registry.register_process(pid=5, start_time_ns=0)
    thread = registry.register_thread(process.token, tid=5, start_time_ns=0)
    registry.process_exit(process.token, end_time_ns=10)
    assert not registry._threads[thread.token].alive
    resolution = registry.resolve(5, 5, process.token, thread.token)
    assert not resolution.ok
