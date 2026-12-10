"""Stable process/thread identity across PID/TID reuse.

A PID or TID is just an integer the kernel can recycle after exit.  Every
registered process and thread therefore receives a monotonic *token* that is
never reissued.  Samples carry the token observed at their creation time; the
collector attributes a sample only when the token still matches, so an old
call stack can never land on a process that inherited the same PID.

Both tables are bounded: dead entries are retained only to resolve in-flight
samples and are evicted LRU under hard caps.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum


class Resolution(str, Enum):
    OK = "ok"
    UNKNOWN_TOKEN = "unknown_token"          # never seen or already evicted
    PID_REUSED = "pid_reused"                # pid now belongs to another token
    TID_REUSED = "tid_reused"
    PROCESS_DEAD = "process_dead"            # token known, process exited


class RegistryCapacityError(RuntimeError):
    """Raised when a hard identity-table cap cannot be satisfied."""


@dataclass(frozen=True)
class ProcessIdentity:
    token: int
    pid: int
    comm: str
    start_time_ns: int
    end_time_ns: int | None
    generation: int

    @property
    def alive(self) -> bool:
        return self.end_time_ns is None


@dataclass(frozen=True)
class ThreadIdentity:
    token: int
    tid: int
    process_token: int
    start_time_ns: int
    end_time_ns: int | None

    @property
    def alive(self) -> bool:
        return self.end_time_ns is None


@dataclass(frozen=True)
class IdentityResolution:
    status: Resolution
    process: ProcessIdentity | None
    thread: ThreadIdentity | None

    @property
    def ok(self) -> bool:
        return self.status is Resolution.OK


# Rough fixed per-entry bookkeeping size used for memory budgets; deliberately
# conservative so the reported upper bound never under-counts.
PROCESS_ENTRY_BYTES = 256
THREAD_ENTRY_BYTES = 128


class ProcessRegistry:
    def __init__(self, max_processes: int = 4096,
                 max_threads: int = 16384) -> None:
        if max_processes <= 0 or max_threads <= 0:
            raise ValueError("identity caps must be positive")
        self.max_processes = max_processes
        self.max_threads = max_threads
        self._processes: OrderedDict[int, ProcessIdentity] = OrderedDict()
        self._threads: OrderedDict[int, ThreadIdentity] = OrderedDict()
        self._pid_index: dict[int, int] = {}       # pid -> current token
        self._tid_index: dict[int, int] = {}       # tid -> current token
        self._process_tokens_by_pid: dict[int, list[int]] = {}
        self._next_process_token = 1
        self._next_thread_token = 1
        self.reuse_events = 0

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def register_process(self, pid: int, start_time_ns: int,
                         comm: str = "", generation: int = 0) -> ProcessIdentity:
        existing_token = self._pid_index.get(pid)
        if existing_token is not None:
            existing = self._processes.get(existing_token)
            if existing is not None and existing.alive:
                raise RuntimeError(
                    f"pid {pid} still live under token {existing_token}; "
                    "call process_exit() before re-registering"
                )
            # PID reuse: the integer is recycled, the token is not.
            self.reuse_events += 1
        elif pid in self._process_tokens_by_pid:
            # Index entry was removed on exit, but history proves reuse.
            self.reuse_events += 1

        if len(self._processes) >= self.max_processes:
            self._evict_dead_process()
        token = self._next_process_token
        self._next_process_token += 1
        identity = ProcessIdentity(
            token=token, pid=pid, comm=comm,
            start_time_ns=start_time_ns, end_time_ns=None,
            generation=generation,
        )
        self._processes[token] = identity
        self._pid_index[pid] = token
        self._process_tokens_by_pid.setdefault(pid, []).append(token)
        return identity

    def process_exit(self, process_token: int, end_time_ns: int) -> None:
        identity = self._processes.get(process_token)
        if identity is None:
            raise KeyError(f"unknown process token {process_token}")
        if not identity.alive:
            return
        self._processes[process_token] = ProcessIdentity(
            token=identity.token, pid=identity.pid, comm=identity.comm,
            start_time_ns=identity.start_time_ns,
            end_time_ns=end_time_ns, generation=identity.generation,
        )
        if self._pid_index.get(identity.pid) == process_token:
            del self._pid_index[identity.pid]
        # Threads die with their process.
        for thread in list(self._threads.values()):
            if thread.process_token == process_token and thread.alive:
                self._mark_thread_dead(thread.token, end_time_ns)

    def register_thread(self, process_token: int, tid: int,
                        start_time_ns: int) -> ThreadIdentity:
        if process_token not in self._processes:
            raise KeyError(f"unknown process token {process_token}")
        existing_token = self._tid_index.get(tid)
        if existing_token is not None:
            existing = self._threads.get(existing_token)
            if existing is not None and existing.alive:
                raise RuntimeError(
                    f"tid {tid} still live under token {existing_token}"
                )
            self.reuse_events += 1
        if len(self._threads) >= self.max_threads:
            self._evict_dead_thread()
        token = self._next_thread_token
        self._next_thread_token += 1
        thread = ThreadIdentity(
            token=token, tid=tid, process_token=process_token,
            start_time_ns=start_time_ns, end_time_ns=None,
        )
        self._threads[token] = thread
        self._tid_index[tid] = token
        return thread

    def thread_exit(self, thread_token: int, end_time_ns: int) -> None:
        self._mark_thread_dead(thread_token, end_time_ns)

    def _mark_thread_dead(self, thread_token: int, end_time_ns: int) -> None:
        thread = self._threads.get(thread_token)
        if thread is None or not thread.alive:
            return
        self._threads[thread_token] = ThreadIdentity(
            token=thread.token, tid=thread.tid,
            process_token=thread.process_token,
            start_time_ns=thread.start_time_ns,
            end_time_ns=end_time_ns,
        )
        if self._tid_index.get(thread.tid) == thread_token:
            del self._tid_index[thread.tid]

    # ------------------------------------------------------------------ #
    # Resolution
    # ------------------------------------------------------------------ #
    def resolve(self, pid: int, tid: int, pid_token: int,
                tid_token: int) -> IdentityResolution:
        process = self._processes.get(pid_token)
        thread = self._threads.get(tid_token)

        if process is None:
            current = self._pid_index.get(pid)
            status = Resolution.PID_REUSED if current is not None else Resolution.UNKNOWN_TOKEN
            return IdentityResolution(status, None, thread)

        if not process.alive:
            current = self._pid_index.get(pid)
            if current is not None and current != pid_token:
                return IdentityResolution(Resolution.PID_REUSED, process, thread)
            return IdentityResolution(Resolution.PROCESS_DEAD, process, thread)

        if thread is None:
            current = self._tid_index.get(tid)
            status = Resolution.TID_REUSED if current is not None else Resolution.UNKNOWN_TOKEN
            return IdentityResolution(status, process, None)

        if not thread.alive or thread.process_token != pid_token:
            return IdentityResolution(Resolution.TID_REUSED, process, thread)

        # LRU touch on successful use.
        self._processes.move_to_end(pid_token)
        self._threads.move_to_end(tid_token)
        return IdentityResolution(Resolution.OK, process, thread)

    # ------------------------------------------------------------------ #
    # Bounded eviction (dead entries first, LRU order)
    # ------------------------------------------------------------------ #
    def _evict_dead_process(self) -> None:
        for token, identity in self._processes.items():
            if not identity.alive:
                self._evict_process(token)
                return
        raise RegistryCapacityError(
            f"process table full ({self.max_processes}) with no dead entry"
        )

    def _evict_process(self, token: int) -> None:
        identity = self._processes.pop(token)
        history = self._process_tokens_by_pid.get(identity.pid)
        if history is not None:
            history[:] = [item for item in history if item != token]
            if not history:
                del self._process_tokens_by_pid[identity.pid]
        for thread_token in [
            token_ for token_, thread in self._threads.items()
            if thread.process_token == token
        ]:
            self._threads.pop(thread_token)

    def _evict_dead_thread(self) -> None:
        for token, thread in self._threads.items():
            if not thread.alive:
                self._evict_thread(token)
                return
        raise RegistryCapacityError(
            f"thread table full ({self.max_threads}) with no dead entry"
        )

    def _evict_thread(self, token: int) -> None:
        thread = self._threads.pop(token)
        if self._tid_index.get(thread.tid) == token:
            del self._tid_index[thread.tid]

    def drop_process_state(self, process_token: int) -> None:
        """Hard-evict every trace of a process (called under memory pressure)."""
        if process_token in self._processes:
            self._evict_process(process_token)

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    @property
    def process_count(self) -> int:
        return len(self._processes)

    @property
    def thread_count(self) -> int:
        return len(self._threads)

    @property
    def memory_bytes(self) -> int:
        return (
            len(self._processes) * PROCESS_ENTRY_BYTES
            + len(self._threads) * THREAD_ENTRY_BYTES
        )

    @property
    def memory_limit_bytes(self) -> int:
        return (
            self.max_processes * PROCESS_ENTRY_BYTES
            + self.max_threads * THREAD_ENTRY_BYTES
        )

    def assert_within_bounds(self) -> None:
        assert self.process_count <= self.max_processes
        assert self.thread_count <= self.max_threads
