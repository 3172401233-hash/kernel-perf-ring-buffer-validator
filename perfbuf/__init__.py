"""Bounded, loss-accountable performance sampling pipeline.

The package models a perf-event style sampling path: NMI-context producers
write into per-event-type ring buffers, a consumer drains them, samples are
attributed to stable process identities, merged across CPUs on a single
generation timeline and folded into flame-graph data.

Every loss mechanism (drop, overwrite, torn read, identity reuse, late event,
stale generation) is counted and ledgered: a sampling window can prove that
no sample disappeared silently.
"""

from .collector import CollectorConfig, EventConfig, SamplingCollector, WindowReport
from .identity import ProcessIdentity, ProcessRegistry, ThreadIdentity
from .losses import LossEvent, LossKind
from .ring import (
    POLICY_DROP,
    POLICY_OVERWRITE,
    Record,
    RingBuffer,
    RingStats,
    TornRecordError,
)
from .symbols import SymbolResolver
from .timeline import TimelineMerger

__all__ = [
    "POLICY_DROP",
    "POLICY_OVERWRITE",
    "CollectorConfig",
    "EventConfig",
    "LossEvent",
    "LossKind",
    "ProcessIdentity",
    "ProcessRegistry",
    "Record",
    "RingBuffer",
    "RingStats",
    "SamplingCollector",
    "SymbolResolver",
    "ThreadIdentity",
    "TimelineMerger",
    "TornRecordError",
    "WindowReport",
]
