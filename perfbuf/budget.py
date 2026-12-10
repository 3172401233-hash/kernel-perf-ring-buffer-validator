"""Hard memory budget across all bounded sampling structures."""

from __future__ import annotations

from dataclasses import dataclass

# Conservative per-record in-flight cost (header + references + stack tuple).
RECORD_BYTES = 512


@dataclass(frozen=True)
class MemoryUsage:
    ring_pages_bytes: int
    unconsumed_records_bytes: int
    process_mappings_bytes: int
    symbol_state_bytes: int
    timeline_buffered_bytes: int

    @property
    def total_bytes(self) -> int:
        return (
            self.ring_pages_bytes
            + self.unconsumed_records_bytes
            + self.process_mappings_bytes
            + self.symbol_state_bytes
            + self.timeline_buffered_bytes
        )


class MemoryBudgetExceeded(RuntimeError):
    pass


@dataclass
class MemoryBudget:
    limit_bytes: int

    def check(self, usage: MemoryUsage) -> None:
        if usage.total_bytes > self.limit_bytes:
            raise MemoryBudgetExceeded(
                f"memory {usage.total_bytes} bytes exceeds budget "
                f"{self.limit_bytes} bytes "
                f"(rings={usage.ring_pages_bytes}, "
                f"unconsumed={usage.unconsumed_records_bytes}, "
                f"mappings={usage.process_mappings_bytes}, "
                f"symbols={usage.symbol_state_bytes}, "
                f"timeline={usage.timeline_buffered_bytes})"
            )
