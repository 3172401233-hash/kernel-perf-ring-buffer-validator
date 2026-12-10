"""Bounded symbolization state.

Two caches are needed when resolving a sampled stack:

1. mmap regions per process (address -> object mapping);
2. symbol entries (object + offset -> name).

Both are hard-capped LRU structures.  When a process loses its identity entry
the registry asks the resolver to drop that process's regions so symbol state
cannot grow without bound even under PID churn.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

MMAP_ENTRY_BYTES = 96
SYMBOL_ENTRY_BYTES = 128


@dataclass(frozen=True)
class MmapRegion:
    start: int
    end: int
    object_path: str
    offset: int

    def contains(self, address: int) -> bool:
        return self.start <= address < self.end


@dataclass(frozen=True)
class Symbol:
    name: str
    object_path: str
    offset: int


class SymbolResolver:
    def __init__(self, max_symbols: int = 8192,
                 max_mmap_per_process: int = 256,
                 max_processes: int = 4096) -> None:
        if max_symbols <= 0 or max_mmap_per_process <= 0 or max_processes <= 0:
            raise ValueError("symbol cache caps must be positive")
        self.max_symbols = max_symbols
        self.max_mmap_per_process = max_mmap_per_process
        self.max_processes = max_processes
        # process_token -> OrderedDict of (start, end) -> MmapRegion
        self._mmaps: dict[int, OrderedDict[tuple[int, int], MmapRegion]] = {}
        self._symbols: OrderedDict[tuple[str, int], Symbol] = OrderedDict()
        self.symbol_evictions = 0
        self.mmap_evictions = 0

    # ------------------------------------------------------------------ #
    # mmap state
    # ------------------------------------------------------------------ #
    def add_mmap(self, process_token: int, region: MmapRegion) -> None:
        if process_token not in self._mmaps:
            if len(self._mmaps) >= self.max_processes:
                self._evict_process_mmaps()
            self._mmaps[process_token] = OrderedDict()
        table = self._mmaps[process_token]
        key = (region.start, region.end)
        if key in table:
            table.move_to_end(key)
            return
        if len(table) >= self.max_mmap_per_process:
            table.popitem(last=False)
            self.mmap_evictions += 1
        table[key] = region
        table.move_to_end(key)

    def resolve_region(self, process_token: int,
                       address: int) -> MmapRegion | None:
        table = self._mmaps.get(process_token)
        if table is None:
            return None
        for key, region in table.items():
            if region.contains(address):
                table.move_to_end(key)
                return region
        return None

    def drop_process(self, process_token: int) -> int:
        table = self._mmaps.pop(process_token, None)
        if table is None:
            return 0
        removed = len(table)
        # Symbols belonging exclusively to that process's objects are pruned
        # if no remaining mmap table references the object.
        live_objects = {
            region.object_path
            for table_ in self._mmaps.values()
            for region in table_.values()
        }
        dead_keys = [
            key for key, symbol in self._symbols.items()
            if symbol.object_path not in live_objects
        ]
        for key in dead_keys:
            del self._symbols[key]
            self.symbol_evictions += 1
        return removed

    def _evict_process_mmaps(self) -> None:
        oldest_token = next(iter(self._mmaps))
        self.drop_process(oldest_token)

    # ------------------------------------------------------------------ #
    # symbol state
    # ------------------------------------------------------------------ #
    def put_symbol(self, object_path: str, offset: int, name: str) -> Symbol:
        key = (object_path, offset)
        if key in self._symbols:
            self._symbols.move_to_end(key)
            return self._symbols[key]
        if len(self._symbols) >= self.max_symbols:
            self._symbols.popitem(last=False)
            self.symbol_evictions += 1
        symbol = Symbol(name=name, object_path=object_path, offset=offset)
        self._symbols[key] = symbol
        return symbol

    def get_symbol(self, object_path: str, offset: int) -> Symbol | None:
        key = (object_path, offset)
        symbol = self._symbols.get(key)
        if symbol is not None:
            self._symbols.move_to_end(key)
        return symbol

    def symbolize(self, process_token: int,
                  address: int) -> tuple[MmapRegion | None, Symbol | None]:
        region = self.resolve_region(process_token, address)
        if region is None:
            return None, None
        offset = address - region.start + region.offset
        return region, self.get_symbol(region.object_path, offset)

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #
    @property
    def mmap_count(self) -> int:
        return sum(len(table) for table in self._mmaps.values())

    @property
    def symbol_count(self) -> int:
        return len(self._symbols)

    @property
    def memory_bytes(self) -> int:
        return (
            self.mmap_count * MMAP_ENTRY_BYTES
            + len(self._symbols) * SYMBOL_ENTRY_BYTES
        )

    @property
    def memory_limit_bytes(self) -> int:
        return (
            self.max_processes * self.max_mmap_per_process * MMAP_ENTRY_BYTES
            + self.max_symbols * SYMBOL_ENTRY_BYTES
        )

    def assert_within_bounds(self) -> None:
        assert self.symbol_count <= self.max_symbols
        for table in self._mmaps.values():
            assert len(table) <= self.max_mmap_per_process
        assert len(self._mmaps) <= self.max_processes
