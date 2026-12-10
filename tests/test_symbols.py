
from perfbuf.symbols import MmapRegion, SymbolResolver


def test_lru_symbol_cache_respects_hard_cap():
    resolver = SymbolResolver(max_symbols=4, max_mmap_per_process=4)
    for index in range(10):
        resolver.put_symbol("/bin/app", index, f"func_{index}")
    assert resolver.symbol_count == 4
    assert resolver.symbol_evictions == 6
    # Oldest entries were evicted.
    assert resolver.get_symbol("/bin/app", 0) is None
    assert resolver.get_symbol("/bin/app", 9) is not None
    resolver.assert_within_bounds()


def test_mmap_resolution_and_lru_eviction():
    resolver = SymbolResolver(max_mmap_per_process=3)
    token = 7
    for index in range(5):
        resolver.add_mmap(
            token,
            MmapRegion(start=index * 0x1000, end=(index + 1) * 0x1000,
                       object_path=f"/lib/lib{index}.so", offset=0),
        )
    assert resolver.mmap_count == 3
    assert resolver.mmap_evictions == 2
    region = resolver.resolve_region(token, 0x3456)
    assert region is not None and region.object_path == "/lib/lib3.so"


def test_drop_process_reclaims_symbol_state():
    resolver = SymbolResolver(max_symbols=8, max_mmap_per_process=4)
    resolver.add_mmap(1, MmapRegion(0x1000, 0x2000, "/bin/a", 0))
    resolver.add_mmap(2, MmapRegion(0x3000, 0x4000, "/bin/b", 0))
    resolver.put_symbol("/bin/a", 0, "a_func")
    resolver.put_symbol("/bin/b", 0, "b_func")

    removed = resolver.drop_process(1)
    assert removed == 1
    assert resolver.get_symbol("/bin/a", 0) is None
    assert resolver.get_symbol("/bin/b", 0) is not None
    assert resolver.resolve_region(1, 0x1500) is None


def test_memory_limit_is_real_upper_bound():
    resolver = SymbolResolver(
        max_symbols=16, max_mmap_per_process=8, max_processes=4,
    )
    for process_token in range(4):
        for index in range(8):
            resolver.add_mmap(
                process_token,
                MmapRegion(index * 0x1000, (index + 1) * 0x1000,
                           f"/lib/p{process_token}_{index}.so", 0),
            )
    for index in range(16):
        resolver.put_symbol(f"/lib/x{index}.so", 0, f"f{index}")
    resolver.assert_within_bounds()
    assert resolver.memory_bytes <= resolver.memory_limit_bytes


def test_unknown_process_symbolize_returns_none():
    resolver = SymbolResolver()
    region, symbol = resolver.symbolize(999, 0x1234)
    assert region is None and symbol is None
