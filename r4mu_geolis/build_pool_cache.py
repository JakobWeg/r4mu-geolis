"""Convert the SimBEV profile pool of one or more scenario years to Parquet once.

Usage: python -m r4mu_geolis pool-cache <pool_dir> [<pool_dir> ...]

The cache (``<pool_dir>_parquet_cache``) is also built on demand by ``run`` and ``consolidate``;
building it up front avoids that cost in the first run.
"""
import pathlib
import sys
import time

from r4mu_geolis import vehicle_input as vi


def build(pool_dirs: list[str | pathlib.Path]) -> None:
    """Index every pool directory and write its Parquet cache, printing progress."""
    for pool_dir in pool_dirs:
        pool_dir = pathlib.Path(pool_dir)
        t0 = time.time()
        print(f"=== {pool_dir.name} ===", flush=True)
        index = vi.build_pool_index(pool_dir)
        n_csv = sum(len(files) for by_type in index.values() for files in by_type.values())
        print(f"   indexed {n_csv:,} profile files in {len(index)} RegioStaR7 folders", flush=True)
        new_index = vi.prepare_pool_cache(pool_dir, index)
        n_cache = sum(1 for by_type in new_index.values() for files in by_type.values() for f in files if f.exists())
        print(f"   cache files present: {n_cache:,}/{n_csv:,} in {vi._pool_cache_dir(pool_dir)} ({time.time()-t0:,.0f}s)", flush=True)
    print("done", flush=True)


def main() -> int:
    """Command line entry point."""
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    build(sys.argv[1:])
    return 0


if __name__ == "__main__":
    sys.exit(main())
