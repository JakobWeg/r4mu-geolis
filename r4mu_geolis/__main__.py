"""Command line entry point: ``python -m r4mu_geolis <command> [options]``.

Commands
--------
run
    Place the charging events of one scenario year (``r4mu_geolis.run_de``).
consolidate
    Merge a raw result directory into the normalised tables (``r4mu_geolis.consolidate_chunked``).
verify
    Check a consolidated year for completeness (``r4mu_geolis.verify_year_output``).
pool-cache
    Convert the SimBEV profile pool of a scenario year to Parquet once (``r4mu_geolis.build_pool_cache``).

Every command forwards the remaining arguments to the module, e.g.
``python -m r4mu_geolis run --config_file config_DE_2024.cfg --ags 08222000``.
Run the commands from the project root: configuration and data paths are relative to the working directory.
"""
import importlib
import sys

COMMANDS = {
    "run": "r4mu_geolis.run_de",
    "consolidate": "r4mu_geolis.consolidate_chunked",
    "verify": "r4mu_geolis.verify_year_output",
    "pool-cache": "r4mu_geolis.build_pool_cache",
}


def main(argv: list[str] | None = None) -> int:
    """Dispatch to the module of the requested command and return its exit code."""
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help") or argv[0] not in COMMANDS:
        print(__doc__)
        return 0 if (not argv or argv[0] in ("-h", "--help")) else 2
    command, rest = argv[0], argv[1:]
    module = importlib.import_module(COMMANDS[command])
    sys.argv = [f"r4mu_geolis {command}"] + rest
    result = module.main()
    return result if isinstance(result, int) else 0


if __name__ == "__main__":
    sys.exit(main())
