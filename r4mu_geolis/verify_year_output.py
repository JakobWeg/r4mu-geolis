"""Completeness checks of a consolidated scenario year (the gate before a raw result directory is deleted).

Usage: python -m r4mu_geolis verify <year> <normalized_out_dir> [<raw_dir>]

Exit code 0 only if the consolidated tables are complete:

* all six tables exist
* every Gemeinde with vehicle demand is in ``ev_mapping_ev_municipality``
* every ``ev_pool`` profile has events in ``ev_event`` (no ghost profiles)
* ``ev_charging_location`` has unique location ids and a ``candidate_uid`` for every row
* every charging event instance is placed exactly once: the number of rows in ``ev_mapping_event_location``
  equals the sum over all charging events of the number of vehicle instances that drew the event's profile
* no location without any placement (a warning up to ``MAX_UNUSED_LOCATIONS``, a failure above)

and, if the raw result directory is given:

* no ``FAILED_<use_case>.txt`` marker (a use case that raised an exception in a Gemeinde) and no
  ``WARNING_event_loss_<use_case>.txt`` marker (events dropped without a location)
* every Gemeinde directory has the output files of every use case that was enabled in the run
  (a missing retail output is accepted if the Gemeinde has no retail events at all)
"""
import glob
import json
import pathlib
import sys

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from r4mu_geolis import vehicle_input as vi

MAX_UNUSED_LOCATIONS = 100  # tolerated (as a warning) before the check fails


def verify(year: str | int, out_dir: pathlib.Path, raw_dir: pathlib.Path | None = None) -> list:
    """Run all checks and return the list of problems (empty if the year is complete).

    Parameters
    ----------
    year : str or int
        Scenario year; selects ``scenario/input_vehicles_<year>.xlsx`` for the expected Gemeinden.
    out_dir : pathlib.Path
        Consolidated output directory with the six Parquet tables.
    raw_dir : pathlib.Path, optional
        Raw result directory of the run; enables the checks of the per-Gemeinde outputs.

    Returns
    -------
    list of str
        One message per failed check.
    """
    problems = []

    for name in ["ev_charging_location", "ev_count_municipality", "ev_event", "ev_mapping_ev_municipality",
                 "ev_mapping_event_location", "ev_pool"]:
        if not (out_dir / f"{name}.parquet").is_file():
            problems.append(f"missing table {name}.parquet")
    if problems:
        return problems

    d = vi.load_municipality_demand(f"scenario/input_vehicles_{year}.xlsx")
    n = d.groupby("AGS")["n_vehicles"].sum()
    expected = set(n[n > 0].index.astype(int))
    actual = set(pd.read_parquet(out_dir / "ev_mapping_ev_municipality.parquet", columns=["ags"])["ags"].unique().astype(int))
    missing = expected - actual
    print(f"[{year}] Gemeinden with demand: {len(expected):,}; in output: {len(actual & expected):,}; missing: {len(missing)}")
    if missing:
        problems.append(f"{len(missing)} Gemeinden missing, e.g. {sorted(missing)[:5]}")

    pool_ids = set(pd.read_parquet(out_dir / "ev_pool.parquet", columns=["ev_id"])["ev_id"].unique())
    event_ids = set(pd.read_parquet(out_dir / "ev_event.parquet", columns=["ev_id"])["ev_id"].unique())
    ghosts = pool_ids - event_ids
    print(f"[{year}] pool profiles: {len(pool_ids):,}; without events (ghosts): {len(ghosts)}")
    if ghosts:
        problems.append(f"{len(ghosts)} pool profiles without events")

    loc = pd.read_parquet(out_dir / "ev_charging_location.parquet", columns=["location_id", "candidate_uid"])
    print(f"[{year}] locations: {len(loc):,}; unique location_id: {loc['location_id'].is_unique}; null candidate_uid: {int(loc['candidate_uid'].isna().sum())}")
    if not loc["location_id"].is_unique or loc["candidate_uid"].isna().any():
        problems.append("location_id not unique or candidate_uid missing")

    # ---- every charging event instance placed exactly once -------------------------------------------------
    ev = pd.read_parquet(out_dir / "ev_event.parquet", columns=["ev_id", "charging_use_case", "nominal_charging_capacity_kW"])
    charging = ev[ev["charging_use_case"].notna() & (ev["nominal_charging_capacity_kW"] > 0)]
    n_charging_per_profile = charging.groupby("ev_id").size()
    del ev, charging
    draws = pd.read_parquet(out_dir / "ev_mapping_ev_municipality.parquet", columns=["ev_id"])["ev_id"].value_counts()
    expected_placements = int((n_charging_per_profile * draws.reindex(n_charging_per_profile.index).fillna(0)).sum())
    mapping = pq.ParquetFile(out_dir / "ev_mapping_event_location.parquet")
    actual_placements = int(mapping.metadata.num_rows)
    print(f"[{year}] placements: expected {expected_placements:,}; in ev_mapping_event_location {actual_placements:,}")
    if expected_placements != actual_placements:
        problems.append(f"placements expected {expected_placements:,} != actual {actual_placements:,} "
                        f"({expected_placements - actual_placements:+,} events without a location)")
    del n_charging_per_profile, draws

    # ---- locations without any placement ---------------------------------------------------------------------
    seen = np.zeros(int(loc["location_id"].max()) + 1, dtype=bool)
    for i in range(mapping.num_row_groups):
        seen[mapping.read_row_group(i, columns=["location_id"]).column(0).to_numpy()] = True
    n_unused = int((~seen[loc["location_id"].to_numpy()]).sum())
    print(f"[{year}] locations without any placement: {n_unused}")
    if n_unused > MAX_UNUSED_LOCATIONS:
        problems.append(f"{n_unused} locations without any placement (limit {MAX_UNUSED_LOCATIONS})")
    elif n_unused:
        print(f"[{year}] WARNING: {n_unused} location(s) without placement (tolerated up to {MAX_UNUSED_LOCATIONS})")
    del seen, loc

    # ---- raw result dir: failed use cases, dropped events, missing output files ------------------------------
    if raw_dir is not None:
        gem_root = raw_dir / "gemeinden"
        if not gem_root.is_dir():
            problems.append(f"raw dir has no gemeinden/ folder: {raw_dir}")
        else:
            failed = glob.glob(str(gem_root / "*" / "FAILED_*.txt"))
            lost = glob.glob(str(gem_root / "*" / "WARNING_event_loss_*.txt"))
            print(f"[{year}] raw: use cases that failed: {len(failed)}; use cases with dropped events: {len(lost)}")
            if failed:
                problems.append(f"{len(failed)} failed use case(s), e.g. {[pathlib.Path(f).parent.name + '/' + pathlib.Path(f).name for f in failed[:5]]}")
            if lost:
                problems.append(f"{len(lost)} use case(s) with dropped events, e.g. {[pathlib.Path(f).parent.name + '/' + pathlib.Path(f).name for f in lost[:5]]}")

            flags = {}
            meta = raw_dir / "metadata.json"
            if meta.is_file():
                flags = json.loads(meta.read_text(encoding="utf-8"))
            use_cases = []
            for flag, ucs in (("run_home", ["home_apartment", "home_detached"]), ("run_work", ["work"]),
                              ("run_hpc", ["hpc_urban", "hpc_highway"]), ("run_retail", ["retail"]),
                              ("run_public", ["public"]), ("run_depot", ["depot"])):
                if flags.get(flag, True):
                    use_cases += ucs
            gemeinde_dirs = [p for p in gem_root.iterdir() if p.is_dir()]
            incomplete = []
            for g in gemeinde_dirs:
                absent = [uc for uc in use_cases for kind in ("charging-events", "charging-locations")
                          if not (g / f"output_{uc}_{kind}.parquet").is_file()]
                # retail() writes nothing when the Gemeinde has no retail events at all (e.g. only commercial
                # vehicles, whose profiles carry no "shopping" parking): that is not a missing output
                if absent and set(absent) == {"retail"}:
                    prof = raw_dir / "vehicle_profiles" / f"{g.name}.parquet"
                    if prof.is_file():
                        p = pd.read_parquet(prof, columns=["charging_use_case", "location"])
                        n_retail = int(((p["charging_use_case"] == "retail")
                                        | ((p["charging_use_case"] == "urban_fast") & (p["location"] == "shopping"))).sum())
                        if n_retail == 0:
                            absent = []
                if absent:
                    incomplete.append((g.name, sorted(set(absent))))
            print(f"[{year}] raw: {len(gemeinde_dirs):,} Gemeinde dirs; missing use-case output files in {len(incomplete)} of them")
            if incomplete:
                problems.append(f"{len(incomplete)} Gemeinden without output of some use case, e.g. {incomplete[:3]}")
    return problems


def main() -> int:
    """Command line entry point; returns 1 if any check failed."""
    if len(sys.argv) < 3:
        print(__doc__)
        return 2
    year, out_dir = sys.argv[1], pathlib.Path(sys.argv[2])
    raw_dir = pathlib.Path(sys.argv[3]) if len(sys.argv) > 3 else None
    problems = verify(year, out_dir, raw_dir)
    if problems:
        print("FAILED:", problems)
        return 1
    print(f"[{year}] output verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
