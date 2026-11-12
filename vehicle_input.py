"""Vehicle demand per municipality and the SimBEV driving-profile pool sampled by the DE-wide runs.

Reads the vehicle counts per Gemeinde from input_vehicles_<year>.xlsx, indexes the SimBEV pool
(base_..._simbev_run/<RegioStaR7 type>/<car_type>_NNNNN_events.csv), converts the pool once to Parquet,
draws pool profiles for each Gemeinde (sample_vehicles) and builds that Gemeinde's charging-event and
vehicle-profile tables (build_charging_events_for_gemeinde). Used by run_de.py; the vehicle_profiles output
is consolidated later by restructure_output.py.
"""
import multiprocessing as mp
import os
import pathlib
import warnings

import numpy as np
import pandas as pd

import utility

# Long RegioStaR7-Typ labels of the input Excel file -> short codes used as pool folder names and in
# SimBEV's regions.csv.
REGIOSTAR7_LABELS = {
    "Stadtregion - Metropole": "SR_Metro",
    "Stadtregion - Regiopole und Großstadt": "SR_Gross",
    "Stadtregion - Mittelstadt, städtischer Raum": "SR_Mitte",
    "Stadtregion - Kleinstädtischer, dörflicher Raum": "SR_Klein",
    "Ländliche Region - Zentrale Stadt": "LR_Zentr",
    "Ländliche Region - Städtischer Raum": "LR_Mitte",
    "Ländliche Region - Kleinstädtischer, dörflicher Raum": "LR_Klein",
}

# Vehicle-count columns of the input Excel file -> pool file prefixes in
# base_..._simbev_run/<RegioStaR7>/<prefix>_NNNNN_*.csv
CAR_TYPE_COLUMNS = {
    "Pkw privat Kleinwagen BEV": "bev_mini",
    "Pkw privat Kleinwagen PHEV": "phev_mini",
    "Pkw privat Mittelklasse BEV": "bev_medium",
    "Pkw privat Mittelklasse PHEV": "phev_medium",
    "Pkw privat Oberklasse BEV": "bev_luxury",
    "Pkw privat Oberklasse PHEV": "phev_luxury",
    "Pkw gewerblich BEV": "bev_commercial",
    "Pkw gewerblich PHEV": "phev_commercial",
    "N1-Fahrzeuge BEV": "bev_light_duty_vehicle",
}

# car_type prefixes classified as "Commercial" in the Type column (all others are "Private").
COMMERCIAL_CAR_TYPES = {"bev_commercial", "phev_commercial", "bev_light_duty_vehicle"}

AGS_COLUMN = "AGS-Schlüssel"
REGIOSTAR7_COLUMN = "RegioStaR7-Typ"
GEMEINDE_COLUMN = "Gemeindename"


def load_municipality_demand(xlsx_path: pathlib.Path, vehicle_classes: list = None) -> pd.DataFrame:
    """Read the vehicle demand Excel file into a long-format table.

    Parameters
    ----------
    xlsx_path : pathlib.Path
        Excel file with one row per Gemeinde (columns AGS-Schlüssel, Gemeindename, RegioStaR7-Typ and one
        vehicle-count column per entry of CAR_TYPE_COLUMNS).
    vehicle_classes : list of str, optional
        Allowlist of car_type values (values of CAR_TYPE_COLUMNS, e.g. "bev_mini"). Other classes are dropped
        entirely, not just zeroed. None keeps all classes (see run_de.py parse_config "vehicle_classes").

    Returns
    -------
    pandas.DataFrame
        Columns AGS (8-digit str), Gemeindename, RegioStaR7 (short code), car_type, n_vehicles (int).

    Notes
    -----
    "N1-Fahrzeuge BEV" maps to the SimBEV pool bev_light_duty_vehicle (about 95 kWh battery, up to 350 kW,
    has depot charging). The separate bev_heavy_duty_vehicle pool (N2/N3 trucks) has no input column.
    """
    df = pd.read_excel(xlsx_path)

    # Drop a trailing totals row (no AGS/Gemeindename/RegioStaR7-Typ, only numeric sums); it is not a
    # municipality and would fail the RegioStaR7-Typ validation below.
    df = df.dropna(subset=[AGS_COLUMN, GEMEINDE_COLUMN, REGIOSTAR7_COLUMN], how="all")

    unknown_labels = set(df[REGIOSTAR7_COLUMN].unique()) - set(REGIOSTAR7_LABELS)
    if unknown_labels:
        raise ValueError(f"Unknown RegioStaR7-Typ labels in {xlsx_path}: {unknown_labels}")

    df["AGS"] = df[AGS_COLUMN].astype(int).astype(str).str.zfill(8)
    df["RegioStaR7"] = df[REGIOSTAR7_COLUMN].map(REGIOSTAR7_LABELS)

    active_car_type_columns = {
        excel_col: car_type for excel_col, car_type in CAR_TYPE_COLUMNS.items()
        if vehicle_classes is None or car_type in vehicle_classes
    }
    long_df = df.melt(
        id_vars=["AGS", GEMEINDE_COLUMN, "RegioStaR7"],
        value_vars=list(active_car_type_columns),
        var_name="input_column",
        value_name="n_vehicles",
    )
    long_df["car_type"] = long_df["input_column"].map(active_car_type_columns)
    long_df["n_vehicles"] = long_df["n_vehicles"].fillna(0).round().astype(int)
    long_df = long_df.rename(columns={GEMEINDE_COLUMN: "Gemeindename"})

    return long_df[["AGS", "Gemeindename", "RegioStaR7", "car_type", "n_vehicles"]]


def build_pool_index(pool_dir: pathlib.Path) -> dict:
    """Group the SimBEV pool event files by RegioStaR7 type and car_type.

    Missing RegioStaR7 folders or car types without files only produce a warning and an empty entry.

    Parameters
    ----------
    pool_dir : pathlib.Path
        SimBEV pool directory with one subfolder per RegioStaR7 short code.

    Returns
    -------
    dict
        {regiostar7: {car_type: [pathlib.Path, ...]}} with the files sorted by name (<car_type>_*_events.csv).
    """
    pool_dir = pathlib.Path(pool_dir)
    index = {}
    for regiostar7 in REGIOSTAR7_LABELS.values():
        region_dir = pool_dir / regiostar7
        if not region_dir.is_dir():
            warnings.warn(f"SimBEV pool folder missing for RegioStaR7 '{regiostar7}': {region_dir}")
            index[regiostar7] = {}
            continue
        by_car_type = {}
        for car_type in CAR_TYPE_COLUMNS.values():
            files = sorted(region_dir.glob(f"{car_type}_*_events.csv"))
            if not files:
                warnings.warn(f"No pool files for car_type '{car_type}' in {region_dir}")
            by_car_type[car_type] = files
        index[regiostar7] = by_car_type
    return index


def sample_vehicles(ags: str, regiostar7: str, demand_df: pd.DataFrame, pool_index: dict, seed: int) -> list:
    """Draw pool profiles (with replacement) for the vehicles of one Gemeinde.

    The draw is reproducible: the generator is seeded with (seed, AGS). Car types without pool files are
    skipped with a warning.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key.
    regiostar7 : str
        RegioStaR7 short code selecting the pool.
    demand_df : pandas.DataFrame
        Output of load_municipality_demand().
    pool_index : dict
        Output of build_pool_index() or prepare_pool_cache().
    seed : int
        Base random seed.

    Returns
    -------
    list of dict
        One dict per vehicle instance with keys vehicle_id ("<ags>_<car_type>_<NNNNN>"), car_type and
        source_file (path of the drawn pool file).
    """
    rng = np.random.default_rng((seed, int(ags)))
    car_pools = pool_index.get(regiostar7, {})

    rows = demand_df.loc[(demand_df["AGS"] == ags) & (demand_df["n_vehicles"] > 0)]

    vehicles = []
    for _, row in rows.iterrows():
        car_type = row["car_type"]
        n_vehicles = int(row["n_vehicles"])
        files = car_pools.get(car_type, [])
        if not files:
            warnings.warn(f"Gemeinde {ags}: no pool files for car_type '{car_type}' (RegioStaR7 {regiostar7}), skipping {n_vehicles} vehicles")
            continue

        chosen_idx = rng.integers(0, len(files), size=n_vehicles)
        for i, file_idx in enumerate(chosen_idx):
            vehicles.append({
                "vehicle_id": f"{ags}_{car_type}_{i:05d}",
                "car_type": car_type,
                "source_file": files[file_idx],
            })

    return vehicles


def _pool_cache_dir(pool_dir) -> pathlib.Path:
    """Return the Parquet cache directory next to the pool directory (<pool name>_parquet_cache)."""
    pool_dir = pathlib.Path(pool_dir)
    return pool_dir.parent / (pool_dir.name + "_parquet_cache")


def _convert_pool_file(paths: tuple) -> None:
    """Convert one pool CSV to its normalized Parquet cache file (mp.Pool worker of prepare_pool_cache).

    Renames energy_grid to energy, coerces numeric columns and adds pos_in_profile. Does nothing if the cache
    file already exists, so an interrupted or repeated run only converts the missing files.

    Parameters
    ----------
    paths : tuple of pathlib.Path
        (csv_path, cache_path).

    Notes
    -----
    Must stay a module-level function so that it can be pickled under Windows' "spawn" start method.
    """
    csv_path, cache_path = paths
    if cache_path.exists():
        return
    profile = pd.read_csv(csv_path)
    # 0-based row position within the original profile file, taken before any row filtering.
    # restructure_output.py derives event_id as event_id_start + pos_in_profile, which only stays correct
    # for instances that keep a subset of rows (see build_charging_events_for_gemeinde) if it is stored here.
    profile["pos_in_profile"] = np.arange(len(profile), dtype=np.int32)
    profile = profile.rename(columns={"energy_grid": "energy"})
    for numeric_col in ("energy_battery", "average_charging_power"):
        if numeric_col in profile.columns:
            # Some pool CSVs store numeric columns as quoted strings; mixed with normal files this gives an
            # object-dtype column that pyarrow cannot write to Parquet, so coerce to float.
            profile[numeric_col] = pd.to_numeric(profile[numeric_col], errors="coerce")
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    # Atomic write (temp file, then replace): a truncated cache file would otherwise be treated as
    # converted by the exists() checks here and in prepare_pool_cache().
    tmp_path = cache_path.with_name(cache_path.name + ".tmp")
    profile.to_parquet(tmp_path, index=False)
    utility.replace_with_retry(tmp_path, cache_path)


def prepare_pool_cache(pool_dir, index: dict, n_workers: int = None) -> dict:
    """Convert all pool CSVs of an index to Parquet (one-time) and return an index pointing at the cache.

    Sampling with replacement draws the same few thousand profiles again and again, in every Gemeinde and
    every worker process. Converting each file once (CSV parse, column rename, numeric coercion) avoids
    redoing that work per draw and does not change any result; Parquet is also faster to read back.
    Conversion runs in a multiprocessing pool and skips files that are already cached.

    Parameters
    ----------
    pool_dir : str or pathlib.Path
        SimBEV pool directory; the cache is written next to it (see _pool_cache_dir).
    index : dict
        Output of build_pool_index(): {regiostar7: {car_type: [csv_path, ...]}}.
    n_workers : int, optional
        Number of conversion processes; defaults to the CPU count minus one.

    Returns
    -------
    dict
        Copy of `index` with the CSV paths replaced by the corresponding Parquet cache paths.
    """
    pool_dir = pathlib.Path(pool_dir)
    cache_dir = _pool_cache_dir(pool_dir)
    jobs = []
    new_index = {}
    for regiostar7, by_car_type in index.items():
        new_by_car_type = {}
        for car_type, files in by_car_type.items():
            new_files = []
            for csv_path in files:
                cache_path = cache_dir / csv_path.relative_to(pool_dir).with_suffix(".parquet")
                jobs.append((csv_path, cache_path))
                new_files.append(cache_path)
            new_by_car_type[car_type] = new_files
        new_index[regiostar7] = new_by_car_type

    to_convert = [j for j in jobs if not j[1].exists()]
    if to_convert:
        utility.safe_print(f"--- pool cache: converting {len(to_convert)}/{len(jobs)} SimBEV profiles to Parquet (one-time) ---")
        with mp.Pool(n_workers or max(1, (os.cpu_count() or 2) - 1)) as pool:
            for i, _ in enumerate(pool.imap_unordered(_convert_pool_file, to_convert, chunksize=50), 1):
                if i % 5000 == 0 or i == len(to_convert):
                    utility.safe_print(f"\r--- pool cache: {i}/{len(to_convert)} converted ---", end="", flush=True)
        utility.safe_print("")
    return new_index


def _load_raw_profile(source_file) -> pd.DataFrame:
    """Read one cached pool profile without vehicle-instance tags (car_type, vehicle_id, Type).

    Rename, numeric coercion and pos_in_profile were already applied by _convert_pool_file(). Kept separate
    from load_and_tag_profile() so that a source file is read once and reused for every vehicle instance
    that draws it (see build_charging_events_for_gemeinde).
    """
    return pd.read_parquet(source_file)


def _tag_profile(profile: pd.DataFrame, vehicle: dict) -> pd.DataFrame:
    """Return a tagged copy of a raw profile for one sampled vehicle instance.

    Adds car_type, vehicle_id, Type ("Commercial"/"Private") and source_file. The profile is always copied
    because it may be a shared cache entry.
    """
    profile = profile.copy()
    profile["car_type"] = vehicle["car_type"]
    profile["vehicle_id"] = vehicle["vehicle_id"]
    profile["Type"] = "Commercial" if vehicle["car_type"] in COMMERCIAL_CAR_TYPES else "Private"
    # source_file identifies the pool profile (not the vehicle instance); it lets restructure_output.py
    # store the events of each distinct profile once instead of once per vehicle drawing it.
    profile["source_file"] = str(vehicle["source_file"])
    return profile


def load_and_tag_profile(vehicle: dict) -> pd.DataFrame:
    """Load the pool profile of one sampled vehicle and tag it with vehicle and type metadata.

    Parameters
    ----------
    vehicle : dict
        Element of sample_vehicles()' result (vehicle_id, car_type, source_file).

    Returns
    -------
    pandas.DataFrame
        The profile rows plus columns car_type, vehicle_id, Type and source_file, in the schema expected by
        the use_case.py pipeline (energy, Type, car_type, vehicle_id).
    """
    return _tag_profile(_load_raw_profile(vehicle["source_file"]), vehicle)


def build_charging_events_for_gemeinde(ags: str, vehicles: list) -> tuple:
    """Build the charging-event and vehicle-profile tables of one Gemeinde from its sampled vehicles.

    Instances that draw the same source file are handled together. The first instance (the
    "representative") keeps all rows of the profile, driving legs included, because restructure_output.py
    needs one full profile to write ev_event the first time it sees it. Every other instance keeps only its
    charging rows (or one fallback row if the profile has no charging event), since its driving legs are
    identical to the representative's. This keeps the size proportional to the number of distinct profiles
    rather than vehicle instances, which matters for megacities with hundreds of thousands of vehicles.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key (not used in the computation).
    vehicles : list of dict
        Output of sample_vehicles() with Parquet-cache source files (see prepare_pool_cache).

    Returns
    -------
    tuple of pandas.DataFrame
        (charging_events, vp), both empty if there are no vehicles.

        - charging_events: rows with station_charging_capacity != 0, with the additional columns
          profile_row_index (index of the row in vp), charging_use_case (filled from use_case where missing)
          and event_id (Gemeinde-local sequential int64).
        - vp: table written as vehicle_profiles/<ags>.parquet (all rows of the representatives, charging rows
          of the other instances), with car_type, vehicle_id, Type and source_file.
    """
    if not vehicles:
        empty = pd.DataFrame()
        return empty, empty

    # Group by source_file (dict keeps first-appearance order): car_type, Type and source_file are properties
    # of the file, only vehicle_id differs per instance. Tiling all non-representative instances of a file
    # into one block avoids hundreds of thousands of small DataFrame constructions for a megacity.
    vehicles_by_file = {}
    for vehicle in vehicles:
        vehicles_by_file.setdefault(vehicle["source_file"], []).append(vehicle)

    group_blocks = []
    for sf, vlist in vehicles_by_file.items():
        raw = _load_raw_profile(sf)
        car_type = vlist[0]["car_type"]
        vehicle_type = "Commercial" if car_type in COMMERCIAL_CAR_TYPES else "Private"
        # Store source_file as str: a pathlib.Path in a DataFrame column gives an object column that pyarrow
        # cannot serialize.
        sf_str = str(sf)

        # The representative (first instance drawing this file; must match restructure_output.py's own
        # "first occurrence" pick) keeps every row.
        representative = vlist[0]
        rep_block = raw.copy()
        rep_block["car_type"] = car_type
        rep_block["vehicle_id"] = representative["vehicle_id"]
        rep_block["Type"] = vehicle_type
        rep_block["source_file"] = sf_str
        group_blocks.append(rep_block)

        others = vlist[1:]
        if not others:
            continue
        part = raw.loc[raw["station_charging_capacity"] != 0]
        if part.empty:
            # No charging event all year: keep one row per instance so that restructure_output.py's
            # drop_duplicates("vehicle_id") still counts the instance (ev_mapping_ev_municipality).
            part = raw.iloc[[0]]
        k = len(part)
        # np.tile is far cheaper than pd.concat([part] * len(others)) for repeating the shared charging rows.
        tiled = part.iloc[np.tile(np.arange(k), len(others))].reset_index(drop=True)
        tiled["car_type"] = car_type
        tiled["vehicle_id"] = np.repeat([o["vehicle_id"] for o in others], k)
        tiled["Type"] = vehicle_type
        tiled["source_file"] = sf_str
        group_blocks.append(tiled)

    vp = pd.concat(group_blocks, ignore_index=True, sort=False)
    del group_blocks

    charging_events = vp.loc[vp["station_charging_capacity"] != 0].copy()
    # Positional link back into vp, saved before reset_index() discards it. It lets _write_vehicle_profiles()
    # write each event's location_id back by position instead of matching on (vehicle_id, event_start,
    # event_time), which fails because park_time_limitation() may shorten event_time of placed events.
    charging_events["profile_row_index"] = charging_events.index
    charging_events["charging_use_case"] = charging_events["charging_use_case"].where(
        charging_events["charging_use_case"].notna(), charging_events["use_case"]
    )
    # Gemeinde-local sequential int, used only as a merge/isin key within this Gemeinde's processing; the
    # global event_id of the output is assigned later in restructure_output.py. Built vectorized because
    # per-row string formatting is too slow for megacities.
    charging_events["event_id"] = np.arange(len(charging_events), dtype=np.int64)
    charging_events = charging_events.reset_index(drop=True)

    return charging_events, vp
