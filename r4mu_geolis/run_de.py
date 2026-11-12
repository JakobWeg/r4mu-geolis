"""Nationwide (DE-wide) charging infrastructure allocation, one Gemeinde at a time.

For every Gemeinde (AGS) the script samples vehicles and their charging events from the pool of SimBEV
driving profiles (``vehicle_input``), loads the prepared candidate locations of that Gemeinde
(``data_de_candidates``) and runs the placement logic of ``use_case.py`` (home, work, hpc, retail, public,
depot). Gemeinden are processed in parallel with a ``multiprocessing.Pool``. The raw per-Gemeinde output is
consolidated afterwards by ``consolidate.py``. ``__main__.py`` remains the entry point of the
single-region scenarios with pre-simulated time series.

Usage:
    python run_de.py --config_file config_DE.cfg
    python run_de.py --config_file config_DE.cfg --limit 20      # quick test
    python run_de.py --config_file config_DE.cfg --ags 08111000 08115001

Command line options:
    --config_file   Config file name, looked up in ``scenario/`` (default ``config_DE.cfg``).
    --limit         Process only the first N Gemeinden (testing).
    --ags           Process only these AGS (8 digits, zero-padded if shorter).
    --ags_file      Like --ags, but read the whitespace-separated AGS from a file (command lines are too short
                    for a nationwide list on Windows).
    --result_dir    Write into this existing ``results/_DE_<timestamp>`` directory instead of creating a new
                    one, e.g. to re-run single AGS or use cases and merge them into an earlier run. The
                    existing ``metadata.json`` is kept and the shared scratch directory is not removed.

Configuration file (``parse_config``; sections of ``scenario/config_DE.cfg``):
    [data]
        data_dir, scenario_name, vehicle_input_file, vehicle_classes (default: all of
        ``vehicle_input.CAR_TYPE_COLUMNS``), simbev_pool_dir, municipality_boundaries (VG250 GeoPackage,
        downloaded if missing), use_existing_infrastructure, existing_infrastructure_xlsx,
        existing_infrastructure_gpkg, previous_scenario_dir and location_registry_path (both for multi-year
        chains, empty for the first year).
    [basic]
        random_seed, n_workers (0 = ``min(16, cpu_count() - 1)``), multi_use_concept, multi_use_group,
        use_case_multi_use, flexibility_multi_use, share_office_parking.
    [use_cases]
        Boolean switches hpc, public, home, work, retail, depot.
    [uc_params]
        charging_time_limit, charging_time_limit_duration, charging_time_limit_start, charging_time_limit_end,
        work_max_charging_points (0 = no limit), home_detached_max_points (0 = no limit).

    Other sections and keys (e.g. [analysis], eta_cp) are not read here.

Output in ``results/_DE_<yy-mm-dd_HHMMSS>/``:
``gemeinden/<ags>/output_*_charging-{locations,events}.parquet`` (raw results per use case),
``vehicle_profiles/<ags>.parquet``, ``result_summary_DE.csv``, ``metadata.json`` (the parsed config) and
``gemeinden/<ags>/FAILED_<use_case>.txt`` for every use case that raised an exception.
"""
import argparse
import configparser as cp
import glob
import json
import multiprocessing as mp
import os
import pathlib
import shutil
import time
import traceback
import warnings
from collections.abc import Callable
from datetime import datetime

import geopandas as gpd
import numpy as np
import pandas as pd

from r4mu_geolis import data_de_candidates as dc
from r4mu_geolis import existing_infrastructure as ei
from r4mu_geolis import municipality_boundaries as mb
from r4mu_geolis import use_case as uc
from r4mu_geolis import use_case_helpers as uc_helpers
from r4mu_geolis import utility
from r4mu_geolis import vehicle_input as vi

# candidate_uid prefix of the synthetic hpc_highway candidate at the Gemeinde's representative point (see
# _synthetic_center_candidate). consolidate.py imports this constant to flag synthetic locations. Kept
# separate from SYNTHETIC_CENTER_PREFIX: this exact string is stored in the candidate_uids of earlier scenario
# years, and changing it would break the carry-forward lookup of later years (see location_registry.py).
HPC_HIGHWAY_CENTER_PREFIX = "hpc_highway_center_"
# candidate_uid prefix of the synthetic fallback candidate of every other use case.
SYNTHETIC_CENTER_PREFIX = "synthetic_center_"


def _synthetic_center_prefix(use_case: str) -> str:
    """Return the candidate_uid prefix of the synthetic fallback candidate of ``use_case``."""
    return HPC_HIGHWAY_CENTER_PREFIX if use_case == "hpc_highway" else f"{SYNTHETIC_CENTER_PREFIX}{use_case}_"


# Gemeinden with more sampled vehicles than this are throttled to MEGACITY_CONCURRENCY concurrent workers
# (see process_gemeinde): the per-vehicle profile/event DataFrames of one such Gemeinde need tens of GB.
MEGACITY_VEHICLE_THRESHOLD = 100_000

# Flat cap on how many megacity-scale Gemeinden are processed at the same time, independent of their size.
# Chosen so that this many of them plus the other workers fit into the memory of the target machine.
MEGACITY_CONCURRENCY = 2
# Longest time a megacity task waits for a free slot before it starts anyway (see process_gemeinde).
MEGACITY_SEMAPHORE_TIMEOUT_S = 24 * 3600


# Use cases for which a synthetic Gemeinde-center candidate is created as a fallback. It is only used
# when the real candidate layer of that use case is completely empty for a Gemeinde
# (see _synthetic_center_candidate).
SYNTHETIC_CENTER_USE_CASES = [
    "hpc_highway", "hpc_urban", "work", "retail", "public", "public_home_street",
    "home_apartment", "home_detached", "depot",
]

# Every candidate layer carries exactly one weight column, "weight" (see data_de_candidates.LAYER_CONFIG),
# so a synthetic candidate only needs weight=1.0. "public_home_street" is the home_apartment layer used by
# public()'s home-street side; it has its own key so that its candidate_uid differs from the one of
# home_apartment().
SYNTHETIC_CENTER_EXTRA_COLUMNS = {
    "hpc_urban": {"weight": 1.0},
    "hpc_highway": {"weight": 1.0},
    "home_apartment": {"weight": 1.0},
    "home_detached": {"weight": 1.0},
    "work": {"weight": 1.0},
    "public": {"weight": 1.0},
    "public_home_street": {"weight": 1.0},
    "retail": {"weight": 1.0},
    "depot": {"weight": 1.0},
}

COLUMNS_OUTPUT_LOCATIONS = ["location_id", "charging_points", "average_charging_capacity", "candidate_uid", "geometry"]
COLUMNS_OUTPUT_CHARGINGEVENTS = ["event_id", "charging_use_case", "car_type", "event_start", "event_time",
                                  "energy", "soc_start", "soc_end", "station_charging_capacity",
                                  "location_id", "geometry"]

# Prepared candidate layers each use case needs (see data_de_candidates.LAYER_CONFIG).
USE_CASE_LAYERS = {
    "home": ["home_apartment", "home_detached"],
    "work": ["work"],
    "hpc": ["hpc_urban", "hpc_rural"],
    "retail": ["retail"],
    "public": ["public_poi", "home_apartment"],
    "depot": ["depot"],
}


def parse_config(config_path: str | pathlib.Path) -> dict:
    """Read the DE-wide config file and return its settings as a flat dictionary.

    Parameters
    ----------
    config_path : str or pathlib.Path
        Path of the ``.cfg`` file (see the module docstring for the sections and keys).

    Returns
    -------
    dict
        One entry per setting, e.g. ``n_workers`` (int), ``vehicle_classes`` (list of str), ``run_<use case>``
        (bool) and the path settings (str or None if not set). Optional keys fall back to 0, False, None or
        "default" (``scenario_name``).

    Raises
    ------
    FileNotFoundError
        If ``config_path`` does not exist.
    ValueError
        If ``vehicle_classes`` contains a class that is not in ``vehicle_input.CAR_TYPE_COLUMNS``.

    Notes
    -----
    - ``n_workers <= 0`` is replaced by ``min(16, cpu_count() - 1)``. The worker count is capped because
      process_gemeinde reads thousands of small files and too many workers hang under disk I/O contention.
    """
    parser = cp.ConfigParser()
    config_path = pathlib.Path(config_path)
    if not config_path.is_file():
        raise FileNotFoundError(f"Config file {config_path} not found.")
    parser.read(config_path)

    n_workers = parser.getint("basic", "n_workers")
    if n_workers <= 0:
        # Capped at 16: very high worker counts made tasks hang under disk I/O contention
        # (each Gemeinde reads hundreds to thousands of small SimBEV pool files).
        n_workers = min(16, max(1, (os.cpu_count() or 2) - 1))

    # Defaults to every car type of vehicle_input.CAR_TYPE_COLUMNS; set it in the config to restrict a run.
    default_vehicle_classes = list(vi.CAR_TYPE_COLUMNS.values())
    vehicle_classes = [c.strip() for c in parser.get(
        "data", "vehicle_classes", fallback=", ".join(default_vehicle_classes)).split(",")]
    unknown_classes = set(vehicle_classes) - set(vi.CAR_TYPE_COLUMNS.values())
    if unknown_classes:
        raise ValueError(f"Unknown vehicle_classes in config: {unknown_classes} "
                          f"(valid: {sorted(vi.CAR_TYPE_COLUMNS.values())})")

    return {
        "data_dir": parser.get("data", "data_dir"),
        "vehicle_input_file": parser.get("data", "vehicle_input_file"),
        "vehicle_classes": vehicle_classes,
        "simbev_pool_dir": parser.get("data", "simbev_pool_dir"),
        "municipality_boundaries": parser.get("data", "municipality_boundaries"),
        "random_seed": parser.getint("basic", "random_seed"),
        "n_workers": n_workers,
        "multi_use_concept": parser.getboolean("basic", "multi_use_concept"),
        "multi_use_group": [g.strip() for g in parser.get("basic", "multi_use_group").split(",")],
        "use_case_multi_use": parser.get("basic", "use_case_multi_use"),
        "flexibility_multi_use": parser.getint("basic", "flexibility_multi_use"),
        "share_office_parking": parser.getfloat("basic", "share_office_parking"),
        "run_hpc": parser.getboolean("use_cases", "hpc"),
        "run_public": parser.getboolean("use_cases", "public"),
        "run_home": parser.getboolean("use_cases", "home"),
        "run_work": parser.getboolean("use_cases", "work"),
        "run_retail": parser.getboolean("use_cases", "retail"),
        "run_depot": parser.getboolean("use_cases", "depot"),
        "charging_time_limit": parser.getboolean("uc_params", "charging_time_limit"),
        "charging_time_limit_duration": parser.getint("uc_params", "charging_time_limit_duration"),
        "charging_time_limit_start": parser.getint("uc_params", "charging_time_limit_start"),
        "charging_time_limit_end": parser.getint("uc_params", "charging_time_limit_end"),
        # max. charging points per work location (0 = no limit), see
        # use_case_helpers.distribute_charging_events_per_vehicle(max_points_per_location)
        "work_max_charging_points": parser.getint("uc_params", "work_max_charging_points", fallback=0),
        # max. charging points per one-/two-family-house address (0 = soft cap of 1 per address, unlimited
        # fallback); vehicles above the limit move to multi-family buildings
        # (use_case.home(max_points_per_address))
        "home_detached_max_points": parser.getint("uc_params", "home_detached_max_points", fallback=0),
        "use_existing_infrastructure": parser.getboolean("data", "use_existing_infrastructure", fallback=False),
        "existing_infrastructure_xlsx": parser.get("data", "existing_infrastructure_xlsx", fallback=None),
        "existing_infrastructure_gpkg": parser.get("data", "existing_infrastructure_gpkg", fallback=None),
        # Multi-year chain (e.g. 2024 -> 2037 -> 2045): results directory of the previous scenario year,
        # whose locations are filled first (see location_registry.py), and the registry file shared by all
        # years of a chain. Both stay unset for the first year.
        "previous_scenario_dir": parser.get("data", "previous_scenario_dir", fallback=None),
        "location_registry_path": parser.get("data", "location_registry_path", fallback=None),
        # Names the _prepared_<scenario_name>/ candidate cache: the existing_points/existing_capacity_kw
        # seeding differs between scenario years, so they cannot share one cache.
        "scenario_name": parser.get("data", "scenario_name", fallback="default"),
    }


def active_layers(config: dict) -> list:
    """Return the sorted candidate layers needed by the use cases enabled in ``config``.

    Parameters
    ----------
    config : dict
        Result of :func:`parse_config` (uses the ``run_<use case>`` flags).

    Returns
    -------
    list of str
        Layer names from ``USE_CASE_LAYERS``, without duplicates.
    """
    layers = set()
    for uc_name, needed in USE_CASE_LAYERS.items():
        if config[f"run_{uc_name}"]:
            layers.update(needed)
    return sorted(layers)


# Per-process state of a pool worker, filled by _init_worker.
_WORKER = {}


def _init_worker(config: dict, demand_df: pd.DataFrame, pool_index: dict, prepared_dir: str | pathlib.Path, result_dir: str | pathlib.Path, synthetic_center: dict,
                  megacity_ags: frozenset[str] = frozenset(), megacity_semaphore: "mp.synchronize.Semaphore | None" = None) -> None:
    """Pool initializer: store the shared run data in ``_WORKER`` and set up the worker's scratch directory.

    Parameters
    ----------
    config : dict
        Result of :func:`parse_config`.
    demand_df : pandas.DataFrame
        Vehicle demand per Gemeinde, RegioStaR7 type and car type
        (``vehicle_input.load_municipality_demand``).
    pool_index : dict
        Index of the cached SimBEV profile pool (``vehicle_input.prepare_pool_cache``).
    prepared_dir : pathlib.Path
        Directory with the prepared candidate layers.
    result_dir : pathlib.Path
        Results directory of the run.
    synthetic_center : dict
        Representative points, existing capacity and CRS of the synthetic fallback candidates
        (built in main()).
    megacity_ags : frozenset of str, optional
        AGS of the Gemeinden that are throttled by ``megacity_semaphore``.
    megacity_semaphore : multiprocessing.Semaphore, optional
        Shared semaphore limiting the number of concurrently processed megacities.

    Notes
    -----
    - The (n_locations x simulation_steps) availability matrices are memmap-backed in a per-process scratch
      directory (named after the PID) to stay below the Windows commit-charge limit. Workers are recycled, so
      old directories are simply left behind; process_gemeinde empties the directory after every Gemeinde.
    """
    _WORKER.update(config=config, demand_df=demand_df, pool_index=pool_index,
                    prepared_dir=prepared_dir, result_dir=result_dir, synthetic_center=synthetic_center,
                    megacity_ags=megacity_ags, megacity_semaphore=megacity_semaphore)
    scratch_dir = pathlib.Path(result_dir, "_availability_scratch", str(os.getpid()))
    uc_helpers.set_availability_scratch_dir(scratch_dir)
    _WORKER["availability_scratch_dir"] = scratch_dir


def _synthetic_center_candidate(ags: str, use_case: str) -> gpd.GeoDataFrame:
    """Return a one-row candidate layer at a point inside the Gemeinde, as fallback for an empty real layer.

    The point is the Gemeinde's representative point (stored under the key "centroids" in the worker's
    ``synthetic_center`` dictionary, see main()). Call this only when the real candidate layer of
    ``use_case`` is empty for this Gemeinde (e.g. a village without mapped retail parking); otherwise its
    demand would be dropped. The ``candidate_uid`` is deterministic per (use case, Gemeinde), so it stays
    stable across scenario years (see location_registry.py), and ``existing_points`` and
    ``existing_capacity_kw`` are seeded from the previous scenario year if available.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key.
    use_case : str
        Key of ``SYNTHETIC_CENTER_EXTRA_COLUMNS`` (e.g. "work", "hpc_highway", "public_home_street").

    Returns
    -------
    geopandas.GeoDataFrame
        Columns ``candidate_uid``, ``existing_points``, ``existing_capacity_kw``, ``weight``, ``geometry``.
        Empty if no representative point is known for ``ags``.
    """
    center = _WORKER["synthetic_center"]
    extra_cols = dict(SYNTHETIC_CENTER_EXTRA_COLUMNS.get(use_case, {}))
    centroid = center["centroids"].get(ags)
    if centroid is None:
        return gpd.GeoDataFrame(
            columns=["candidate_uid", "existing_points", "existing_capacity_kw", *extra_cols],
            geometry=[], crs=center["crs"],
        )
    existing_points, existing_capacity_kw = center["existing"].get((use_case, ags), (0, 0.0))
    data = {
        "candidate_uid": [f"{_synthetic_center_prefix(use_case)}{ags}"],
        "existing_points": [existing_points],
        "existing_capacity_kw": [existing_capacity_kw],
        **{col: [val] for col, val in extra_cols.items()},
    }
    return gpd.GeoDataFrame(data, geometry=[centroid], crs=center["crs"])


def _base_uc_dict(config: dict, ags: str, charging_events: pd.DataFrame, gemeinde_result_dir: pathlib.Path) -> dict:
    """Build the input dictionary shared by all ``use_case.py`` functions for one Gemeinde.

    Parameters
    ----------
    config : dict
        Result of :func:`parse_config`.
    ags : str
        8-digit Gemeinde key.
    charging_events : pandas.DataFrame
        Charging events of the Gemeinde (``vehicle_input.build_charging_events_for_gemeinde``).
    gemeinde_result_dir : pathlib.Path
        Output directory of this Gemeinde.

    Returns
    -------
    dict
        Use case input; ``random_seed`` is a numpy Generator seeded with (config seed, AGS).
    """
    # The SimBEV pool spans a longer period than a fixed one-week window, so the availability arrays are
    # sized to the time span of this Gemeinde's events.
    simulation_steps = int((charging_events["event_start"] + charging_events["event_time"]).max()) + 1

    return {
        "charging_event": charging_events,
        "result_dir": gemeinde_result_dir,
        "random_seed": np.random.default_rng((config["random_seed"], int(ags))),
        "seed": config["random_seed"],
        "ags": int(ags),
        "work_max_points": config["work_max_charging_points"] or None,
        "home_detached_overflow": None,
        "simulation_steps": simulation_steps,
        "columns_output_locations": COLUMNS_OUTPUT_LOCATIONS,
        "columns_output_chargingevents": COLUMNS_OUTPUT_CHARGINGEVENTS,
        "multi_use_concept": config["multi_use_concept"],
        "multi_use_group": config["multi_use_group"],
        "use_case_multi_use": config["use_case_multi_use"],
        "flexibility_multi_use": config["flexibility_multi_use"],
        "share_office_parking": config["share_office_parking"],
        "save_csv": False,
        "save_gpkg": False,
    }


def _run_use_case(ags: str, uc_name: str, fn: Callable, *args, **kwargs) -> dict:
    """Call one ``use_case.py`` function and log instead of raise on failure.

    A failing use case does not lose the other results of the Gemeinde. On failure a warning is issued and a
    ``FAILED_<uc_name>.txt`` marker with the traceback is written to the Gemeinde's result directory (checked
    by ``_verify_year_output.py``).

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key (for messages and the marker path).
    uc_name : str
        Name of the use case (for messages and the marker file name).
    fn : callable
        The ``use_case.py`` function to call; ``*args`` and ``**kwargs`` are passed on to it.

    Returns
    -------
    dict
        Return value of ``fn``, or None if it raised an exception.
    """
    try:
        return fn(*args, **kwargs)
    except Exception:
        tb = traceback.format_exc()
        warnings.warn(f"Gemeinde {ags}: use case '{uc_name}' failed:\n{tb}")
        # Marker file: otherwise a failed use case just leaves no output, which nothing else reports.
        try:
            result_dir = _WORKER.get("result_dir")
            if result_dir is not None:
                marker_dir = pathlib.Path(result_dir, "gemeinden", ags)
                marker_dir.mkdir(parents=True, exist_ok=True)
                (marker_dir / f"FAILED_{uc_name}.txt").write_text(tb, encoding="utf-8")
        except OSError:
            pass
        return None


class _GemeindeRun:
    """Run the enabled use cases of one Gemeinde and collect their results.

    Each public method is one step of :func:`_process_gemeinde` (``home``, ``work``, ``hpc``, ``retail``,
    ``public``, ``depot``). A step loads the prepared candidate layer(s), falls back to a synthetic candidate
    at the Gemeinde's representative point if the real layer is empty, calls the ``use_case.py`` function via
    :func:`_run_use_case` and stores the result in :attr:`results_summary`.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key.
    config : dict
        Result of :func:`parse_config`.
    prepared_dir : pathlib.Path
        Directory with the prepared candidate layers.
    uc_dict : dict
        Input dictionary shared by all use cases (:func:`_base_uc_dict`).

    Attributes
    ----------
    results_summary : dict
        Maps a use case key (e.g. "home_detached", "hpc_urban") to ``{"charging_points",
        "energy_grid_kWh", "installed_power"}``.
    """

    def __init__(self, ags: str, config: dict, prepared_dir: pathlib.Path, uc_dict: dict) -> None:
        self.ags = ags
        self.config = config
        self.prepared_dir = prepared_dir
        self.uc_dict = uc_dict
        self.results_summary: dict = {}
        self._public_after_multi_use = None
        # existing_points/existing_capacity_kw are written into the prepared candidate files by BNetzA matching
        # (retail/public/hpc) or by a previous scenario year (all use cases, see location_registry.py); pass
        # the column names on so that distribute_charging_events*() seeds from them.
        self._existing_cols = {}
        if config["use_existing_infrastructure"] or config["previous_scenario_dir"]:
            self._existing_cols = {"existing_points_column": "existing_points",
                                   "existing_capacity_column": "existing_capacity_kw"}

    def _candidates(self, layer: str, synthetic_layer: str | None = None) -> gpd.GeoDataFrame:
        """Load the prepared candidates of ``layer``; use a synthetic candidate if there are none."""
        candidates = dc.load_candidates(self.prepared_dir, layer, self.ags)
        if candidates.empty:
            candidates = _synthetic_center_candidate(self.ags, synthetic_layer or layer)
        return candidates

    def _run(self, summary_key: str, fn: Callable, *args, **kwargs):
        """Run one use case function and record its (points, energy, power) result under ``summary_key``.

        Returns the raw result of the use case (None if it failed or placed nothing).
        """
        result = _run_use_case(self.ags, summary_key, fn, *args, self.uc_dict,
                               simulation_steps=self.uc_dict["simulation_steps"], **kwargs, **self._existing_cols)
        if result:
            points, energy, power = result[:3]
            self.results_summary[summary_key] = {
                "charging_points": points, "energy_grid_kWh": energy, "installed_power": power}
        return result

    def home(self) -> None:
        """Home charging, detached and apartment.

        With a point limit per address, detached runs first and hands the vehicles that fit nowhere to the
        apartment run (only possible if the Gemeinde has apartment candidates).
        """
        home_candidates = {mode: self._candidates(layer)
                           for mode, layer in [("apartment", "home_apartment"), ("detached", "home_detached")]}
        detached_limit = ((self.config["home_detached_max_points"] or None)
                          if not home_candidates["apartment"].empty else None)
        home_order = ["detached", "apartment"] if detached_limit else ["apartment", "detached"]
        for mode in home_order:
            candidates = home_candidates[mode]
            if candidates.empty:
                continue
            self._run(f"home_{mode}", uc.home, candidates, mode=mode, vehicle_column="vehicle_id", label=self.ags,
                      max_points_per_address=detached_limit if mode == "detached" else None)

    def work(self) -> None:
        """Workplace charging."""
        candidates = self._candidates("work")
        if not candidates.empty:
            self._run("work", uc.work, candidates, weight_column="weight", vehicle_column="vehicle_id",
                      label=self.ags)

    def hpc(self) -> None:
        """Fast charging: urban (with shopping events excluded) and highway."""
        urban = self._candidates("hpc_urban")
        if not urban.empty:
            self._run("hpc_urban", uc.hpc, urban, uc_id="hpc_urban", weight_column="weight",
                      charging_use_case="urban_fast", exclude_shopping=True)
        rural = self._candidates("hpc_rural", synthetic_layer="hpc_highway")
        if not rural.empty:
            self._run("hpc_highway", uc.hpc, rural, uc_id="hpc_highway", weight_column="weight",
                      charging_use_case="highway_fast", exclude_shopping=False)

    def retail(self) -> None:
        """Charging at retail parking; with the multi-use concept the remaining events go on to public."""
        candidates = self._candidates("retail")
        if not candidates.empty:
            result = self._run("retail", uc.retail, candidates)
            if result and self.config["multi_use_concept"] and self.config["use_case_multi_use"] == "retail":
                self._public_after_multi_use = result[3]

    def public(self) -> None:
        """Public charging: points of interest and street parking at home (two independent populations).

        Each side needs its own synthetic fallback; otherwise a Gemeinde with only one of them leaves the
        other's demand unplaced.
        """
        poi = self._candidates("public_poi", synthetic_layer="public")
        home_street = self._candidates("home_apartment", synthetic_layer="public_home_street")
        if poi.empty and home_street.empty:
            return
        extra = {}
        if self.config["multi_use_concept"]:
            extra["charging_locations_public_after_multi_use"] = self._public_after_multi_use
        self._run("public", uc.public, poi, home_street, **extra)

    def depot(self) -> None:
        """Depot charging."""
        candidates = self._candidates("depot")
        if not candidates.empty:
            self._run("depot", uc.depot, candidates)


def _write_vehicle_profiles(ags: str, charging_events: pd.DataFrame, full_profiles: pd.DataFrame,
                             gemeinde_result_dir: pathlib.Path, result_dir: pathlib.Path) -> None:
    """Write the vehicle profiles of one Gemeinde, with placed locations, to a Parquet file.

    The file is ``vehicle_profiles/<ags>.parquet``. It gets the columns ``location_id`` and
    ``location_use_case``, which are filled only on rows of charging events that were placed. The placement
    is looked up in the ``output_*_charging-events.parquet`` files that are on disk in
    ``gemeinde_result_dir``, regardless of which run wrote them. One file per Gemeinde (all vehicles, keyed
    by ``vehicle_id``) is written instead of one file per vehicle.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key (file name).
    charging_events : pandas.DataFrame
        Charging events with ``event_id`` and ``profile_row_index`` (row position in ``full_profiles``).
    full_profiles : pandas.DataFrame
        Profile rows from ``vehicle_input.build_charging_events_for_gemeinde``. The first vehicle instance
        that draws a pool profile keeps all rows, every further instance only its charging rows.
    gemeinde_result_dir : pathlib.Path
        Directory with the use case output files of this Gemeinde.
    result_dir : pathlib.Path
        Results directory of the run (the ``vehicle_profiles`` subdirectory is created in it).

    Notes
    -----
    - ``location_id`` is only unique within one use case's output file, so ``location_use_case`` records which
      file it came from.
    """
    event_files = glob.glob(str(gemeinde_result_dir / "output_*_charging-events.parquet"))
    lookup_frames = []
    for f in event_files:
        stem = pathlib.Path(f).stem
        uc = stem[len("output_"):-len("_charging-events")]
        # Plain pandas: geometry is not needed here.
        df = pd.read_parquet(f, columns=["event_id", "location_id"])
        df["location_use_case"] = uc
        lookup_frames.append(df)

    full_profiles = full_profiles.copy()
    full_profiles["location_id"] = pd.NA
    full_profiles["location_use_case"] = pd.NA

    if lookup_frames:
        location_lookup = pd.concat(lookup_frames, ignore_index=True).drop_duplicates("event_id")
        # Write back by row position (profile_row_index), not by matching (vehicle_id, event_start,
        # event_time): park_time_limitation() shortens event_time of "street" events in charging_events,
        # while full_profiles keeps the original value, so a key-based match would miss them.
        enriched = charging_events[["event_id", "profile_row_index"]].merge(
            location_lookup, on="event_id", how="inner")
        full_profiles.loc[enriched["profile_row_index"], "location_id"] = enriched["location_id"].to_numpy()
        # .astype(object) first: to_numpy() on an Arrow-backed string column (pandas 3.x) can raise a spurious
        # ArrowException ("Wrapping") on healthy data.
        full_profiles.loc[enriched["profile_row_index"], "location_use_case"] = (
            enriched["location_use_case"].astype(object).to_numpy())

    vehicle_profile_dir = pathlib.Path(result_dir, "vehicle_profiles")
    vehicle_profile_dir.mkdir(parents=True, exist_ok=True)
    # Small row groups keep pyarrow's per-row-group string buffer below its 2 GB limit for the largest
    # cities (tens of millions of rows).
    full_profiles.to_parquet(vehicle_profile_dir / f"{ags}.parquet", engine="pyarrow", index=False,
                              row_group_size=200_000)


def process_gemeinde(ags: str) -> tuple[str, dict]:
    """Process one Gemeinde in a pool worker; never raise, and throttle megacities.

    Wraps :func:`_process_gemeinde` so that one Gemeinde with bad upstream data (e.g. a malformed string in
    a SimBEV pool file) is logged and skipped instead of killing the whole pool run. Gemeinden in
    ``megacity_ags`` additionally have to acquire the shared semaphore (at most ``MEGACITY_CONCURRENCY`` at
    the same time), because each needs tens of GB of memory for its profile and event tables. The acquire
    times out after ``MEGACITY_SEMAPHORE_TIMEOUT_S`` so that a worker that died while holding a slot cannot
    block all remaining megacities. Afterwards the worker's memmap scratch files are deleted, which bounds
    disk usage to one Gemeinde.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key.

    Returns
    -------
    tuple
        ``(ags, results_summary)``; ``results_summary`` is ``{}`` if nothing was placed or the Gemeinde
        failed.
    """
    is_megacity = ags in _WORKER.get("megacity_ags", ())
    semaphore = _WORKER.get("megacity_semaphore") if is_megacity else None
    semaphore_held = False
    if semaphore is not None:
        # No unlimited acquire(): a worker that dies hard never reaches `finally` and keeps its slot forever.
        semaphore_held = semaphore.acquire(timeout=MEGACITY_SEMAPHORE_TIMEOUT_S)
        if not semaphore_held:
            warnings.warn(f"Gemeinde {ags}: megacity slot not free after {MEGACITY_SEMAPHORE_TIMEOUT_S / 3600:.0f} h "
                          f"(a worker holding it probably died) - starting anyway")
    try:
        return _process_gemeinde(ags)
    except Exception:
        warnings.warn(f"Gemeinde {ags}: process_gemeinde failed entirely, skipping:\n{traceback.format_exc()}")
        return ags, {}
    finally:
        if semaphore is not None and semaphore_held:
            semaphore.release()
        # All availability arrays of this Gemeinde are unused once it returns or raises.
        scratch_dir = _WORKER.get("availability_scratch_dir")
        if scratch_dir is not None and scratch_dir.is_dir():
            for f in scratch_dir.iterdir():
                try:
                    f.unlink()
                except OSError:
                    pass


def _process_gemeinde(ags: str) -> tuple[str, dict]:
    """Sample vehicles for one Gemeinde, run all enabled use cases and write vehicle profiles.

    Steps: sample vehicles and build charging events, optionally limit the parking time of "street" events,
    then run home (detached and apartment), work, hpc (urban and highway), retail, public and depot as enabled
    in the config. A use case whose real candidate layer is empty falls back to a synthetic candidate at the
    Gemeinde's representative point. The raw outputs are written by the use case functions into
    ``results/.../gemeinden/<ags>/``.

    Parameters
    ----------
    ags : str
        8-digit Gemeinde key.

    Returns
    -------
    tuple
        ``(ags, results_summary)`` where ``results_summary`` maps a use case key (e.g. "home_detached",
        "hpc_urban") to ``{"charging_points", "energy_grid_kWh", "installed_power"}``. The summary is empty
        if the Gemeinde has no demand, vehicles or charging events.

    Notes
    -----
    - ``energy_grid_kWh`` is grid-side energy (SimBEV ``energy_grid``, including charging losses), not the
      battery-side energy (``chargingdemand_battery_kWh``) of the consolidated ev_event table. They differ by
      about the charging efficiency.
    """
    config = _WORKER["config"]
    demand_df = _WORKER["demand_df"]
    pool_index = _WORKER["pool_index"]
    result_dir = _WORKER["result_dir"]

    gemeinde_demand = demand_df.loc[demand_df["AGS"] == ags]
    if gemeinde_demand.empty:
        return ags, {}
    regiostar7 = gemeinde_demand["RegioStaR7"].iloc[0]

    vehicles = vi.sample_vehicles(ags, regiostar7, demand_df, pool_index, config["random_seed"])
    if not vehicles:
        return ags, {}

    charging_events, full_profiles = vi.build_charging_events_for_gemeinde(ags, vehicles)
    if charging_events.empty:
        return ags, {}

    if config["charging_time_limit"]:
        charging_events = uc_helpers.park_time_limitation(charging_events, config, "street")

    gemeinde_result_dir = pathlib.Path(result_dir, "gemeinden", ags)
    gemeinde_result_dir.mkdir(parents=True, exist_ok=True)

    run = _GemeindeRun(ags, config, _WORKER["prepared_dir"],
                       _base_uc_dict(config, ags, charging_events, gemeinde_result_dir))
    for enabled, step in [(config["run_home"], run.home), (config["run_work"], run.work),
                          (config["run_hpc"], run.hpc), (config["run_retail"], run.retail),
                          (config["run_public"], run.public), (config["run_depot"], run.depot)]:
        if enabled:
            step()

    try:
        _write_vehicle_profiles(ags, charging_events, full_profiles, gemeinde_result_dir, result_dir)
    except Exception:
        warnings.warn(f"Gemeinde {ags}: writing vehicle profiles failed:\n{traceback.format_exc()}")

    return ags, run.results_summary


def _parse_args() -> argparse.Namespace:
    """Parse the command line (see :func:`main`); ``--ags_file`` is read into ``args.ags``."""
    parser = argparse.ArgumentParser(description="DE-wide charging infrastructure allocation")
    parser.add_argument("--config_file", default="config_DE.cfg")
    parser.add_argument("--limit", type=int, default=None, help="only process the first N Gemeinden (testing)")
    parser.add_argument("--ags", nargs="+", default=None, help="only process these specific AGS (testing)")
    parser.add_argument("--ags_file", default=None,
                         help="only process the whitespace-separated AGS listed in this file - for resuming a run "
                              "with more AGS than fit on a command line (Windows caps argv length well under what "
                              "a full nationwide minus-completed list needs)")
    parser.add_argument("--result_dir", default=None,
                         help="write into this existing results/_DE_<timestamp> dir instead of creating a fresh "
                              "one - for isolated re-runs of specific AGS/use-cases that should merge into an "
                              "already-in-progress or completed run's own output. _write_vehicle_profiles() re-scans "
                              "gemeinde_result_dir's own output_*_charging-events.parquet files from disk every "
                              "call regardless of which invocation wrote them, so this is safe: e.g. re-running "
                              "with only [use_cases] public=true (others false) for one AGS, targeting that AGS's "
                              "existing result_dir, correctly regenerates its vehicle_profiles with both the "
                              "already-present use cases' events AND the freshly-written public ones, without "
                              "recomputing anything already correct on disk.")
    args = parser.parse_args()
    if args.ags_file:
        args.ags = pathlib.Path(args.ags_file).read_text().split()
    return args


def _build_synthetic_center(municipalities: gpd.GeoDataFrame, previous_scenario_dir: str | None) -> dict:
    """Build the data for the synthetic fallback candidates, handed to every worker via ``_init_worker``.

    Parameters
    ----------
    municipalities : geopandas.GeoDataFrame
        Gemeinde boundaries with an ``AGS`` column.
    previous_scenario_dir : str or None
        Output of the previous scenario year; its synthetic locations give the capacity that a synthetic
        candidate of this year is seeded with.

    Returns
    -------
    dict
        ``{"centroids": {AGS: point}, "existing": {(use_case, AGS): (points, kW)}, "crs": crs}``.
    """
    synthetic_center = {
        # representative_point(), not centroid(): the centroid of a concave or multi-part Gemeinde can lie
        # in a neighbouring Gemeinde. A synthetic candidate carried forward to the next scenario year would
        # then be assigned to the neighbour (data_de_candidates.assign_ags) and be seeded twice. The dict
        # key stays "centroids".
        "centroids": dict(zip(municipalities["AGS"], municipalities.geometry.representative_point())),
        "existing": {},
        "crs": municipalities.crs,
    }
    if previous_scenario_dir:
        prev_locations = pd.read_parquet(
            pathlib.Path(previous_scenario_dir) / "ev_charging_location.parquet",
            columns=["candidate_uid", "charging_points", "average_charging_capacity"],
        )
        candidate_uid_str = prev_locations["candidate_uid"].astype(str)
        existing = {}
        for uc in SYNTHETIC_CENTER_USE_CASES:
            prefix = _synthetic_center_prefix(uc)
            prev_synthetic = prev_locations[candidate_uid_str.str.startswith(prefix)]
            for _, row in prev_synthetic.iterrows():
                ags = row["candidate_uid"][len(prefix):]
                existing[(uc, ags)] = (int(row["charging_points"]), float(row["average_charging_capacity"]))
        synthetic_center["existing"] = existing
    return synthetic_center


def _open_result_dir(result_dir_arg: str | None, config: dict) -> pathlib.Path:
    """Return the results directory: the given one, or a new ``results/_DE_<timestamp>`` with ``metadata.json``."""
    if result_dir_arg:
        result_dir = pathlib.Path(result_dir_arg)
        result_dir.mkdir(parents=True, exist_ok=True)
        # metadata.json is deliberately not overwritten: it documents the config of the original full run.
    else:
        timestamp = datetime.now().strftime("%y-%m-%d_%H%M%S")
        result_dir = pathlib.Path("results", f"_DE_{timestamp}")
        result_dir.mkdir(parents=True, exist_ok=True)
        with open(result_dir / "metadata.json", "w") as f:
            json.dump(config, f, default=str)
    return result_dir


def _processing_order(ags_list: list, demand_per_ags: pd.Series, random_seed: int) -> list:
    """Return the Gemeinden in the order in which the pool processes them.

    Large Gemeinden are spaced out between shuffled smaller ones; see the comments below.
    """
    # Processing order. pool.imap_unordered dispatches in list order, so the order controls the load:
    # - Large Gemeinden should start early, otherwise a few workers process the last big cities alone
    #   while the others idle.
    # - They must be spaced out: if all workers grab a megacity at the same time, memory runs out (each
    #   samples as many pool files as it has vehicles).
    # The order does not affect results or ids (consolidate.py re-sorts by AGS).
    by_demand_desc = sorted(ags_list, key=lambda a: demand_per_ags.get(a, 0), reverse=True)
    # Fixed number of "large" Gemeinden to space out, not scaled by n_workers: it depends on the
    # nationwide demand distribution (hundreds of Gemeinden above 10k vehicles in later scenario years).
    large_count = 1000
    large, rest = by_demand_desc[:large_count], by_demand_desc[large_count:]
    # The filler between the spaced-out large cities must be shuffled. Demand order puts the next-largest
    # cities next to each large one, and natural AGS order puts whole regions (e.g. Ruhrgebiet) of similar
    # size next to each other; both bring several big cities onto workers at the same time.
    rest = list(rest)
    np.random.default_rng(random_seed).shuffle(rest)
    ags_list = list(rest)
    if large:
        step = max(1, len(rest) // len(large))
        for i, ags in enumerate(large):
            ags_list.insert(min(i * step, len(ags_list)), ags)
    return ags_list


def _write_result_summary(all_results: dict, result_dir: pathlib.Path) -> None:
    """Write ``result_summary_DE.csv`` (one row per AGS and use case) from the per-Gemeinde summaries."""
    rows = []
    for ags, summary in all_results.items():
        for uc_name, values in summary.items():
            rows.append({"AGS": ags, "use_case": uc_name, **values})
    result_summary = pd.DataFrame(rows)
    result_summary.to_csv(result_dir / "result_summary_DE.csv", index=False)


def main() -> None:
    """Run the DE-wide allocation: parse arguments, prepare inputs, process all Gemeinden in a pool.

    Steps: read the config; make sure the VG250 boundaries exist; load the vehicle demand and the SimBEV
    pool (converted once into a Parquet cache); convert the BNetzA register if enabled; prepare the
    candidate layers; build the synthetic fallback candidates (representative points, plus the capacity of
    synthetic candidates from the previous scenario year); choose the processing order; run
    :func:`process_gemeinde` for every AGS in a ``multiprocessing.Pool``; write ``result_summary_DE.csv``.

    Notes
    -----
    - The nationwide merge of per-Gemeinde outputs is not done here; ``consolidate.py`` reads the
      ``gemeinden/`` directory, so do not delete it before that step.
    - Without ``--result_dir`` a new ``results/_DE_<timestamp>`` directory with ``metadata.json`` is created.
    """
    args = _parse_args()

    config = parse_config(pathlib.Path("scenario", args.config_file))

    boundaries_path = pathlib.Path(config["municipality_boundaries"])
    mb.download_vg250(boundaries_path)
    municipalities = mb.load_municipalities(boundaries_path)

    demand_df = vi.load_municipality_demand(config["vehicle_input_file"], vehicle_classes=config["vehicle_classes"])
    demand_per_ags = demand_df.groupby("AGS")["n_vehicles"].sum()
    megacity_ags = frozenset(demand_per_ags[demand_per_ags > MEGACITY_VEHICLE_THRESHOLD].index)
    if megacity_ags:
        utility.safe_print(
            f"--- {len(megacity_ags)} Gemeinden exceed {MEGACITY_VEHICLE_THRESHOLD:,} vehicles - "
            f"throttled to at most {MEGACITY_CONCURRENCY} concurrent ---")
    pool_index = vi.build_pool_index(config["simbev_pool_dir"])
    # One-time preprocessing of the whole pool into a Parquet cache, so that no Gemeinde has to re-parse the
    # raw CSV of a profile that another Gemeinde already drew.
    pool_index = vi.prepare_pool_cache(config["simbev_pool_dir"], pool_index, n_workers=config["n_workers"])

    existing_infrastructure_path = None
    if config["use_existing_infrastructure"]:
        existing_infrastructure_path = ei.convert_register_to_gpkg(
            config["existing_infrastructure_xlsx"], config["existing_infrastructure_gpkg"]
        )

    prepared_dir = pathlib.Path(config["data_dir"], f"_prepared_{config['scenario_name']}")
    dc.prepare_candidates(config["data_dir"], prepared_dir, municipalities, active_layers(config),
                           existing_infrastructure_path=existing_infrastructure_path,
                           previous_scenario_dir=config["previous_scenario_dir"])

    synthetic_center = _build_synthetic_center(municipalities, config["previous_scenario_dir"])

    result_dir = _open_result_dir(args.result_dir, config)

    ags_list = sorted(demand_df["AGS"].unique())
    if args.ags:
        ags_list = [a.zfill(8) for a in args.ags]
    elif args.limit:
        ags_list = ags_list[: args.limit]
    else:
        ags_list = _processing_order(ags_list, demand_per_ags, config["random_seed"])

    t0 = time.time()
    all_results = {}
    # maxtasksperchild: recycle a worker after this many Gemeinden. Allocating arrays of very different
    # sizes fragments the address space of a long-lived worker until a large allocation fails despite free
    # RAM; a new process has a clean heap. Not lower than 50: with spawn-based multiprocessing (Windows) the
    # full initargs payload is re-sent and unpickled on every recycle.
    # The semaphore is shared by all workers via initargs (see process_gemeinde).
    megacity_semaphore = mp.Semaphore(MEGACITY_CONCURRENCY)
    with mp.Pool(config["n_workers"], initializer=_init_worker, maxtasksperchild=50,
                 initargs=(config, demand_df, pool_index, prepared_dir, result_dir, synthetic_center,
                           megacity_ags, megacity_semaphore)) as pool:
        for i, (ags, summary) in enumerate(pool.imap_unordered(process_gemeinde, ags_list), start=1):
            all_results[ags] = summary
            elapsed = time.time() - t0
            utility.safe_print(f"--- {i}/{len(ags_list)} Gemeinden done ({ags}, {elapsed:.0f}s) ---")

    # Remove the (already emptied) per-PID scratch directories. Skipped with --result_dir: that directory may
    # belong to a run that is still active, which needs its own scratch subdirectories.
    if not args.result_dir:
        shutil.rmtree(pathlib.Path(result_dir, "_availability_scratch"), ignore_errors=True)

    _write_result_summary(all_results, result_dir)

    # gemeinden/ is intentionally kept: consolidate.py reads the raw per-Gemeinde output from it.
    # Delete it yourself after the consolidation to free disk space.


if __name__ == "__main__":
    main()
