"""Consolidate a run_de.py result directory into the six normalised Parquet tables.

Final post-processing step of the pipeline. Reads the per-Gemeinde raw output of run_de.py
(``gemeinden/<ags>/`` Parquet files and ``vehicle_profiles/<ags>.parquet``) and writes the eGon-data target format
(ev_pool, ev_event, ev_charging_location, ev_mapping_ev_municipality, ev_mapping_event_location,
ev_count_municipality) plus metadata_geolis_run.json and, optionally, the three report files.
Profiles are deduplicated: ev_id identifies a distinct SimBEV driving profile, not a sampled vehicle,
so one ev_id (and its events) is shared by many vehicle instances and many Gemeinden (m:n).
Nothing is simulated again, so the nationwide result can be rebuilt from existing run_de.py output.
Entry points: main() (CLI) and process_gemeinde() (one Gemeinde, also used by consolidate_chunked.py).

Usage:
    python consolidate.py --result_dir results/_DE_26-08-25_122428 \
        --vehicle_input_file scenario/input_vehicles_2024.xlsx --out_dir results/normalized
"""
import argparse
import configparser as cp
import datetime
import glob
import json
import pathlib
import shutil
import sys
import traceback
import warnings

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from r4mu_geolis import location_registry as lr
from r4mu_geolis import run_de
from r4mu_geolis import vehicle_input as vi

if sys.platform == "win32":
    import ctypes
    import ctypes.wintypes

    class _ProcessMemoryCountersEx(ctypes.Structure):
        """ctypes mirror of the Win32 PROCESS_MEMORY_COUNTERS_EX structure (used by _self_memory_mb)."""
        _fields_ = [
            ("cb", ctypes.wintypes.DWORD),
            ("PageFaultCount", ctypes.wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
            ("PrivateUsage", ctypes.c_size_t),
        ]


    _KERNEL32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _PSAPI = ctypes.WinDLL("psapi", use_last_error=True)
    _KERNEL32.GetCurrentProcess.restype = ctypes.wintypes.HANDLE
    _KERNEL32.GetCurrentProcess.argtypes = []
    _PSAPI.GetProcessMemoryInfo.restype = ctypes.wintypes.BOOL
    _PSAPI.GetProcessMemoryInfo.argtypes = [ctypes.wintypes.HANDLE, ctypes.POINTER(_ProcessMemoryCountersEx), ctypes.wintypes.DWORD]


def _self_memory_mb() -> tuple[float | None, float | None]:
    """Return this process's own working set and private bytes in MB (``(None, None)`` outside Windows).

    Queries GetProcessMemoryInfo from inside the process, because external monitoring tools were
    found to report unreliable memory values in the sandboxed environment.

    Returns
    -------
    tuple of (float, float) or (None, None)
        (working set size, private usage) in MB, or (None, None) if the API call fails.
        This is diagnostic logging, so failures never raise.

    Notes
    -----
    - Explicit argtypes/restype on both API calls are required: without them the call returns FALSE on
      a 64-bit build because ctypes' default marshalling mismatches HANDLE/BOOL/DWORD.
    """
    if sys.platform != "win32":
        return None, None
    try:
        counters = _ProcessMemoryCountersEx()
        counters.cb = ctypes.sizeof(_ProcessMemoryCountersEx)
        handle = _KERNEL32.GetCurrentProcess()
        ok = _PSAPI.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb)
        if not ok:
            return None, None
        return counters.WorkingSetSize / (1024 * 1024), counters.PrivateUsage / (1024 * 1024)
    except Exception:
        return None, None


# Official BBSR RegioStaR7 codes (written to the rs7_id columns).
RS7_CODE = {
    "SR_Metro": 71,
    "SR_Gross": 72,
    "SR_Mitte": 73,
    "SR_Klein": 74,
    "LR_Zentr": 75,
    "LR_Mitte": 76,
    "LR_Klein": 77,
}

# run_de.py's internal use-case names (also the raw output file names, e.g.
# output_hpc_urban_charging-locations.parquet) mapped to the target format's charging_use_case
# vocabulary (depot, home_detached, home_apartment, urban_fast, highway_fast, street, retail, work).
# Applied only where the exposed use_case column of ev_charging_location and
# ev_mapping_event_location is derived; the internal names stay in use for the location registry keys.
USE_CASE_SPEC_NAMES = {
    "hpc_urban": "urban_fast",
    "hpc_highway": "highway_fast",
    "public": "street",
}

# Raw SimBEV columns of the vehicle-profile table (vp) that ev_event needs. vehicle_input.py's
# vehicle_input._tag_profile() renames the source CSV's "energy_grid" to "energy". The raw timestamp and
# use_case columns have no reader in the pipeline and are not kept (ev_event has tens of millions of rows).

# Every vp column that process_gemeinde reads, either on the full vp or only on the per-Gemeinde "sub"
# slice that feeds EV_EVENT_RAW_COLUMNS. Passed as columns= to read_parquet so that the unused columns
# (timestamp, use_case, Type) are neither read nor cast, which saves a large share of the read time for
# megacity vp files with tens of millions of rows.
VP_NEEDED_COLUMNS = [
    "vehicle_id", "car_type", "source_file", "location_id", "location_use_case", "pos_in_profile",
    "event_start", "event_time", "location", "charging_use_case", "soc_start", "soc_end",
    "energy_battery", "energy", "station_charging_capacity", "average_charging_power",
]

EV_EVENT_RAW_COLUMNS = [
    "event_start", "event_time", "location",
    "charging_use_case", "soc_start", "soc_end", "energy_battery", "energy",
    "station_charging_capacity", "average_charging_power",
]

# Columns of ev_event after the surrogate keys event_id/ev_id (which are prepended separately), in the
# order of the target-format spec. Deviations from the spec:
# - grid_charging_power_avg_kW/battery_charging_power_avg_kW replace the spec's
#   battery_charging_capacity_kW, because the raw average_charging_power is grid-side
#   (see _derive_target_event_columns).
# - grid_charging_capacity_kW is dropped: it duplicates nominal_charging_capacity_kW.
# - chargingdemand_kWh is renamed chargingdemand_battery_kWh to mirror chargingdemand_grid_kWh.
EV_EVENT_OUTPUT_COLUMNS = [
    "charging_use_case", "location",
    "nominal_charging_capacity_kW",
    "grid_charging_power_avg_kW", "battery_charging_power_avg_kW",
    "soc_start", "soc_end", "chargingdemand_battery_kWh", "chargingdemand_grid_kWh",
    "park_time_timesteps", "park_start_timesteps", "park_end_timesteps",
    "drive_start_timesteps", "drive_end_timesteps", "consumption_kWh",
]

FLOAT_PRECISION = 4  # spec Excel, sheet "ev_event": "Float precision: 4 digits"
EV_EVENT_FLOAT_COLUMNS = [
    "nominal_charging_capacity_kW",
    "grid_charging_power_avg_kW", "battery_charging_power_avg_kW",
    "soc_start", "soc_end", "chargingdemand_battery_kWh", "chargingdemand_grid_kWh", "consumption_kWh",
]
# A year has ~35,040 timesteps of 15 min (35,136 in a leap year). This is fixed by the simulation
# resolution, not by the demand of a scenario year, so uint16 (max 65,535) has permanent headroom.
EV_EVENT_TIMESTEP_COLUMNS = [
    "park_time_timesteps", "park_start_timesteps", "park_end_timesteps",
    "drive_start_timesteps", "drive_end_timesteps",
]
# dtype of every ev_event column. Used to build a correctly typed EMPTY frame for a Gemeinde without
# new profiles: pd.concat() promotes ALL columns to object dtype if one frame in the batch has untyped
# empty columns, and such Gemeinden are the common case.
# The column order must equal ["event_id", "ev_id"] + EV_EVENT_OUTPUT_COLUMNS, because pyarrow's
# ParquetWriter rejects a table whose column order differs from the file being written. The float and
# timestep lists group columns by dtype, not by output position, hence the reordering by name below.
_EV_EVENT_DTYPE_BY_NAME = {
    "event_id": "int64", "ev_id": "int32",
    "charging_use_case": "object", "location": "object",
    **{c: "float32" for c in EV_EVENT_FLOAT_COLUMNS},
    **{c: "uint16" for c in EV_EVENT_TIMESTEP_COLUMNS},
}
EV_EVENT_DTYPES = {c: _EV_EVENT_DTYPE_BY_NAME[c] for c in ["event_id", "ev_id"] + EV_EVENT_OUTPUT_COLUMNS}

# event_id/id columns are unique monotonic surrogate keys, which dictionary/RLE encoding cannot
# compress; DELTA_BINARY_PACKED shrinks them to almost nothing. ev_id/location_id repeat many times and
# stay dictionary-encoded.
# pyarrow requires use_dictionary to be an explicit allowlist (not True/"all") whenever column_encoding
# is set, so every column that should keep dictionary encoding must be listed by name; omitting the
# plain numeric columns roughly doubled their compressed size.
ROW_GROUP_SIZE = 1_000_000
# The timestep columns are left out of the dictionary allowlist: with ~35,000 distinct values a
# dictionary is only a ~16-bit index, which is what the native uint16 storage gives without the
# extra dictionary page.
EV_EVENT_ENCODING = dict(
    use_dictionary=[c for c in EV_EVENT_OUTPUT_COLUMNS if c not in EV_EVENT_TIMESTEP_COLUMNS] + ["ev_id"],
    column_encoding={"event_id": "DELTA_BINARY_PACKED"},
    version="2.6",
)
# event_id is not dictionary-encoded here: in this table it references the shared profile-level event
# and recurs once per vehicle instance, so its dictionary index (~26 bit) costs about as much as a plain
# fixed-width column. It is stored PLAIN as int32 (bounded by ev_event's row count, which depends on the
# SimBEV pool size, not on demand). location_id/use_case compress well with dictionary encoding.
MAPPING_EVENT_LOC_ENCODING = dict(
    use_dictionary=["location_id", "use_case"],
    column_encoding={"id": "DELTA_BINARY_PACKED"},
    version="2.6",
)
# Rows per explicit flush of concatenated Gemeinden. Thousands of tiny write_table() calls on one
# ParquetWriter triggered an internal overflow ("Parquet cannot store strings with size 2GB or more")
# in a 10k+-Gemeinde run; bounded batches avoid it and also compress better.
FLUSH_ROWS = 2_000_000


def _derive_target_event_columns(df: pd.DataFrame, eta_cp: float) -> pd.DataFrame:
    """Derive the eGon-data target-format ev_event columns from the raw SimBEV columns.

    chargingdemand_battery_kWh and consumption_kWh are the sign split of energy_battery (positive while
    charging, negative while driving), each non-negative. Time columns are split into park and drive
    timesteps by the ``location == "driving"`` flag. Floats are rounded to FLOAT_PRECISION digits and
    stored as float32, timestep columns as uint16.

    Parameters
    ----------
    df : pd.DataFrame
        Raw event rows of one profile; must contain EV_EVENT_RAW_COLUMNS.
    eta_cp : float
        Fixed charging-point efficiency (battery energy / grid energy), used to derive the
        battery-side average power from the grid-side one.

    Returns
    -------
    pd.DataFrame
        Columns EV_EVENT_OUTPUT_COLUMNS in that order, same index as ``df``. Energy in kWh, power in kW,
        timesteps of 15 min, soc_start/soc_end as in SimBEV.

    Notes
    -----
    - Raw average_charging_power is grid-side, not battery-side as the spec's
      "battery_charging_capacity_kW" implies (it reaches 100% of station_charging_capacity on ~4% of
      charging rows and matches energy/duration of the grid-side "energy" column). It is therefore
      exposed as grid_charging_power_avg_kW; battery_charging_power_avg_kW = that value * eta_cp.
    - Initial-SoC rows (event_start == 0 and soc_start == soc_end) carry a nonzero energy_battery that
      is only bookkeeping for the initial SoC. They get zero energy, zero nominal capacity and no
      charging_use_case.
    - Rows with nominal_charging_capacity_kW == 0 also get charging_use_case = NaN.
    - Raises AssertionError if a timestep value no longer fits uint16.
    """
    out = df.copy()
    is_driving = (out["location"] == "driving").to_numpy()
    event_end = (out["event_start"] + out["event_time"]).to_numpy()
    energy_battery = out["energy_battery"].to_numpy()

    # SimBEV logs a nonzero energy_battery on a profile's first event (event_start == 0) even when
    # soc_start == soc_end. No power flow backs it (average_charging_power and the raw grid-side
    # "energy" stay 0), so zero it to avoid inflating chargingdemand_battery_kWh.
    is_initial_soc_artifact = (out["event_start"].to_numpy() == 0) & (out["soc_start"].to_numpy() == out["soc_end"].to_numpy())
    energy_battery = np.where(is_initial_soc_artifact, 0.0, energy_battery)

    out["nominal_charging_capacity_kW"] = out["station_charging_capacity"]
    out["grid_charging_power_avg_kW"] = out["average_charging_power"]
    out["battery_charging_power_avg_kW"] = out["average_charging_power"] * eta_cp
    # The power columns are already 0 on artifact rows; zero the nominal capacity too so that a row
    # without energy does not claim a station rating.
    out.loc[is_initial_soc_artifact, "nominal_charging_capacity_kW"] = 0
    # A row with a charging_use_case but station_charging_capacity == 0 is not a real charging demand
    # (vehicle_input.py never sends such rows to placement, so they never get a location_id). Null the
    # use case so the table does not show a 0 kW row as a charging event without location. The
    # initial-SoC artifact gets the same treatment.
    out.loc[(out["nominal_charging_capacity_kW"] == 0) | is_initial_soc_artifact, "charging_use_case"] = np.nan
    out["chargingdemand_battery_kWh"] = np.clip(energy_battery, 0, None)
    out["consumption_kWh"] = np.clip(-energy_battery, 0, None)
    # The raw grid-side "energy" is never negative (nonzero only while charging), so there is no
    # consumption counterpart to split off.
    out["chargingdemand_grid_kWh"] = np.clip(out["energy"].to_numpy(), 0, None)
    out["park_time_timesteps"] = np.where(is_driving, 0, out["event_time"])
    out["park_start_timesteps"] = np.where(is_driving, 0, out["event_start"])
    out["park_end_timesteps"] = np.where(is_driving, 0, event_end)
    out["drive_start_timesteps"] = np.where(is_driving, out["event_start"], 0)
    out["drive_end_timesteps"] = np.where(is_driving, event_end, 0)
    out[EV_EVENT_FLOAT_COLUMNS] = out[EV_EVENT_FLOAT_COLUMNS].round(FLOAT_PRECISION)
    # float32 holds 4 decimals comfortably; float32/uint16 cut the stored width before compression.
    out[EV_EVENT_FLOAT_COLUMNS] = out[EV_EVENT_FLOAT_COLUMNS].astype(np.float32)
    max_timestep = out[EV_EVENT_TIMESTEP_COLUMNS].to_numpy().max() if len(out) else 0
    assert max_timestep <= np.iinfo(np.uint16).max, (
        f"a timestep value ({max_timestep}) no longer fits uint16 - simulation_steps grew "
        f"beyond what EV_EVENT_TIMESTEP_COLUMNS was sized for, widen the dtype")
    out[EV_EVENT_TIMESTEP_COLUMNS] = out[EV_EVENT_TIMESTEP_COLUMNS].astype(np.uint16)
    return out[EV_EVENT_OUTPUT_COLUMNS]


def _read_vehicle_profiles(vehicle_profile_path: pathlib.Path) -> pd.DataFrame:
    """Read one Gemeinde's vehicle-profile table with plain numpy/object dtypes.

    Parameters
    ----------
    vehicle_profile_path : pathlib.Path
        ``vehicle_profiles/<ags>.parquet`` of the Gemeinde; only ``VP_NEEDED_COLUMNS`` are read.

    Returns
    -------
    pd.DataFrame
        One row per vehicle and event; string columns are object dtype.
    """
    # dtype_backend="numpy_nullable" instead of pandas 3.x's Arrow-backed default: Arrow string
    # kernels raised spurious ArrowMemoryError/ArrowException on arbitrary Gemeinden late in long runs
    # (apparently memory-pool fragmentation; a standalone rerun always succeeded).
    vp = pd.read_parquet(vehicle_profile_path, columns=VP_NEEDED_COLUMNS, dtype_backend="numpy_nullable")
    # dtype_backend only affects numeric columns; pandas 3.x still returns strings Arrow-backed. Cast
    # them to plain object arrays once, so that later map/isin/to_numpy/concatenation avoid the slow
    # and failure-prone Arrow path.
    string_cols = vp.select_dtypes(include="string").columns
    if len(string_cols):
        vp = vp.astype({c: object for c in string_cols})
    return vp


def _register_vehicle_profiles(vp: pd.DataFrame, rs7_code: int, offsets: dict, profile_registry: dict,
                               eta_cp: float) -> tuple:
    """Resolve each vehicle to its pool profile and build the rows of profiles seen for the first time.

    Parameters
    ----------
    vp : pd.DataFrame
        Vehicle profiles of the Gemeinde (:func:`_read_vehicle_profiles`).
    rs7_code : int
        RegioStaR7 code (71-77) written to ev_pool.
    offsets : dict
        Running global id counters; "ev" and "event" are advanced here.
    profile_registry : dict
        source_file -> {"ev_id", "event_id_start"}; new profiles are registered, and rolled back if the
        event rows of this Gemeinde cannot be built.
    eta_cp : float
        Charging-point efficiency, passed to :func:`_derive_target_event_columns`.

    Returns
    -------
    tuple
        ``(vehicles_local, ev_pool_rows, ev_event_rows)``: one row per distinct vehicle of the Gemeinde
        (with its ``ev_id``), and the ev_pool and ev_event rows of the new profiles.
    """
    # --- vehicles -> ev_pool / ev_event / ev_mapping_ev_municipality ---
    vehicles_local = vp[["vehicle_id", "car_type", "source_file"]].drop_duplicates("vehicle_id").reset_index(drop=True)
    n_vehicles = len(vehicles_local)

    # Resolve (or register) each vehicle's pool profile. Sampling draws with replacement, so vehicles
    # in this or earlier Gemeinden can share a source_file. The profile identity is the target
    # format's ev_id (see module docstring).
    # int32 is safe: ev_id is bounded by the SimBEV pool size (~7,200 profiles per RegioStaR7 type), not
    # by demand; numpy raises OverflowError on assignment if that bound is ever wrong.
    ev_ids = np.empty(n_vehicles, dtype=np.int32)
    new_source_files = []
    for i, sf in enumerate(vehicles_local["source_file"].to_numpy()):
        entry = profile_registry.get(sf)
        if entry is None:
            entry = {"ev_id": offsets["ev"], "event_id_start": None}
            offsets["ev"] += 1
            profile_registry[sf] = entry
            new_source_files.append(sf)
        ev_ids[i] = entry["ev_id"]
    vehicles_local["ev_id"] = ev_ids

    # Write each newly seen profile's events and its ev_pool row exactly once.
    event_frames = []
    # Typed empty frame: an untyped one would corrupt the dtypes of the whole batch on concat
    # (see EV_EVENT_DTYPES).
    ev_pool_rows = pd.DataFrame({
        "ev_id": pd.array([], dtype="int32"),
        "rs7_id": pd.array([], dtype="int8"),
        "type": pd.array([], dtype="object"),
    })
    if new_source_files:
        representative = vehicles_local.drop_duplicates("source_file").set_index("source_file")
        ev_pool_rows = pd.DataFrame({
            "ev_id": pd.array([profile_registry[sf]["ev_id"] for sf in new_source_files], dtype="int32"),
            # RS7_CODE is a fixed vocabulary (71-77), so int8 has permanent headroom.
            "rs7_id": np.int8(rs7_code),
            "type": [representative.loc[sf, "car_type"] for sf in new_source_files],
        })
        # One grouped pass over vp instead of a full-column scan per new profile, which is
        # O(n_new_profiles * n_rows) and took hours for a megacity. Only the representative vehicles'
        # rows are grouped.
        representative_vehicle_ids = [representative.loc[sf, "vehicle_id"] for sf in new_source_files]
        # Plain-numpy mask instead of vp["vehicle_id"].isin(...): the Arrow-backed mask/take path
        # raised spurious ArrowMemoryError on some Gemeinden (see the read_parquet comment above).
        vehicle_id_np = vp["vehicle_id"].to_numpy(dtype=object)
        # Membership via a Python set's __contains__ in np.fromiter: np.isin on object arrays has no
        # hash fast path, and wrapping the array in pd.Series().map() re-infers the slow Arrow-backed
        # string dtype. This matters for a megacity processed early, where thousands of new profiles
        # are matched against millions of vp rows.
        rep_id_set = set(representative_vehicle_ids)
        mask = np.fromiter((v in rep_id_set for v in vehicle_id_np), dtype=bool, count=vehicle_id_np.size)
        try:
            vp_by_vehicle = dict(iter(vp.loc[mask].groupby("vehicle_id", sort=False)))
            for sf in new_source_files:
                sub = vp_by_vehicle[representative.loc[sf, "vehicle_id"]].reset_index(drop=True)
                n = len(sub)
                start_id = offsets["event"]
                offsets["event"] += n
                profile_registry[sf]["event_id_start"] = start_id
                rows = _derive_target_event_columns(sub.reindex(columns=EV_EVENT_RAW_COLUMNS), eta_cp)
                rows.insert(0, "ev_id", np.int32(profile_registry[sf]["ev_id"]))
                rows.insert(0, "event_id", np.arange(start_id, start_id + n, dtype=np.int64))
                event_frames.append(rows)
        except Exception:
            # Roll back the provisional entries (event_id_start=None) of this Gemeinde. Left in place,
            # a later Gemeinde drawing the same profile would find the broken entry instead of None
            # and compute event ids from a None start, which ends up as NaN in the int32 cast.
            for sf in new_source_files:
                if profile_registry.get(sf, {}).get("event_id_start") is None:
                    del profile_registry[sf]
            raise
    ev_event_rows = (pd.concat(event_frames, ignore_index=True) if event_frames
                      else pd.DataFrame({c: pd.array([], dtype=dt) for c, dt in EV_EVENT_DTYPES.items()}))
    return vehicles_local, ev_pool_rows, ev_event_rows


def _read_gemeinde_locations(gemeinde_dir: pathlib.Path, vp: pd.DataFrame, registry: "lr.LocationRegistry",
                             offsets: dict) -> tuple:
    """Read the Gemeinde's charging locations and assign their global location ids.

    Parameters
    ----------
    gemeinde_dir : pathlib.Path
        Directory with the Gemeinde's raw ``output_*_charging-locations.parquet`` files.
    vp : pd.DataFrame
        Vehicle profiles of the Gemeinde; locations that no event of this year resolved to are dropped.
    registry : location_registry.LocationRegistry
        Assigns the ids via (use_case, candidate_uid).
    offsets : dict
        Running global id counters (only "location" is read, for output without ``candidate_uid``).

    Returns
    -------
    tuple
        ``(ev_charging_location_rows, key_to_global_loc, key_to_use_case)``: the ev_charging_location rows
        (None if the Gemeinde has no used location) and the maps ``"<use_case>_<local id>"`` -> global
        location id / target-vocabulary use case.
    """
    # --- locations -> ev_charging_location ---
    loc_frames = []
    for f in sorted(glob.glob(str(gemeinde_dir / "output_*_charging-locations.parquet"))):
        stem = pathlib.Path(f).stem
        # Keep the internal use-case name here: it also builds registry_keys below, which are persisted
        # in location_registry.parquet and must match what earlier scenario years wrote. It is
        # translated to the spec name (USE_CASE_SPEC_NAMES) only where it reaches the output.
        uc = stem[len("output_"):-len("_charging-locations")]
        g = gpd.read_parquet(f)
        if g.empty:
            continue
        g = g.drop(columns=["mode"], errors="ignore")
        g["use_case"] = uc
        loc_frames.append(g)

    key_to_global_loc = {}
    key_to_use_case = {}
    ev_charging_location_rows = None
    if loc_frames:
        locs_local = pd.concat(loc_frames, ignore_index=True)
        locs_local["location_id"] = locs_local["location_id"].astype("int64")
        # A raw location_id is only unique WITHIN one use case's output file (depot and work both count
        # from 0). All lookups are therefore keyed by (use_case, location_id), matching vp's
        # "location_use_case" column, so an event is never attributed to an unrelated location of
        # another use case with the same local number.
        locs_local["_key"] = locs_local["use_case"] + "_" + locs_local["location_id"].astype(str)

        # Drop locations that no event of THIS year resolved to, before assigning global ids, so the
        # ids stay gapless over the kept locations. This includes existing-infrastructure sites carried
        # forward from an earlier year but not drawn again: a scenario year lists only locations its own
        # demand used. Reuse of existing sites is the job of the placement step, not of this filter.
        has_vp_loc = vp["location_id"].notna()
        used_keys = set(
            vp.loc[has_vp_loc, "location_use_case"] + "_" +
            vp.loc[has_vp_loc, "location_id"].astype("int64").astype(str)
        )
        # np.fromiter over a generator on a plain object array, not .isin(used_keys) or Series.map():
        # isin against a large set of strings takes numpy's slow generic object path, and map() on the
        # Arrow-backed "_key" column takes the slow Arrow path. Cost for a megacity was 50+ minutes.
        key_np = locs_local["_key"].to_numpy(dtype=object)
        mask = np.fromiter((k in used_keys for k in key_np), dtype=bool, count=key_np.size)
        locs_local = locs_local[mask].reset_index(drop=True)

        if "candidate_uid" in locs_local.columns:
            # Keyed by (use_case, candidate_uid), not candidate_uid alone: public() also draws
            # candidates from the home_apartment layer, so one raw candidate_uid can appear under two
            # use cases. These are two distinct deployments and need two location_ids.
            registry_keys = locs_local["use_case"] + "::" + locs_local["candidate_uid"].astype(str)
            global_ids = registry.assign_ids(registry_keys)
        else:
            # Fallback for output that predates candidate_uid: ids are then not consistent across
            # scenario years.
            n_locs = len(locs_local)
            global_ids = np.arange(n_locs, dtype=np.int64) + offsets["location"]
        # Iterate over a plain object array: Series iteration with Arrow-backed strings is slow.
        key_to_global_loc = dict(zip(locs_local["_key"].to_numpy(dtype=object), global_ids))
        # Translate the use case to the spec vocabulary (USE_CASE_SPEC_NAMES). Safe now: registry_keys
        # above already used the internal names. A list comprehension avoids the slow Arrow
        # Series.map().
        spec_use_case = np.array(
            [USE_CASE_SPEC_NAMES.get(u, u) for u in locs_local["use_case"].to_numpy(dtype=object)]
        )
        key_to_use_case = dict(zip(locs_local["_key"].to_numpy(dtype=object), spec_use_case))
        locs_local["use_case"] = spec_use_case
        locs_local["location_id"] = global_ids
        locs_local = locs_local.drop(columns=["_key"])
        if "candidate_uid" not in locs_local.columns:
            locs_local["candidate_uid"] = pd.NA
        # candidate_uid is kept in the output (beyond the target columns) so that a later scenario year
        # can look the location up again (see location_registry.py / prepare_candidates()).
        # is_synthetic_location marks stand-ins placed at the Gemeinde centroid instead of a real
        # geocoded candidate. There are two prefixes (see run_de.py): HPC_HIGHWAY_CENTER_PREFIX
        # (highway HPC fallback) and SYNTHETIC_CENTER_PREFIX (empty-candidate-pool fallback of all other
        # use cases); both must be checked.
        candidate_uid_str = locs_local["candidate_uid"].astype(str)
        locs_local["is_synthetic_location"] = (
            candidate_uid_str.str.startswith(run_de.HPC_HIGHWAY_CENTER_PREFIX)
            | candidate_uid_str.str.startswith(run_de.SYNTHETIC_CENTER_PREFIX)
        )
        # int32 for charging_points (max 926 in 2024) and average_charging_capacity (kW, max 400 in
        # 2024): small in absolute size, but leaves headroom over int16 should later scenario years
        # accumulate more points or capacity.
        locs_local["charging_points"] = locs_local["charging_points"].astype(np.int32)
        # round() instead of a bare astype(int32): a BNetzA "Normalladeeinrichtung" can average under
        # 1 kW per point, which truncation turned into "0 kW" for a location with charging points.
        # Floor of 1 kW for any location with at least one point.
        rounded_capacity = locs_local["average_charging_capacity"].round()
        locs_local["average_charging_capacity"] = np.where(
            locs_local["charging_points"] > 0, rounded_capacity.clip(lower=1), rounded_capacity
        ).astype(np.int32)
        ev_charging_location_rows = gpd.GeoDataFrame(
            locs_local[["location_id", "charging_points", "average_charging_capacity",
                        "use_case", "candidate_uid", "is_synthetic_location", "geometry"]],
            geometry="geometry", crs=locs_local.crs,
        )
    return ev_charging_location_rows, key_to_global_loc, key_to_use_case


def _map_events_to_locations(vp: pd.DataFrame, profile_registry: dict, offsets: dict, key_to_global_loc: dict,
                             key_to_use_case: dict) -> pd.DataFrame:
    """Build the ev_mapping_event_location rows: ``event_id`` -> global ``location_id`` of every placed event.

    Raises ValueError if a vp row has no registered profile, or a location that is missing from
    ``key_to_global_loc``.
    """
    # --- ev_mapping_event_location: event_id -> location_id (+ use_case) ---
    # pos_in_profile is each row's 0-based position in its profile's original source CSV (set in
    # vehicle_input._load_raw_profile before any per-instance filtering), i.e. its offset into the
    # profile's event_id range. groupby().cumcount() cannot replace it: instances that are not the
    # first to draw a profile only carry their charging rows in vp (see
    # build_charging_events_for_gemeinde), so cumcount would assign wrong event_ids.
    # Plain dict.get() over a numpy object array, not Series.map(dict): no fast path for the Arrow
    # string dtype, and this runs over the full vp of every Gemeinde. It reads profile_registry
    # directly instead of a rebuilt {sf: event_id_start} copy, whose per-call cost grew with the
    # number of registered profiles.
    _missing = {"event_id_start": np.nan}
    event_id_start_per_row = np.array(
        [profile_registry.get(sf, _missing)["event_id_start"] for sf in vp["source_file"].to_numpy(dtype=object)]
    )
    # int32: event_id references the same value space as ev_event's event_id, bounded by the SimBEV
    # pool size, not by this table's demand-scaled row count. offsets["event"] is the running ceiling;
    # assert instead of silently overflowing if the bound is ever wrong.
    assert offsets["event"] <= np.iinfo(np.int32).max, (
        f"event_id ({offsets['event']}) no longer fits int32 - the SimBEV pool "
        f"grew far beyond its usual ~7,200-profiles-per-RegioStaR7-type size, widen the dtype")
    # Guard before the int32 cast: a NaN (source_file missing from profile_registry, e.g. after an
    # earlier failed registration) would cast to silent garbage that later crashed the process when
    # used as an index. Raising lets the caller skip this Gemeinde cleanly.
    missing = pd.isna(event_id_start_per_row)
    if missing.any():
        bad_files = sorted(set(vp.loc[missing, "source_file"]))
        raise ValueError(
            f"{missing.sum()} row(s) have no registered event_id_start (source_file not "
            f"found in profile_registry): {bad_files[:5]}")
    event_id_per_row = (event_id_start_per_row + vp["pos_in_profile"].to_numpy()).astype(np.int32)

    # Initial-SoC artifact rows (see _derive_target_event_columns) pass the placement filter
    # (station_charging_capacity != 0), so vp may carry a location for them although their ev_event row
    # has no charging_use_case and zero demand. Exclude them, so the mapping has no placements for
    # events the event table says never charged.
    is_artifact = (vp["event_start"].to_numpy() == 0) & (vp["soc_start"].to_numpy() == vp["soc_end"].to_numpy())
    has_loc = (vp["location_id"].notna() & vp["location_use_case"].notna()).to_numpy() & ~is_artifact
    if has_loc.any() and key_to_global_loc:
        row_keys_np = (
            vp.loc[has_loc, "location_use_case"].to_numpy(dtype=object) + "_" +
            vp.loc[has_loc, "location_id"].astype("int64").astype(str).to_numpy(dtype=object)
        )
        # dict.get() over the plain object array, not Series.map(dict) (same Arrow slowness as above;
        # has_loc can cover most of a megacity's vp).
        mapped = np.array([key_to_global_loc.get(k, np.nan) for k in row_keys_np])
        mapped_use_case = np.array([key_to_use_case.get(k, np.nan) for k in row_keys_np], dtype=object)
        valid = ~pd.isna(mapped)
        # A vp row with a location whose key is missing from key_to_global_loc means used_keys and this
        # lookup disagree on the same data (seen once, silently dropping every placement of 4 vehicle
        # instances). Raise instead of dropping the row, so the caller skips and flags this Gemeinde.
        if not valid.all():
            bad_keys = sorted(set(row_keys_np[~valid]))
            raise ValueError(
                f"{int((~valid).sum())} row(s) have a location assigned in vehicle_profiles "
                f"but no matching entry in this Gemeinde's own key_to_global_loc: {bad_keys[:5]}")
        n_mapped = int(valid.sum())
        ev_mapping_event_loc_rows = pd.DataFrame({
            "id": np.arange(n_mapped, dtype=np.int64) + offsets["mapping_event_loc"],
            "event_id": event_id_per_row[has_loc][valid],
            # int32: the total location count grows with charging sites, not with demand (below 2M in
            # the full 2024 run).
            "location_id": mapped[valid].astype(np.int32),
            "use_case": mapped_use_case[valid],
        })
    else:
        ev_mapping_event_loc_rows = pd.DataFrame(
            {"id": pd.array([], dtype="int64"), "event_id": pd.array([], dtype="int32"),
             "location_id": pd.array([], dtype="int32"), "use_case": pd.array([], dtype="object")}
        )
    return ev_mapping_event_loc_rows


def process_gemeinde(ags: str, gemeinde_dir: pathlib.Path, vehicle_profile_path: pathlib.Path,
                      rs7_code: int, offsets: dict, registry: "lr.LocationRegistry", profile_registry: dict,
                      eta_cp: float) -> tuple:
    """Build one Gemeinde's rows for the five per-Gemeinde output tables.

    Reads the Gemeinde's vehicle-profile table and charging-location files, resolves each vehicle to
    its pool profile (ev_id), writes events only for profiles seen for the first time, assigns global
    location ids through the location registry and maps every placed charging event to its location.
    ev_count_municipality is not built here; main() derives it from the concatenated tables.

    Parameters
    ----------
    ags : str
        8-digit AGS (Gemeinde key), written to the output as int32 (leading zero dropped).
    gemeinde_dir : pathlib.Path
        Directory with the Gemeinde's raw ``output_*_charging-locations.parquet`` files.
    vehicle_profile_path : pathlib.Path
        The Gemeinde's ``vehicle_profiles/<ags>.parquet`` (one row per vehicle and event).
    rs7_code : int
        RegioStaR7 code (71-77, see RS7_CODE) of the Gemeinde.
    offsets : dict
        Running global id counters with keys "ev", "event", "mapping_muni", "mapping_event_loc" and
        "location". Mutated in place, and only at the end of the call, so a failing call leaves it
        untouched.
    registry : location_registry.LocationRegistry
        Assigns location_id via (use_case, candidate_uid), so a location already placed in an earlier
        scenario year keeps its id; new locations get new ids.
    profile_registry : dict
        source_file -> {"ev_id", "event_id_start"}; in memory only (profile identity does not need to
        survive scenario years). A profile already seen in this run is not written again.
    eta_cp : float
        Charging-point efficiency, passed to _derive_target_event_columns.

    Returns
    -------
    tuple of 5 pd.DataFrame
        (ev_pool_rows, ev_mapping_muni_rows, ev_charging_location_rows, ev_event_rows,
        ev_mapping_event_loc_rows):

        - ev_pool: ev_id (int32), rs7_id (int8), type (car type); one row per new profile.
        - ev_mapping_ev_municipality: id (int64, one per sampled vehicle instance), ev_id, ags (int32).
        - ev_charging_location: GeoDataFrame with location_id (global id), charging_points,
          average_charging_capacity (kW, int32), use_case (target vocabulary), candidate_uid,
          is_synthetic_location, geometry; None if the Gemeinde has no used location. Only locations
          that at least one event of this year resolved to are kept.
        - ev_event: event_id (int64), ev_id and EV_EVENT_OUTPUT_COLUMNS; rows of new profiles only.
        - ev_mapping_event_location: id (int64), event_id (int32), location_id (int32), use_case.

    Notes
    -----
    - Must be called strictly sequentially (not from parallel workers): the global ids are gapless in
      visitation order.
    - Raises ValueError if a vp row has no registered profile or no matching location. The caller is
      expected to skip that Gemeinde.
    """
    vp = _read_vehicle_profiles(vehicle_profile_path)

    vehicles_local, ev_pool_rows, ev_event_rows = _register_vehicle_profiles(
        vp, rs7_code, offsets, profile_registry, eta_cp)
    n_vehicles = len(vehicles_local)

    ev_mapping_muni_rows = pd.DataFrame({
        # The "id" is the sampled vehicle instance's own handle; the spec has no separate instance id.
        "id": np.arange(n_vehicles, dtype=np.int64) + offsets["mapping_muni"],
        "ev_id": vehicles_local["ev_id"],
        # AGS as int per the target format (leading zero of Bundesland 01-09 dropped; zfill(8) restores
        # it). int32 is safe: AGS is a fixed 8-digit code.
        "ags": np.int32(ags),
    })

    ev_charging_location_rows, key_to_global_loc, key_to_use_case = _read_gemeinde_locations(
        gemeinde_dir, vp, registry, offsets)
    ev_mapping_event_loc_rows = _map_events_to_locations(
        vp, profile_registry, offsets, key_to_global_loc, key_to_use_case)

    offsets["mapping_muni"] += n_vehicles
    offsets["mapping_event_loc"] += len(ev_mapping_event_loc_rows)
    if ev_charging_location_rows is not None:
        offsets["location"] += len(ev_charging_location_rows)

    return ev_pool_rows, ev_mapping_muni_rows, ev_charging_location_rows, ev_event_rows, ev_mapping_event_loc_rows


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line of the consolidation (see :func:`main` for the arguments)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--result_dir", required=True)
    parser.add_argument("--vehicle_input_file", default="scenario/input_vehicles_2024.xlsx")
    parser.add_argument("--out_dir", required=True)
    parser.add_argument("--limit", type=int, default=None, help="only process the first N Gemeinden (testing)")
    parser.add_argument("--ags", nargs="+", default=None, help="only process these specific AGS (testing)")
    parser.add_argument("--config_file", default="scenario/config_DE.cfg",
                         help="checked for [analysis] run_evaluation to decide whether to build evaluation_report.xlsx afterwards")
    parser.add_argument("--location_registry_path", default=None,
                         help="multi-year scenario chain (see location_registry.py) - same path across all years "
                              "in one chain, so location_id stays consistent; defaults to <out_dir>/../location_registry.parquet")
    parser.add_argument("--drop_candidate_uid", action="store_true",
                         help="omit candidate_uid from the final ev_charging_location.parquet - only safe for the "
                              "LAST scenario year in a chain (e.g. 2045 in 2024->2037->2045): every earlier year's "
                              "own candidate_uid is still read back by the NEXT year's run_de.py (see "
                              "location_registry.py's merge_previous_scenario_into_candidates) to carry existing "
                              "locations forward, so dropping it from an earlier year's output breaks that for "
                              "whichever later year would have needed it.")
    return parser.parse_args(argv)


def _read_eta_cp(config_file: str) -> float:
    """Read the charging-point efficiency ``[basic] eta_cp`` from the config (0.9 if not set).

    It is needed early because every Gemeinde's :func:`_derive_target_event_columns` call uses it.
    """
    _early_cfg = cp.ConfigParser()
    if pathlib.Path(config_file).is_file():
        _early_cfg.read(config_file)
    return _early_cfg.getfloat("basic", "eta_cp", fallback=0.9) if _early_cfg.has_section("basic") else 0.9


class _BatchWriter:
    """Append batches of DataFrames to one Parquet file with a fixed schema."""

    def __init__(self, path: pathlib.Path, encoding: dict) -> None:
        """Store the target path and the ParquetWriter encoding kwargs; the file opens on first flush."""
        self.path, self.encoding, self.handle = path, encoding, None

    def flush(self, frames: list) -> None:
        """Concatenate the buffered frames, write them as row groups and empty the list in place."""
        if not frames:
            return
        table = pa.Table.from_pandas(pd.concat(frames, ignore_index=True), preserve_index=False)
        # Force large_string for every string column. pyarrow promotes a column to large_string
        # only once a batch's string volume crosses an internal threshold (batches with a megacity
        # do, small ones don't), which made a later batch's schema differ from the file schema
        # fixed by the first batch ("Table schema does not match schema used to create file").
        table = table.cast(pa.schema([
            f.with_type(pa.large_string()) if pa.types.is_string(f.type) else f
            for f in table.schema
        ]))
        if self.handle is None:
            self.handle = pq.ParquetWriter(self.path, table.schema, **self.encoding)
        self.handle.write_table(table, row_group_size=ROW_GROUP_SIZE)
        frames.clear()

    def close(self) -> None:
        """Close the underlying ParquetWriter if one was opened."""
        if self.handle is not None:
            self.handle.close()


def _write_small_tables(ev_pool_batches: list, mapping_muni_batches: list, out_dir: pathlib.Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Write ev_pool and ev_mapping_ev_municipality; return both concatenated tables."""
    ev_pool_all = pd.concat(ev_pool_batches, ignore_index=True)
    pq.write_table(pa.Table.from_pandas(ev_pool_all, preserve_index=False), out_dir / "ev_pool.parquet",
                    use_dictionary=["rs7_id", "type"],
                    column_encoding={"ev_id": "DELTA_BINARY_PACKED"}, version="2.6")

    mapping_muni_all = pd.concat(mapping_muni_batches, ignore_index=True)
    pq.write_table(pa.Table.from_pandas(mapping_muni_all, preserve_index=False), out_dir / "ev_mapping_ev_municipality.parquet",
                    use_dictionary=["ags", "ev_id"], column_encoding={"id": "DELTA_BINARY_PACKED"},
                    version="2.6")
    return ev_pool_all, mapping_muni_all


def write_locations(location_batches: list, out_dir: pathlib.Path, drop_candidate_uid: bool) -> int | None:
    """Write ev_charging_location from the per-Gemeinde location rows; return the final number of locations.

    Returns None if there are no location rows. Duplicated location ids (a real-world candidate matched by
    two adjacent Gemeinden) are merged.
    """
    final_n_locations = None
    if location_batches:
        all_locations = gpd.GeoDataFrame(pd.concat(location_batches, ignore_index=True),
                                          geometry="geometry", crs=location_batches[0].crs)
        # Two Gemeinden can match the same real-world candidate (e.g. a home_apartment building picked
        # up by the spatial joins of two adjacent Gemeinden). The registry gives both occurrences the
        # same location_id, but each Gemeinde appends its own row, so location_id can be duplicated.
        # Merge: charging_points are summed (each occurrence is its own share of demand at the site),
        # average_charging_capacity takes the max, everything else is the same physical location.
        if all_locations["location_id"].duplicated().any():
            merged = all_locations.groupby("location_id", as_index=False).agg({
                "charging_points": "sum",
                "average_charging_capacity": "max",
                "use_case": "first",
                "candidate_uid": "first",
                "is_synthetic_location": "first",
                "geometry": "first",
            })
            all_locations = gpd.GeoDataFrame(merged, geometry="geometry", crs=location_batches[0].crs)
        loc_dictionary_cols = ["charging_points", "average_charging_capacity", "use_case"]
        if drop_candidate_uid:
            # Only safe for the last year of a scenario chain (see the --drop_candidate_uid help text).
            all_locations = all_locations.drop(columns=["candidate_uid"])
        else:
            loc_dictionary_cols.append("candidate_uid")
        all_locations.to_parquet(
            out_dir / "ev_charging_location.parquet",
            use_dictionary=loc_dictionary_cols,
            column_encoding={"location_id": "DELTA_BINARY_PACKED"}, version="2.6")
        final_n_locations = len(all_locations)
    return final_n_locations


def write_count_municipality(mapping_muni_all: pd.DataFrame, ev_pool_all: pd.DataFrame, out_dir: pathlib.Path) -> None:
    """Write ev_count_municipality: sampled vehicles per Gemeinde and car type, plus rs7_id."""
    # The car types keep
    # this pipeline's own vocabulary (bev_commercial, phev_commercial, bev_light_duty_vehicle) instead of
    # the target format's single "lgv" category. Derived from the built tables, so it reflects the
    # vehicles actually sampled (after rounding), not the input demand.
    joined = mapping_muni_all.merge(ev_pool_all[["ev_id", "rs7_id", "type"]], on="ev_id")
    counts = joined.pivot_table(index="ags", columns="type", values="id", aggfunc="count", fill_value=0)
    rs7_per_ags = joined.groupby("ags")["rs7_id"].first()
    car_type_order = [c for c in vi.CAR_TYPE_COLUMNS.values() if c in counts.columns]
    ev_count_municipality = counts[car_type_order].reset_index()
    # int32 for the counts: unlike the other bounded columns this scales with demand (2037 has ~12.8x
    # the vehicles of 2024), and 16-bit types are too close to a megacity's dominant car type.
    ev_count_municipality[car_type_order] = ev_count_municipality[car_type_order].astype(np.int32)
    # rs7_id: fixed 71-77 vocabulary, int8 as in ev_pool.
    ev_count_municipality["rs7_id"] = ev_count_municipality["ags"].map(rs7_per_ags).astype(np.int8)
    ev_count_municipality.to_parquet(out_dir / "ev_count_municipality.parquet", engine="pyarrow", index=False)


def load_run_config(config_file: str | pathlib.Path) -> "cp.ConfigParser":
    """Read the run config, which supplies the metadata and the report switches.

    Raises
    ------
    FileNotFoundError
        If ``config_file`` does not exist: the run metadata would otherwise silently be incomplete
        (scenario_name, random_seed, simbev_pool_dir, previous_scenario_dir null, no SimBEV metadata copied).
    """
    config_path = pathlib.Path(config_file)
    if not config_path.is_file():
        raise FileNotFoundError(
            f"--config_file {config_path} not found (cwd={pathlib.Path.cwd()}) - refusing to write "
            f"metadata_geolis_run.json with scenario_name/random_seed/simbev_pool_dir/previous_scenario_dir "
            f"silently left null and metadata_simbev_run.json not copied"
        )
    cfg = cp.ConfigParser()
    cfg.read(config_path)
    return cfg


def write_metadata(cfg: "cp.ConfigParser", args: argparse.Namespace, registry_path: pathlib.Path,
                   result_dir: pathlib.Path, out_dir: pathlib.Path, offsets: dict, final_n_locations: int | None,
                   extra: dict | None = None) -> None:
    """Write ``metadata_geolis_run.json`` and copy ``metadata_simbev_run.json`` from the SimBEV pool run.

    ``extra`` entries are appended to the metadata.
    """
    simbev_pool_dir = cfg.get("data", "simbev_pool_dir", fallback=None) if cfg.has_section("data") else None
    if simbev_pool_dir:
        simbev_metadata_src = pathlib.Path(simbev_pool_dir) / "metadata_simbev_run.json"
        if simbev_metadata_src.is_file():
            shutil.copyfile(simbev_metadata_src, out_dir / "metadata_simbev_run.json")
        else:
            warnings.warn(f"metadata_simbev_run.json not found at {simbev_metadata_src}, skipping copy")
    geolis_metadata = {
        "scenario_name": cfg.get("data", "scenario_name", fallback=None) if cfg.has_section("data") else None,
        "vehicle_input_file": str(args.vehicle_input_file),
        "simbev_pool_dir": simbev_pool_dir,
        "previous_scenario_dir": cfg.get("data", "previous_scenario_dir", fallback=None) if cfg.has_section("data") else None,
        "location_registry_path": str(registry_path),
        "random_seed": cfg.getint("basic", "random_seed", fallback=None) if cfg.has_section("basic") else None,
        "result_dir": str(result_dir),
        "consolidated_at": datetime.datetime.now().isoformat(),
        "n_vehicle_instances": int(offsets["mapping_muni"]),
        "n_distinct_evs": int(offsets["ev"]),
        "n_event_rows": int(offsets["event"]),
        "n_locations": int(final_n_locations) if final_n_locations is not None else int(offsets["location"]),
        **(extra or {}),
    }
    with open(out_dir / "metadata_geolis_run.json", "w") as f:
        json.dump(geolis_metadata, f, indent=2, default=str)


def _build_reports(cfg: "cp.ConfigParser", args: argparse.Namespace, result_dir: pathlib.Path,
                   out_dir: pathlib.Path) -> None:
    """Build the evaluation, data-quality and dataset reports according to the config's ``[analysis]`` section."""
    # Master switch over all three reports (evaluation_report.xlsx, data_quality_report.html,
    # dataset_report.html). With build_reports = false a run still produces the core tables, which the
    # next scenario year's location-registry chain needs, without depending on this memory-heavy phase.
    # Defaults to true.
    build_reports = cfg.getboolean("analysis", "build_reports", fallback=True) if cfg.has_section("analysis") else True
    if not build_reports:
        print("--- [analysis] build_reports = false - skipping all three reports ---")
        return

    run_evaluation = cfg.getboolean("analysis", "run_evaluation", fallback=False) if cfg.has_section("analysis") else False
    if run_evaluation:
        from r4mu_geolis.reports import build_evaluation_report as ber
        ber.write_report(result_dir, out_dir, args.vehicle_input_file, out_dir / "evaluation_report.xlsx")

    # Always built, independent of run_evaluation: the referential-integrity check (does every charging
    # event have a location?) is cheap compared to the consolidation and catches regressions early.
    from r4mu_geolis.reports import build_data_quality_report as bdq
    bdq.write_report(out_dir, out_dir / "data_quality_report.html")

    # Structural overview of the six output tables (schemas, use-case/geo breakdowns, weekly load profile).
    from r4mu_geolis.reports import build_dataset_report as bdr
    bdr.write_report(out_dir, out_dir / "dataset_report.html")


def main() -> None:
    """Run the full consolidation from the command line and write all output tables.

    Command-line arguments (see ``--help`` of each): ``--result_dir`` (run_de.py result directory),
    ``--out_dir``, ``--vehicle_input_file``, ``--config_file``, ``--location_registry_path``
    (default: ``<out_dir>/../location_registry.parquet``), ``--drop_candidate_uid``, and for testing
    ``--limit`` and ``--ags``.

    Processes the Gemeinden sequentially with process_gemeinde(), streams ev_event and
    ev_mapping_event_location to Parquet in batches of FLUSH_ROWS rows, then writes ev_pool,
    ev_mapping_ev_municipality, ev_charging_location (duplicated location_ids merged),
    ev_count_municipality and metadata_geolis_run.json (copying metadata_simbev_run.json from the
    SimBEV pool directory). Finally builds the evaluation, data-quality and dataset reports according
    to the [analysis] section of the config file.

    Notes
    -----
    - A Gemeinde whose consolidation raises is skipped with a warning; the other Gemeinden continue.
    - The location registry is saved every 1,000 Gemeinden and at the end.
    - Raises FileNotFoundError if ``--config_file`` does not exist.
    """
    args = _parse_args()
    eta_cp = _read_eta_cp(args.config_file)

    result_dir = pathlib.Path(args.result_dir)
    out_dir = pathlib.Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    registry_path = pathlib.Path(args.location_registry_path) if args.location_registry_path else out_dir.parent / "location_registry.parquet"
    registry = lr.LocationRegistry(registry_path)

    demand_df = vi.load_municipality_demand(args.vehicle_input_file)
    ags_to_rs7 = dict(zip(demand_df["AGS"], demand_df["RegioStaR7"].map(RS7_CODE)))

    gemeinden_dir = result_dir / "gemeinden"
    vp_dir = result_dir / "vehicle_profiles"
    ags_list = sorted(p.name for p in gemeinden_dir.iterdir() if p.is_dir())
    if args.ags:
        ags_list = [a.zfill(8) for a in args.ags]
    elif args.limit:
        ags_list = ags_list[: args.limit]

    offsets = {"ev": 0, "event": 0, "mapping_muni": 0, "mapping_event_loc": 0, "location": 0}
    profile_registry = {}  # source_file -> {"ev_id", "event_id_start"} - see process_gemeinde()

    ev_pool_batches, mapping_muni_batches, location_batches = [], [], []
    event_buffer, mapping_event_loc_buffer = [], []
    event_buffer_rows = mapping_event_loc_buffer_rows = 0
    event_writer = _BatchWriter(out_dir / "ev_event.parquet", EV_EVENT_ENCODING)
    mapping_event_loc_writer = _BatchWriter(out_dir / "ev_mapping_event_location.parquet", MAPPING_EVENT_LOC_ENCODING)

    print(f"--- consolidating {len(ags_list)} Gemeinden from {result_dir} ---")
    for i, ags in enumerate(ags_list, start=1):
        vp_path = vp_dir / f"{ags}.parquet"
        if not vp_path.is_file():
            continue
        rs7_code = ags_to_rs7.get(ags)
        if rs7_code is None:
            print(f"WARNING: no RegioStaR7 code for AGS {ags}, skipping")
            continue

        try:
            (ev_pool_rows, mapping_muni_rows, location_rows,
             ev_event_rows, mapping_event_loc_rows) = process_gemeinde(
                ags, gemeinden_dir / ags, vp_path, rs7_code, offsets, registry, profile_registry, eta_cp
            )
        except Exception:
            # offsets is only mutated at the very end of process_gemeinde(), so a failure never leaves
            # the global id bookkeeping half-updated and one bad Gemeinde cannot abort the whole run.
            warnings.warn(f"Gemeinde {ags}: consolidation failed, skipping:\n{traceback.format_exc()}")
            continue

        ev_pool_batches.append(ev_pool_rows)
        mapping_muni_batches.append(mapping_muni_rows)
        if location_rows is not None:
            location_batches.append(location_rows)

        event_buffer.append(ev_event_rows)
        event_buffer_rows += len(ev_event_rows)
        if event_buffer_rows >= FLUSH_ROWS:
            event_writer.flush(event_buffer)
            event_buffer_rows = 0

        mapping_event_loc_buffer.append(mapping_event_loc_rows)
        mapping_event_loc_buffer_rows += len(mapping_event_loc_rows)
        if mapping_event_loc_buffer_rows >= FLUSH_ROWS:
            mapping_event_loc_writer.flush(mapping_event_loc_buffer)
            mapping_event_loc_buffer_rows = 0

        if i % 1000 == 0 or i == len(ags_list):
            ws_mb, priv_mb = _self_memory_mb()
            mem_str = f", mem_ws={ws_mb:.0f}MB, mem_priv={priv_mb:.0f}MB" if ws_mb is not None else ""
            print(f"\r--- {i}/{len(ags_list)} Gemeinden consolidated "
                  f"(distinct EVs={offsets['ev']}, events={offsets['event']}, "
                  f"vehicle instances={offsets['mapping_muni']}, locations={offsets['location']}{mem_str}) ---",
                  end="", flush=True)
            # Save periodically, not only at the end: the run takes over an hour and a crash would
            # otherwise lose all newly registered location_ids, breaking id continuity for the next year.
            registry.save()

    print()
    event_writer.flush(event_buffer)
    mapping_event_loc_writer.flush(mapping_event_loc_buffer)
    event_writer.close()
    mapping_event_loc_writer.close()
    registry.save()

    ev_pool_all, mapping_muni_all = _write_small_tables(ev_pool_batches, mapping_muni_batches, out_dir)
    final_n_locations = write_locations(location_batches, out_dir, args.drop_candidate_uid)
    write_count_municipality(mapping_muni_all, ev_pool_all, out_dir)

    print(f"--- done: {offsets['mapping_muni']} sampled vehicle instances ({offsets['ev']} distinct EVs/pool profiles, "
          f"{offsets['event']} event rows - dedup ratio {offsets['mapping_muni'] / max(1, offsets['ev']):.1f}x), "
          f"{offsets['location']} locations, {offsets['mapping_event_loc']} event-location mappings ---")

    # Metadata files of the target format: metadata_simbev_run.json is copied from the SimBEV pool run
    # that produced the vehicle profiles; metadata_geolis_run.json documents this run's parameters.
    cfg = load_run_config(args.config_file)
    write_metadata(cfg, args, registry_path, result_dir, out_dir, offsets, final_n_locations)
    _build_reports(cfg, args, result_dir, out_dir)


if __name__ == "__main__":
    main()
