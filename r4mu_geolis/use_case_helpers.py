"""Placement algorithms that assign charging events to charging locations.

Used by use_case.py (home, work, retail, public, hpc, depot) once the candidate locations and the
charging events of one Gemeinde are prepared. The distribute_charging_events* functions decide which
candidate location serves each event (or each vehicle), open charging points where demand requires
them and derive the installed power per location. postprocess_public_demands() afterwards moves
home_street events onto nearby street locations; park_time_limitation() is applied by run_de.py to
street events before placement. Time is counted in steps of 15 minutes (96 per day) throughout.

Main entry points: distribute_charging_events, distribute_charging_events_per_vehicle,
distribute_charging_events_household_capped, postprocess_public_demands.
"""
import math
import os
import pathlib
import tempfile

import geopandas as gpd
import numpy as np
import pandas as pd

from r4mu_geolis import utility

# Directory for memmap-backed availability matrices, set once per worker process by run_de.py (see
# set_availability_scratch_dir). The (n_locations x simulation_steps) occupancy matrix dominates memory for
# large candidate pools; as a memmap it does not count against the Windows commit charge. None (default) keeps
# the matrices in ordinary memory.
_AVAILABILITY_SCRATCH_DIR = None


def set_availability_scratch_dir(path: str | None) -> None:
    """Set the directory used for memmap-backed availability matrices (None = in-memory arrays).

    Parameters
    ----------
    path : str or None
        Scratch directory; created if missing. The caller is responsible for emptying it.
    """
    global _AVAILABILITY_SCRATCH_DIR
    _AVAILABILITY_SCRATCH_DIR = path
    if path is not None:
        os.makedirs(path, exist_ok=True)


def _new_availability_array(n_locations: int, simulation_steps: int, dtype: type | np.dtype) -> np.ndarray:
    """Allocate a zero-filled availability matrix, memmap-backed if a scratch dir is configured.

    Windows keeps the hot pages of a memmap in physical RAM like ordinary memory, so performance is
    barely affected, but the allocation no longer counts against the commit charge. The backing file is
    not tracked here: run_de.py clears the whole scratch dir after each Gemeinde, and no availability
    array outlives its Gemeinde.

    Parameters
    ----------
    n_locations : int
        Number of rows (candidate locations).
    simulation_steps : int
        Number of columns (time steps of 15 min).
    dtype : numpy dtype
        Counter dtype of the matrix.

    Returns
    -------
    numpy.ndarray or numpy.memmap
        Matrix of shape (n_locations, simulation_steps), initialised to 0.
    """
    if _AVAILABILITY_SCRATCH_DIR is None:
        return np.zeros((n_locations, simulation_steps), dtype=dtype)
    fd, path = tempfile.mkstemp(suffix=".dat", dir=_AVAILABILITY_SCRATCH_DIR)
    os.close(fd)
    arr = np.memmap(path, dtype=dtype, mode="w+", shape=(n_locations, simulation_steps))
    arr[:] = 0
    return arr


def _occupancy_per_location(charging_locations: gpd.GeoDataFrame, located_charging_events: gpd.GeoDataFrame,
                            max_step: int) -> dict:
    """Return ``{location_id: occupancy per time step}`` (int16 arrays of length ``max_step + 1``) of all locations."""
    # Occupancy per location (location_id -> simultaneous events per time step). int16 keeps memory small:
    # counts per step are always small, but a full year has ~35,000 steps.
    location_ids_all = charging_locations["location_id"].to_numpy()
    occupancy_mask = {loc_id: np.zeros(max_step + 1, dtype=np.int16) for loc_id in location_ids_all}

    # Fill the occupancy from a difference array (+1 at start, -1 at end) and a cumulative sum instead of
    # iterating over every event.
    events_loc_ids = located_charging_events["location_id"].to_numpy()
    events_start = located_charging_events["event_start"].to_numpy()
    events_end = events_start + located_charging_events["event_time"].to_numpy()
    valid_loc_mask = np.isin(events_loc_ids, location_ids_all)

    diff_by_loc = {}
    for loc_id, start, end in zip(events_loc_ids[valid_loc_mask], events_start[valid_loc_mask], events_end[valid_loc_mask]):
        diff = diff_by_loc.get(loc_id)
        if diff is None:
            diff = np.zeros(max_step + 2, dtype=np.int32)
            diff_by_loc[loc_id] = diff
        diff[start] += 1
        diff[end] -= 1
    for loc_id, diff in diff_by_loc.items():
        occupancy_mask[loc_id] = np.cumsum(diff[:-1]).astype(np.int16)
    return occupancy_mask


def _reassign_home_street_events(home_events: gpd.GeoDataFrame, street_locations: gpd.GeoDataFrame,
                                 occupancy_mask: dict, max_distance: float) -> tuple[list, list, list]:
    """Find a free street location within ``max_distance`` for every home_street event.

    The nearest street location with a free charging point for the event's whole time window wins. The
    occupancy arrays in ``occupancy_mask`` are updated in place (released at the old, occupied at the new
    location).

    Returns
    -------
    tuple of lists
        ``(event index labels, new location ids, new geometries)`` of the reassigned events.
    """
    # Spatial index of the street locations.
    street_locations_sindex = street_locations.sindex

    # Candidate search and filtering run in numpy: per-event pandas/shapely calls cost hours for hundreds of
    # thousands of home_street events. street_locations has a 0..n-1 RangeIndex, so the arrays below align
    # with it by position.
    street_ids_arr = street_locations["location_id"].to_numpy()
    street_points_arr = street_locations["charging_points"].to_numpy()
    street_xy = np.column_stack([
        street_locations.geometry.x.to_numpy(),
        street_locations.geometry.y.to_numpy(),
    ])
    street_geoms = street_locations.geometry.to_numpy()
    max_distance_sq = max_distance ** 2

    # Reassignments are only collected in the loop and written once afterwards: assigning cell by cell into
    # Arrow-backed pandas columns rebuilds the whole column every time (quadratic). This is equivalent because
    # the loop only reads occupancy_mask, never located_charging_events (home_events is a snapshot).
    reassigned_idx = []
    reassigned_loc_id = []
    reassigned_geom = []

    # Only home_street events are of interest.
    for row in home_events.itertuples():
        event_point = row.geometry
        start = row.event_start
        end = row.event_start + row.event_time
        old_location_id = row.location_id
        ex, ey = event_point.x, event_point.y

        # Candidates within max_distance: bounding-box query on the spatial index, then exact distance filter
        # in numpy.
        candidate_idx = street_locations_sindex.intersection(
            (ex - max_distance, ey - max_distance, ex + max_distance, ey + max_distance)
        )
        candidate_idx = np.fromiter(candidate_idx, dtype=np.int64)
        if candidate_idx.size == 0:
            continue

        dx = street_xy[candidate_idx, 0] - ex
        dy = street_xy[candidate_idx, 1] - ey
        dist_sq = dx * dx + dy * dy
        within = dist_sq <= max_distance_sq
        if not within.any():
            continue  # no street location in range

        candidate_idx = candidate_idx[within]
        # Check the nearest candidates first.
        order = np.argsort(dist_sq[within])
        candidate_idx = candidate_idx[order]

        # Take the nearest candidate with a free charging point over the whole event window.
        winner_idx = None
        for cand_idx in candidate_idx:
            loc_id = street_ids_arr[cand_idx]
            if occupancy_mask[loc_id][start:end].max() < street_points_arr[cand_idx]:
                winner_idx = cand_idx
                break

        if winner_idx is not None:
            new_location_id = street_ids_arr[winner_idx]

            # Only collect the reassignment here; it is written after the loop.
            reassigned_idx.append(row.Index)
            reassigned_loc_id.append(new_location_id)
            reassigned_geom.append(street_geoms[winner_idx])

            # Update the occupancy: release the occupied steps at the original home_street location.
            occupancy_mask[old_location_id][start:end] -= 1

            # Occupy the steps at the new location.
            occupancy_mask[new_location_id][start:end] += 1

    return reassigned_idx, reassigned_loc_id, reassigned_geom


def _resize_locations(charging_locations: gpd.GeoDataFrame, located_charging_events: gpd.GeoDataFrame,
                      occupancy_mask: dict) -> gpd.GeoDataFrame:
    """Set charging_points to the peak occupancy and recompute the installed power of every location."""
    # Peak simultaneous occupancy per location, aligned to charging_locations via a lookup Series (avoids a
    # boolean-mask scan per location).
    max_concurrent_demand = pd.Series(
        {loc_id: int(mask.max()) for loc_id, mask in occupancy_mask.items()}
    )
    charging_locations = charging_locations.set_index("location_id", drop=False)
    demand_aligned = max_concurrent_demand.reindex(charging_locations.index)
    increase_mask = demand_aligned > charging_locations["charging_points"]
    decrease_mask = demand_aligned < charging_locations["charging_points"]

    charging_locations.loc[increase_mask, "charging_points"] = demand_aligned[increase_mask].astype(int)
    charging_locations.loc[decrease_mask, "charging_points"] = demand_aligned[decrease_mask].astype(int)
    charging_locations = charging_locations.reset_index(drop=True)

    # Installed power: events were moved between locations above, so the power
    # computed in distribute_charging_events() no longer matches. Recompute it as
    # the peak simultaneous nominal power of the events now sitting at each
    # location (same definition as installed_capacity_from_peak), never below the
    # installed power the location was seeded with (column seed_installed_kw,
    # set in use_case.public(); absent = no seed).
    row_of_location = pd.Index(charging_locations["location_id"]).get_indexer(located_charging_events["location_id"])
    assigned = np.where(row_of_location >= 0, row_of_location, np.nan).astype(np.float64)
    ev_start = located_charging_events["event_start"].to_numpy()
    peak_power = peak_power_per_location(
        assigned, ev_start, ev_start + located_charging_events["event_time"].to_numpy(),
        located_charging_events["station_charging_capacity"].to_numpy(), len(charging_locations))
    seed_installed = (charging_locations["seed_installed_kw"].fillna(0).to_numpy(dtype=np.float64)
                      if "seed_installed_kw" in charging_locations.columns else np.zeros(len(charging_locations)))
    points_now = charging_locations["charging_points"].to_numpy(dtype=np.float64)
    installed = np.maximum(peak_power, seed_installed)
    charging_locations["average_charging_capacity"] = np.rint(
        np.where(points_now > 0, installed / np.maximum(points_now, 1), 0.0)).astype(int)
    return charging_locations


def postprocess_public_demands(charging_locations: gpd.GeoDataFrame, located_charging_events: gpd.GeoDataFrame) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Move home_street events onto nearby street locations and resize all locations.

    Every event with mode "home_street" is reassigned to the nearest street location within 1000 m
    (CRS in metres) that still has a free charging point for the event's whole time window. A reassigned
    event gets the new location_id, mode "street" and the geometry of that location. Afterwards
    charging_points of every location is set to its maximum simultaneous occupancy, and
    average_charging_capacity is recomputed as installed power / charging points.

    Parameters
    ----------
    charging_locations : geopandas.GeoDataFrame
        Locations with columns location_id, mode, charging_points and geometry (points); optionally
        seed_installed_kw (kW installed before this year, see use_case.public()).
    located_charging_events : geopandas.GeoDataFrame
        Events with columns location_id, mode, geometry, event_start and event_time (time steps of
        15 min) and station_charging_capacity (kW). Modified in place: location_id, mode and geometry
        of reassigned events.

    Returns
    -------
    tuple of (geopandas.GeoDataFrame, geopandas.GeoDataFrame)
        The locations (RangeIndex, updated charging_points and average_charging_capacity in kW per
        point) and the events.
    """
    max_distance = 1000  # metres

    # Street locations and home_street events.
    street_locations = charging_locations[charging_locations["mode"] == "street"].copy().reset_index(drop=True)
    home_events = located_charging_events[located_charging_events["mode"] == "home_street"]

    # Highest time step, determines the length of the occupancy arrays.
    max_step = max(located_charging_events["event_start"].max(), (located_charging_events["event_start"]+located_charging_events["event_time"]).max())

    # Occupancy per location (location_id -> simultaneous events per time step).
    occupancy_mask = _occupancy_per_location(charging_locations, located_charging_events, max_step)

    reassigned_idx, reassigned_loc_id, reassigned_geom = _reassign_home_street_events(
        home_events, street_locations, occupancy_mask, max_distance)

    if reassigned_idx:
        located_charging_events.loc[reassigned_idx, "location_id"] = reassigned_loc_id
        located_charging_events.loc[reassigned_idx, "mode"] = "street"
        located_charging_events.loc[reassigned_idx, "geometry"] = reassigned_geom

    charging_locations = _resize_locations(charging_locations, located_charging_events, occupancy_mask)

    return charging_locations, located_charging_events


def park_time_limitation(charging_events: pd.DataFrame, data_dict: dict, charging_use_case: str) -> pd.DataFrame:
    """Shorten the parking (charging) time of events of one use case that fall into a daytime limit window.

    Within the daily window [charging_time_limit_start, charging_time_limit_end) the part of a stay that
    lies inside the window is limited to max(time needed at station power, charging_time_limit_duration).
    Parts outside the window count in full, and an event that starts within the last
    charging_time_limit_duration hours of the window is not shortened. The result never exceeds the
    original duration.

    Parameters
    ----------
    charging_events : pandas.DataFrame
        Events with charging_use_case, event_start, event_time (time steps of 15 min), energy (kWh) and
        station_charging_capacity (kW). Modified in place: event_time of the selected events is
        overwritten, and the helper columns original_event_time and was_limited are added.
    data_dict : dict
        Config with charging_time_limit_duration, charging_time_limit_start and charging_time_limit_end
        (hours / hours of day, e.g. 4, 9, 21).
    charging_use_case : str
        Only events with this charging_use_case are shortened (e.g. "street").

    Returns
    -------
    pandas.DataFrame
        The events with the shortened event_time and a boolean column was_limited (True where the
        duration was reduced); original_event_time is dropped again.
    """

    df = charging_events
    # The config values are hours and hours of day, but event times run in 15-minute steps (96 per day), so
    # convert hours to steps first.
    steps_per_day = 96  # 24 h in 15-minute steps
    steps_per_hour = steps_per_day // 24  # 4
    limit_steps = data_dict["charging_time_limit_duration"] * steps_per_hour # 4 h -> 16 steps
    window_start = data_dict["charging_time_limit_start"] * steps_per_hour # 09:00 -> step 36
    window_end = data_dict["charging_time_limit_end"] * steps_per_hour # 21:00 -> step 84

    def limit_event(start, duration, charge_steps):
        """Return the limited duration (time steps) of one event.

        start : first time step, duration : original duration (steps), charge_steps : steps needed at station power.
        """
        end = start + duration

        cursor = start
        limited_duration = 0

        while cursor < end:
            day_start = (cursor // steps_per_day) * steps_per_day
            day_window_start = day_start + window_start
            day_window_end = day_start + window_end

            part_end = min(end, day_start + steps_per_day)
            part_duration = part_end - cursor

            if cursor >= day_window_end or part_end <= day_window_start:
                limited_duration += part_duration
                cursor += part_duration
                continue

            overlap_start = max(cursor, day_window_start)
            overlap_end = min(part_end, day_window_end)
            overlap = max(0, overlap_end - overlap_start)

            # Exception: an event starting within the last limit window before the window end is kept.
            if cursor >= day_window_end - limit_steps:
                limited_duration += part_duration
                cursor += part_duration
                continue

            max_charge_time = charge_steps if charge_steps > limit_steps else limit_steps
            limited_overlap = min(overlap, max_charge_time)

            before_window = max(0, day_window_start - cursor)
            limited_duration += before_window + limited_overlap

            cursor = day_window_end

        return int(min(limited_duration, duration))

    # Keep the original duration to flag shortened events.
    df['original_event_time'] = df['event_time']

    # Assign with .loc[mask, col] in one step: chained assignment does not update the original under copy-on-
    # write, and .apply(axis=1) builds a Series per row (slow for hundreds of thousands of events).
    # limit_event therefore works on plain numpy arrays.
    mask = charging_events["charging_use_case"] == charging_use_case
    if mask.any():
        starts = df.loc[mask, "event_start"].to_numpy()
        durations = df.loc[mask, "event_time"].to_numpy()
        charge_steps_arr = df.loc[mask, "energy"].to_numpy() / df.loc[mask, "station_charging_capacity"].to_numpy() * steps_per_hour
        limited = np.fromiter(
            (limit_event(s, d, charge) for s, d, charge in zip(starts, durations, charge_steps_arr)),
            dtype=np.int64, count=len(starts),
        )
        df.loc[mask, "event_time"] = limited

    df['was_limited'] = df['event_time'] < df['original_event_time']

    return df.drop(columns=['original_event_time'])


def check_event_loss(uc_id: str, n_before: int, n_after: int, uc_dict: dict) -> None:
    """Warn, and leave a marker file, if merging events with their assigned locations dropped events.

    distribute_charging_events() assigns NaN to events when a Gemeinde has no candidate location for the
    use case, and the inner merge in use_case.py then drops them silently, so the charged energy vanishes
    from the output. The marker file WARNING_event_loss_<use_case>.txt in the Gemeinde's result dir is
    picked up by _verify_year_output.py.

    Parameters
    ----------
    uc_id : str
        Use case name, used in the message and the marker file name.
    n_before, n_after : int
        Number of events before and after the merge.
    uc_dict : dict
        Use case configuration; its "result_dir" (optional) is where the marker file is written.
    """
    if n_after == n_before:
        return
    lost = n_before - n_after
    msg = (f"WARNING: use case '{uc_id}': {lost:,} of {n_before:,} charging events were not placed "
           f"(no location assigned) and are missing from the output")
    utility.safe_print(msg)
    try:
        result_dir = uc_dict.get("result_dir")
        if result_dir is not None:
            marker = pathlib.Path(result_dir) / f"WARNING_event_loss_{uc_id}.txt"
            marker.write_text(f"{msg}\nbefore={n_before}\nafter={n_after}\n", encoding="utf-8")
    except OSError:
        pass


def get_id(use_case_id: str, location_id: pd.Series) -> np.ndarray:
    """Build integer location ids by prefixing each location id with a one-digit use case code.

    Parameters
    ----------
    use_case_id : str
        Use case name, a key of the internal use_case_map (e.g. "home_detached", "work", "hpc_highway").
    location_id : pandas.Series
        Numeric location ids (floats are cast to int).

    Returns
    -------
    numpy.ndarray
        Integer ids, e.g. use case "work" (3) and location 17 give 317.
    """

    # TODO: eliminate float in ids

    use_case_map = {
        "home_detached": "1",
        "home_apartment": "2",
        "work": "3",
        "hpc": "4",
        "retail": "5",
        "public": "6",
        "depot": "7",
        "hpc_urban": "4",
        "hpc_highway": "8",
    }

    location_id = location_id.astype(int)
    uc_id = use_case_map.get(use_case_id)

    # Vectorised string concatenation and one bulk astype(int) instead of a per-row int(uc_id + x): this runs
    # once per event, potentially millions of rows for a megacity.
    ids = (uc_id + location_id.astype(str)).astype(int)

    return ids.values.astype(int)


def peak_power_per_location(assigned: np.ndarray, starts: np.ndarray, ends: np.ndarray, capacities: np.ndarray, n_locations: int) -> np.ndarray:
    """Return the peak over time of the summed nominal charging power of simultaneous events per location.

    Events occupy half-open windows [start, end). One sweep over the sorted start/end times of all placed
    events, independent of the order in which the events were assigned.

    Parameters
    ----------
    assigned : numpy.ndarray
        Float array with the location index per event (NaN = event not placed).
    starts, ends : array-like
        Start and end time step (15 min) per event.
    capacities : array-like
        Nominal charging power per event, kW.
    n_locations : int
        Number of locations (length of the result).

    Returns
    -------
    numpy.ndarray
        Float array of length n_locations, peak power in kW (0 for locations without events).
    """
    placed = ~np.isnan(assigned)
    out = np.zeros(n_locations, dtype=np.float64)
    if not placed.any():
        return out
    loc = assigned[placed].astype(np.int64)
    start = np.asarray(starts)[placed].astype(np.int64)
    end = np.maximum(np.asarray(ends)[placed].astype(np.int64), start + 1)
    power = np.asarray(capacities)[placed].astype(np.float64)
    width = (int(end.max()) + 1) * 2
    # At equal time a window that ends sorts before one that starts (half-open windows).
    keys = np.concatenate([loc * width + start * 2 + 1, loc * width + end * 2])
    delta = np.concatenate([power, -power])
    order = np.argsort(keys, kind="stable")
    keys = keys[order]
    running = np.cumsum(delta[order])  # returns to 0 after the last event of every location
    seg = keys // width
    first = np.concatenate([[0], np.flatnonzero(np.diff(seg)) + 1])
    out[seg[first]] = np.maximum.reduceat(running, first)
    return out


def installed_capacity_from_peak(charging_points: np.ndarray, seed_points: np.ndarray, seed_capacity: np.ndarray, peak_power: np.ndarray) -> np.ndarray:
    """Return the mean power per charging point such that charging_points * mean equals the installed power.

    Installed power is the peak simultaneous nominal power of the location's events, but never less than
    the power it was seeded with (real BNetzA / previous-year capacity, seed_points * seed_capacity). This
    rule does not depend on the order of the events, unlike a running mean with a "bump to the maximum"
    rule.

    Parameters
    ----------
    charging_points : numpy.ndarray
        Final number of charging points per location.
    seed_points : numpy.ndarray
        Charging points each location was seeded with.
    seed_capacity : numpy.ndarray
        Mean power per seeded point, kW.
    peak_power : numpy.ndarray
        Peak simultaneous nominal power of the placed events per location, kW
        (see peak_power_per_location).

    Returns
    -------
    numpy.ndarray
        Mean power per charging point in kW (0 where a location has no points).
    """
    installed = np.maximum(seed_points * seed_capacity, peak_power)
    return np.where(charging_points > 0, installed / np.maximum(charging_points, 1), 0.0)

def _empty_candidates_result(locations: gpd.GeoDataFrame, events: pd.DataFrame, location_id_start: int):
    """Return the result of a placement run without any candidate location.

    ``locations`` get empty ``charging_points`` / ``average_charging_capacity`` columns, ``events`` a
    ``assigned_location`` column that is NaN everywhere (nothing can be placed).
    """
    locations = locations.reset_index().copy()
    locations["charging_points"] = pd.array([], dtype="int64")
    locations["average_charging_capacity"] = pd.array([], dtype="int64")
    locations.index = locations.index + location_id_start
    events = events.copy()
    events["assigned_location"] = np.full(len(events), np.nan)
    return locations, events


def _draw_probabilities(locations: gpd.GeoDataFrame, weight_column: str) -> np.ndarray:
    """Return the draw probability of every candidate, proportional to ``weight_column``.

    NaN counts as zero weight (never drawn); if all weights are zero, every candidate is equally likely.
    ``astype(float64)`` guards against object dtype after a ``pd.concat`` with an empty frame.
    """
    weights = locations[weight_column].fillna(0).to_numpy().astype(np.float64)
    weights_sum = weights.sum()
    if weights_sum > 0:
        return weights / weights_sum
    return np.full(len(locations), 1.0 / len(locations))


def _seed_arrays(locations: gpd.GeoDataFrame, existing_points_column: str | None, existing_capacity_column: str | None):
    """Return the seeded ``(charging_points, average_charging_capacity)`` arrays of the candidates.

    They come from the given columns (real infrastructure or the previous scenario year, see
    location_registry.py) and are zero where a column is missing.
    """
    n_locations = len(locations)
    if existing_points_column and existing_points_column in locations.columns:
        charging_points = locations[existing_points_column].fillna(0).to_numpy().astype(np.int64)
    else:
        charging_points = np.zeros(n_locations, dtype=np.int64)
    if existing_capacity_column and existing_capacity_column in locations.columns:
        average_charging_capacity = locations[existing_capacity_column].fillna(0).to_numpy().astype(np.float64)
    else:
        average_charging_capacity = np.zeros(n_locations, dtype=np.float64)
    return charging_points, average_charging_capacity


def _weighted_choice(rng: np.random.Generator, candidates: np.ndarray, weights: np.ndarray):
    """Draw one of ``candidates`` with probability proportional to ``weights`` (uniform if they sum to 0)."""
    weight_sum = weights.sum()
    if weight_sum > 0:
        return rng.choice(candidates, p=weights / weight_sum)
    return rng.choice(candidates)


class _Progress:
    """Console progress of a per-vehicle placement run; prints at most about eight lines per call.

    Console writes across a nationwide run are a measurable cost, hence the coarse step.
    """

    def __init__(self, n_groups: int, label: str) -> None:
        self.n_groups = n_groups
        self.label = label
        self.step = max(1, n_groups // 8)

    def update(self, g_idx: int) -> None:
        """Report vehicle group ``g_idx`` (0-based) if it is on the step grid or the last one."""
        if g_idx % self.step == 0 or g_idx == self.n_groups - 1:
            percent = (g_idx + 1) / self.n_groups * 100
            utility.safe_print(
                f"\r--- {self.label}: {g_idx + 1}/{self.n_groups} vehicles ({percent:.1f}%) ---",
                end="", flush=True)

    def finish(self) -> None:
        """End the progress line."""
        if self.n_groups:
            utility.safe_print("")


class _CappedDraw:
    """Draw a location by weight among those that have not yet reached a point limit.

    The restricted distribution is rebuilt lazily, only after a location became full. If every location
    is at the limit, the unrestricted draw is used and counted in ``n_fallbacks``.
    """

    def __init__(self, probabilities: np.ndarray, charging_points: np.ndarray, limit: int) -> None:
        self.probabilities = probabilities
        self.limit = limit
        self.has_room = charging_points < limit
        self.n_fallbacks = 0
        self._dirty = True
        self._capped_probs = None

    def draw(self, rng: np.random.Generator):
        """Return the index of a drawn location."""
        n_locations = len(self.probabilities)
        if self._dirty:
            pool_weights = self.probabilities * self.has_room
            pool_sum = pool_weights.sum()
            if pool_sum > 0:
                self._capped_probs = pool_weights / pool_sum
            elif self.has_room.any():
                self._capped_probs = self.has_room / self.has_room.sum()
            else:
                self._capped_probs = None
            self._dirty = False
        if self._capped_probs is not None:
            return rng.choice(n_locations, p=self._capped_probs)
        # every location is at the limit: rather than leaving the vehicle unplaced
        self.n_fallbacks += 1
        return rng.choice(n_locations, p=self.probabilities)

    def points_added(self, location: int, charging_points: np.ndarray) -> None:
        """Mark ``location`` as full if it has reached the limit after gaining points."""
        if self.has_room[location] and charging_points[location] >= self.limit:
            self.has_room[location] = False
            self._dirty = True


def _pick_existing_location(rng, existing_idx, existing_weight, existing_availability, charging_points, start, end):
    """Phase 1 of the per-event placement: a seeded location that is free during ``[start, end)``.

    Drawn weighted by installed point count; None if there are no seeded locations or all are busy.
    """
    if not existing_idx.size:
        return None
    in_use_existing = existing_availability[:, start:end].max(axis=1)
    free_existing_mask = in_use_existing < charging_points[existing_idx]
    if not free_existing_mask.any():
        return None
    return _weighted_choice(rng, existing_idx[free_existing_mask], existing_weight[free_existing_mask])


def _pick_reused_location(rng, opened_list, opened_availability, charging_points, probabilities,
                          max_reuse_search, start, end):
    """Phase 2 of the per-event placement: an already opened location that is free during ``[start, end)``.

    Examines a random subsample (at most ``max_reuse_search``) of the opened locations, sampling POSITIONS
    into ``opened_list`` / ``opened_availability`` (same row order) so that one vectorised gather replaces
    per-candidate dict lookups, which were slower than the memmap read. The pick is weighted by
    ``probabilities`` instead of "first free wins": with pre-seeded locations that all start open, "first
    free wins" piles the demand on the first few rows and leaves the rest of the existing infrastructure
    unused. Returns None if no examined location is free.
    """
    if not opened_list:
        return None
    opened_arr = np.asarray(opened_list)
    n_opened = len(opened_arr)
    if n_opened > max_reuse_search:
        positions = rng.choice(n_opened, size=max_reuse_search, replace=False)
    else:
        positions = np.arange(n_opened)
    search_idx = opened_arr[positions]
    in_use = opened_availability[positions, start:end].max(axis=1)
    free_mask = in_use < charging_points[search_idx]
    if not free_mask.any():
        return None
    free_idx = search_idx[free_mask]
    return _weighted_choice(rng, free_idx, probabilities[free_idx])


def _pick_existing_for_vehicle(rng, windows, existing_idx, existing_weight, existing_availability,
                               charging_points, max_search):
    """Phase 1 of the per-vehicle placement: a seeded location with a free point in EVERY window.

    Vectorised over a random subsample (``max_search``) of ``existing_idx`` drawn fresh per vehicle: a fixed
    cap would hide every other existing location for the rest of the run. One numpy check per time window
    of the vehicle; the pick among the fitting locations is weighted by seeded points. None if none fits.
    """
    if not existing_idx.size:
        return None
    if existing_idx.size > max_search:
        search_positions = rng.choice(existing_idx.size, size=max_search, replace=False)
    else:
        search_positions = np.arange(existing_idx.size)
    # Combining all windows of a vehicle into one fancy-index call is slower (large temporary array)
    # than this per-window loop.
    fits_mask = np.ones(search_positions.size, dtype=bool)
    for s, e in windows:
        if e > s:
            # Slice the contiguous mirror at the sampled positions: no scattered gather, and the cost
            # does not depend on the size of existing_idx.
            in_use = existing_availability[search_positions, s:e].max(axis=1)
            fits_mask &= in_use < charging_points[existing_idx[search_positions]]
    if not fits_mask.any():
        return None
    fit_positions = search_positions[fits_mask]
    return _weighted_choice(rng, existing_idx[fit_positions], existing_weight[fit_positions])


def _pick_reused_for_vehicle(windows, opened_list, availability, charging_points, max_reuse_candidates):
    """Phase 2 of the per-vehicle placement: one of the most recently opened locations that fits all windows.

    Only the last ``max_reuse_candidates`` opened locations are examined; the first fit in their own order
    wins. None if there is no fit.
    """
    tail = opened_list[-max_reuse_candidates:] if len(opened_list) > max_reuse_candidates else opened_list
    search_pool = np.asarray(tail, dtype=np.int64)
    if not search_pool.size:
        return None
    # Per-window loop for the same reason as in _pick_existing_for_vehicle.
    fits_mask = np.ones(search_pool.size, dtype=bool)
    for s, e in windows:
        if e > s:
            in_use = availability[search_pool, s:e].max(axis=1)
            fits_mask &= in_use < charging_points[search_pool]
    first_fit = np.flatnonzero(fits_mask)
    if first_fit.size:
        return search_pool[first_fit[0]]
    return None


def distribute_charging_events(
    locations: gpd.GeoDataFrame,
    events: pd.DataFrame,
    weight_column: str,
    simulation_steps: int,
    fill_existing_first: bool = True,
    rng: np.random.Generator | None = None,
    fill_existing_only: bool = False,
    availability_mask: np.ndarray | None = None,
    flexibility_multi_use: int = 0,
    return_mask: bool = False,
    seed: int = 1,
    location_id_start: int = 0,
    existing_points_column: str | None = None,
    existing_capacity_column: str | None = None,
    max_reuse_search: int = 5_000,
) -> tuple:
    """Assign every event to a candidate location, opening charging points where needed.

    Per event the algorithm tries, in this order:

    1. Phase 1 - existing infrastructure: locations seeded with charging points (existing_points_column),
       if one is free for the event's whole window; drawn weighted by installed point count.
    2. Phase 2 - reuse (only if fill_existing_first): a random subsample (at most max_reuse_search) of the
       already opened locations (charging_points > 0) with a free point; drawn weighted by weight_column.
    3. Phase 3 - open a new point: a location is drawn by weight_column and gains one charging point.

    A location is free if its occupancy during the window is below its number of charging points. The
    installed power per location is finally derived from the peak simultaneous nominal power of its events
    (see installed_capacity_from_peak), never below the seeded power.

    Parameters
    ----------
    locations : geopandas.GeoDataFrame
        Candidate locations; the index is moved into a column (reset_index) and re-created as
        0..n-1 + location_id_start.
    events : pandas.DataFrame
        Charging events with event_start, event_time (time steps of 15 min) and
        station_charging_capacity (kW).
    weight_column : str
        Column of `locations` with the draw weight of a candidate. NaN counts as 0; if all weights are
        0, candidates are drawn uniformly.
    simulation_steps : int
        Length of the time axis (15-minute steps) of the availability matrix.
    fill_existing_first : bool, default True
        Enable Phase 2 (reuse of opened locations before opening a new one).
    rng : numpy.random.Generator
        Random generator (required).
    fill_existing_only : bool, default False
        Delegate to distribute_charging_events_fill_existing_only (no new charging points).
    availability_mask : numpy.ndarray, optional
        Occupancy matrix; only used with fill_existing_only.
    flexibility_multi_use : int, default 0
        Maximum shift in time steps; only used with fill_existing_only.
    return_mask : bool, default False
        Also return the availability matrix.
    seed : int
        Unused (the passed `rng` is used).
    location_id_start : int, default 0
        Offset added to the location index and to assigned_location.
    existing_points_column, existing_capacity_column : str, optional
        Columns of `locations` with already existing charging points and their mean power (kW), e.g.
        from the BNetzA register or the previous scenario year. They seed the locations instead of
        starting at 0.
    max_reuse_search : int, default 5000
        Upper limit on the opened locations examined by Phase 2 per event. A random subsample keeps
        every opened location with a chance of being found free, while bounding the per-event cost
        (the opened set can grow to many thousands, especially when seeded with prior-year sites).

    Returns
    -------
    locations : geopandas.GeoDataFrame
        Locations with the added columns charging_points (int) and average_charging_capacity (kW per
        point, rounded to int).
    events : pandas.DataFrame
        Copy of the events with assigned_location (float: location index + location_id_start; NaN if no
        candidate exists).
    availability : numpy.ndarray
        Only if return_mask: occupancy matrix (n_locations, simulation_steps), dtype uint16 (memmap if a
        scratch dir is configured).

    Notes
    -----
    - uint16 is needed for the occupancy counter: at 2037/2045 fleet sizes a single site can require more
      than 255 simultaneous points.
    - Without candidate locations the events are returned unplaced (NaN).
    """

    if fill_existing_only:
        return distribute_charging_events_fill_existing_only(
            locations, events, weight_column, simulation_steps, flexibility_multi_use, rng, availability_mask,
            location_id_start=location_id_start
        )

    n_locations = len(locations)
    n_events = len(events)

    if n_locations == 0:
        # No candidate at all (e.g. the use case's area/weight filter removed every candidate): nothing can be
        # assigned, and rng.choice(0, ...) would raise.
        locations, events = _empty_candidates_result(locations, events, location_id_start)
        if return_mask:
            return locations, events, np.zeros((0, simulation_steps), dtype=np.uint8)
        return locations, events

    probabilities = _draw_probabilities(locations, weight_column)

    locations = locations.reset_index().copy()

    assigned_locations = np.full(n_events, np.nan)

    # Availability matrix (rows = locations, columns = time steps) holding the number of simultaneous events.
    # uint16: a single site can need more than 255 simultaneous points at 2037/2045 fleet sizes, and a uint8
    # counter would wrap at 256, making `in_use < required` stay true forever (no more points opened, load far
    # above installed power). The matrix dominates memory for large candidate pools.
    availability = _new_availability_array(n_locations, simulation_steps, np.uint16)

    # Plain numpy arrays instead of DataFrame lookups in the hot loop. The reuse search only considers opened
    # locations (charging_points > 0): locations with 0 points can never satisfy in_use < required, so
    # restricting the search is exact.
    charging_points, average_charging_capacity = _seed_arrays(
        locations, existing_points_column, existing_capacity_column)

    # Existing infrastructure (e.g. BNetzA register) gets a first-priority pass (Phase 1), weighted by its
    # installed point count rather than by weight_column (which is meant for new candidates). Captured before
    # the loop so that the weighting stays fixed even if a location later gains simulated points.
    seed_points = charging_points.copy()          # installed capacity this location was seeded with
    seed_capacity = average_charging_capacity.copy()
    existing_idx = np.nonzero(charging_points)[0]
    existing_weight = charging_points[existing_idx].astype(np.float64)
    # Compact contiguous RAM mirror of existing_idx's rows of `availability`: avoids a scattered gather out of
    # the large (possibly memmap) matrix in Phase 1 for every event.
    existing_availability = availability[existing_idx, :].copy()
    existing_pos = {int(loc): i for i, loc in enumerate(existing_idx)}

    event_start_arr = events["event_start"].to_numpy()
    event_time_arr = events["event_time"].to_numpy()
    capacity_arr = events["station_charging_capacity"].to_numpy()

    # Opened locations (charging_points > 0), tracked incrementally instead of np.nonzero() per event. Seeded
    # with the already opened (existing) locations.
    opened_list = list(np.nonzero(charging_points)[0])

    # Compact, growable RAM mirror of the opened locations' rows of `availability` (row i belongs to
    # opened_list[i], see opened_pos). Avoids scattered memmap reads in Phase 2 on every event. Grown by
    # doubling rather than pre-allocated for all n_locations (memory); a newly opened location's row starts at
    # zero because it has never been booked.
    opened_pos = {}
    opened_capacity = max(len(opened_list) * 2, 64)
    opened_availability = np.zeros((opened_capacity, simulation_steps), dtype=availability.dtype)
    for _loc in opened_list:
        _loc = int(_loc)
        opened_pos[_loc] = len(opened_pos)
        opened_availability[opened_pos[_loc]] = availability[_loc]

    for idx in range(n_events):
        start = event_start_arr[idx]
        end = start + event_time_arr[idx]
        capacity = capacity_arr[idx]

        # Phase 1: existing infrastructure first, weighted by installed point count. Phase 2/3 are only
        # reached if every existing site is full during this event's window.
        assigned = _pick_existing_location(
            rng, existing_idx, existing_weight, existing_availability, charging_points, start, end)

        if assigned is None and fill_existing_first:
            assigned = _pick_reused_location(
                rng, opened_list, opened_availability, charging_points, probabilities, max_reuse_search, start, end)

        # Phase 3: open a new charging point at a location drawn by weight_column.
        if assigned is None:
            assigned = rng.choice(n_locations, p=probabilities)
            was_unopened = charging_points[assigned] == 0
            # Increase number of charging points
            prev_count = charging_points[assigned]
            prev_avg = average_charging_capacity[assigned]
            new_avg = (prev_avg * prev_count + capacity) / (prev_count + 1)
            charging_points[assigned] += 1
            average_charging_capacity[assigned] = new_avg
            if was_unopened:
                opened_list.append(assigned)
                if len(opened_pos) >= opened_availability.shape[0]:
                    grown = np.zeros((opened_availability.shape[0] * 2, simulation_steps), dtype=opened_availability.dtype)
                    grown[:opened_availability.shape[0]] = opened_availability
                    opened_availability = grown
                opened_pos[int(assigned)] = len(opened_pos)

        # Reusing a point (Phase 1/2) does not touch average_charging_capacity. Raise the recorded rating to
        # this event's power (a seeded site can have a very low rating) but never lower it, since other events
        # at the location may need the full rating.
        if capacity > average_charging_capacity[assigned]:
            average_charging_capacity[assigned] = capacity

        availability[assigned, start:end] += 1
        pos = existing_pos.get(int(assigned))
        if pos is not None:
            # Keep the compact mirror (see above) in sync whenever the
            # chosen location happens to be one of existing_idx's own.
            existing_availability[pos, start:end] += 1
        # Same for opened_availability - assigned is always in opened_pos by
        # this point (either seeded at loop start, or just added above).
        opened_availability[opened_pos[int(assigned)], start:end] += 1
        assigned_locations[idx] = assigned

    # Installed power = peak simultaneous nominal power of the placed events (see
    # installed_capacity_from_peak); the running mean in the loop is not used for the result.
    peak_power = peak_power_per_location(assigned_locations, event_start_arr,
                                         event_start_arr + event_time_arr, capacity_arr, n_locations)
    average_charging_capacity = installed_capacity_from_peak(charging_points, seed_points, seed_capacity, peak_power)
    locations["charging_points"] = charging_points
    locations["average_charging_capacity"] = np.rint(average_charging_capacity).astype(int)  # rounded to int

    events = events.copy()
    events["assigned_location"] = assigned_locations + location_id_start

    locations.index = locations.index + location_id_start

    if return_mask:
        return locations, events, availability
    return locations, events


def distribute_charging_events_per_vehicle(
    locations: gpd.GeoDataFrame,
    events: pd.DataFrame,
    weight_column: str,
    simulation_steps: int,
    vehicle_column: str,
    rng: np.random.Generator | None = None,
    return_mask: bool = False,
    location_id_start: int = 0,
    max_reuse_candidates: int = 20_000,
    max_existing_search: int = 10_000,
    existing_points_column: str | None = None,
    existing_capacity_column: str | None = None,
    label: str | None = None,
    max_points_per_location: int | None = None,
) -> tuple:
    """Assign one location per vehicle: all events of a vehicle share the same location.

    Same idea as distribute_charging_events (fill_existing_first=True), but the location is chosen once per
    distinct value of `vehicle_column`. A real vehicle charges at the same home / work location every time;
    choosing per event would scatter one car's charging over many buildings. Use it for home and work;
    retail, public, hpc and depot are different visits each time and use distribute_charging_events.

    Per vehicle the algorithm tries, in this order:

    1. Phase 1 - existing infrastructure (seeded locations): a random subsample of existing_idx; a location
       fits if it has a free point in EVERY time window of the vehicle. Drawn weighted by seeded points.
    2. Phase 2 - reuse: the most recently opened max_reuse_candidates locations; the first that fits wins.
    3. Phase 3 - open points: a location is drawn by weight_column and gets as many additional points as
       are needed to cover the worst overlap of the vehicle's windows (usually 1).

    Parameters
    ----------
    locations : geopandas.GeoDataFrame
        Candidate locations (index moved into a column, then re-created as 0..n-1 + location_id_start).
    events : pandas.DataFrame
        Events with event_start, event_time (time steps of 15 min), station_charging_capacity (kW) and
        `vehicle_column`. Zero-length events count as one step.
    weight_column : str
        Column of `locations` with the draw weight. NaN counts as 0; if all weights are 0, uniform.
    simulation_steps : int
        Length of the time axis (15-minute steps) of the availability matrix.
    vehicle_column : str
        Column identifying the vehicle; one location is chosen per distinct value.
    rng : numpy.random.Generator
        Random generator (required).
    return_mask : bool, default False
        Also return the availability matrix.
    location_id_start : int, default 0
        Offset added to the location index and to assigned_location.
    max_reuse_candidates : int, default 20000
        Phase 2 only checks this many most recently opened locations. The opened list grows during the run
        (up to the number of vehicles for home charging, where most vehicles need their own point), so
        without a cap the total work would be quadratic in the number of vehicles.
    max_existing_search : int, default 10000
        Upper limit of the Phase 1 search width (random subsample of existing_idx, drawn per vehicle; a
        fixed truncation would hide the other existing locations for the whole run). The effective width
        is min(max_existing_search, max(500, 27000 * 10000 // n_vehicles)), so that the total Phase 1
        cost per Gemeinde stays roughly constant for large cities.
    existing_points_column, existing_capacity_column : str, optional
        Columns of `locations` with already existing charging points and their mean power (kW), e.g. real
        infrastructure or the previous scenario year (see location_registry.py).
    label : str, optional
        Name used in progress and warning messages.
    max_points_per_location : int, optional
        If set, no points are OPENED at a location that already has this many; the Phase 3 draw then only
        picks locations below the limit. Reusing free capacity (Phase 1/2) is unaffected, and a vehicle
        with several overlapping booked windows may push a location slightly past the limit (clipping
        would break "concurrent vehicles <= charging_points"). If every location is at the limit, the
        uncapped draw is used and the number of such vehicles is reported. Used for work(), whose
        area-based weights are very skewed.

    Returns
    -------
    locations : geopandas.GeoDataFrame
        Locations with charging_points (int) and average_charging_capacity (kW per point, int).
    events : pandas.DataFrame
        Copy of the events with assigned_location (float, NaN if there is no candidate).
    availability : numpy.ndarray
        Only if return_mask: occupancy matrix (n_locations, simulation_steps), dtype int16.
    """
    n_locations = len(locations)
    n_events = len(events)

    if n_locations == 0:
        locations, events = _empty_candidates_result(locations, events, location_id_start)
        if return_mask:
            return locations, events, np.zeros((0, simulation_steps), dtype=np.uint8)
        return locations, events

    probabilities = _draw_probabilities(locations, weight_column)
    locations = locations.reset_index().copy()

    # Seed from real existing infrastructure or the previous scenario year's output (see location_registry.py)
    # instead of starting empty.
    charging_points, average_charging_capacity = _seed_arrays(
        locations, existing_points_column, existing_capacity_column)
    availability = _new_availability_array(n_locations, simulation_steps, np.int16)
    assigned_locations = np.full(n_events, np.nan)

    # Existing locations get first priority, weighted by their installed point count rather than weight_column
    # (see distribute_charging_events()). Captured before any vehicle adds points.
    seed_points = charging_points.copy()          # installed capacity this location was seeded with
    seed_capacity = average_charging_capacity.copy()
    existing_idx = np.nonzero(charging_points)[0]
    existing_weight = charging_points[existing_idx].astype(np.float64)

    # Small contiguous copy of existing_idx's rows of `availability`: Phase 1 then needs a cheap slice per
    # vehicle instead of a scattered gather from the (possibly multi-GB) full matrix. Kept in sync wherever
    # availability is updated for one of these locations.
    existing_availability = availability[existing_idx, :].copy()
    existing_pos = {int(loc): i for i, loc in enumerate(existing_idx)}

    event_start_arr = events["event_start"].to_numpy()
    event_time_arr = events["event_time"].to_numpy()
    capacity_arr = events["station_charging_capacity"].to_numpy()

    # {vehicle_id: array of row positions}, in order of first appearance
    vehicle_groups = events.groupby(vehicle_column, sort=False).indices
    n_groups = len(vehicle_groups)
    progress = _Progress(n_groups, label or "distribute_charging_events_per_vehicle")

    # Phase 1 costs O(n_groups * search width * windows per vehicle). Scale the width down as the number of
    # vehicles grows so the total cost per Gemeinde stays roughly constant (budget: 27,000 vehicles x 10,000
    # candidates), with a floor of 500 candidates.
    PHASE1_BUDGET = 27_000 * 10_000
    effective_max_existing_search = min(max_existing_search, max(500, PHASE1_BUDGET // max(n_groups, 1)))

    # Locations with charging_points > 0 in the order they were opened. Tracked incrementally: np.nonzero()
    # per vehicle would be O(n_locations) each. Seeded with the existing locations so that Phase 2 can still
    # find them.
    opened_list = list(existing_idx)

    capped_draw = (_CappedDraw(probabilities, charging_points, max_points_per_location)
                   if max_points_per_location is not None else None)

    for g_idx, rows in enumerate(vehicle_groups.values()):
        starts = event_start_arr[rows]
        # at least one time step: a zero-length window would be skipped by every
        # check below (max_needed stays 0), leaving the event assigned to a
        # location that never gets a charging point and drops out of the output
        ends = starts + np.maximum(event_time_arr[rows], 1)
        windows = list(zip(starts, ends))

        assigned = _pick_existing_for_vehicle(
            rng, windows, existing_idx, existing_weight, existing_availability, charging_points,
            effective_max_existing_search)

        if assigned is None:
            assigned = _pick_reused_for_vehicle(windows, opened_list, availability, charging_points,
                                                max_reuse_candidates)

        # Phase 3: draw a location by weight (below the limit if capped) and add the points needed.
        if assigned is None:
            if capped_draw is not None:
                assigned = capped_draw.draw(rng)
            else:
                assigned = rng.choice(n_locations, p=probabilities)
            was_unopened = charging_points[assigned] == 0
            # Points missing to fit every window of this vehicle at the chosen location (usually 1; a fallback
            # pick may already be partly used by other vehicles).
            max_needed = 0
            for s, e in windows:
                if e <= s:
                    continue
                needed = int(availability[assigned, s:e].max()) - int(charging_points[assigned]) + 1
                max_needed = max(max_needed, needed)
            if max_needed > 0:
                prev_count = charging_points[assigned]
                prev_avg = average_charging_capacity[assigned]
                new_avg = (prev_avg * prev_count + capacity_arr[rows].mean() * max_needed) / (prev_count + max_needed)
                charging_points[assigned] += max_needed
                average_charging_capacity[assigned] = new_avg
                if capped_draw is not None:
                    capped_draw.points_added(assigned, charging_points)
            if was_unopened and charging_points[assigned] > 0:
                opened_list.append(assigned)

        # Reusing a point (Phase 1/2) leaves average_charging_capacity unchanged, so raise it to this
        # vehicle's peak event power (not the mean used in Phase 3); never lower it.
        needed_capacity = capacity_arr[rows].max()
        if needed_capacity > average_charging_capacity[assigned]:
            average_charging_capacity[assigned] = needed_capacity

        pos = existing_pos.get(int(assigned))
        for s, e in windows:
            if e > s:
                availability[assigned, s:e] += 1
                if pos is not None:
                    # Keep the compact mirror in sync when the chosen location is one of existing_idx's.
                    existing_availability[pos, s:e] += 1
        assigned_locations[rows] = assigned

        progress.update(g_idx)
    progress.finish()

    locations["charging_points"] = charging_points
    # Installed power = peak simultaneous nominal power of the placed events (see
    # installed_capacity_from_peak); the running mean in the loop is not used for the result.
    peak_power = peak_power_per_location(assigned_locations, event_start_arr,
                                         event_start_arr + np.maximum(event_time_arr, 1), capacity_arr, n_locations)
    average_charging_capacity = installed_capacity_from_peak(charging_points, seed_points, seed_capacity, peak_power)
    locations["average_charging_capacity"] = np.rint(average_charging_capacity).astype(int)  # rounded to int
    if capped_draw is not None and capped_draw.n_fallbacks:
        utility.safe_print(f"WARNING: {label or 'distribute_charging_events_per_vehicle'}: {capped_draw.n_fallbacks:,} vehicle(s) "
                           f"placed above max_points_per_location={max_points_per_location} (every location already at the limit)")

    events = events.copy()
    events["assigned_location"] = assigned_locations + location_id_start
    locations.index = locations.index + location_id_start

    if return_mask:
        return locations, events, availability
    return locations, events


def distribute_charging_events_household_capped(
    locations: gpd.GeoDataFrame,
    events: pd.DataFrame,
    weight_column: str,
    vehicle_column: str,
    household_column: str | None = None,
    rng: np.random.Generator | None = None,
    location_id_start: int = 0,
    existing_points_column: str | None = None,
    existing_capacity_column: str | None = None,
    label: str | None = None,
    max_points_per_address: int | None = None,
    return_overflow: bool = False,
) -> tuple:
    """Place home_detached vehicles on addresses without time-window checks, capped by household count.

    Unlike distribute_charging_events_per_vehicle there is no availability matrix. A detached-house
    address has 1-2 households and every EV gets its own wallbox, so there is no time sharing to model
    (that is needed for home_apartment only). Each vehicle draws one address weighted by weight_column,
    restricted to addresses that have not reached their own household count in this scenario year. If
    every address is full, the draw falls back to the uncapped weights (slightly over-assigning an
    address is better than leaving a vehicle unplaced).

    Phase 1 prefers addresses with a real, still unclaimed wallbox carried forward from an earlier
    scenario year (existing_points_column), weighted by the number of unclaimed wallboxes.

    Tier mode (max_points_per_address given): addresses are filled in tiers, first all up to 1 point,
    then up to 2, ... up to the limit. A vehicle for which no address is below the limit is not placed;
    its events are returned separately as overflow_events so that the caller can place them elsewhere
    (use_case.home(): on multi-family buildings). The installed power of an address is then the peak
    simultaneous nominal power of its events.

    Parameters
    ----------
    locations : geopandas.GeoDataFrame
        Candidate addresses (index moved into a column, then re-created as 0..n-1 + location_id_start).
    events : pandas.DataFrame
        Events with station_charging_capacity (kW), event_start, event_time (time steps of 15 min)
        and `vehicle_column`.
    weight_column : str
        Column of `locations` with the draw weight (NaN counts as 0).
    vehicle_column : str
        Column identifying the vehicle; one address is chosen per distinct value.
    household_column : str, optional
        Column with the household count per address (cap per address, at least 1; NaN = 1). None means a
        cap of one charging point per address.
    rng : numpy.random.Generator
        Random generator (required).
    location_id_start : int, default 0
        Offset added to the location index and to assigned_location.
    existing_points_column : str, optional
        Column with real, already installed wallboxes per address; only used to bias Phase 1, never
        counted into charging_points.
    existing_capacity_column : str, optional
        Unused.
    label : str, optional
        Name used in progress messages.
    max_points_per_address : int, optional
        Hard upper limit of charging points per address (tier mode); requires return_overflow=True.
    return_overflow : bool, default False
        Return the events of unplaced vehicles as a third value (required in tier mode).

    Returns
    -------
    locations : geopandas.GeoDataFrame
        Locations with charging_points (counting only this year's vehicles) and
        average_charging_capacity (kW per point, int).
    events : pandas.DataFrame
        Placed events with assigned_location (float; NaN only if there is no candidate and not in tier
        mode).
    overflow_events : pandas.DataFrame
        Only in tier mode: events of vehicles that found no address below the limit (without the
        assigned_location column).
    """
    n_locations = len(locations)
    n_events = len(events)
    tiered = max_points_per_address is not None
    assert not tiered or return_overflow, "max_points_per_address needs return_overflow=True"

    if n_locations == 0:
        locations, events = _empty_candidates_result(locations, events, location_id_start)
        if tiered:
            return locations, events.iloc[0:0], events.drop(columns="assigned_location")
        return locations, events

    weights = locations[weight_column].fillna(0).to_numpy().astype(np.float64)
    # Cap per address: at least 1, so that a candidate with an unknown or zero household count can still host
    # one vehicle. Without a household column (the published candidate files only carry a weight): one
    # charging point per address and year.
    household_cap = (np.ones(n_locations, dtype=np.int64) if household_column is None
                     else np.maximum(locations[household_column].fillna(1).to_numpy().astype(np.int64), 1))
    locations = locations.reset_index().copy()

    # existing_points: real wallboxes carried forward from an earlier scenario year. Used only to bias which
    # address this year's vehicles land on (Phase 1), never folded into charging_points/has_room: pre-seeding
    # charging_points at the cap would make a full address ineligible for every vehicle this year and cost
    # real addresses their place. charging_points thus starts at 0 and counts only this year's assignments, so
    # household_cap holds per scenario year.
    if existing_points_column and existing_points_column in locations.columns:
        existing_points = locations[existing_points_column].fillna(0).to_numpy().astype(np.int64)
    else:
        existing_points = np.zeros(n_locations, dtype=np.int64)
    average_charging_capacity = np.zeros(n_locations, dtype=np.float64)
    charging_points = np.zeros(n_locations, dtype=np.int64)

    capacity_arr = events["station_charging_capacity"].to_numpy()
    vehicle_groups = events.groupby(vehicle_column, sort=False).indices
    n_groups = len(vehicle_groups)
    progress = _Progress(n_groups, label or "distribute_charging_events_household_capped")

    assigned_locations = np.full(n_events, np.nan)
    if tiered:
        household_cap = np.ones(n_locations, dtype=np.int64)  # current tier: 1, then 2, ... max_points_per_address
        tier = 1
    has_room = charging_points < household_cap
    # Real existing wallboxes per address not yet claimed by one of this year's vehicles. Decremented in Phase
    # 1 so that a slot is not handed out twice and a full address stops being preferred.
    existing_unclaimed = existing_points.copy()
    existing_idx = np.nonzero(existing_points)[0]

    for g_idx, rows in enumerate(vehicle_groups.values()):
        assigned = None

        # Phase 1: prefer an address with a real, unclaimed existing wallbox and room, weighted by the number
        # of unclaimed wallboxes.
        if existing_idx.size:
            free_mask = (existing_unclaimed[existing_idx] > 0) & has_room[existing_idx]
            if free_mask.any():
                free_existing = existing_idx[free_mask]
                assigned = int(_weighted_choice(rng, free_existing, existing_unclaimed[free_existing].astype(np.float64)))

        if assigned is None and tiered and not has_room.any():
            # every address is at the current tier: open the next one, or - at the limit - hand the vehicle back
            while tier < max_points_per_address and not has_room.any():
                tier += 1
                household_cap[:] = tier
                has_room = charging_points < household_cap
            if not has_room.any():
                progress.update(g_idx)
                continue          # assigned_locations stays NaN -> overflow event, placed by the caller

        if assigned is None:
            if has_room.any():
                pool_weights = weights * has_room
                weight_sum = pool_weights.sum()
                probabilities = (pool_weights / weight_sum if weight_sum > 0
                                  else has_room.astype(np.float64) / has_room.sum())
            else:
                # Every candidate is at its household cap this year: ignore the cap for this vehicle rather
                # than leaving it unplaced.
                weight_sum = weights.sum()
                probabilities = weights / weight_sum if weight_sum > 0 else np.full(n_locations, 1.0 / n_locations)
            assigned = int(rng.choice(n_locations, p=probabilities))

        prev_count = charging_points[assigned]
        prev_avg = average_charging_capacity[assigned]
        average_charging_capacity[assigned] = (prev_avg * prev_count + capacity_arr[rows].mean()) / (prev_count + 1)
        charging_points[assigned] += 1
        if existing_unclaimed[assigned] > 0:
            existing_unclaimed[assigned] -= 1
        if charging_points[assigned] >= household_cap[assigned]:
            has_room[assigned] = False
        assigned_locations[rows] = assigned

        progress.update(g_idx)
    progress.finish()

    if tiered:
        # installed power = peak simultaneous nominal power of the events at the address (1-2 vehicles)
        ev_start = events["event_start"].to_numpy()
        peak_power = peak_power_per_location(assigned_locations, ev_start, ev_start + np.maximum(events["event_time"].to_numpy(), 1),
                                             capacity_arr, n_locations)
        average_charging_capacity = np.where(charging_points > 0, peak_power / np.maximum(charging_points, 1), 0.0)

    locations["charging_points"] = charging_points
    locations["average_charging_capacity"] = np.rint(average_charging_capacity).astype(int)  # rounded to int

    events = events.copy()
    events["assigned_location"] = assigned_locations + location_id_start
    locations.index = locations.index + location_id_start

    if tiered:
        overflow = np.isnan(assigned_locations)
        return locations, events[~overflow], events[overflow].drop(columns="assigned_location")
    return locations, events


def distribute_charging_events_fill_existing_only(
    locations: gpd.GeoDataFrame,
    events: pd.DataFrame,
    weight_column: str,
    simulation_steps: int,
    max_shift_steps: int = 0,
    rng: np.random.Generator | None = None,
    availability_mask: np.ndarray | None = None,
    location_id_start: int = 0
) -> tuple[gpd.GeoDataFrame, pd.DataFrame]:
    """Assign events to the first existing location with a free charging point; never opens new points.

    Events that find no free point are left unassigned (NaN). If max_shift_steps > 0, an event that does
    not fit is retried with its start shifted by up to max_shift_steps time steps; the duration shrinks by
    the shift but not below the time needed at station power, nor above the original duration.

    Parameters
    ----------
    locations : geopandas.GeoDataFrame
        Existing locations with a charging_points column (index moved into a column, then re-created as
        0..n-1 + location_id_start).
    events : pandas.DataFrame
        Events with a RangeIndex and event_start, event_time (time steps of 15 min), energy (kWh) and
        station_charging_capacity (kW). event_start and event_time of shifted events are modified in place.
    weight_column : str
        Only used to compute draw probabilities, which this variant does not use.
    simulation_steps : int
        Events ending after this time step are not assigned.
    max_shift_steps : int, default 0
        Maximum start shift in time steps.
    rng : numpy.random.Generator
        Unused.
    availability_mask : numpy.ndarray
        Current occupancy matrix (n_locations, time steps); copied, the caller's array is not changed.
    location_id_start : int, default 0
        Offset added to the location index and to assigned_location.

    Returns
    -------
    locations : geopandas.GeoDataFrame
        Locations with charging_points cast to int; index offset by location_id_start.
    events : pandas.DataFrame
        Copy of the events with assigned_location (float, NaN if unplaced).
    """
    n_events = len(events)

    locations = locations.reset_index().copy()
    locations["charging_points"] = locations["charging_points"].astype(int)  # Ensure the column is integer
    assigned_locations = np.full(n_events, np.nan)

    # Availability matrix: rows = locations, columns = time steps.
    availability = availability_mask.copy()

    counter_redistributed_events = 0
    for idx in range(n_events):
        original_start = events.at[idx, "event_start"]
        base_duration = events.at[idx, "event_time"]
        energy = events.at[idx, "energy"]
        capacity = events.at[idx, "station_charging_capacity"]  # in kW

        assigned = None
        for shift in range(0, max_shift_steps + 1):
            start = original_start + shift

            # Duration after the shift: shortened by the shift, but not below the time needed at station power
            # (capped at the original duration).
            if base_duration - shift < energy / capacity * 4:
                duration = min(math.ceil(energy / capacity * 4), base_duration)
            else:
                duration = base_duration - shift

            end = start + duration

            if end > simulation_steps:
                continue  # Don't assign if end exceeds simulation time

            free_mask = availability[:, start:end].sum(axis=1) < locations["charging_points"].values
            if free_mask.any():
                assigned = np.argmax(free_mask)
                counter_redistributed_events += 1
                events.at[idx, "event_start"] = start
                events.at[idx, "event_time"] = duration
                break  # Exit the shift loop once assigned

        if assigned is not None:
            availability[assigned, start:end] += 1
            assigned_locations[idx] = locations.index[assigned]
        # otherwise the event stays unassigned (NaN)

    # Write the result.
    events = events.copy()

    events["assigned_location"] = assigned_locations + location_id_start

    locations.index = locations.index + location_id_start

    return locations, events
