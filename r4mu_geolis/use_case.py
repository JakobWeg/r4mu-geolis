"""Place SimBEV charging events onto candidate locations, one function per charging use case.

Each function (hpc, public, home, work, retail, depot) takes the candidate locations of a use case and the
charging events of ``uc_dict["charging_event"]`` that belong to it. It assigns every event to a location (via
the distribute_* routines in use_case_helpers), derives the number of charging points and the average charging
capacity per location, writes locations and located events with ``utility.save`` and returns summary numbers.
The functions are called per Gemeinde (or per region) by the pipeline scripts (e.g. run_de.py).

All functions return ``(charging_points, energy_kWh, installed_power_kW)`` as integers; retail() and work()
return additional elements in the multi-use scenarios (see their docstrings).
"""

import geopandas as gpd
import numpy as np
import pandas as pd

from r4mu_geolis import use_case_helpers as uc_helpers
from r4mu_geolis import utility

# Fixed stream markers for the use cases' own random generators (see _stream_rng).
RETAIL_RNG_STREAM = 1
WORK_OFFICE_RNG_STREAM = 2


def _stream_rng(uc_dict: dict, stream: int) -> np.random.Generator:
    """Own generator for one purpose: seeded with ``(seed, ags, stream)``, or ``seed`` alone without an AGS.

    The stream marker keeps the sequences of different purposes apart, and the generator does not depend on
    how many random numbers the other use cases of the Gemeinde consumed.
    """
    if uc_dict.get("ags") is not None:
        return np.random.default_rng((uc_dict["seed"], int(uc_dict["ags"]), stream))
    return np.random.default_rng(uc_dict["seed"])


def _events_of_use_case(uc_dict: dict, charging_use_case: str) -> pd.DataFrame:
    """Return the events with the given ``charging_use_case`` (index reset into an "index" column)."""
    all_events = uc_dict["charging_event"]
    return all_events.loc[all_events["charging_use_case"] == charging_use_case].reset_index()


def _multi_use_street_events(uc_dict: dict) -> pd.DataFrame:
    """Return the street events of the multi-use group (index reset into an "index" column).

    Membership is tested with a Python set and np.fromiter instead of .isin(), which has no fast path on
    Arrow-backed object columns.
    """
    multi_use_group_set = set(uc_dict["multi_use_group"])
    type_np = uc_dict["charging_event"]["Type"].to_numpy(dtype=object)
    in_multi_use_group = np.fromiter(
        (t in multi_use_group_set for t in type_np), dtype=bool, count=type_np.size
    )
    charging_events_street = uc_dict["charging_event"].loc[
        (uc_dict["charging_event"]["charging_use_case"] == "street") & in_multi_use_group
    ]
    return charging_events_street.reset_index()


def _join_events_to_locations(uc_id: str, locations: gpd.GeoDataFrame, located_events: pd.DataFrame, uc_dict: dict) -> tuple[pd.DataFrame, gpd.GeoDataFrame]:
    """Attach the location attributes to the placed events and generate the location ids.

    ``locations`` is modified in place (columns "index" and "location_id" are added). Events whose location
    is missing are lost by the merge; the loss is reported by ``check_event_loss``.

    Returns
    -------
    tuple
        ``(merged_events, events_gdf)``: the merged events as DataFrame, and as GeoDataFrame with a
        ``location_id`` column.
    """
    locations["index"] = locations.index
    n_events_before_merge = len(located_events)
    merged = located_events.merge(locations, left_on="assigned_location", right_on="index")
    uc_helpers.check_event_loss(uc_id, n_events_before_merge, len(merged), uc_dict)
    events_gdf = gpd.GeoDataFrame(merged, geometry="geometry")
    events_gdf["location_id"] = uc_helpers.get_id(uc_id, events_gdf["assigned_location"].astype(int))
    locations["location_id"] = uc_helpers.get_id(uc_id, pd.Series(locations.index).astype(int))
    return merged, events_gdf


def _save_use_case(uc_id: str, charging_locations: gpd.GeoDataFrame, events_gdf: gpd.GeoDataFrame, uc_dict: dict) -> pd.DataFrame:
    """Drop locations without charging points, save locations and events, and return the kept locations."""
    charging_locations = charging_locations[charging_locations["charging_points"] != 0]
    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(events_gdf, uc_id, "charging-events", uc_dict)
    return charging_locations


def _installed_power(charging_locations: pd.DataFrame) -> int:
    """Sum of ``average_charging_capacity * charging_points`` over the locations (kW)."""
    return int((charging_locations["average_charging_capacity"] * charging_locations["charging_points"]).sum())


def _summary(charging_locations: pd.DataFrame, energy: float) -> tuple:
    """Return ``(charging_points, energy_kWh, installed_power_kW)`` of the saved locations."""
    return int(charging_locations["charging_points"].sum()), int(energy), _installed_power(charging_locations)


def _distribute_home_events(home_data: gpd.GeoDataFrame, charging_events: pd.DataFrame, uc_dict: dict, simulation_steps: int, existing_points_column: str | None = None,
                            existing_capacity_column: str | None = None, label: str | None = None) -> tuple:
    """Event-wise placement of home events (no vehicle column); ``label`` is accepted but unused."""
    return uc_helpers.distribute_charging_events(
        home_data, charging_events, weight_column="weight", simulation_steps=simulation_steps,
        fill_existing_first=True, rng=uc_dict["random_seed"],
        existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
    )


def _place_work_multi_use(work_data: gpd.GeoDataFrame, office_data: gpd.GeoDataFrame, charging_events: pd.DataFrame, uc_dict: dict, weight_column: str, simulation_steps: int) -> tuple:
    """Multi-use scenario for work: place work events on office and other work candidates, then street events.

    ``charging_events`` carries the random ``office`` flag. Street events of the multi-use group are offered
    the already opened office locations (``flexibility_multi_use``).

    Returns
    -------
    tuple
        ``(charging_locations_work, located_charging_events, street_events_without_multi_use)``: office and
        other work locations (office ids start after the other candidates), the located work and multi-use
        street events, and the street events that found no free office point.
    """
    in_region_not_office = work_data
    in_region_not_office["office"] = False
    in_region_office = office_data
    in_region_office["office"] = True

    charging_events_office = charging_events[charging_events["office"] == True].reset_index(drop=True)
    charging_events_not_office = charging_events[charging_events["office"] == False].reset_index(drop=True)

    (
        charging_locations_work_office,
        located_charging_events_office,
        availability_mask_office
    ) = uc_helpers.distribute_charging_events(
        in_region_office, charging_events_office, weight_column=weight_column, simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"], return_mask=True, location_id_start=len(in_region_not_office)
    )
    charging_locations_work_office["office"] = True
    located_charging_events_office["office"] = True
    (
        charging_locations_work_not_office,
        located_charging_events_not_office,
        availability_mask_not_office
    ) = uc_helpers.distribute_charging_events(
        in_region_not_office, charging_events_not_office, weight_column=weight_column, simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"], return_mask=True
    )
    charging_locations_work_not_office["office"] = False
    located_charging_events_not_office["office"] = False

    charging_events_public = _multi_use_street_events(uc_dict)
    charging_events_public["office"] = True

    # Distribute these street events onto the already opened office locations (multi-use)
    charging_locations_work_after_multi_use, located_public_events = uc_helpers.distribute_charging_events(
        charging_locations_work_office, charging_events_public, weight_column=weight_column, simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"], fill_existing_only=True, availability_mask=availability_mask_office,
        flexibility_multi_use=uc_dict["flexibility_multi_use"], location_id_start=len(in_region_not_office)
    )

    located_public_events_assigned = located_public_events[located_public_events["assigned_location"].notna()]
    located_public_events_assigned["multi_use"] = True

    located_charging_events = pd.concat([located_charging_events_not_office, located_charging_events_office])
    located_charging_events["multi_use"] = False

    # Combine work and multi-use street events
    located_charging_events = pd.concat([located_charging_events, located_public_events_assigned], ignore_index=True)

    charging_events_public_no_multi_use_possible = located_public_events[located_public_events["assigned_location"].isna()].reset_index()
    charging_events_public_no_multi_use_possible["office"] = False

    charging_locations_work_office = charging_locations_work_office.to_crs(charging_locations_work_not_office.crs)
    charging_locations_work = pd.concat([charging_locations_work_not_office, charging_locations_work_office])
    return charging_locations_work, located_charging_events, charging_events_public_no_multi_use_possible


def hpc(hpc_data: gpd.GeoDataFrame, uc_dict: dict, timestep: int = 15, uc_id: str = "hpc", weight_column: str = "weight",
        charging_use_case: str = "urban_fast", exclude_shopping: bool = True, simulation_steps: int = 2000,
        existing_points_column: str | None = None, existing_capacity_column: str | None = None) -> tuple[int, int, int]:
    """Place the fast-charging (HPC) events of one use case onto HPC candidate locations.

    Selects the events with ``charging_use_case == charging_use_case`` (optionally without those parked at
    "shopping" locations), distributes them over ``hpc_data`` weighted by ``weight_column`` and saves
    "charging-locations" and "charging-events" for ``uc_id``. Locations that end up without charging points
    are dropped.

    Parameters
    ----------
    hpc_data : gpd.GeoDataFrame
        Candidate HPC locations (point geometry) with a sampling-weight column.
    uc_dict : dict
        Run context: ``charging_event`` (all SimBEV events), ``random_seed`` (rng for the placement),
        ``columns_output_locations`` / ``columns_output_chargingevents`` (output column selection),
        ``result_dir`` and the save flags used by ``utility.save``.
    timestep : int
        Time step of the SimBEV input series in minutes (unused here).
    uc_id : str
        Use case id used for output file names and location ids; must be a key of the use-case map in
        ``use_case_helpers.get_id``.
    weight_column : str
        Column of ``hpc_data`` used as sampling weight (the ``"weight"`` column of the prepared candidate
        layers).
    charging_use_case : str
        Value of ``charging_use_case`` to place, e.g. "urban_fast" or "highway_fast".
    exclude_shopping : bool
        Skip events at "shopping" locations (they are placed by retail()); relevant for "urban_fast".
    simulation_steps : int
        Number of time steps of the availability grid used to detect free charging points.
    existing_points_column : str, optional
        Column of ``hpc_data`` with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Column of ``hpc_data`` with the capacity per existing point (kW).

    Returns
    -------
    tuple of int
        ``(charging_points, energy_kWh, installed_power_kW)``; installed power is the sum of
        ``average_charging_capacity * charging_points``. ``(0, 0, 0)`` if there are no events to place.
    """

    # Compare with == instead of .isin([x]): .isin() on an Arrow-backed string column has no fast path
    # for a single value, and this table can be very large for megacities.
    mask = uc_dict["charging_event"]["charging_use_case"] == charging_use_case
    if exclude_shopping:
        mask &= uc_dict["charging_event"]["location"] != "shopping"
    charging_events = uc_dict["charging_event"].loc[mask].reset_index()

    if charging_events.empty:
        return 0, 0, 0

    charging_locations_hpc, located_charging_events = uc_helpers.distribute_charging_events(
        hpc_data, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"], existing_points_column=existing_points_column,
        existing_capacity_column=existing_capacity_column)

    _, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations_hpc, located_charging_events, uc_dict)

    charging_locations = charging_locations_hpc[uc_dict["columns_output_locations"]]
    located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]
    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)
    return _summary(charging_locations, charging_events["energy"].sum())

def _street_events(uc_dict: dict, events_after_multi_use: pd.DataFrame | None = None) -> pd.DataFrame:
    """Return the street events that ``public()`` has to place.

    Without the multi-use concept these are all events with ``charging_use_case == "street"``. With it, the
    events that the multi-use locations could not serve replace them (``events_after_multi_use``); if the
    multi-use group is not ``['Private', 'Commercial']``, the private street events are added to them.
    """
    all_events = uc_dict["charging_event"]
    street = all_events["charging_use_case"] == "street"
    if not uc_dict["multi_use_concept"]:
        return all_events.loc[street].reset_index().reset_index()
    if uc_dict["multi_use_group"] == ['Private', 'Commercial']:
        return events_after_multi_use
    commercial = events_after_multi_use.reset_index(drop=True)
    private = all_events.loc[street & (all_events["Type"] == "Private")]
    return pd.concat([private, commercial], ignore_index=True)


def _public_candidates(poi: gpd.GeoDataFrame, home_street: gpd.GeoDataFrame, existing_points_column: str | None,
                       existing_capacity_column: str | None) -> gpd.GeoDataFrame:
    """Combine the POI and home-street candidates into one layer with a ``mode`` column.

    ``mode`` is "not_home_street" for POIs and "home_street" for residential buildings. Existing-infrastructure
    and candidate-identity columns are carried through the fixed column selections. The home-street candidates
    are seeded with the previous scenario year's street locations (``street_existing_*``), not with the layer's
    ``existing_points``, which are the apartment-wallbox seed of home().
    """
    poi = poi.rename(columns={'@id': 'id'})
    extra_cols = [c for c in (existing_points_column, existing_capacity_column, "candidate_uid")
                  if c and c in poi.columns]
    home_extra_cols = [c for c in ("candidate_uid",) if c in home_street.columns]

    home_seed_src = home_street
    home = home_street[["weight", "geometry"] + home_extra_cols].copy()
    if existing_points_column and "street_existing_points" in home_seed_src.columns:
        home[existing_points_column] = home_seed_src["street_existing_points"].to_numpy()
    if existing_capacity_column and "street_existing_capacity_kw" in home_seed_src.columns:
        home[existing_capacity_column] = home_seed_src["street_existing_capacity_kw"].to_numpy()
    if "Category_Weight" in poi.columns:
        poi = poi.rename(columns={'Category_Weight': 'weight'})
    poi = poi[["weight", "geometry"] + extra_cols]
    home["mode"] = "home_street"
    poi["mode"] = "not_home_street"
    return pd.concat([home, poi], ignore_index=True)


def _place_street_population(candidates: gpd.GeoDataFrame, events: pd.DataFrame, mode: str, simulation_steps: int, rng: np.random.Generator, existing_points_column: str | None,
                             existing_capacity_column: str | None) -> tuple:
    """Distribute one street event population over its candidates and tag locations and events with ``mode``."""
    locations, located_events = uc_helpers.distribute_charging_events(
        candidates, events, weight_column="weight", simulation_steps=simulation_steps, rng=rng,
        fill_existing_first=True, existing_points_column=existing_points_column,
        existing_capacity_column=existing_capacity_column)
    locations["mode"] = mode
    located_events["mode"] = mode
    return locations, located_events


def public(
    public_data_not_home_street: gpd.GeoDataFrame,
    public_data_home_street: gpd.GeoDataFrame,
    uc_dict: dict,
    charging_locations_public_after_multi_use: pd.DataFrame | None = None,
    simulation_steps: int = 2000,
    existing_points_column: str | None = None,
    existing_capacity_column: str | None = None,
) -> tuple[int, int, int]:
    """Place the public street-charging events ("street" use case) onto public charging locations.

    The events are split into home-street events (parked at "home") and all other street events. Each part is
    distributed over its own candidate layer (residential buildings and public POIs), the results are
    concatenated, and ``uc_helpers.postprocess_public_demands`` re-balances the events.

    Parameters
    ----------
    public_data_not_home_street : gpd.GeoDataFrame
        Candidate locations for street events that are not at home (public POIs). Needs a "weight" or
        "Category_Weight" column and point geometry.
    public_data_home_street : gpd.GeoDataFrame
        Candidate residential buildings for street events at home, with a "weight" column. May be empty.
    uc_dict : dict
        Run context (``charging_event``, ``random_seed``, ``columns_output_*``, ``result_dir``,
        ``multi_use_concept``, ``multi_use_group``).
    charging_locations_public_after_multi_use : pd.DataFrame, optional
        Street events that could not be served by multi-use locations (as returned by retail() or work()).
        Only used if ``uc_dict["multi_use_concept"]`` is set; these events replace the street events.
    simulation_steps : int
        Number of time steps of the availability grid used to detect free charging points.
    existing_points_column : str, optional
        Candidate column with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Candidate column with the capacity per existing point (kW).

    Returns
    -------
    tuple of int
        ``(charging_points, energy_kWh, installed_power_kW)`` of the saved public locations; the energy is the
        sum over all street events handled by this call.

    Notes
    -----
    - Output locations carry an additional "mode" column ("street" or "home_street").
    """
    uc_id = "public"
    charging_events = _street_events(uc_dict, charging_locations_public_after_multi_use)
    events_home = charging_events.loc[charging_events["location"] == "home"].reset_index(drop=True)
    events_not_home = charging_events.loc[charging_events["location"] != "home"].reset_index(drop=True)

    in_region = _public_candidates(public_data_not_home_street, public_data_home_street,
                                   existing_points_column, existing_capacity_column)

    # The two populations are independent. Home street first: the random generator is shared, so the order
    # fixes the results.
    locations_home, located_home = _place_street_population(
        in_region[in_region["mode"] == "home_street"], events_home, "home_street", simulation_steps,
        uc_dict["random_seed"], existing_points_column, existing_capacity_column)
    locations_public, located_public = _place_street_population(
        in_region[in_region["mode"] == "not_home_street"], events_not_home, "street", simulation_steps,
        uc_dict["random_seed"], existing_points_column, existing_capacity_column)

    located_home["assigned_location"] = located_home["assigned_location"] + len(locations_public)

    charging_locations = pd.concat([locations_public, locations_home], ignore_index=True)
    located_charging_events = pd.concat([located_public, located_home], ignore_index=True)

    _, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations, located_charging_events, uc_dict)

    columns_locations = uc_dict["columns_output_locations"].copy()
    columns_locations.append("mode")
    columns_events = uc_dict["columns_output_chargingevents"].copy()
    columns_events.append("mode")

    # Installed power the locations were seeded with (real BNetzA / previous-year capacity): the
    # postprocessing below recomputes the power after moving events and must not fall below it.
    if (existing_points_column and existing_capacity_column
            and existing_points_column in charging_locations.columns
            and existing_capacity_column in charging_locations.columns):
        charging_locations["seed_installed_kw"] = (charging_locations[existing_points_column].fillna(0)
                                                   * charging_locations[existing_capacity_column].fillna(0))
        columns_locations.append("seed_installed_kw")
    charging_locations = charging_locations[columns_locations]
    located_charging_events_gdf = located_charging_events_gdf.rename(columns={"mode_x": "mode"})
    located_charging_events_gdf = located_charging_events_gdf[columns_events]

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    charging_locations, located_charging_events = uc_helpers.postprocess_public_demands(
        charging_locations, located_charging_events_gdf)
    charging_locations = charging_locations.drop(columns=["seed_installed_kw"], errors="ignore")
    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)
    return _summary(charging_locations, charging_events["energy"].sum())


def home(home_data: gpd.GeoDataFrame, uc_dict: dict, mode: str, simulation_steps: int = 2000, vehicle_column: str | None = None,
         existing_points_column: str | None = None, existing_capacity_column: str | None = None, label: str | None = None,
         # Reuse of a newly opened home location is rare (a household does not share another household's
         # wallbox), so a small search cap bounds the cost once opened_list grows toward the vehicle count.
         max_reuse_candidates: int = 200,
         # home_detached only: hard limit of charging points per one-/two-family-house address. Vehicles that
         # find no address below the limit are handed over via uc_dict["home_detached_overflow"] and placed by
         # the home_apartment call that runs afterwards (the pipeline runs detached first when this is set).
         max_points_per_address: int | None = None) -> tuple:
    """Place home-charging events onto residential buildings.

    ``mode="apartment"`` places the "home_apartment" events (plus any overflow left by a preceding
    "detached" call) on multi-family buildings; ``mode="detached"`` places the "home_detached" events on
    one-/two-family houses. If ``vehicle_column`` is given, events are placed per vehicle (apartment: with a
    capped reuse search, detached: household-capped routine); otherwise the plain event distribution is used.
    Locations without charging points are dropped; locations and located events are saved under
    ``home_apartment`` / ``home_detached``.

    Parameters
    ----------
    home_data : gpd.GeoDataFrame
        Candidate buildings with a "weight" column and point geometry.
    uc_dict : dict
        Run context (``charging_event``, ``random_seed``, ``columns_output_*``, ``result_dir``). The key
        ``home_detached_overflow`` is written in detached mode and consumed (reset to None) in apartment mode.
    mode : {"apartment", "detached"}
        Which home use case to place. Any other value is not supported.
    simulation_steps : int
        Number of time steps of the availability grid (only used without ``vehicle_column``).
    vehicle_column : str, optional
        Column of ``charging_event`` identifying the vehicle that owns the event.
    existing_points_column : str, optional
        Candidate column with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Candidate column with the capacity per existing point (kW).
    label : str, optional
        Prefix for progress messages of the placement routines.
    max_reuse_candidates : int
        Cap on the number of opened locations checked when looking for a location to reuse
        (apartment mode with ``vehicle_column``).
    max_points_per_address : int, optional
        Detached mode with ``vehicle_column`` only: hard limit of charging points per address. Vehicles
        above the limit are returned via ``uc_dict["home_detached_overflow"]`` and not placed here.

    Returns
    -------
    tuple of int
        ``(charging_points, energy_kWh, installed_power_kW)`` of the saved locations. In detached mode the
        energy of overflow events is excluded, since they are counted by the apartment call.
    """

    if mode not in ("apartment", "detached"):
        raise ValueError(f"mode must be 'apartment' or 'detached', got {mode!r}")
    uc_id = f"home_{mode}"
    overflow_energy = 0.0
    place_kwargs = dict(
        existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
        label=f"{label} {uc_id}" if label else uc_id)

    if mode == "apartment":
        charging_events = _events_of_use_case(uc_dict, "home_apartment")
        # Vehicles that did not fit onto a one-/two-family house (home_detached ran before this call)
        overflow_in = uc_dict.get("home_detached_overflow")
        if overflow_in is not None and len(overflow_in):
            charging_events = pd.concat([charging_events, overflow_in], ignore_index=True)
        uc_dict["home_detached_overflow"] = None
        if vehicle_column:
            charging_locations_home, located_charging_events = uc_helpers.distribute_charging_events_per_vehicle(
                home_data, charging_events, weight_column="weight",
                simulation_steps=simulation_steps, vehicle_column=vehicle_column, rng=uc_dict["random_seed"],
                max_reuse_candidates=max_reuse_candidates, **place_kwargs,
            )
        else:
            charging_locations_home, located_charging_events = _distribute_home_events(
                home_data, charging_events, uc_dict, simulation_steps, **place_kwargs)
    else:
        charging_events = _events_of_use_case(uc_dict, "home_detached")
        if vehicle_column and max_points_per_address:
            charging_locations_home, located_charging_events, overflow_events = uc_helpers.distribute_charging_events_household_capped(
                home_data, charging_events, weight_column="weight",
                vehicle_column=vehicle_column, household_column=None, rng=uc_dict["random_seed"],
                max_points_per_address=max_points_per_address, return_overflow=True, **place_kwargs,
            )
            uc_dict["home_detached_overflow"] = overflow_events
            overflow_energy = float(overflow_events["energy"].sum())
        elif vehicle_column:
            # Household-capped instead of the time-window search used for apartments: a detached house has
            # at most 1-2 households, each with its own dedicated point (see the helper's docstring).
            charging_locations_home, located_charging_events = uc_helpers.distribute_charging_events_household_capped(
                home_data, charging_events, weight_column="weight",
                vehicle_column=vehicle_column, household_column=None, rng=uc_dict["random_seed"], **place_kwargs,
            )
        else:
            charging_locations_home, located_charging_events = _distribute_home_events(
                home_data, charging_events, uc_dict, simulation_steps, **place_kwargs)

    _, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations_home, located_charging_events, uc_dict)
    charging_locations = charging_locations_home[uc_dict["columns_output_locations"]]
    located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]
    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)

    # Energy of the events placed by this call (home_detached overflow events are counted with home_apartment)
    energy = charging_events["energy"].sum() - overflow_energy
    return _summary(charging_locations, energy)

def work(work_data: gpd.GeoDataFrame, uc_dict: dict, office_data: gpd.GeoDataFrame | None = None, timestep: int = 15, weight_column: str = "weight", simulation_steps: int = 2000, vehicle_column: str | None = None,
         existing_points_column: str | None = None, existing_capacity_column: str | None = None, label: str | None = None,
         # Unlike home charging, work charging has genuine reuse (employees share a charging point across
         # days/shifts), so a larger reuse search pays off here.
         max_reuse_candidates: int = 1_000) -> tuple:
    """Place workplace-charging events ("work" use case) onto workplace candidates.

    In the standard case all "work" events are placed on ``work_data`` (per vehicle if ``vehicle_column`` is
    given). In the multi-use scenario for work (``uc_dict["multi_use_concept"]`` and
    ``uc_dict["use_case_multi_use"] == "work"``) the events are randomly flagged as office parking with
    probability ``uc_dict["share_office_parking"]`` and placed on office candidates (``office_data``) or the
    other work candidates (``work_data``). Street events of the multi-use group are then offered the
    existing office charging points (``flexibility_multi_use``); those that find no free point are
    returned for the public use case. Saves "charging-locations" and "charging-events" (and, in the
    multi-use scenario, separate office / not-office files).

    Parameters
    ----------
    work_data : gpd.GeoDataFrame
        Candidate workplace locations with a sampling-weight column and point geometry.
    uc_dict : dict
        Run context (``charging_event``, ``random_seed``, ``columns_output_*``, ``result_dir``,
        ``share_office_parking``, ``multi_use_concept``, ``use_case_multi_use``, ``multi_use_group``,
        ``flexibility_multi_use``, optional ``work_max_points`` as cap of charging points per location).
    office_data : gpd.GeoDataFrame, optional
        Candidate office locations; required in the multi-use scenario for work.
    timestep : int
        Time step of the SimBEV input series in minutes (unused here).
    weight_column : str
        Column of the candidate tables used as sampling weight.
    simulation_steps : int
        Number of time steps of the availability grid used to detect free charging points.
    vehicle_column : str, optional
        Column of ``charging_event`` identifying the vehicle; enables per-vehicle placement.
    existing_points_column : str, optional
        Candidate column with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Candidate column with the capacity per existing point (kW).
    label : str, optional
        Prefix for progress messages of the placement routines.
    max_reuse_candidates : int
        Cap on the number of opened locations checked when looking for a location to reuse
        (per-vehicle placement only).

    Returns
    -------
    tuple
        Standard case: ``(charging_points, energy_kWh, installed_power_kW)``.
        Multi-use scenario for work: ``(office_points, office_energy, office_power, not_office_points,
        not_office_energy, not_office_power, street_events_without_multi_use)`` where the last element is the
        DataFrame of street events that could not be served at an office location.

    Notes
    -----
    - The office flag (multi-use scenario only) is drawn from its own generator seeded with
      ``(seed, ags, WORK_OFFICE_RNG_STREAM)`` (``seed`` alone without ``ags``), so it is reproducible and does
      not change how many random numbers the placement consumes from ``uc_dict["random_seed"]``.
    """
    uc_id = "work"
    multi_use = uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "work"

    charging_events = _events_of_use_case(uc_dict, "work")
    if multi_use:
        charging_events['office'] = _stream_rng(uc_dict, WORK_OFFICE_RNG_STREAM).choice(
            [True, False], size=len(charging_events),
            p=[uc_dict["share_office_parking"], 1 - uc_dict["share_office_parking"]])

    if multi_use:
        (charging_locations_work, located_charging_events,
         charging_events_public_no_multi_use_possible) = _place_work_multi_use(
            work_data, office_data, charging_events, uc_dict, weight_column, simulation_steps)
    elif vehicle_column:
        charging_locations_work, located_charging_events, _ = uc_helpers.distribute_charging_events_per_vehicle(
            work_data, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
            vehicle_column=vehicle_column, rng=uc_dict["random_seed"], return_mask=True,
            existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
            label=f"{label} {uc_id}" if label else uc_id, max_reuse_candidates=max_reuse_candidates,
            max_points_per_location=uc_dict.get("work_max_points"),
        )
    else:
        charging_locations_work, located_charging_events, _ = uc_helpers.distribute_charging_events(
            work_data, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"], return_mask=True,
            existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
        )

    _, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations_work, located_charging_events, uc_dict)
    located_charging_events_gdf = located_charging_events_gdf.rename(columns={"office_x": "office"})

    if multi_use:
        keys_events = uc_dict["columns_output_chargingevents"] + ["multi_use", "office"]
        keys_locations = uc_dict["columns_output_locations"] + ["office"]
        located_charging_events_gdf = located_charging_events_gdf[keys_events]
        charging_locations = charging_locations_work[keys_locations]
    else:
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]
        charging_locations = charging_locations_work[uc_dict["columns_output_locations"]]

    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)

    if not multi_use:
        return _summary(charging_locations, charging_events["energy"].sum())

    charging_locations_office = charging_locations.loc[charging_locations["office"] == True]
    located_charging_events_gdf_office = located_charging_events_gdf.loc[located_charging_events_gdf["office"] == True]

    charging_locations_not_office = charging_locations.loc[charging_locations["office"] == False]
    located_charging_events_gdf_not_office = located_charging_events_gdf.loc[located_charging_events_gdf["office"] == False]

    utility.save(charging_locations, uc_id, "charging-locations-office-spezial", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events-office-spezial", uc_dict)
    utility.save(charging_locations_not_office, uc_id, "charging-locations-not_office", uc_dict)
    utility.save(located_charging_events_gdf_not_office, uc_id, "charging-events-not_office", uc_dict)

    return (int(charging_locations_office["charging_points"].sum()), int(located_charging_events_gdf_office["energy"].sum()),
            _installed_power(charging_locations_office),
            int(charging_locations_not_office["charging_points"].sum()), int(located_charging_events_gdf_not_office["energy"].sum()),
            _installed_power(charging_locations_not_office),
            charging_events_public_no_multi_use_possible)

def retail(retail_data: gpd.GeoDataFrame, uc_dict: dict, simulation_steps: int = 2000,
           existing_points_column: str | None = None, existing_capacity_column: str | None = None) -> tuple:
    """Place retail-charging events onto retail candidate locations (shops, supermarkets, ...).

    Events are the "retail" use case plus the "urban_fast" events parked at "shopping" locations (these are
    excluded from hpc()). They are distributed over ``retail_data`` weighted by its "weight" column using a
    dedicated random generator (see Notes). In the multi-use scenario for retail
    (``uc_dict["multi_use_concept"]`` and ``uc_dict["use_case_multi_use"] == "retail"``) street events of the
    multi-use group are additionally placed onto the opened retail locations if a point is free
    (``flexibility_multi_use``), and the remaining street events are returned for the public use case.

    Parameters
    ----------
    retail_data : gpd.GeoDataFrame
        Candidate retail locations with a "weight" column and point geometry. Existing-infrastructure
        columns and "candidate_uid" are carried through if present.
    uc_dict : dict
        Run context (``charging_event``, ``seed``, optional ``ags``, ``random_seed``, ``columns_output_*``,
        ``result_dir``, ``multi_use_concept``, ``use_case_multi_use``, ``multi_use_group``,
        ``flexibility_multi_use``).
    simulation_steps : int
        Number of time steps of the availability grid used to detect free charging points.
    existing_points_column : str, optional
        Candidate column with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Candidate column with the capacity per existing point (kW).

    Returns
    -------
    tuple
        ``(charging_points, energy_kWh, installed_power_kW)``; in the multi-use scenario for retail a fourth
        element is appended: the DataFrame of street events that could not be placed at a retail location
        (an empty DataFrame if there is nothing to place). ``(0, 0, 0)`` (plus the empty DataFrame) is
        returned if there are no candidates or no events.

    Notes
    -----
    - The placement uses its own generator seeded with ``(seed, ags, RETAIL_RNG_STREAM)`` (``seed`` alone
      without ``ags``), so the retail locations do not depend on how many random numbers the other use cases
      of the Gemeinde consumed.
    """
    uc_id = "retail"
    multi_use = uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "retail"
    all_events = uc_dict["charging_event"]

    charging_events_retail_slow = all_events.loc[all_events["charging_use_case"] == "retail"]
    charging_events_retail_hpc = all_events.loc[
        (all_events["charging_use_case"] == "urban_fast") & (all_events["location"] == "shopping")]
    charging_events = pd.concat(
        [charging_events_retail_slow, charging_events_retail_hpc],
        axis=0,
        ignore_index=True,
    ).reset_index()

    cols = ["weight", "geometry"]

    # Carry existing-infrastructure and candidate-identity columns through the column selection below if
    # present; they are not part of the fixed candidate schema in `cols`.
    for extra_col in (existing_points_column, existing_capacity_column, "candidate_uid"):
        if extra_col and extra_col in retail_data.columns and extra_col not in cols:
            cols.append(extra_col)

    in_region = retail_data[cols].reset_index(drop=True)

    if in_region.empty or charging_events.empty:
        if multi_use:
            return 0, 0, 0, pd.DataFrame()
        return 0, 0, 0

    # Own RNG so that retail locations are deterministic and independent of how many random numbers the
    # other use cases of the Gemeinde consumed. Seeded per Gemeinde (seed, AGS) plus a fixed stream marker,
    # so the stream differs from the general per-Gemeinde generator. Without an AGS the plain seed is used.
    rng_retail = _stream_rng(uc_dict, RETAIL_RNG_STREAM)
    (
        charging_locations_retail,
        located_charging_events,
        availability_mask,
    ) = uc_helpers.distribute_charging_events(
        in_region, charging_events, weight_column="weight", simulation_steps=simulation_steps,
        rng=rng_retail, return_mask=True, existing_points_column=existing_points_column,
        existing_capacity_column=existing_capacity_column
    )

    if multi_use:
        charging_events_public = _multi_use_street_events(uc_dict)

        # Distribute these street events onto the already opened retail locations
        charging_locations_retail_after_multi_use, located_public_events = uc_helpers.distribute_charging_events(
            charging_locations_retail, charging_events_public, weight_column="weight", simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"], fill_existing_only=True, availability_mask=availability_mask,
            flexibility_multi_use=uc_dict["flexibility_multi_use"]
        )

        located_public_events_assigned = located_public_events[located_public_events["assigned_location"].notna()]
        located_public_events_assigned["multi_use"] = True

        located_charging_events["multi_use"] = False

        # Combine retail and multi-use street events
        located_charging_events = pd.concat([located_charging_events, located_public_events_assigned], ignore_index=True)

        charging_events_public_no_multi_use_possible = located_public_events[located_public_events["assigned_location"].isna()].reset_index()

    located_charging_events, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations_retail, located_charging_events, uc_dict)

    charging_locations = charging_locations_retail[uc_dict["columns_output_locations"]]
    if multi_use:
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"] + ["multi_use"]]
    else:
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]

    # TODO: check that all ids are consistent in the multi-use scenario.

    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)

    summary = _summary(charging_locations, located_charging_events["energy"].sum())
    if multi_use:
        return (*summary, charging_events_public_no_multi_use_possible)
    return summary

def depot(depot_data: gpd.GeoDataFrame, uc_dict: dict, simulation_steps: int = 2000,
          existing_points_column: str | None = None, existing_capacity_column: str | None = None) -> tuple[int, int, int]:
    """Place depot-charging events (vehicles charging at their depot) onto depot candidates.

    All events with ``charging_use_case == "depot"`` are distributed over ``depot_data`` weighted by its
    "weight" column; locations without charging points are dropped and the rest is saved as
    "charging-locations" and "charging-events" of the "depot" use case.

    Parameters
    ----------
    depot_data : gpd.GeoDataFrame
        Candidate depot locations with a "weight" column and point geometry.
    uc_dict : dict
        Run context (``charging_event``, ``random_seed``, ``columns_output_*``, ``result_dir``).
    simulation_steps : int
        Number of time steps of the availability grid used to detect free charging points.
    existing_points_column : str, optional
        Candidate column with already existing charging points that seed a location.
    existing_capacity_column : str, optional
        Candidate column with the capacity per existing point (kW).

    Returns
    -------
    tuple of int
        ``(charging_points, energy_kWh, installed_power_kW)`` of the saved depot locations and events.
    """
    uc_id = "depot"
    charging_events = _events_of_use_case(uc_dict, "depot")

    charging_locations_depot, located_charging_events = uc_helpers.distribute_charging_events(
        depot_data, charging_events, weight_column="weight", simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"],
        existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
    )

    located_charging_events, located_charging_events_gdf = _join_events_to_locations(
        uc_id, charging_locations_depot, located_charging_events, uc_dict)

    charging_locations = charging_locations_depot[uc_dict["columns_output_locations"]]
    located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]
    charging_locations = _save_use_case(uc_id, charging_locations, located_charging_events_gdf, uc_dict)

    return _summary(charging_locations, located_charging_events["energy"].sum())
