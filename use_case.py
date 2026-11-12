"""Place SimBEV charging events onto candidate locations, one function per charging use case.

Each function (hpc, public, home, work, retail, depot) takes the candidate locations of a use case and the
charging events of ``uc_dict["charging_event"]`` that belong to it. It assigns every event to a location (via
the distribute_* routines in use_case_helpers), derives the number of charging points and the average charging
capacity per location, writes locations and located events with ``utility.save`` and returns summary numbers.
The functions are called per Gemeinde (or per region) by the pipeline scripts (e.g. run_de.py).

All functions return ``(charging_points, energy_kWh, installed_power_kW)`` as integers; retail() and work()
return additional elements in the multi-use scenarios (see their docstrings).
"""
import utility as utility
import pandas as pd
import geopandas as gpd
import numpy as np
import math
import use_case_helpers as uc_helpers
import heapq

# Fixed stream marker for retail()'s own random generator.
RETAIL_RNG_STREAM = 1

def hpc(hpc_data: gpd.GeoDataFrame, uc_dict, timestep=15, uc_id="hpc", weight_column="gewicht",
        charging_use_case="urban_fast", exclude_shopping=True, simulation_steps=2000,
        existing_points_column=None, existing_capacity_column=None):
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
        Column of ``hpc_data`` used as sampling weight (``"gewicht"`` from ``utility.calculate_hpc_locations``
        or the ``"weight"`` column shipped with the data_DE candidates).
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
    mask =uc_dict["charging_event"]["charging_use_case"] == charging_use_case
    if exclude_shopping:
        mask &= uc_dict["charging_event"]["location"] != "shopping"
    charging_events = uc_dict["charging_event"].loc[mask].reset_index()

    in_region = hpc_data

    num_hpc = charging_events.loc[
        charging_events["charging_use_case"] == charging_use_case
    ].shape[0]

    if num_hpc > 0:
        (
            charging_locations_hpc,
            located_charging_events,
        ) = uc_helpers.distribute_charging_events(
            in_region, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"], existing_points_column=existing_points_column,
            existing_capacity_column=existing_capacity_column)

        # Merge charging events and locations
        charging_locations_hpc["index"] = charging_locations_hpc.index
        _n_events_before_merge = len(located_charging_events)
        located_charging_events = located_charging_events.merge(
            charging_locations_hpc, left_on="assigned_location", right_on="index"
        )
        uc_helpers.check_event_loss(uc_id, _n_events_before_merge, len(located_charging_events), uc_dict)

        located_charging_events_gdf = gpd.GeoDataFrame(
            located_charging_events, geometry="geometry"
        )
        located_charging_events_gdf.to_crs(3035)

        located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf["assigned_location"].astype(int))
        charging_locations_hpc["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations_hpc.index).astype(int))

        charging_locations = charging_locations_hpc[uc_dict["columns_output_locations"]]
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]

        charging_locations = charging_locations[charging_locations["charging_points"] != 0]

        utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
        utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

        return (int(charging_locations["charging_points"].sum()), int(charging_events["energy"].sum()),
                int((charging_locations["average_charging_capacity"] * charging_locations["charging_points"]).sum()))
    else:
        return 0, 0, 0


def public(
    public_data_not_home_street: gpd.GeoDataFrame,
    public_data_home_street: gpd.GeoDataFrame,
    uc_dict,
    charging_locations_public_after_multi_use: pd.DataFrame = None,
    simulation_steps=2000,
    existing_points_column=None,
    existing_capacity_column=None,
):
    """Place the public street-charging events ("street" use case) onto public charging locations.

    Two modes, selected by ``uc_dict["additional_public_input"]``:

    * With additional public input, the events are not drawn onto candidates but re-assigned to the supplied
      locations (``additional_public_locations`` / ``additional_public_events``) by a time-sweep: events are
      processed in order of start time and put on the location with the highest current load that still has a
      free point (capacity = ``charging_points``), so that few locations are used. Events that find no free
      point are flagged ``unserved``; the new ``charging_points`` of a location is its observed peak load.
    * Otherwise the events are split into home-street events (parked at "home") and all other street events.
      Each part is distributed over its own candidate layer (residential buildings and public POIs), the
      results are concatenated, and ``uc_helpers.postprocess_public_demands`` re-balances the events.

    Parameters
    ----------
    public_data_not_home_street : gpd.GeoDataFrame
        Candidate locations for street events that are not at home (public POIs). Needs a "weight" or
        "Category_Weight" column and point geometry.
    public_data_home_street : gpd.GeoDataFrame or None
        Candidate residential buildings for street events at home; ``None`` to use only the POI candidates.
    uc_dict : dict
        Run context (``charging_event``, ``random_seed``, ``columns_output_*``, ``result_dir``,
        ``multi_use_concept``, ``multi_use_group``, ``additional_public_input`` and, in that mode,
        ``additional_public_locations`` / ``additional_public_events``).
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
    - In the candidate-placement mode, output locations carry an additional "mode" column ("street" or
      "home_street"). The candidate layers are not used at all in the additional-input mode.
    """
    uc_id = "public"
    charging_events_public = (
        uc_dict["charging_event"]
        .loc[uc_dict["charging_event"]["charging_use_case"] == "street"]
        .reset_index()
    )

    if uc_dict["multi_use_concept"]:

        if uc_dict["multi_use_group"] == ['Private', 'Commercial']:
            charging_events = charging_locations_public_after_multi_use
        else:
            charging_events_commerical = charging_locations_public_after_multi_use.reset_index(drop=True)

            charging_events_private = uc_dict["charging_event"].loc[
                (uc_dict["charging_event"]["charging_use_case"] == "street")
                & (uc_dict["charging_event"]["Type"] == "Private")
                ]

            charging_events = pd.concat([charging_events_private, charging_events_commerical], ignore_index=True)
    else:
        charging_events = charging_events_public.reset_index()

    if uc_dict["additional_public_input"]:

        charging_locations = uc_dict['additional_public_locations']
        located_charging_events = uc_dict['additional_public_events']

        located_charging_events_gdf = located_charging_events[
            located_charging_events["event_id"].isin(charging_events["event_id"])
        ]

        events = located_charging_events_gdf.copy()
        locs = charging_locations.copy()

        # Types and end time (discrete time, interval [start, end))
        events["event_start"] = pd.to_numeric(events["event_start"], errors="coerce").astype("Int64")
        events["event_time"] = pd.to_numeric(events["event_time"], errors="coerce").astype("Int64")
        events = events.dropna(subset=["location_id", "event_start", "event_time"]).copy()
        events["event_end"] = events["event_start"] + events["event_time"]

        # Capacity per location (hard upper limit)
        cap = (
            locs.set_index("location_id")["charging_points"]
            .fillna(0).astype(int)
            .to_dict()
        )
        all_locations = list(locs["location_id"].unique())

        # Current load and peak load per location
        load = {lid: 0 for lid in all_locations}
        max_load = {lid: 0 for lid in all_locations}

        # Max-heap for consolidation: prefer the location with the highest current load.
        # Entries are (-current_load, location_id) with lazy updates. This concentrates events on as few
        # locations as possible, so unused locations (max_load == 0) drop out.
        availQ = [(0, lid) for lid in all_locations if cap.get(lid, 0) > 0]
        heapq.heapify(availQ)

        # Global queue of end times: (end_time, location_id)
        endQ = []

        # Events sorted by start; longer events first on ties
        ev_idx = events.sort_values(by=["event_start", "event_time"], ascending=[True, False]).index

        # Result columns
        events["assigned_location_id"] = pd.Series(pd.NA, index=events.index, dtype="Int64")
        events["was_reassigned"] = False
        events["unserved"] = False

        def release_finished(until_time: int):
            """Release all events ending at or before ``until_time`` (lower the load, refresh availQ)."""
            while endQ and endQ[0][0] <= until_time:
                end_t, lid = heapq.heappop(endQ)
                load[lid] -= 1
                # If capacity is free after the release, push the new (-load, lid) entry
                if load[lid] < cap.get(lid, 0):
                    heapq.heappush(availQ, (-load[lid], lid))

        for idx in ev_idx:
            start = int(events.at[idx, "event_start"])
            end = int(events.at[idx, "event_end"])
            orig = events.at[idx, "location_id"]

            # 1) First release the charging events that have finished
            release_finished(start)

            chosen = None

            # 2) Location with the highest current load and free capacity (max-heap, lazy updates)
            while availQ:
                neg_cand_load, cand = heapq.heappop(availQ)
                # skip stale entries
                if neg_cand_load != -load[cand]:
                    continue
                # only take it if capacity is still free
                if load[cand] < cap.get(cand, 0):
                    chosen = cand
                    break
            # if none is free the event is unserved

            if chosen is None:
                events.at[idx, "unserved"] = True
                continue

            # 3) Assign
            load[chosen] += 1
            max_load[chosen] = max(max_load[chosen], load[chosen])
            heapq.heappush(endQ, (end, chosen))

            # The location may remain available: write its new state to availQ
            if load[chosen] < cap.get(chosen, 0):
                heapq.heappush(availQ, (-load[chosen], chosen))

            events.at[idx, "assigned_location_id"] = chosen
            events.at[idx, "was_reassigned"] = (chosen != orig)

        # 4) New charging_points = observed peak per location
        #    (the minimum number of simultaneous points needed under the capacity limit)
        peak_series = pd.Series(max_load, name="charging_points")
        locs = locs.copy()
        locs["charging_points"] = locs["location_id"].map(peak_series).fillna(0).astype(int)

        # 5) Overwrite location_id and geometry with the assigned location (not for unserved events)
        mask_assigned = events["assigned_location_id"].notna()
        events.loc[mask_assigned, "location_id"] = events.loc[mask_assigned, "assigned_location_id"].astype(
            events["location_id"].dtype)
        # Update the event geometry as well, otherwise location_id and geometry diverge after reassignment.
        loc_geom_map = locs.set_index("location_id")["geometry"]
        new_geom = events.loc[mask_assigned, "location_id"].map(loc_geom_map)
        events.loc[mask_assigned, "geometry"] = new_geom.values

        charging_locations = locs[locs["charging_points"] > 0].reset_index(drop=True)
        located_charging_events_gdf = events

    else:

        charging_events_home_street = charging_events.loc[
            charging_events["location"] == "home"
        ].reset_index(drop=True)
        charging_events_not_home_street = charging_events.loc[
            charging_events["location"] != "home"
        ].reset_index(drop=True)
        in_region_home_street = public_data_home_street

        in_region_not_home_street = public_data_not_home_street

        if in_region_home_street is not None:

            in_region_not_home_street = in_region_not_home_street.rename(columns={'@id': 'id'})
            # Carry existing-infrastructure and candidate-identity columns through the fixed column
            # selections below if present.
            extra_cols = [c for c in (existing_points_column, existing_capacity_column, "candidate_uid")
                          if c and c in in_region_not_home_street.columns]
            home_extra_cols = [c for c in ("candidate_uid",) if c in in_region_home_street.columns]
            if uc_dict["additional_public_input"]:
                in_region_home_street = in_region_home_street[["weight", "charging_points", "average_charging_capacity", "geometry"] + home_extra_cols]
                in_region_not_home_street = in_region_not_home_street[["weight", "charging_points", "average_charging_capacity", "geometry"] + extra_cols]
            else:
                home_seed_src = in_region_home_street
                in_region_home_street = in_region_home_street[["weight", "geometry"] + home_extra_cols].copy()
                # home_street is seeded with the previous scenario year's street locations on these
                # buildings (street_existing_*), NOT with the layer's existing_points, which are the
                # apartment-wallbox seed of home().
                if existing_points_column and "street_existing_points" in home_seed_src.columns:
                    in_region_home_street[existing_points_column] = home_seed_src["street_existing_points"].to_numpy()
                if existing_capacity_column and "street_existing_capacity_kw" in home_seed_src.columns:
                    in_region_home_street[existing_capacity_column] = home_seed_src["street_existing_capacity_kw"].to_numpy()
                if "Category_Weight" in in_region_not_home_street.columns:
                    in_region_not_home_street = in_region_not_home_street.rename(columns={'Category_Weight': 'weight'})
                in_region_not_home_street = in_region_not_home_street[["weight", "geometry"] + extra_cols]
            in_region_home_street["mode"] = "home_street"
            in_region_not_home_street["mode"] = "not_home_street"

            in_region = pd.concat([in_region_home_street, in_region_not_home_street], ignore_index=True)

        else:
            in_region = in_region_not_home_street

        fill_existing_only = bool(uc_dict["additional_public_input"])

        (
            charging_locations_public_home,
            located_charging_events_public_home,
        ) = uc_helpers.distribute_charging_events(
            in_region[in_region["mode"] == "home_street"],
            charging_events_home_street,
            weight_column="weight",
            simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"],
            fill_existing_first=True,
            additional_street_input=bool(uc_dict["additional_public_input"]),
            # The home_street candidates are the same layer that home() places onto, but they must not be
            # seeded with its existing_points (apartment-wallbox seed): the two calls place independent
            # event populations, so sharing the seed would double-count. The candidate selection above
            # therefore copies street_existing_points/_capacity_kw into the existing_* columns read here.
            existing_points_column=existing_points_column,
            existing_capacity_column=existing_capacity_column,
        )
        charging_locations_public_home["mode"] = "home_street"
        located_charging_events_public_home["mode"] = "home_street"

        (
            charging_locations_public,
            located_charging_events_public,
        ) = uc_helpers.distribute_charging_events(
            in_region[in_region["mode"] == "not_home_street"],
            charging_events_not_home_street,
            weight_column="weight",
            simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"],
            fill_existing_first=True,
            additional_street_input=bool(uc_dict["additional_public_input"]),
            existing_points_column=existing_points_column,
            existing_capacity_column=existing_capacity_column,
        )

        charging_locations_public["mode"] = "street"
        located_charging_events_public["mode"] = "street"

        located_charging_events_public_home[
            "assigned_location"
        ] = located_charging_events_public_home["assigned_location"] + len(
            charging_locations_public
        )

        # concat charging events and location at home and public
        charging_locations = pd.concat(
            [charging_locations_public, charging_locations_public_home], ignore_index=True
        )
        located_charging_events = pd.concat(
            [located_charging_events_public, located_charging_events_public_home],
            ignore_index=True,
        )

        # Merge charging events and locations
        charging_locations["index"] = charging_locations.index
        _n_events_before_merge = len(located_charging_events)
        located_charging_events = located_charging_events.merge(
            charging_locations, left_on="assigned_location", right_on="index"
        )
        uc_helpers.check_event_loss("public", _n_events_before_merge, len(located_charging_events), uc_dict)

        located_charging_events_gdf = gpd.GeoDataFrame(
            located_charging_events, geometry="geometry"
        )
        located_charging_events_gdf.to_crs(3035)

        # Generate ids and reduce columns
        located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf[
            "assigned_location"].astype(int))
        charging_locations["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations.index).astype(int))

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

        postprocessing = True
        if postprocessing:
            charging_locations, located_charging_events = uc_helpers.postprocess_public_demands(charging_locations,
            located_charging_events_gdf)
        charging_locations = charging_locations.drop(columns=["seed_installed_kw"], errors="ignore")

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

    return (int(charging_locations["charging_points"].sum()), int(charging_events["energy"].sum()),
            int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()))

def home(home_data: gpd.GeoDataFrame, uc_dict, mode, simulation_steps=2000, vehicle_column=None,
         existing_points_column=None, existing_capacity_column=None, label=None,
         # Reuse of a newly opened home location is rare (a household does not share another household's
         # wallbox), so a small search cap bounds the cost once opened_list grows toward the vehicle count.
         max_reuse_candidates=200,
         # home_detached only: hard limit of charging points per one-/two-family-house address. Vehicles that
         # find no address below the limit are handed over via uc_dict["home_detached_overflow"] and placed by
         # the home_apartment call that runs afterwards (the pipeline runs detached first when this is set).
         max_points_per_address=None):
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

    in_region = home_data

    if mode == "apartment":
        uc_id = "home_apartment"
        charging_events = (
            uc_dict["charging_event"]
            .loc[
                uc_dict["charging_event"]["charging_use_case"] == "home_apartment"
            ]
            .reset_index()
        )
        # Vehicles that did not fit onto a one-/two-family house (home_detached ran before this call)
        overflow_in = uc_dict.get("home_detached_overflow")
        if overflow_in is not None and len(overflow_in):
            charging_events = pd.concat([charging_events, overflow_in], ignore_index=True)
        uc_dict["home_detached_overflow"] = None
        if vehicle_column:
            charging_locations_home, located_charging_events = uc_helpers.distribute_charging_events_per_vehicle(
                in_region, charging_events, weight_column="weight",
                simulation_steps=simulation_steps, vehicle_column=vehicle_column, rng=uc_dict["random_seed"],
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
                label=f"{label} {uc_id}" if label else uc_id, max_reuse_candidates=max_reuse_candidates,
            )
        else:
            (
                charging_locations_home,
                located_charging_events,
            ) = uc_helpers.distribute_charging_events(
                in_region,
                charging_events,
                weight_column="weight",
                simulation_steps=simulation_steps, fill_existing_first=True,
                rng=uc_dict["random_seed"],
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
            )

    elif mode == "detached":
        uc_id = "home_detached"
        charging_events = (
            uc_dict["charging_event"]
            .loc[uc_dict["charging_event"]["charging_use_case"] == "home_detached"]
            .reset_index()
        )
        overflow_energy = 0.0
        if vehicle_column and max_points_per_address:
            charging_locations_home, located_charging_events, overflow_events = uc_helpers.distribute_charging_events_household_capped(
                in_region, charging_events, weight_column="weight",
                vehicle_column=vehicle_column, household_column=None, rng=uc_dict["random_seed"],
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
                label=f"{label} {uc_id}" if label else uc_id,
                max_points_per_address=max_points_per_address, return_overflow=True,
            )
            uc_dict["home_detached_overflow"] = overflow_events
            overflow_energy = float(overflow_events["energy"].sum())
        elif vehicle_column:
            # Household-capped instead of the time-window search used for apartments: a detached house has
            # at most 1-2 households, each with its own dedicated point (see the helper's docstring).
            charging_locations_home, located_charging_events = uc_helpers.distribute_charging_events_household_capped(
                in_region, charging_events, weight_column="weight",
                vehicle_column=vehicle_column, household_column=None, rng=uc_dict["random_seed"],
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
                label=f"{label} {uc_id}" if label else uc_id,
            )
        else:
            (
                charging_locations_home,
                located_charging_events,
            ) = uc_helpers.distribute_charging_events(
                in_region,
                charging_events,
                weight_column="weight",
                simulation_steps=simulation_steps, fill_existing_first=True,
                rng=uc_dict["random_seed"],
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
            )

    else:
        pass

    # Merge charging events and locations
    charging_locations_home["index"] = charging_locations_home.index
    _n_events_before_merge = len(located_charging_events)
    located_charging_events = located_charging_events.merge(
        charging_locations_home, left_on="assigned_location", right_on="index"
    )
    uc_helpers.check_event_loss(f"home_{mode}", _n_events_before_merge, len(located_charging_events), uc_dict)
    located_charging_events_gdf = gpd.GeoDataFrame(
        located_charging_events, geometry="geometry"
    )

    # Generate ids and reduce columns
    located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf[
        "assigned_location"].astype(int))
    charging_locations_home["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations_home.index).astype(int))

    charging_locations = charging_locations_home[uc_dict["columns_output_locations"]]

    located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

    # Energy of the events placed by this call (home_detached overflow events are counted with home_apartment)
    energy = charging_events["energy"].sum() - (overflow_energy if mode == "detached" else 0.0)
    return (int(charging_locations["charging_points"].sum()), int(energy),
            int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()))

def work(work_data, uc_dict, office_data=None, timestep=15, weight_column="weight", simulation_steps=2000, vehicle_column=None,
         existing_points_column=None, existing_capacity_column=None, label=None,
         # Unlike home charging, work charging has genuine reuse (employees share a charging point across
         # days/shifts), so a larger reuse search pays off here.
         max_reuse_candidates=1_000):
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
    - The office flag is drawn from numpy's global random state, not from ``uc_dict["random_seed"]``.
    """
    uc_id = "work"

    charging_events = (
        uc_dict["charging_event"]
        .loc[uc_dict["charging_event"]["charging_use_case"] == "work"]
        .reset_index()
    )

    charging_events = charging_events

    charging_events['office'] = np.random.choice([True, False], size=len(charging_events),
                                                 p=[uc_dict["share_office_parking"],
                                                    1 - uc_dict["share_office_parking"]])

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "work":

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
            rng=uc_dict["random_seed"], return_mask=True, location_id_start= len(in_region_not_office)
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

        # Street events of the multi-use group. Membership is tested with a Python set and np.fromiter
        # instead of .isin(), which has no fast path on Arrow-backed object columns.
        multi_use_group_set = set(uc_dict["multi_use_group"])
        type_np = uc_dict["charging_event"]["Type"].to_numpy(dtype=object)
        in_multi_use_group = np.fromiter(
            (t in multi_use_group_set for t in type_np), dtype=bool, count=type_np.size
        )
        charging_events_street = uc_dict["charging_event"].loc[
            (uc_dict["charging_event"]["charging_use_case"] == "street") & in_multi_use_group
        ]
        charging_events_public = charging_events_street.reset_index()
        charging_events_public["office"] = True

        # Distribute these street events onto the already opened office locations (multi-use)
        charging_locations_work_after_multi_use, located_public_events = uc_helpers.distribute_charging_events(
            charging_locations_work_office, charging_events_public, weight_column=weight_column, simulation_steps=simulation_steps,
            rng=uc_dict["random_seed"], fill_existing_only=True, availability_mask=availability_mask_office,
            flexibility_multi_use=uc_dict["flexibility_multi_use"], location_id_start= len(in_region_not_office)
        )

        located_public_events_assigned = located_public_events[located_public_events["assigned_location"].notna()]

        located_public_events_assigned["multi_use"] = True

        located_charging_events = pd.concat([located_charging_events_not_office, located_charging_events_office])

        located_charging_events["multi_use"] = False

        # Combine work and multi-use street events
        located_charging_events = pd.concat([located_charging_events, located_public_events_assigned], ignore_index=True)

        charging_events_public_no_multi_use_possible = located_public_events[located_public_events["assigned_location"].isna()].reset_index()
        charging_events_public_no_multi_use_possible["office"] = False

        charging_locations_work_office = charging_locations_work_office.to_crs( charging_locations_work_not_office.crs)
        charging_locations_work = pd.concat([charging_locations_work_not_office, charging_locations_work_office])

    else:
        in_region = work_data

        if vehicle_column:
            charging_locations_work, located_charging_events, availability_mask = uc_helpers.distribute_charging_events_per_vehicle(
                in_region, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
                vehicle_column=vehicle_column, rng=uc_dict["random_seed"], return_mask=True,
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
                label=f"{label} {uc_id}" if label else uc_id, max_reuse_candidates=max_reuse_candidates,
                max_points_per_location=uc_dict.get("work_max_points"),
            )
        else:
            (
                charging_locations_work,
                located_charging_events,
                availability_mask
            ) = uc_helpers.distribute_charging_events(
                in_region, charging_events, weight_column=weight_column, simulation_steps=simulation_steps,
                rng=uc_dict["random_seed"], return_mask=True,
                existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
            )

    # Merge charging events and locations
    charging_locations_work["index"] = charging_locations_work.index
    _n_events_before_merge = len(located_charging_events)
    located_charging_events = located_charging_events.merge(
        charging_locations_work, left_on="assigned_location", right_on="index"
    )
    uc_helpers.check_event_loss("work", _n_events_before_merge, len(located_charging_events), uc_dict)
    located_charging_events = located_charging_events
    located_charging_events_gdf = gpd.GeoDataFrame(
        located_charging_events, geometry="geometry"
    )
    located_charging_events_gdf.set_crs(3035)
    located_charging_events_gdf = located_charging_events_gdf.rename(columns={"office_x": "office"})

    # Generate ids and reduce columns
    located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf[
        "assigned_location"].astype(int))
    charging_locations_work["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations_work.index).astype(int))

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "work":
        keys_events = uc_dict["columns_output_chargingevents"] + ["multi_use", "office"]
        keys_locations = uc_dict["columns_output_locations"] + ["office"]
        located_charging_events_gdf = located_charging_events_gdf[keys_events]
        charging_locations = charging_locations_work[keys_locations]
    else:
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]
        charging_locations = charging_locations_work[uc_dict["columns_output_locations"]]

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "work":
        charging_locations_office = charging_locations.loc[charging_locations["office"] == True]
        located_charging_events_gdf_office = located_charging_events_gdf.loc[located_charging_events_gdf["office"] == True]

        charging_locations_not_office = charging_locations.loc[charging_locations["office"] == False]
        located_charging_events_gdf_not_office = located_charging_events_gdf.loc[located_charging_events_gdf["office"] == False]

        utility.save(charging_locations, uc_id, "charging-locations-office-spezial", uc_dict)
        utility.save(located_charging_events_gdf, uc_id, "charging-events-office-spezial", uc_dict)
        utility.save(charging_locations_not_office, uc_id, "charging-locations-not_office", uc_dict)
        utility.save(located_charging_events_gdf_not_office, uc_id, "charging-events-not_office", uc_dict)

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "work":
        return (int(charging_locations_office["charging_points"].sum()), int(located_charging_events_gdf_office["energy"].sum()),
            int((charging_locations_office["average_charging_capacity"]*charging_locations_office["charging_points"]).sum()),
                int(charging_locations_not_office["charging_points"].sum()), int(located_charging_events_gdf_not_office["energy"].sum()),
                int((charging_locations_not_office["average_charging_capacity"] * charging_locations["charging_points"]).sum()),
                charging_events_public_no_multi_use_possible)
    else:
        return (int(charging_locations["charging_points"].sum()), int(charging_events["energy"].sum()),
            int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()))

def retail(retail_data: gpd.GeoDataFrame, uc_dict, simulation_steps=2000,
           existing_points_column=None, existing_capacity_column=None):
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

    charging_events_retail_slow = uc_dict["charging_event"].loc[
        uc_dict["charging_event"]["charging_use_case"] == "retail"
    ]

    charging_events_retail_hpc = uc_dict["charging_event"].loc[
        (uc_dict["charging_event"]["charging_use_case"] == "urban_fast")
        & (uc_dict["charging_event"]["location"] == "shopping")
    ]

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
        if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "retail":
            return 0, 0, 0, pd.DataFrame()
        else:
            return 0, 0, 0

    # Own RNG so that retail locations are deterministic and independent of how many random numbers the
    # other use cases of the Gemeinde consumed. Seeded per Gemeinde (seed, AGS) plus a fixed stream marker,
    # so the stream differs from the general per-Gemeinde generator. Without an AGS (Berlin pipeline) the
    # plain seed is used.
    if uc_dict.get("ags") is not None:
        rng_retail = np.random.default_rng((uc_dict["seed"], int(uc_dict["ags"]), RETAIL_RNG_STREAM))
    else:
        rng_retail = np.random.default_rng(uc_dict["seed"])
    (
        charging_locations_retail,
        located_charging_events,
        availability_mask,
    ) = uc_helpers.distribute_charging_events(
        in_region, charging_events, weight_column="weight", simulation_steps=simulation_steps,
        rng=rng_retail, return_mask=True, existing_points_column=existing_points_column,
        existing_capacity_column=existing_capacity_column
    )

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "retail":

        # Street events of the multi-use group. Membership is tested with a Python set and np.fromiter
        # instead of .isin(), which has no fast path on Arrow-backed object columns.
        multi_use_group_set = set(uc_dict["multi_use_group"])
        type_np = uc_dict["charging_event"]["Type"].to_numpy(dtype=object)
        in_multi_use_group = np.fromiter(
            (t in multi_use_group_set for t in type_np), dtype=bool, count=type_np.size
        )
        charging_events_street = uc_dict["charging_event"].loc[
            (uc_dict["charging_event"]["charging_use_case"] == "street") & in_multi_use_group
        ]
        charging_events_public = charging_events_street.reset_index()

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

    # Merge charging events and locations
    charging_locations_retail["index"] = charging_locations_retail.index
    _n_events_before_merge = len(located_charging_events)
    located_charging_events = located_charging_events.merge(
        charging_locations_retail, left_on="assigned_location", right_on="index"
    )
    uc_helpers.check_event_loss("retail", _n_events_before_merge, len(located_charging_events), uc_dict)
    located_charging_events = located_charging_events
    located_charging_events_gdf = gpd.GeoDataFrame(
        located_charging_events, geometry="geometry"
    )
    located_charging_events_gdf.set_crs(3035)

    # Generate ids and reduce columns
    located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf[
        "assigned_location"].astype(int))
    charging_locations_retail["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations_retail.index).astype(int))

    charging_locations = charging_locations_retail[uc_dict["columns_output_locations"]]
    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "retail":
        keys = uc_dict["columns_output_chargingevents"] + ["multi_use"]
        located_charging_events_gdf = located_charging_events_gdf[keys]
    else:
        located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]

    # TODO: check that all ids are consistent in the multi-use scenario.

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

    if uc_dict["multi_use_concept"] and uc_dict["use_case_multi_use"] == "retail":
        return (int(charging_locations["charging_points"].sum()), int(located_charging_events["energy"].sum()),
                int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()),
                charging_events_public_no_multi_use_possible)
    else:
        return (int(charging_locations["charging_points"].sum()), int(located_charging_events["energy"].sum()),
                int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()))

def depot(depot_data: gpd.GeoDataFrame, uc_dict, simulation_steps=2000,
          existing_points_column=None, existing_capacity_column=None):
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
    charging_events_depot = uc_dict["charging_event"].loc[
        uc_dict["charging_event"]["charging_use_case"] == "depot"
    ]

    charging_events = charging_events_depot.reset_index()

    in_region = depot_data

    (
        charging_locations_depot,
        located_charging_events,
    ) = uc_helpers.distribute_charging_events(
        in_region, charging_events, weight_column="weight", simulation_steps=simulation_steps,
        rng=uc_dict["random_seed"],
        existing_points_column=existing_points_column, existing_capacity_column=existing_capacity_column,
    )

    # Merge charging events and locations
    charging_locations_depot["index"] = charging_locations_depot.index
    _n_events_before_merge = len(located_charging_events)
    located_charging_events = located_charging_events.merge(
        charging_locations_depot, left_on="assigned_location", right_on="index"
    )
    uc_helpers.check_event_loss("depot", _n_events_before_merge, len(located_charging_events), uc_dict)

    located_charging_events = located_charging_events
    located_charging_events_gdf = gpd.GeoDataFrame(
        located_charging_events, geometry="geometry"
    )
    located_charging_events_gdf.set_crs(3035, allow_override=True)

    # Generate ids and reduce columns
    located_charging_events_gdf["location_id"] = uc_helpers.get_id(uc_id, located_charging_events_gdf[
        "assigned_location"].astype(int))
    charging_locations_depot["location_id"] = uc_helpers.get_id(uc_id, pd.Series(charging_locations_depot.index).astype(int))

    charging_locations = charging_locations_depot[uc_dict["columns_output_locations"]]
    located_charging_events_gdf = located_charging_events_gdf[uc_dict["columns_output_chargingevents"]]

    charging_locations = charging_locations[charging_locations["charging_points"] != 0]

    utility.save(charging_locations, uc_id, "charging-locations", uc_dict)
    utility.save(located_charging_events_gdf, uc_id, "charging-events", uc_dict)

    return (int(charging_locations["charging_points"].sum()), int(located_charging_events["energy"].sum()),
            int((charging_locations["average_charging_capacity"]*charging_locations["charging_points"]).sum()))
