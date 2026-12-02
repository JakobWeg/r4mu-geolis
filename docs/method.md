# Method

This page describes what `run` does for one municipality (Gemeinde) and how the results of several scenario years
fit together. The function-level details are in the {doc}`api/index`.

## 1. Vehicles and charging events

For each municipality the vehicle counts per RegioStaR7 type and car type are read from the vehicle input file. For
every vehicle a driving profile is drawn, with replacement, from the SimBEV pool of the municipality's RegioStaR7
type ({py:func}`r4mu_geolis.vehicle_input.sample_vehicles`). The draw is reproducible: the generator is seeded with
`(random_seed, AGS)`.

The charging events (rows of the profiles with a charging power) are then built
({py:func}`r4mu_geolis.vehicle_input.build_charging_events_for_gemeinde`). Many vehicle instances draw the same
profile, and their driving legs are identical. Only the first instance of a profile keeps all rows; every further
instance keeps its charging rows. This keeps the size proportional to the number of distinct profiles instead of
vehicle instances, which matters for cities with hundreds of thousands of vehicles.

Every event has a `charging_use_case` (`home_apartment`, `home_detached`, `work`, `retail`, `street`, `urban_fast`,
`highway_fast`, `depot`), a start and a duration in 15-minute time steps and the station power.

### Limiting the parking time at the street

With `charging_time_limit = true` the parking time of street events inside a daily window
(`charging_time_limit_start` to `charging_time_limit_end`, by default 9 to 21 o'clock) is shortened to the larger of
the time needed at station power and `charging_time_limit_duration` hours
({py:func}`r4mu_geolis.use_case_helpers.park_time_limitation`). The parts outside the window count in full.

## 2. Candidate locations

Every use case has a layer of candidate locations (see {doc}`data`). A candidate is a point with a sampling weight
(for example the estimated number of employees for work) and a stable
`candidate_uid` that identifies it across scenario years.

Per municipality the candidates are read from the prepared cache. If a municipality has no candidate for a use case,
a **synthetic location** at the municipality's representative point is used instead, so that no demand is lost. These
locations are flagged with `is_synthetic_location` in the result.

### Existing infrastructure

The BNetzA register is converted to a GeoPackage, each facility is assigned to a public use case (`retail`,
`public`, `hpc_urban`, `hpc_highway`) and to its nearest candidate, and the candidate is *seeded* with the real
number of charging points and their mean power ({py:mod}`r4mu_geolis.existing_infrastructure`). Home and work are
private infrastructure and are not seeded. Because the placement fills existing capacity first, the model proposes
new locations only when the real ones are exhausted.

## 3. Placing the events

The placement algorithms are in {py:mod}`r4mu_geolis.use_case_helpers`; {py:mod}`r4mu_geolis.use_case` chooses
the algorithm and the candidates per use case. All of them work with an *availability matrix* of shape
`(locations, time steps)` (`uint16`; memory-mapped in a per-process scratch directory for large municipalities) that
counts how many charging points of a location are in use in each time step. A location is *free* for an event if its
occupancy during the whole event is below its number of charging points.

### Event-wise placement

Used for `retail`, `public`, `hpc_urban`, `hpc_highway` and `depot`
({py:func}`r4mu_geolis.use_case_helpers.distribute_charging_events`). For every event the algorithm tries, in this
order:

1. **Existing infrastructure.** Locations that are seeded with charging points and have a free one for the event's
   whole window, drawn with a probability proportional to the number of points.
2. **Reuse.** A random subsample of the locations that already have charging points and a free one, drawn by weight.
3. **Open a new point.** A location is drawn by weight and gets one additional charging point.

### Vehicle-wise placement

Used for `home_apartment` and `work` ({py:func}`r4mu_geolis.use_case_helpers.distribute_charging_events_per_vehicle`).
A real vehicle charges at the same home or work location every time, so all events of one vehicle share one location.
The same three phases apply, but a location must have a free point in *every* time window of the vehicle. If a new
location is opened it gets as many points as the worst overlap of the vehicle's windows requires (usually one). The
reuse and the search for existing locations are capped so that the cost does not grow quadratically with the number of
vehicles.

For `work`, `work_max_charging_points` limits the points per location: no point is opened at a location that has
reached the limit, but free capacity of existing points is still reused. Without it, single large employers would
collect thousands of points.

### One- and two-family houses

`home_detached` ({py:func}`r4mu_geolis.use_case_helpers.distribute_charging_events_household_capped`) has no time
sharing to model: an address has one or two households, and every vehicle gets its own wallbox. Each vehicle therefore
draws one address by weight, and an address can take up to `home_detached_max_points` vehicles (addresses are filled
in tiers: first all up to one point, then up to two). Vehicles for which no address is below the limit are *not*
placed there but handed over to the `home_apartment` run, which places them on the municipality's multi-family
buildings. Real wallboxes carried forward from an earlier scenario year are preferred.

### Street charging

`public` handles two populations: street parking at home (the vehicles of residents without a private wallbox,
placed on the residential candidates) and street parking at points of interest. After the placement,
{py:func}`r4mu_geolis.use_case_helpers.postprocess_public_demands` moves each home-street event to the nearest street
location within 1000 m that has a free point for the event's whole time window and recomputes the number of points of
every location as its maximum simultaneous occupancy.

### Retail and fast charging

The `retail` use case also takes the fast-charging (`urban_fast`) events that are parked at shopping locations, so
that these are counted at the retail locations; `hpc_urban` places the remaining `urban_fast` events. `highway_fast`
events are placed on the motorway candidates. Because the events of a municipality are placed inside the municipality,
highway charging concentrates there (see {doc}`limitations`).

## 4. Installed power

The result of a location is its number of `charging_points` and the mean power per point,
`average_charging_capacity`. The installed power `charging_points × average_charging_capacity` is the **peak of the
simultaneously needed nominal power** of the events placed at the location, but never less than the power with which
the location was seeded (real BNetzA or previous-year capacity)
({py:func}`r4mu_geolis.use_case_helpers.installed_capacity_from_peak`). The rule does not depend on the order in which
the events are placed.

## 5. Scenario years and location identity

A scenario year after the first one uses the result of the previous year instead of the BNetzA register
(`previous_scenario_dir`): the candidates are seeded with the locations of the previous year, matched by exact
`candidate_uid` ({py:mod}`r4mu_geolis.location_registry`). The placement then fills the carried-over locations first.

A persistent registry (`location_registry_path`) keeps the mapping `candidate_uid` → `location_id`, so a location
that was placed in an earlier year keeps its `location_id` in later years; only new locations get new ids. The
registry is specific to one chain: the default 2024 scenario uses its own registry and never mixes with the registry of
the 2024 → 2037 → 2045 chain.

## 6. Reproducibility

All random draws start from `random_seed` in the config. The placement of a municipality uses a generator seeded with
`(seed, AGS)`, so the result of a municipality does not depend on the order in which the municipalities are processed
or on the number of workers. `retail` has its own generator stream (and the office flag of the multi-use scenario for
work another one), so these results do not depend on how many random numbers the other use cases consumed.

The results are one realisation of the random draw, not an expected value.

## 7. Running many municipalities

Municipalities are processed in a multiprocessing pool. Their order is shuffled so that the large ones are spread
between the small ones, and municipalities with more than 100,000 vehicles are throttled to two concurrently processed
cities because of their memory demand. A use case that raises an exception in a municipality does not lose the other
use cases: a `FAILED_<use_case>.txt` marker with the traceback is written, and `verify` reports it.

## 8. Multi-use charging

The multi-use concept lets street-charging events be served at retail (or work) locations that already exist, within
a time shift of at most `flexibility_multi_use` steps (4 steps are one hour). Events that find no free point are left
for the public use case.

- **Multi-use at retail** (`use_case_multi_use = retail`) is part of the pipeline: `run` hands the street events that
  could not be served at retail on to `public`. The total number of events is unchanged; the events that retail
  serves are taken from `public`, and retail opens no additional points for them.
- **Multi-use at work** (`use_case_multi_use = work`) exists as a function
  ({py:func}`r4mu_geolis.use_case.work` with `office_data`): the work events are flagged as office parking with the
  probability `share_office_parking` and placed on office or other work candidates, and street events are offered
  the office locations. `run` does not supply office candidates, so this mode is not available through the command
  line.

It is switched off by default (`multi_use_concept = false`).
