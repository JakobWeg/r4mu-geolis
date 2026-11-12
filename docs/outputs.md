# Results

`consolidate` merges the raw output of all municipalities into six normalised Parquet tables (the eGon-data target
format), plus `metadata_geolis_run.json` (scenario name, seed, SimBEV pool, previous scenario, number of locations) and
`metadata_simbev_run.json` (copied from the SimBEV pool run). Nothing is simulated again, so the result can be rebuilt
from the raw output at any time.

## Profiles and instances

`ev_id` identifies a distinct SimBEV *driving profile*, not a sampled vehicle. One profile (and its events) is shared
by many vehicle instances and by many municipalities. The mapping tables record this once per instance. As a
consequence, **sums over `ev_event` must be weighted by the number of vehicle instances of the profile**, which is
the number of rows of `ev_mapping_ev_municipality` per `ev_id`; a plain sum undercounts.

## Tables

`ev_pool`
: One row per distinct profile: `ev_id`, `rs7_id`, `type` (car type).

`ev_count_municipality`
: Number of vehicles per municipality (`ags`) and car type, with `rs7_id`.

`ev_mapping_ev_municipality`
: One row per vehicle instance: `id`, `ev_id`, `ags`.

`ev_event`
: One row per driving or parking event of every distinct profile: `event_id`, `ev_id`, `charging_use_case`,
  `location` (where the vehicle is parked), `nominal_charging_capacity_kW`, `grid_charging_power_avg_kW`,
  `battery_charging_power_avg_kW`, `soc_start`, `soc_end`, `chargingdemand_battery_kWh`,
  `chargingdemand_grid_kWh`, the time steps `park_time_timesteps`, `park_start_timesteps`, `park_end_timesteps`,
  `drive_start_timesteps`, `drive_end_timesteps`, and `consumption_kWh`.

`ev_mapping_event_location`
: Where each charging event of each vehicle instance was placed: `id`, `event_id`, `location_id`, `use_case`.

`ev_charging_location`
: One row per location: `location_id`, `use_case`, `charging_points`, `average_charging_capacity` (kW per point),
  `candidate_uid`, `is_synthetic_location` and the point `geometry`. The installed power of a location is
  `charging_points × average_charging_capacity`.

Energy is given grid-side (`chargingdemand_grid_kWh`) and battery-side (`chargingdemand_battery_kWh`); they differ by
the charging efficiency `eta_cp`. The summaries of `run` (`result_summary_DE.csv`) report grid-side energy.

## Completeness check

`verify` ({py:mod}`r4mu_geolis.verify_year_output`) exits with code 0 only if

- all six tables exist and every municipality with vehicle demand is in `ev_mapping_ev_municipality`;
- every profile in `ev_pool` has events in `ev_event`;
- `ev_charging_location` has unique location ids and a `candidate_uid` for every row;
- every charging event instance is placed exactly once: the number of rows of `ev_mapping_event_location` equals the
  sum over all charging events of the number of vehicle instances that drew the profile;
- no location is without any placement (a warning up to a limit, a failure above).

If the raw result directory is given, it also checks that there are no `FAILED_<use_case>.txt` and
`WARNING_event_loss_<use_case>.txt` markers and that every municipality has the output of every enabled use case.
The script `scripts/run_scenario_chain.sh` deletes the raw directory of a year only after this check passed.
