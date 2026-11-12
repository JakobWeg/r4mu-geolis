# r4mu-geolis

Spatial allocation of charging points and charging events for German electric-vehicle fleets.

`r4mu-geolis` takes simulated driving profiles of electric vehicles (from [SimBEV](https://github.com/rl-institut/simbev))
and places every charging event of every vehicle onto a concrete charging location, for each of the roughly
10,700 German municipalities and for several scenario years (default: 2024, 2037, 2045). It was developed in the
R4MU project (Retail4Multi-Use) at the Reiner Lemoine Institut.

For every use case a pool of candidate locations is used:

| Use case | Candidate locations |
|---|---|
| `home_detached` / `home_apartment` | residential buildings (one-/two-family houses, multi-family houses) |
| `work` | employer buildings, weighted by estimated employees |
| `retail`, `urban_fast`, `public` (street) | retail parking, urban fast-charging sites, street parking / points of interest |
| `highway_fast` | motorway service areas |
| `depot` | commercial depots |

Existing public infrastructure (BNetzA charging-point register) and, in a scenario chain, the locations of the
previous scenario year are filled first, so that a location keeps its identity from year to year.

## Pipeline

```
SimBEV profiles ─┐
vehicle counts   ├─ run ──► raw results per municipality ─ consolidate ──► six normalised Parquet tables ─ verify
candidate layers ┘
```

1. **`run`** (`r4mu_geolis.run_de`): for each municipality, samples vehicles from the profile pool, distributes the
   charging events over the candidate locations of every use case, and derives charging points and installed power.
2. **`consolidate`** (`r4mu_geolis.consolidate_chunked`): merges the raw results in checkpointed batches into
   `ev_pool`, `ev_count_municipality`, `ev_mapping_ev_municipality`, `ev_event`, `ev_mapping_event_location` and
   `ev_charging_location`, and builds the evaluation and data-quality reports.
3. **`verify`** (`r4mu_geolis.verify_year_output`): checks that all tables are complete (every event placed exactly once,
   no unused location, no failed use case).

## Installation

```bash
conda env create -f environment.yml
conda activate r4mu-geolis
pip install -e .
```

Tested with Python 3.13, pandas 3, numpy 2, geopandas 1.1 and pyarrow 25. Parts of the pipeline use a lot of memory
(the largest cities need more than 100 GB for a single municipality); a full run takes several days.

## Data

The input data are not part of this repository (some are licensed). Paths are set in the scenario configuration
(`scenario/config_DE.cfg`) and are relative to the project root:

| Input | Config key | Content |
|---|---|---|
| Candidate layers | `data_dir` | `1_home_detached.gpkg`, `2_home_apartment.gpkg`, `3_work.gpkg`, `4a_urban_fast.gpkg`, `4b_highway_fast.gpkg`, `5_retail.gpkg`, `6_street.gpkg`, `7_depot.gpkg`; point layers with the columns `id`, `osm_key`, `Weight` (derived from OpenStreetMap and INFAS 360 / BKG address data) |
| Driving profiles | `simbev_pool_dir` | SimBEV output of the scenario year, one sub-folder per RegioStaR7 type |
| Vehicle counts | `vehicle_input_file` | `scenario/input_vehicles_<year>.xlsx`: electric vehicles per municipality and car type |
| Existing infrastructure | `existing_infrastructure_*` | BNetzA charging-point register (the 2024 scenario uses the Zenodo snapshot of 2024-12-01) |
| Municipality boundaries | `municipality_boundaries` | VG250, downloaded automatically if missing |

## Usage

Run all commands from the project root.

```bash
# default scenario (2024), two municipalities only (quick test)
python -m r4mu_geolis run --ags 08222000 05314000

# whole country, one scenario year
python -m r4mu_geolis run --config_file config_DE_2024.cfg

# merge the raw result of a run into the normalised tables and check it
python -m r4mu_geolis consolidate --result_dir results/_DE_<timestamp> \
    --vehicle_input_file scenario/input_vehicles_2024.xlsx --out_dir results/normalized_DE_2024 \
    --location_registry_path data_DE_new/location_registry.parquet --config_file scenario/config_DE_2024.cfg
python -m r4mu_geolis verify 2024 results/normalized_DE_2024 results/_DE_<timestamp>

# the whole chain 2024 -> 2037 -> 2045 (later years build on the locations of the previous year)
bash scripts/run_scenario_chain.sh
```

`python -m r4mu_geolis --help` lists all commands. A scenario year is defined by a config file
(`scenario/config_DE_<year>.cfg`): vehicle counts, SimBEV profiles, existing infrastructure or previous year, and the
parameters of the placement (for example `work_max_charging_points`, `home_detached_max_points`).

## Results

`ev_charging_location` holds one row per location (`location_id`, `use_case`, `charging_points`,
`average_charging_capacity` in kW, `candidate_uid`, `is_synthetic_location`, geometry). The installed power of a
location is `charging_points × average_charging_capacity`; it is the peak of the simultaneously needed nominal power
of the events placed there. `ev_event` contains one row per driving or parking event of every distinct profile;
`ev_mapping_ev_municipality` and `ev_mapping_event_location` map profiles to municipalities and events to locations
once per vehicle instance, so sums over `ev_event` must be weighted by the number of vehicle instances per profile.

## Limitations

- Charging events of a municipality's vehicles are placed inside that municipality; highway fast charging therefore
  concentrates on one location per municipality, which can be very large in big cities.
- Municipalities without a candidate of a use case get one synthetic location at the municipality centre
  (`is_synthetic_location`).
- The share of vehicles with a one-/two-family house is set per RegioStaR7 type in SimBEV; single municipalities can
  deviate from the local building stock.
- The results are one realisation (random seed in the config), not an expected value.

## Documentation

The documentation (method, configuration, result tables, API reference) is in `docs/` and is built with Sphinx:

```bash
pip install -e ".[docs]"
sphinx-build -b html docs docs/_build/html
```

`.readthedocs.yaml` configures the build on Read the Docs.

## Tests

```bash
pytest                                       # unit tests
bash tests/regression/run_case.sh <label>    # re-computes four municipalities (needs the input data)
python tests/regression/compare_cases.py <label_a> <label_b>
```

## License

MIT, see [LICENSE](LICENSE). The input data are subject to their own licenses (OpenStreetMap: ODbL; INFAS 360 / BKG
and the BNetzA register: see the providers' terms).
