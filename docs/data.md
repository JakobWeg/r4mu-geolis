# Input data

The input data are not part of the repository (some are licensed). Paths are set in the scenario configuration
(`scenario/config_DE.cfg`) and are relative to the project root.

| Input | Config key | Content |
|---|---|---|
| Candidate layers | `data_dir` | Nationwide point layers of the candidate locations of the use cases (`1_home_detached.gpkg`, `2_home_apartment.gpkg`, `3_work.gpkg`, `4a_urban_fast.gpkg`, `4b_highway_fast.gpkg`, `5_retail.gpkg`, `6_street.gpkg`, `7_depot.gpkg`) with the columns `id`, `osm_key`, `Weight`. Derived from OpenStreetMap and INFAS 360 / BKG address data. |
| Driving profiles | `simbev_pool_dir` | SimBEV output of the scenario year, one sub-folder per RegioStaR7 type (`LR_Klein`, `LR_Mitte`, `LR_Zentr`, `SR_Gross`, `SR_Klein`, `SR_Metro`, `SR_Mitte`). |
| Vehicle counts | `vehicle_input_file` | `scenario/input_vehicles_<year>.xlsx`: electric vehicles per municipality, RegioStaR7 type and car type. |
| Existing infrastructure | `existing_infrastructure_*` | BNetzA charging-point register (the 2024 scenario uses the Zenodo snapshot of 2024-12-01). |
| Municipality boundaries | `municipality_boundaries` | BKG VG250; downloaded automatically if the file is missing. |

## Candidate preparation

Before the first run of a scenario year, the candidate layers are prepared once
({py:func}`r4mu_geolis.data_de_candidates.prepare_candidates`): polygons are reduced to a representative point, the
points are joined to the VG250 municipality polygons and the result is written as a Parquet dataset partitioned by
the municipality key (AGS). Workers then only read the small partition of their own municipality.

The preparation is cached per scenario year in `<data_dir>/_prepared_<scenario_name>/`. The cache is year-specific
because the seeding with existing infrastructure differs from year to year.

## SimBEV profile pool

The raw SimBEV profiles are CSV files. They are converted once into a Parquet cache next to the pool
({py:func}`r4mu_geolis.vehicle_input.prepare_pool_cache`) so that no municipality has to parse a profile that another
one already used. Vehicle classes that are sampled are set with `vehicle_classes` in the config; heavy-duty trucks
are not part of the default set.

## Licenses of the inputs

The input data are subject to their own licenses (OpenStreetMap: ODbL; INFAS 360 / BKG and the BNetzA register: see
the providers' terms).
