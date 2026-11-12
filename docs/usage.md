# Usage

Run all commands from the project root: the configuration and the data paths are relative to the working
directory. `python -m r4mu_geolis --help` lists the commands; every command forwards its remaining arguments to the
module, and the installed script `r4mu-geolis` is an alias of `python -m r4mu_geolis`.

| Command | Module | Purpose |
|---|---|---|
| `run` | {py:mod}`r4mu_geolis.run_de` | place the charging events of one scenario year |
| `consolidate` | {py:mod}`r4mu_geolis.consolidate_chunked` | merge a raw result directory into the normalised tables |
| `verify` | {py:mod}`r4mu_geolis.verify_year_output` | check a consolidated year for completeness |
| `pool-cache` | {py:mod}`r4mu_geolis.build_pool_cache` | convert the SimBEV profile pool to Parquet once |

## One scenario year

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
```

`run` writes the raw output of each municipality to `results/_DE_<timestamp>/gemeinden/<ags>/` and a
`result_summary_DE.csv`. Do not delete that directory before `consolidate` has read it.

Useful options of `run`:

`--ags <AGS ...>`
: process only these municipalities (8-digit keys).

`--limit <N>`
: process only the first N municipalities.

`--ags_file <file>`
: like `--ags`, with the keys read from a file (for resuming a run with more municipalities than fit on a command
  line).

`--result_dir <dir>`
: write into an existing results directory, for example to re-run single municipalities or use cases that are merged
  into a finished run.

`consolidate` processes the municipalities in batches, each in its own short-lived subprocess. A failed batch is
retried and only loses that batch; the state between batches is checkpointed, so running the same command again
resumes at the first unfinished batch.

## Scenario chain

A scenario year is defined by a config file `scenario/config_DE_<year>.cfg`. The chain 2024 → 2037 → 2045 is run
with

```bash
bash scripts/run_scenario_chain.sh
```

which runs, per year, the raw run, the consolidation and the completeness check. The raw directory of a year is
deleted only after the check passed (set `KEEP_RAW=1` to keep it), and a finished year is skipped when the script is
started again. Later years build on the locations of the previous year (see {doc}`method`).

## Configuration

`scenario/config_DE.cfg` is the default configuration (the 2024 scenario) and is read when no `--config_file` is
given. A scenario year differs from it only in `scenario_name`, `vehicle_input_file`, `simbev_pool_dir`,
`existing_infrastructure_gpkg` and `previous_scenario_dir`. The most important settings:

| Section | Key | Meaning |
|---|---|---|
| `[data]` | `data_dir` | nationwide candidate layers |
| | `scenario_name` | name of the scenario year; also names the candidate cache `_prepared_<scenario_name>/` |
| | `vehicle_input_file` | vehicle counts per municipality, RegioStaR7 type and car type |
| | `vehicle_classes` | car types that are sampled |
| | `simbev_pool_dir` | SimBEV profiles of the scenario year |
| | `use_existing_infrastructure` | pre-seed retail, public, hpc_urban and hpc_highway with the BNetzA register |
| | `existing_infrastructure_gpkg` | register snapshot used for the year |
| | `previous_scenario_dir` | output of the previous scenario year (empty for the first year) |
| | `location_registry_path` | persistent ledger `candidate_uid` → `location_id` of the chain |
| `[basic]` | `random_seed` | seed of all random draws |
| | `eta_cp` | charging-point efficiency (battery-side = grid-side × `eta_cp`) |
| | `n_workers` | worker processes (0 = `min(16, cpu_count() - 1)`) |
| | `multi_use_concept`, `flexibility_multi_use`, `multi_use_group`, `use_case_multi_use`, `share_office_parking` | multi-use charging, see {doc}`method` |
| `[use_cases]` | `hpc`, `public`, `home`, `work`, `retail`, `depot` | which use cases to run |
| `[uc_params]` | `charging_time_limit`, `charging_time_limit_duration`, `charging_time_limit_start`, `charging_time_limit_end` | limit the parking duration of street events within a daily window |
| | `work_max_charging_points` | upper limit of charging points per work location (0 = no limit) |
| | `home_detached_max_points` | upper limit of charging points per one-/two-family-house address (0 = no limit) |
| `[analysis]` | `build_reports`, `run_evaluation` | switches for the optional reports of `consolidate` |

The file itself documents every key in comments.

## Reports

With `build_reports = true` in the config, `consolidate` also writes `evaluation_report.xlsx` (summary by RegioStaR7
type, key figures, weekly load curves per use case), `data_quality_report.html` and `dataset_report.html`. The
report modules ({py:mod}`r4mu_geolis.reports.build_evaluation_report`,
{py:mod}`r4mu_geolis.reports.build_data_quality_report`, {py:mod}`r4mu_geolis.reports.build_dataset_report`) can also
be run on their own.
