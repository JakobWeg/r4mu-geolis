# r4mu-geolis

Spatial allocation of charging points and charging events for German electric-vehicle fleets.

`r4mu-geolis` takes simulated driving profiles of electric vehicles (from
[SimBEV](https://github.com/rl-institut/simbev)) and places every charging event of every vehicle onto a
concrete charging location, for each of the roughly 10,700 German municipalities and for several scenario years
(default: 2024, 2037, 2045). It was developed in the R4MU project (Retail4Multi-Use) at the Reiner Lemoine
Institut.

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

```text
SimBEV profiles ─┐
vehicle counts   ├─ run ──► raw results per municipality ─ consolidate ──► six normalised Parquet tables ─ verify
candidate layers ┘
```

1. **`run`** ({py:mod}`r4mu_geolis.run_de`): for each municipality, samples vehicles from the profile pool,
   distributes the charging events over the candidate locations of every use case, and derives charging points and
   installed power.
2. **`consolidate`** ({py:mod}`r4mu_geolis.consolidate_chunked`): merges the raw results in checkpointed batches
   into six normalised tables and optionally builds the evaluation and data-quality reports.
3. **`verify`** ({py:mod}`r4mu_geolis.verify_year_output`): checks that all tables are complete (every event placed
   exactly once, no unused location, no failed use case).

## Where to go next

- **Getting started:** {doc}`installation`, {doc}`data` and {doc}`usage` describe how to set up the project, which
  inputs it needs and how to run it.
- **How it works:** {doc}`method` explains how vehicles are sampled and how events are placed.
- **Results:** {doc}`outputs` documents the result tables and the checks on them; {doc}`limitations` lists what the
  data can and cannot tell.
- **Development:** {doc}`development` covers tests and the regression check; {doc}`api/index` is the code reference.

```{toctree}
:maxdepth: 2
:hidden:

installation
data
usage
method
outputs
limitations
development
api/index
```
