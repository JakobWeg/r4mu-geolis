"""Candidate location layers for the nationwide (run_de.py) runs.

One-time preprocessing of the data_DE candidate layers: each layer is loaded once, polygons are reduced to a
representative point, the points are spatially joined to the VG250 Gemeinde polygons and the result is written
as a Parquet dataset partitioned by AGS. Optionally the layers are pre-seeded with existing infrastructure
(BNetzA register, see existing_infrastructure.py) or with the locations of a previous scenario year (see
location_registry.py).

Entry points: prepare_candidates() (once per run) and load_candidates() (per Gemeinde, in the workers).
Workers read only their own Gemeinde's small partition instead of doing a spatial join per task, and nothing
nationwide has to be pickled into each worker process under Windows' multiprocessing "spawn".
"""
import pathlib
import shutil
from collections.abc import Iterable

import geopandas as gpd
import pandas as pd

from r4mu_geolis import existing_infrastructure as ei
from r4mu_geolis import location_registry as lr
from r4mu_geolis import utility

# Public use cases that the BNetzA register can pre-seed (home/work are private charging and not in the
# register), and the weight column each one uses (see LAYER_CONFIG below).
EXISTING_INFRASTRUCTURE_LAYERS = {"retail", "public_poi", "hpc_urban", "hpc_rural"}
EXISTING_INFRASTRUCTURE_WEIGHT_COLUMN = {
    "retail": "weight",
    "public_poi": "weight",
    "hpc_urban": "weight",
    "hpc_rural": "weight",
}

# Layer key -> use_case tag that a previous scenario's ev_charging_location output uses for this layer's
# locations (used to look up a layer's own prior-scenario locations in prepare_candidates()). These are the
# output spec names (consolidate.py translates hpc_urban/hpc_highway/public before writing), not
# run_de.py's internal names. A wrong name here makes the use_case filter match nothing, so no existing
# locations would be seeded for that layer.
LAYER_KEY_TO_USE_CASE = {
    "home_apartment": "home_apartment",
    "home_detached": "home_detached",
    "work": "work",
    "retail": "retail",
    "depot": "depot",
    "public_poi": "street",
    "hpc_urban": "urban_fast",
    "hpc_rural": "highway_fast",
}

# Per layer: which file in data_dir to load. Each file holds only point or polygon geometry and ONE weight
# column "weight" (publication format {n}_{use_case}.gpkg, weights scaled to a max of 1, see
# geodata_minimal), which use_case.py reads for every use case. A column "Weight" is renamed on load.
LAYER_CONFIG = {
    "home_detached": {"file": "1_home_detached.gpkg"},
    "home_apartment": {"file": "2_home_apartment.gpkg"},
    "work": {"file": "3_work.gpkg"},
    "hpc_urban": {"file": "4a_urban_fast.gpkg"},
    "hpc_rural": {"file": "4b_highway_fast.gpkg"},
    "retail": {"file": "5_retail.gpkg"},
    "public_poi": {"file": "6_street.gpkg"},
    "depot": {"file": "7_depot.gpkg"},
}

TARGET_CRS = 3035

# candidate_uid prefix of the residential buildings on which public()'s home_street pass places
# street-parking residents (they come from the home_apartment layer).
HOME_STREET_UID_PREFIX = "home_apartment_"


def _to_representative_points(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Replace Polygon/MultiPolygon geometries by their centroid, leaving other geometries unchanged."""
    is_polygon = gdf.geometry.geom_type.isin(["Polygon", "MultiPolygon"])
    if is_polygon.any():
        gdf = gdf.copy()
        gdf.loc[is_polygon, "geometry"] = gdf.loc[is_polygon, "geometry"].centroid
    return gdf


def load_layer(data_dir: str | pathlib.Path, layer_key: str) -> gpd.GeoDataFrame:
    """Load one candidate layer from data_dir as point geometries with weight and candidate_uid.

    Parameters
    ----------
    data_dir : str or pathlib.Path
        Directory with the layer files (see LAYER_CONFIG).
    layer_key : str
        Key of LAYER_CONFIG, e.g. "retail" or "hpc_urban".

    Returns
    -------
    geopandas.GeoDataFrame
        Columns weight, geometry (points) and candidate_uid ("<layer_key>_<row position in the file>").

    Notes
    -----
    candidate_uid is only stable across scenario years while the layer files keep their row order.
    """
    path = pathlib.Path(data_dir) / LAYER_CONFIG[layer_key]["file"]
    gdf = gpd.read_file(path).rename(columns={"Weight": "weight"})
    if "weight" not in gdf.columns:
        raise ValueError(f"{path} has no 'weight' column (found: {list(gdf.columns)})")
    gdf = gdf[["weight", "geometry"]]
    gdf = _to_representative_points(gdf)
    # Deterministic candidate identity (layer + row position in the source file); it lets
    # location_registry.py recognize the same candidate in different scenario years. This requires
    # that the *.gpkg files keep their row order between scenario years.
    gdf = gdf.reset_index(drop=True)
    gdf["candidate_uid"] = [f"{layer_key}_{i}" for i in range(len(gdf))]
    return gdf


def assign_ags(gdf: gpd.GeoDataFrame, municipalities: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Add the AGS of the containing Gemeinde to each point (inner join: points outside all are dropped)."""
    joined = gpd.sjoin(gdf, municipalities[["AGS", "geometry"]], how="inner", predicate="within")
    return joined.drop(columns=["index_right"])


def prepare_candidates(data_dir: str | pathlib.Path, prepared_dir: str | pathlib.Path, municipalities: gpd.GeoDataFrame, layer_keys: Iterable[str],
                        existing_infrastructure_path: str | pathlib.Path | None = None, previous_scenario_dir: str | pathlib.Path | None = None) -> None:
    """Prepare the candidate layers as Parquet datasets partitioned by AGS.

    Each layer is loaded, optionally pre-seeded, spatially joined to the Gemeinden and written to
    prepared_dir/<layer_key>/AGS=<ags>/. Layers that already have a non-empty dataset are skipped.

    With existing_infrastructure_path, the layers retail, public_poi, hpc_urban and hpc_rural are pre-seeded
    from the BNetzA register (see existing_infrastructure.py). With previous_scenario_dir, every requested
    layer is instead pre-seeded from the locations the previous scenario placed for it, matched by exact
    candidate_uid (see location_registry.py). This covers all 8 layers, not only the four public ones, and
    keeps locations consistent in a scenario chain; BNetzA data is carried along implicitly.

    Parameters
    ----------
    data_dir : str or pathlib.Path
        Directory with the layer files (see LAYER_CONFIG).
    prepared_dir : str or pathlib.Path
        Output directory of the partitioned datasets.
    municipalities : geopandas.GeoDataFrame
        VG250 Gemeinde polygons with columns AGS and geometry, in the same CRS as the layers.
    layer_keys : iterable of str
        Layers to prepare (keys of LAYER_CONFIG).
    existing_infrastructure_path : str or pathlib.Path, optional
        GeoPackage with BNetzA facilities (see existing_infrastructure.py).
    previous_scenario_dir : str or pathlib.Path, optional
        Output directory (``normalized_...``) of an earlier scenario year, containing
        ev_charging_location.parquet.
        Mutually exclusive with existing_infrastructure_path.

    Returns
    -------
    None
        The datasets are written to disk.
    """
    assert not (existing_infrastructure_path and previous_scenario_dir), (
        "existing_infrastructure_path and previous_scenario_dir would both "
        "write existing_points/existing_capacity_kw - pass only one (a later "
        "scenario's previous_scenario_dir already carries BNetzA forward "
        "from whichever earlier run applied it)"
    )
    prepared_dir = pathlib.Path(prepared_dir)

    existing_matches = {}
    base_cache = {}
    needs_existing = existing_infrastructure_path and (EXISTING_INFRASTRUCTURE_LAYERS & set(layer_keys))
    already_prepared = {lk for lk in layer_keys if (prepared_dir / lk).is_dir() and any((prepared_dir / lk).iterdir())}
    if needs_existing and (EXISTING_INFRASTRUCTURE_LAYERS & set(layer_keys)) - already_prepared:
        utility.safe_print("--- loading existing charging infrastructure (BNetzA Ladesaeulenregister) ---")
        existing_gdf = ei.load_existing_infrastructure(existing_infrastructure_path)
        base_cache = {lk: load_layer(data_dir, lk) for lk in EXISTING_INFRASTRUCTURE_LAYERS}
        existing_matches = ei.categorize_and_match(
            existing_gdf, base_cache["retail"], base_cache["public_poi"],
            base_cache["hpc_urban"], base_cache["hpc_rural"],
        )

    previous_locations_by_layer = {}
    previous_home_street = None
    if previous_scenario_dir and (set(layer_keys) - already_prepared):
        utility.safe_print(f"--- loading previous scenario's locations from {previous_scenario_dir} ---")
        # Geometry is required so that previous locations without a matching candidate can be re-appended
        # as new rows by merge_previous_scenario_into_candidates().
        prev_locations = gpd.read_parquet(
            pathlib.Path(previous_scenario_dir) / "ev_charging_location.parquet",
            columns=["candidate_uid", "charging_points", "average_charging_capacity", "use_case", "geometry"],
        )
        for layer_key, use_case in LAYER_KEY_TO_USE_CASE.items():
            previous_locations_by_layer[layer_key] = prev_locations[prev_locations["use_case"] == use_case]
        # use_case "street" holds two kinds of locations: real street POIs (public_poi_*, bnetza_*,
        # synthetic centres) and home-street locations on residential buildings (candidate_uid
        # "home_apartment_<N>"). The latter must not enter the public_poi pool (non-home events would be
        # placed on residential buildings); they seed public()'s home_street pass through the
        # home_apartment layer instead (see location_registry.seed_home_street_columns).
        street_prev = previous_locations_by_layer.get("public_poi")
        if street_prev is not None:
            is_home_street = street_prev["candidate_uid"].astype(str).str.startswith(HOME_STREET_UID_PREFIX)
            previous_locations_by_layer["public_poi"] = street_prev[~is_home_street]
            previous_home_street = street_prev[is_home_street]

    for layer_key in layer_keys:
        layer_dir = prepared_dir / layer_key
        if layer_dir.is_dir() and any(layer_dir.iterdir()):
            utility.safe_print(f"--- candidate layer '{layer_key}' already prepared, skipping ---")
            continue

        utility.safe_print(f"--- preparing candidate layer '{layer_key}' ---")
        gdf = base_cache.get(layer_key) if layer_key in base_cache else load_layer(data_dir, layer_key)

        if layer_key in existing_matches:
            gdf = ei.merge_existing_into_candidates(
                gdf, existing_matches[layer_key], weight_column=EXISTING_INFRASTRUCTURE_WEIGHT_COLUMN[layer_key]
            )
        if layer_key in previous_locations_by_layer:
            gdf = lr.merge_previous_scenario_into_candidates(gdf, previous_locations_by_layer[layer_key])
        if layer_key == "home_apartment" and previous_scenario_dir:
            gdf = lr.seed_home_street_columns(gdf, previous_home_street)

        joined = assign_ags(gdf, municipalities)

        df = pd.DataFrame(joined.drop(columns=["geometry"]))
        df["x"] = joined.geometry.x.values
        df["y"] = joined.geometry.y.values
        # Sort by Gemeinde (stable): the writer opens a new file per partition per written batch, so an
        # unsorted source would produce a huge number of tiny files instead of one file per Gemeinde.
        df = df.sort_values("AGS", kind="stable").reset_index(drop=True)

        # Write to a temp directory and rename at the end, so that a crash cannot leave a half-written
        # layer directory that the "already prepared" check above would accept.
        tmp_dir = prepared_dir / f"{layer_key}.__writing__"
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)
        tmp_dir.mkdir(parents=True, exist_ok=True)
        df.to_parquet(tmp_dir, engine="pyarrow", partition_cols=["AGS"], index=False, max_partitions=12000)
        if layer_dir.exists():
            shutil.rmtree(layer_dir)  # only an empty directory can exist here (see check above)
        utility.replace_with_retry(tmp_dir, layer_dir)
        utility.safe_print(f"--- '{layer_key}': {len(df)}/{len(gdf)} candidates matched, written to {layer_dir} ---")


def load_candidates(prepared_dir: str | pathlib.Path, layer_key: str, ags: str) -> gpd.GeoDataFrame:
    """Read one Gemeinde's candidates of one layer from the prepared dataset.

    Parameters
    ----------
    prepared_dir : str or pathlib.Path
        Directory written by prepare_candidates().
    layer_key : str
        Layer to read.
    ags : str
        Gemeinde key (8-digit AGS).

    Returns
    -------
    geopandas.GeoDataFrame
        Candidates in EPSG:3035 with weight, candidate_uid, the AGS partition column, any seeded existing_*
        columns and point geometry; an empty frame with columns weight and geometry if the Gemeinde has
        no candidates.
    """
    attr_columns = ["weight"]
    partition_dir = pathlib.Path(prepared_dir) / layer_key / f"AGS={ags}"

    if not partition_dir.is_dir():
        return gpd.GeoDataFrame(columns=attr_columns + ["geometry"], geometry="geometry", crs=TARGET_CRS)

    df = pd.read_parquet(partition_dir, engine="pyarrow")
    geometry = gpd.points_from_xy(df["x"], df["y"])
    gdf = gpd.GeoDataFrame(df.drop(columns=["x", "y"]), geometry=geometry, crs=TARGET_CRS)

    return gdf.reset_index(drop=True)
