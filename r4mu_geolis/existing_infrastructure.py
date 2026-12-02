"""Existing public charging infrastructure (BNetzA Ladesaeulenregister) for pre-seeding candidates.

Converts the BNetzA register (official Excel export or the Zenodo "FAIR Charging Station" package) to a
GeoPackage, assigns every facility to a public use case (retail, public_poi/street, hpc_urban, hpc_rural/
highway) and its nearest candidate location, and merges the result into the candidate layers as
existing_points / existing_capacity_kw. Not applicable to home/work, which are private infrastructure.

Used by data_de_candidates.prepare_candidates(). distribute_charging_events() already prefers reusing a
location with free capacity over opening a new one, so seeding the starting charging_points /
average_charging_capacity of a candidate is all that is needed to fill existing infrastructure first.
"""
import pathlib

import geopandas as gpd
import numpy as np
import pandas as pd

from r4mu_geolis import utility

TARGET_CRS = 3035  # ETRS89 / LAEA Europe (metres), same CRS as the candidate layers
MATCH_RADIUS_M = 50  # max distance (m) between a facility and a candidate to count as matched
RETAIL_PREFERENCE_RATIO = 2.0  # slow facility goes to retail only if retail is this much closer than street

REGISTER_HEADER_ROW = 10  # zero-based header row of the BNetzA Excel export


def convert_register_to_gpkg(xlsx_path: str | pathlib.Path, gpkg_path: str | pathlib.Path) -> pathlib.Path:
    """Convert the BNetzA Excel export to a GeoPackage (one-time, no-op if it already exists).

    Only facilities with Status "In Betrieb" are kept. The GeoPackage is much faster to read than the Excel
    file and is the input of load_existing_infrastructure().

    Parameters
    ----------
    xlsx_path : str or pathlib.Path
        BNetzA Ladesaeulenregister Excel export.
    gpkg_path : str or pathlib.Path
        Output GeoPackage.

    Returns
    -------
    pathlib.Path
        gpkg_path. Columns: facility_id, existing_points (charging points), existing_capacity_kw_total
        (rated power of the whole facility, kW), kind ("Normalladeeinrichtung" / "Schnellladeeinrichtung"),
        existing_capacity_kw (average kW per charging point) and point geometry in EPSG:3035.
    """
    gpkg_path = pathlib.Path(gpkg_path)
    if gpkg_path.is_file():
        return gpkg_path

    utility.safe_print(f"--- converting {xlsx_path} to {gpkg_path} ---")
    df = pd.read_excel(xlsx_path, header=REGISTER_HEADER_ROW)
    df = df.loc[df["Status"] == "In Betrieb"].copy()

    lat = df["Breitengrad"].astype(str).str.replace(",", ".", regex=False).astype(float)
    lon = df["Längengrad"].astype(str).str.replace(",", ".", regex=False).astype(float)

    keep = df[["Ladeeinrichtungs-ID", "Anzahl Ladepunkte", "Nennleistung Ladeeinrichtung [kW]",
               "Art der Ladeeinrichtung"]].rename(columns={
        "Ladeeinrichtungs-ID": "facility_id",
        "Anzahl Ladepunkte": "existing_points",
        "Nennleistung Ladeeinrichtung [kW]": "existing_capacity_kw_total",
        "Art der Ladeeinrichtung": "kind",
    })
    gdf = gpd.GeoDataFrame(keep, geometry=gpd.points_from_xy(lon, lat), crs=4326)
    gdf = gdf.dropna(subset=["geometry"]).to_crs(TARGET_CRS)
    # "Nennleistung Ladeeinrichtung" is the total rated power of the facility, not per charging point;
    # divide to get the average per-point capacity used as average_charging_capacity in the model.
    gdf["existing_capacity_kw"] = gdf["existing_capacity_kw_total"] / gdf["existing_points"].replace(0, 1)

    gpkg_path.parent.mkdir(parents=True, exist_ok=True)
    gdf.to_file(gpkg_path, driver="GPKG")
    utility.safe_print(f"--- converted {len(gdf)} existing charging facilities to {gpkg_path} ---")
    return gpkg_path


def convert_zenodo_register_to_gpkg(zenodo_dir: str | pathlib.Path, gpkg_path: str | pathlib.Path) -> pathlib.Path:
    """Convert the Zenodo "FAIR Charging Station data package" to a GeoPackage (one-time, no-op if it exists).

    The package (DOI 10.5281/zenodo.14587399) holds the BNetzA register as of 2024-12-01. It is converted to
    the same GeoPackage schema as convert_register_to_gpkg(), so categorize_and_match() and
    merge_existing_into_candidates() do not depend on the source. It is used for the 2024 scenario because
    BNetzA only publishes its current snapshot.

    Parameters
    ----------
    zenodo_dir : str or pathlib.Path
        Directory with the extracted CSVs bnetza_charging_columns_01_12_2024.csv,
        bnetza_charging_points_01_12_2024.csv and bnetza_locations_01_12_2024.csv.
    gpkg_path : str or pathlib.Path
        Output GeoPackage.

    Returns
    -------
    pathlib.Path
        gpkg_path. Same columns as convert_register_to_gpkg().
    """
    gpkg_path = pathlib.Path(gpkg_path)
    if gpkg_path.is_file():
        return gpkg_path

    zenodo_dir = pathlib.Path(zenodo_dir)
    utility.safe_print(f"--- converting {zenodo_dir} to {gpkg_path} ---")
    columns = pd.read_csv(zenodo_dir / "bnetza_charging_columns_01_12_2024.csv")
    points = pd.read_csv(zenodo_dir / "bnetza_charging_points_01_12_2024.csv")
    locations = pd.read_csv(zenodo_dir / "bnetza_locations_01_12_2024.csv")

    # One row per charging column (Ladeeinrichtung), as in the raw BNetzA export. existing_points is
    # derived by counting the rows of the points table per column_id.
    existing_points = points.groupby("column_id").size().rename("existing_points")
    columns = columns.merge(existing_points, left_on="id", right_index=True, how="left")
    columns["existing_points"] = columns["existing_points"].fillna(0).astype(int)

    columns = columns.merge(
        locations[["id", "latitude", "longitude"]].rename(columns={"id": "location_id"}),
        on="location_id", how="left",
    )

    keep = columns[["id", "existing_points", "net_capacity", "column_type", "latitude", "longitude"]].rename(
        columns={"id": "facility_id", "net_capacity": "existing_capacity_kw_total"}
    )
    # column_type is "regular" or "fast"; map it to the "kind" values used for the Excel source.
    keep["kind"] = keep["column_type"].map({"regular": "Normalladeeinrichtung", "fast": "Schnellladeeinrichtung"})
    keep = keep.drop(columns=["column_type"])

    gdf = gpd.GeoDataFrame(keep, geometry=gpd.points_from_xy(keep["longitude"], keep["latitude"]), crs=4326)
    gdf = gdf.drop(columns=["latitude", "longitude"]).dropna(subset=["geometry"]).to_crs(TARGET_CRS)
    # net_capacity is the total rated power of the station; divide to get the average per-point capacity.
    gdf["existing_capacity_kw"] = gdf["existing_capacity_kw_total"] / gdf["existing_points"].replace(0, 1)

    gpkg_path.parent.mkdir(parents=True, exist_ok=True)
    gdf.to_file(gpkg_path, driver="GPKG")
    utility.safe_print(f"--- converted {len(gdf)} existing charging facilities to {gpkg_path} ---")
    return gpkg_path


def load_existing_infrastructure(gpkg_path: str | pathlib.Path) -> gpd.GeoDataFrame:
    """Read the existing-infrastructure GeoPackage written by one of the convert_*_to_gpkg() functions."""
    return gpd.read_file(gpkg_path)


def _nearest_match(points: gpd.GeoDataFrame, candidates: gpd.GeoDataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Find the nearest candidate for each point.

    Parameters
    ----------
    points : geopandas.GeoDataFrame
        Points to match (projected CRS, distances in metres).
    candidates : geopandas.GeoDataFrame
        Candidate locations.

    Returns
    -------
    tuple of numpy.ndarray
        (cand_idx, dist): positional index into `candidates` and distance (m) of the nearest candidate per
        point. -1 and inf if there are no candidates or no points.
    """
    n = len(points)
    if candidates.empty or n == 0:
        return np.full(n, -1), np.full(n, np.inf)

    cand = candidates[["geometry"]].reset_index(drop=True)
    cand["cand_idx"] = np.arange(len(cand))
    joined = gpd.sjoin_nearest(points[["geometry"]].reset_index(drop=True), cand, how="left", distance_col="dist")
    joined = joined[~joined.index.duplicated(keep="first")].sort_index()
    return joined["cand_idx"].fillna(-1).astype(int).to_numpy(), joined["dist"].fillna(np.inf).to_numpy()


def categorize_and_match(existing_gdf: gpd.GeoDataFrame, retail_candidates: gpd.GeoDataFrame,
                          street_candidates: gpd.GeoDataFrame, hpc_urban_candidates: gpd.GeoDataFrame,
                          hpc_rural_candidates: gpd.GeoDataFrame, match_radius: float = MATCH_RADIUS_M,
                          retail_preference_ratio: float = RETAIL_PREFERENCE_RATIO) -> dict:
    """Assign each existing facility to a public use case and to its nearest candidate.

    "Normalladeeinrichtung" (slow/AC) goes to retail only if the nearest retail candidate is closer than
    match_radius and at least retail_preference_ratio times closer than the nearest street candidate, so an
    ordinary curbside charger near a shop is not classified as retail; otherwise to public_poi (street).
    "Schnellladeeinrichtung" (fast/DC) goes to hpc_urban or hpc_rural, whichever candidate is nearer.
    A facility with no candidate within match_radius is kept with cand_idx = -1 so that
    merge_existing_into_candidates() can append it as a new candidate (unmatched slow facilities go to
    public_poi, unmatched fast ones to hpc_urban). Facilities of any other kind are ignored.

    Parameters
    ----------
    existing_gdf : geopandas.GeoDataFrame
        Output of load_existing_infrastructure(), in the same CRS as the candidates.
    retail_candidates, street_candidates, hpc_urban_candidates, hpc_rural_candidates : geopandas.GeoDataFrame
        Candidate layers of the four public use cases.
    match_radius : float
        Maximum facility-candidate distance in the CRS unit (m).
    retail_preference_ratio : float
        Factor by which retail must be closer than street for a slow facility to count as retail.

    Returns
    -------
    dict
        {"retail", "public_poi", "hpc_urban", "hpc_rural"} -> GeoDataFrame with columns facility_id,
        existing_points, existing_capacity_kw (kW per point), geometry and cand_idx (positional index into
        the corresponding candidate layer, -1 if unmatched).
    """
    slow = existing_gdf[existing_gdf["kind"] == "Normalladeeinrichtung"].reset_index(drop=True)
    fast = existing_gdf[existing_gdf["kind"] == "Schnellladeeinrichtung"].reset_index(drop=True)
    # facility_id lets merge_existing_into_candidates() build a candidate_uid for unmatched facilities.
    cols = ["facility_id", "existing_points", "existing_capacity_kw", "geometry"]

    retail_idx, retail_dist = _nearest_match(slow, retail_candidates)
    street_idx, street_dist = _nearest_match(slow, street_candidates)

    is_retail = (retail_dist <= match_radius) & (retail_dist * retail_preference_ratio <= street_dist)
    is_street = (~is_retail) & (street_dist <= match_radius)
    is_unmatched_slow = ~is_retail & ~is_street

    retail_df = slow.loc[is_retail, cols].assign(cand_idx=retail_idx[is_retail])
    street_df = pd.concat([
        slow.loc[is_street, cols].assign(cand_idx=street_idx[is_street]),
        slow.loc[is_unmatched_slow, cols].assign(cand_idx=-1),  # unmatched -> new street candidate
    ], ignore_index=True)

    urban_idx, urban_dist = _nearest_match(fast, hpc_urban_candidates)
    rural_idx, rural_dist = _nearest_match(fast, hpc_rural_candidates)
    is_urban = (urban_dist <= match_radius) & (urban_dist <= rural_dist)
    is_rural = (~is_urban) & (rural_dist <= match_radius)
    is_unmatched_fast = ~is_urban & ~is_rural

    urban_df = pd.concat([
        fast.loc[is_urban, cols].assign(cand_idx=urban_idx[is_urban]),
        fast.loc[is_unmatched_fast, cols].assign(cand_idx=-1),  # unmatched -> new urban hpc candidate
    ], ignore_index=True)
    rural_df = fast.loc[is_rural, cols].assign(cand_idx=rural_idx[is_rural]).reset_index(drop=True)

    crs = existing_gdf.crs
    return {
        "retail": gpd.GeoDataFrame(retail_df, geometry="geometry", crs=crs),
        "public_poi": gpd.GeoDataFrame(street_df, geometry="geometry", crs=crs),
        "hpc_urban": gpd.GeoDataFrame(urban_df, geometry="geometry", crs=crs),
        "hpc_rural": gpd.GeoDataFrame(rural_df, geometry="geometry", crs=crs),
    }


def merge_existing_into_candidates(candidates: gpd.GeoDataFrame, matches: gpd.GeoDataFrame,
                                    weight_column: str) -> gpd.GeoDataFrame:
    """Seed candidates with existing infrastructure and append unmatched facilities as new candidates.

    Matched facilities are summed per candidate into existing_points; existing_capacity_kw is the average
    capacity weighted by point count. Unmatched facilities (cand_idx == -1) become new candidate rows so that
    no real infrastructure is dropped; their candidate_uid is "bnetza_<facility_id>" and their weight is the
    smallest positive weight of the layer, so they can still receive additional points if demand exceeds
    what they have.

    Parameters
    ----------
    candidates : geopandas.GeoDataFrame
        Candidate layer (one entry of data_de_candidates.LAYER_CONFIG).
    matches : geopandas.GeoDataFrame
        The entry of categorize_and_match()'s result for this layer.
    weight_column : str
        Name of the candidate weight column; None or a missing column skips the weight of new rows.

    Returns
    -------
    geopandas.GeoDataFrame
        Candidates with existing_points (int) and existing_capacity_kw (kW per point) plus the appended rows
        (columns not known for them are NaN).
    """
    crs = candidates.crs
    candidates = candidates.reset_index(drop=True).copy()
    candidates["existing_points"] = 0
    candidates["existing_capacity_kw"] = 0.0

    matched = matches[matches["cand_idx"] >= 0]
    if not matched.empty:
        grouped = matched.groupby("cand_idx")
        existing_points = grouped["existing_points"].sum()
        existing_capacity_kw = grouped.apply(lambda g: np.average(g["existing_capacity_kw"], weights=g["existing_points"]))
        candidates.loc[existing_points.index, "existing_points"] = existing_points.astype(int)
        candidates.loc[existing_capacity_kw.index, "existing_capacity_kw"] = existing_capacity_kw

    unmatched = matches[matches["cand_idx"] == -1]
    if not unmatched.empty:
        new_rows = gpd.GeoDataFrame(
            {"existing_points": unmatched["existing_points"].to_numpy(),
             "existing_capacity_kw": unmatched["existing_capacity_kw"].to_numpy()},
            geometry=unmatched.geometry.to_numpy(), crs=crs,
        )
        if weight_column and weight_column in candidates.columns:
            # Weights are scaled to a max of 1, so a points-count weight would outrank every real
            # candidate; use the smallest positive weight of the layer instead.
            positive = candidates[weight_column][candidates[weight_column] > 0]
            new_rows[weight_column] = float(positive.min()) if len(positive) else 1.0
        if "candidate_uid" in candidates.columns:
            # Every unmatched facility needs its own candidate_uid; a shared NaN would make
            # LocationRegistry.assign_ids() give them all the same location_id. The BNetzA facility id is
            # stable across preparations of the same scenario year, which is sufficient because
            # existing infrastructure is only applied in the first year of a scenario chain.
            new_rows["candidate_uid"] = "bnetza_" + unmatched["facility_id"].astype(str).to_numpy()
        for col in candidates.columns:
            if col not in new_rows.columns:
                new_rows[col] = np.nan
        candidates = pd.concat([candidates, new_rows[candidates.columns]], ignore_index=True)

    return gpd.GeoDataFrame(candidates, geometry="geometry", crs=crs)
