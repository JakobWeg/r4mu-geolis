"""Location identity across multi-year scenario chains (e.g. 2024 -> 2037 -> 2045).

Keeps charging locations consistent across separate run_de.py invocations. Two pieces:

- merge_previous_scenario_into_candidates() / seed_home_street_columns(): pre-seed a candidate layer's
  existing_points / existing_capacity_kw from a previous scenario's ev_charging_location output, matched by
  exact candidate_uid (see data_de_candidates.py). The placement code in distribute_charging_events() then
  fills these existing locations first, so no separate placement logic is needed here.
- LocationRegistry: a small persistent ledger candidate_uid -> location_id that grows across scenario runs.
  A location placed in an earlier scenario keeps its global location_id in later ones; only new locations
  get new ids.
"""
import pathlib
import re
from collections.abc import Iterable

import geopandas as gpd
import numpy as np
import pandas as pd

from r4mu_geolis import utility

# Registry keys have the form "<use_case>::<candidate_uid>". Both the internal use case names (public,
# hpc_urban, hpc_highway) and the output spec names are accepted. candidate_uids consist only of letters,
# digits and underscores, so any other character indicates a corrupted key.
KEY_USE_CASES = ("home_detached", "home_apartment", "work", "retail", "depot", "public", "hpc_urban",
                 "hpc_highway", "street", "urban_fast", "highway_fast")
_KEY_PATTERN = re.compile(r"^(?:" + "|".join(KEY_USE_CASES) + r")::[A-Za-z0-9_]+$")


def validate_registry_keys(keys: Iterable[str], where: str) -> None:
    """Raise ValueError if any registry key is malformed.

    A corrupted key (e.g. a flipped bit in 'home_apartme~t::...') that reached disk would make the real key
    look unknown in the next scenario year, so that location would silently get a second location_id.

    Parameters
    ----------
    keys : iterable of str
        Registry keys of the form "<use_case>::<candidate_uid>".
    where : str
        Description of the origin of the keys, used in the error message.
    """
    keys = pd.Series(keys, dtype="string")
    bad = keys[~keys.str.match(_KEY_PATTERN, na=False)]
    if not bad.empty:
        raise ValueError(f"{len(bad)} invalid location registry key(s) in {where}, e.g. {bad.head(5).tolist()}")


def merge_previous_scenario_into_candidates(candidates: gpd.GeoDataFrame,
                                             previous_locations: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Seed a candidate layer with the locations of the previous scenario year.

    Candidates are matched to previous locations by exact candidate_uid. Matched candidates get
    existing_points / existing_capacity_kw from the previous charging_points / average_charging_capacity
    (0 if there is no match); these values are only the starting point and may grow in this run.
    A previous candidate_uid without any matching row in `candidates` is appended as a new row with its saved
    geometry. This is real infrastructure that has no regular candidate point, e.g. the synthetic rows
    appended by existing_infrastructure.merge_existing_into_candidates() in an earlier year.

    Parameters
    ----------
    candidates : geopandas.GeoDataFrame
        Candidate layer of the current scenario; must contain candidate_uid.
    previous_locations : geopandas.GeoDataFrame
        Previous scenario's ev_charging_location rows of this layer, with columns candidate_uid,
        charging_points, average_charging_capacity (kW per point) and geometry.

    Returns
    -------
    geopandas.GeoDataFrame
        Candidates with new columns existing_points (int) and existing_capacity_kw (float), plus the
        appended orphaned rows (all other columns NaN). Returned unchanged if previous_locations is empty.
    """
    if previous_locations.empty:
        return candidates

    candidates = candidates.reset_index(drop=True).copy()
    lookup = previous_locations.drop_duplicates("candidate_uid").set_index("candidate_uid")
    matched_points = candidates["candidate_uid"].map(lookup["charging_points"])
    matched_capacity = candidates["candidate_uid"].map(lookup["average_charging_capacity"])

    candidates["existing_points"] = matched_points.fillna(0).astype(int)
    candidates["existing_capacity_kw"] = matched_capacity.fillna(0.0)

    orphaned = lookup.loc[~lookup.index.isin(candidates["candidate_uid"])]
    if not orphaned.empty:
        new_rows = gpd.GeoDataFrame(
            {"candidate_uid": orphaned.index.to_numpy(),
             "existing_points": orphaned["charging_points"].to_numpy(),
             "existing_capacity_kw": orphaned["average_charging_capacity"].to_numpy()},
            geometry=orphaned.geometry.to_numpy(), crs=candidates.crs,
        )
        for col in candidates.columns:
            if col not in new_rows.columns:
                new_rows[col] = np.nan
        candidates = pd.concat([candidates, new_rows[candidates.columns]], ignore_index=True)

    return candidates


def seed_home_street_columns(candidates: gpd.GeoDataFrame,
                              previous_home_street: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Add street_existing_points / street_existing_capacity_kw to the home_apartment layer.

    The values come from the previous scenario's home-street locations (use_case "street" with candidate_uid
    "home_apartment_<N>", i.e. residential buildings where street-parking residents charged), matched by
    exact candidate_uid. Separate columns are needed because existing_points / existing_capacity_kw of the
    home_apartment layer seed home_apartment() itself, while public()'s home_street pass places a different,
    independent event population on the same buildings; sharing one seed would double-count.

    Parameters
    ----------
    candidates : geopandas.GeoDataFrame
        home_apartment candidate layer; must contain candidate_uid.
    previous_home_street : geopandas.GeoDataFrame or None
        Previous scenario's home-street locations (candidate_uid, charging_points,
        average_charging_capacity). None or empty gives zero seeds.

    Returns
    -------
    geopandas.GeoDataFrame
        Candidates with street_existing_points (int) and street_existing_capacity_kw (float, kW per point).
    """
    candidates = candidates.reset_index(drop=True).copy()
    if previous_home_street is None or previous_home_street.empty:
        candidates["street_existing_points"] = 0
        candidates["street_existing_capacity_kw"] = 0.0
        return candidates
    lookup = previous_home_street.drop_duplicates("candidate_uid").set_index("candidate_uid")
    candidates["street_existing_points"] = (
        candidates["candidate_uid"].map(lookup["charging_points"]).fillna(0).astype(int))
    candidates["street_existing_capacity_kw"] = (
        candidates["candidate_uid"].map(lookup["average_charging_capacity"]).fillna(0.0))
    return candidates


class LocationRegistry:
    """Persistent candidate_uid -> location_id ledger (Parquet file).

    One file is shared by an entire scenario chain. Load it once per run_de.py invocation, call assign_ids()
    as locations are finalized and call save() once at the end.

    Parameters
    ----------
    path : str or pathlib.Path
        Registry Parquet file; an empty registry is started if it does not exist yet.

    Notes
    -----
    - Keys and uniqueness of location_id are validated on load.
    - New ids continue after the largest registered location_id.
    """

    def __init__(self, path: str | pathlib.Path) -> None:
        self.path = pathlib.Path(path)
        if self.path.is_file():
            self._table = pd.read_parquet(self.path)
        else:
            self._table = pd.DataFrame({"candidate_uid": pd.array([], dtype="string"),
                                         "location_id": pd.array([], dtype="int64")})
        if len(self._table):
            validate_registry_keys(self._table["candidate_uid"], f"{self.path} (on load)")
            assert self._table["location_id"].is_unique, f"duplicate location_id in {self.path}"
        self._lookup = dict(zip(self._table["candidate_uid"], self._table["location_id"]))
        self._next_id = int(self._table["location_id"].max()) + 1 if len(self._table) else 0
        self._new_rows = []

    def assign_ids(self, candidate_uids: pd.Series) -> np.ndarray:
        """Return one location_id per candidate_uid, registering unknown ones.

        Parameters
        ----------
        candidate_uids : pandas.Series
            Candidate identities; must not contain NaN.

        Returns
        -------
        numpy.ndarray
            int64 location_ids in input order. Known uids reuse their registered id, unknown uids get the
            next free id and are queued for save().
        """
        # NaN uids would all collapse onto one dict key and share a single location_id, so fail loudly.
        assert not candidate_uids.isna().any(), "candidate_uid must never be NaN/missing"
        out = np.empty(len(candidate_uids), dtype=np.int64)
        uids = candidate_uids.to_numpy()
        for i, uid in enumerate(uids):
            loc_id = self._lookup.get(uid)
            if loc_id is None:
                loc_id = self._next_id
                self._next_id += 1
                self._lookup[uid] = loc_id
                self._new_rows.append((uid, loc_id))
            out[i] = loc_id
        return out

    def save(self) -> None:
        """Append the newly assigned ids to the registry file (no-op if there are none)."""
        if not self._new_rows:
            return
        new_df = pd.DataFrame(self._new_rows, columns=["candidate_uid", "location_id"]).astype(
            {"candidate_uid": "string", "location_id": "int64"})
        validate_registry_keys(new_df["candidate_uid"], "new registry rows (before save)")
        table = pd.concat([self._table, new_df], ignore_index=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Atomic write (temp file, then replace) so an interrupted write cannot leave a truncated registry.
        tmp_path = self.path.with_name(self.path.name + ".tmp")
        table.to_parquet(tmp_path, engine="pyarrow", index=False)
        utility.replace_with_retry(tmp_path, self.path)
        self._table = table
        self._new_rows = []
