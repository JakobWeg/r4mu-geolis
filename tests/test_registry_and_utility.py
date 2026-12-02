"""Unit tests of the location registry, the file helpers and the default configuration."""
import pathlib

import pandas as pd
import pytest

from r4mu_geolis import location_registry as lr
from r4mu_geolis import run_de, utility

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_registry_keys_reject_corrupted_keys():
    lr.validate_registry_keys(["work::work_12", "street::home_apartment_7"], "test")
    with pytest.raises(ValueError):
        lr.validate_registry_keys(["home_apartme~t::home_apartment_7"], "test")


def test_registry_keeps_ids_stable_across_runs(tmp_path):
    path = tmp_path / "registry.parquet"
    first = lr.LocationRegistry(path)
    ids_a = first.assign_ids(pd.Series(["work::work_1", "work::work_2"]))
    first.save()

    second = lr.LocationRegistry(path)
    ids_b = second.assign_ids(pd.Series(["work::work_2", "retail::retail_9"]))
    assert ids_b[0] == ids_a[1]                  # known location keeps its id
    assert ids_b[1] not in set(ids_a)            # new location gets a new id


def test_registry_rejects_missing_candidate_uid(tmp_path):
    registry = lr.LocationRegistry(tmp_path / "registry.parquet")
    with pytest.raises(AssertionError):
        registry.assign_ids(pd.Series(["work::work_1", None]))


def test_replace_with_retry_moves_file(tmp_path):
    src, dst = tmp_path / "a.txt", tmp_path / "b.txt"
    src.write_text("x")
    utility.replace_with_retry(src, dst)
    assert dst.read_text() == "x" and not src.exists()


def test_save_writes_parquet_for_geodata_only(tmp_path):
    import geopandas as gpd
    from shapely.geometry import Point

    gdf = gpd.GeoDataFrame({"a": [1, 2]}, geometry=[Point(0, 0), Point(1, 1)], crs=3035)
    uc_dict = {"result_dir": str(tmp_path), "save_csv": False, "save_gpkg": False}
    utility.save(gdf, "work", "charging-locations", uc_dict)
    assert (tmp_path / "output_work_charging-locations.parquet").is_file()
    assert not (tmp_path / "output_work_charging-locations.csv").exists()


def test_default_config_parses():
    config = run_de.parse_config(ROOT / "scenario" / "config_DE.cfg")
    assert config["work_max_charging_points"] == 1000
    assert config["home_detached_max_points"] == 2
    assert config["previous_scenario_dir"] in (None, "")
