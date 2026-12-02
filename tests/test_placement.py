"""Unit tests of the placement helpers in ``r4mu_geolis.use_case_helpers`` (small synthetic examples)."""
import numpy as np
import pandas as pd

from r4mu_geolis import use_case_helpers as uc_helpers


def test_peak_power_adds_overlapping_events_only():
    assigned = np.array([0.0, 0.0, 0.0, 1.0, np.nan])
    starts = np.array([0, 2, 4, 0, 0])
    ends = np.array([4, 6, 6, 3, 10])
    power = np.array([22.0, 11.0, 50.0, 7.0, 99.0])
    peak = uc_helpers.peak_power_per_location(assigned, starts, ends, power, n_locations=3)
    # location 0: events [0,4) and [2,6) overlap (33 kW); [4,6) overlaps only the second (11 + 50 = 61 kW)
    assert peak[0] == 61.0
    assert peak[1] == 7.0
    assert peak[2] == 0.0  # no events; the unplaced (NaN) event is ignored


def test_peak_power_half_open_windows_do_not_overlap():
    peak = uc_helpers.peak_power_per_location(
        np.array([0.0, 0.0]), np.array([0, 4]), np.array([4, 8]), np.array([22.0, 22.0]), n_locations=1)
    assert peak[0] == 22.0


def test_installed_capacity_is_peak_but_not_below_seed():
    points = np.array([2, 3, 0])
    seed_points = np.array([2, 0, 0])
    seed_capacity = np.array([50.0, 0.0, 0.0])
    peak = np.array([40.0, 90.0, 0.0])
    mean = uc_helpers.installed_capacity_from_peak(points, seed_points, seed_capacity, peak)
    assert mean[0] == 50.0   # seeded 2 x 50 kW = 100 kW beats the 40 kW peak
    assert mean[1] == 30.0   # 90 kW over 3 points
    assert mean[2] == 0.0    # no points -> no power


def _events(n_vehicles, capacity=11.0):
    return pd.DataFrame({
        "vehicle_id": np.arange(n_vehicles),
        "station_charging_capacity": capacity,
        "event_start": 8,
        "event_time": 4,
        "energy": 10.0,
    })


def test_household_capped_hands_back_vehicles_above_the_limit():
    addresses = pd.DataFrame({"weight": [1.0, 1.0, 1.0]})
    locations, placed, overflow = uc_helpers.distribute_charging_events_household_capped(
        addresses, _events(7), weight_column="weight", vehicle_column="vehicle_id",
        rng=np.random.default_rng(1), max_points_per_address=2, return_overflow=True)
    assert locations["charging_points"].max() <= 2
    assert locations["charging_points"].sum() == 6          # 3 addresses x 2 points
    assert len(placed) == 6 and len(overflow) == 1          # the seventh vehicle does not fit
    assert "assigned_location" not in overflow.columns
    assert (locations["average_charging_capacity"][locations["charging_points"] == 2] == 11).all() or \
        (locations["average_charging_capacity"][locations["charging_points"] == 2] == 22).all()


def test_household_capped_fills_every_address_once_before_a_second_point():
    addresses = pd.DataFrame({"weight": [1.0, 1.0, 1.0, 1.0]})
    locations, _, overflow = uc_helpers.distribute_charging_events_household_capped(
        addresses, _events(4), weight_column="weight", vehicle_column="vehicle_id",
        rng=np.random.default_rng(3), max_points_per_address=2, return_overflow=True)
    assert (locations["charging_points"] == 1).all()
    assert overflow.empty


def test_get_id_combines_use_case_and_location():
    ids = uc_helpers.get_id("work", pd.Series([0, 5]))
    assert len(set(ids)) == 2
    assert ids[0] != uc_helpers.get_id("depot", pd.Series([0]))[0]
