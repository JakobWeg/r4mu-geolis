"""Build the post-consolidation data-quality report (self-contained HTML).

Cross-checks the normalized tables written by restructure_output.py (ev_event,
ev_mapping_ev_municipality, ev_mapping_event_location, ev_charging_location) for problems that do
not surface as a crash, e.g. a charging event that was never placed at a location. The checks are:
placement gaps per use case, zero-power events, referential integrity of location_id, battery-side
energy balance, the is_synthetic_location flag, candidate_uid consistency, event versus location use
case mismatches, and locations without capacity.

Pipeline position: runs automatically after every consolidation (called from restructure_output.py).
build_dataset_report.py reuses build_placement_gap_table() and build_zero_power_table(). The large
mapping table (billions of rows) is only ever streamed in batches, never loaded as a whole.

Usage:
    python build_data_quality_report.py --normalized_dir results/normalized_DE_2024 \
        --out_path results/normalized_DE_2024/data_quality_report.html
"""
import argparse
import collections
import datetime
import pathlib

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import run_de


def _read_columns(path: pathlib.Path, columns: list) -> pd.DataFrame:
    """Read only the given columns of a parquet file into a DataFrame."""
    return pq.read_table(path, columns=columns).to_pandas()


def _has_column(path: pathlib.Path, column: str) -> bool:
    """Return True if the parquet file's schema contains the column (reads the footer only)."""
    return column in pq.ParquetFile(path).schema_arrow.names


def build_placement_gap_table(normalized_dir: pathlib.Path) -> pd.DataFrame:
    """Count, per charging_use_case, the charging-event instances that have no location.

    Instances are counted, not distinct profile events: a shared profile's event can be placed for
    some drawing vehicles and not for others. "expected" is, for every charging event_id (nominal
    capacity > 0), the number of times its ev_id (pool profile) was drawn nationwide in
    ev_mapping_ev_municipality, because every draw needs the event placed once. "actual" is the number
    of rows referencing that event_id in ev_mapping_event_location.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with ev_event, ev_mapping_ev_municipality and ev_mapping_event_location parquet files.

    Returns
    -------
    pandas.DataFrame
        One row per charging_use_case (NaN kept as its own group), sorted by missing_pct descending,
        with columns charging_use_case, expected, actual, missing, distinct_events,
        distinct_events_with_gap, missing_pct (percent of expected).

    Notes
    -----
    - event_id must be a dense non-negative integer counter (as assigned by restructure_output.py),
      because the placement counts are accumulated in an array indexed by event_id.
    """
    ev = _read_columns(normalized_dir / "ev_event.parquet",
                        ["event_id", "ev_id", "nominal_charging_capacity_kW", "charging_use_case"])
    charging = ev.loc[ev["nominal_charging_capacity_kW"] > 0, ["event_id", "ev_id", "charging_use_case"]].copy()
    del ev

    muni = _read_columns(normalized_dir / "ev_mapping_ev_municipality.parquet", ["ev_id"])
    draws_per_ev = muni["ev_id"].value_counts()
    del muni

    # Stream the mapping table (billions of rows at 2037/2045 scale) in batches instead of loading the
    # whole event_id column. np.bincount over the dense event_id counter is used rather than repeated
    # pd.Series.add(fill_value=0), which raised "cannot reindex on an axis with duplicate labels" over
    # many batches at nationwide scale.
    max_event_id = int(charging["event_id"].max())
    actual_counts = np.zeros(max_event_id + 1, dtype=np.int64)
    parquet_file = pq.ParquetFile(normalized_dir / "ev_mapping_event_location.parquet")
    for batch in parquet_file.iter_batches(columns=["event_id"], batch_size=20_000_000):
        ids = batch.column("event_id").to_numpy(zero_copy_only=False)
        counts = np.bincount(ids, minlength=actual_counts.size)
        if counts.size > actual_counts.size:
            actual_counts.resize(counts.size)
        actual_counts[:counts.size] += counts

    charging["expected"] = draws_per_ev.reindex(charging["ev_id"]).fillna(0).to_numpy().astype(np.int64)
    charging["actual"] = actual_counts[charging["event_id"].to_numpy()]
    charging["missing"] = charging["expected"] - charging["actual"]

    summary = charging.groupby("charging_use_case", dropna=False).agg(
        expected=("expected", "sum"), actual=("actual", "sum"), missing=("missing", "sum"),
        distinct_events=("event_id", "size"),
        distinct_events_with_gap=("missing", lambda s: int((s > 0).sum())),
    )
    summary["missing_pct"] = (100 * summary["missing"] / summary["expected"]).round(4)
    return summary.sort_values("missing_pct", ascending=False).reset_index()


def build_zero_power_table(normalized_dir: pathlib.Path) -> pd.DataFrame:
    """Count ev_event rows that are parked (park time > 0) but have zero nominal charging capacity.

    These rows come from the raw SimBEV profile with a charging_use_case tag but no charging power: a
    stop at a charging-capable site without charging, or a degenerate or clipped session.
    restructure_output.py clears their charging_use_case, so this table reports what was cleared, not
    rows that are still tagged.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the ev_event parquet file.

    Returns
    -------
    pandas.DataFrame
        Columns location (the event's location type from the raw profile, NaN kept as its own group)
        and n_rows, sorted by n_rows descending.
    """
    ev = _read_columns(normalized_dir / "ev_event.parquet",
                        ["nominal_charging_capacity_kW", "location", "park_time_timesteps"])
    zero = ev.loc[(ev["nominal_charging_capacity_kW"] == 0) & (ev["park_time_timesteps"] > 0)]
    by_location = zero.groupby("location", dropna=False).size().rename("n_rows").reset_index()
    return by_location.sort_values("n_rows", ascending=False)


def build_referential_integrity_stats(normalized_dir: pathlib.Path) -> dict:
    """Check location_id referential integrity between locations and placements in both directions.

    Parquet files have no foreign keys, so the check is done explicitly: locations without any placement
    ("unused") and placements pointing at a location_id missing from ev_charging_location ("dangling").

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with ev_charging_location and ev_mapping_event_location parquet files.

    Returns
    -------
    dict
        Keys n_locations, n_unused_locations, n_dangling_location_ids (ints) and dangling_sample (up to
        10 sorted dangling ids).
    """
    locations = _read_columns(normalized_dir / "ev_charging_location.parquet", ["location_id"])
    all_ids = set(locations["location_id"].to_numpy())

    # Streamed in batches; memory is bounded by the number of distinct location_ids, not by the
    # (billions of) mapping rows.
    used_ids = set()
    parquet_file = pq.ParquetFile(normalized_dir / "ev_mapping_event_location.parquet")
    for batch in parquet_file.iter_batches(columns=["location_id"], batch_size=20_000_000):
        col = batch.column("location_id")
        if col.null_count:
            col = col.drop_null()
        used_ids.update(np.unique(col.to_numpy(zero_copy_only=False)).tolist())

    unused = all_ids - used_ids
    dangling = used_ids - all_ids
    return {
        "n_locations": len(all_ids),
        "n_unused_locations": len(unused),
        "n_dangling_location_ids": len(dangling),
        "dangling_sample": sorted(dangling)[:10],
    }


def build_energy_balance_stats(normalized_dir: pathlib.Path) -> dict:
    """Compare nationwide battery-side charging demand with battery-side consumption.

    The profile-level sums of chargingdemand_battery_kWh (into the battery) and consumption_kWh (out of
    the battery) should be very close. A large difference would mean that the SoC-based sign split in
    restructure_output.py (_derive_target_event_columns) no longer balances.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the ev_event parquet file.

    Returns
    -------
    dict
        Keys total_charge_kWh, total_consumption_kWh (kWh, summed over ev_event profile rows) and
        diff_pct (absolute difference in percent of consumption).

    Notes
    -----
    - Both quantities are battery-side. This is not the grid-side versus battery-side gap
      (energy_grid_kWh in run_de.py's results), which differs by the charging efficiency.
    - The sums are per profile row, not weighted by drawn vehicle instances.
    """
    ev = _read_columns(normalized_dir / "ev_event.parquet", ["chargingdemand_battery_kWh", "consumption_kWh"])
    charge = float(ev["chargingdemand_battery_kWh"].sum())
    consumption = float(ev["consumption_kWh"].sum())
    diff_pct = round(100 * abs(charge - consumption) / consumption, 4) if consumption else 0.0
    return {"total_charge_kWh": charge, "total_consumption_kWh": consumption, "diff_pct": diff_pct}


def build_synthetic_location_check(normalized_dir: pathlib.Path) -> dict:
    """Verify that is_synthetic_location is set for exactly the locations with a synthetic-center uid.

    The flag should be true for every location whose candidate_uid starts with
    run_de.HPC_HIGHWAY_CENTER_PREFIX or run_de.SYNTHETIC_CENTER_PREFIX.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the ev_charging_location parquet file.

    Returns
    -------
    dict
        Keys available (bool), n_flagged_synthetic, n_expected_synthetic and n_mismatches (ints).
        If candidate_uid is absent, available is False and all counts are 0.

    Notes
    -----
    - candidate_uid is dropped when restructure_output.py ran with --drop_candidate_uid (last year of a
      scenario chain); the check is then skipped instead of failing.
    """
    loc_path = normalized_dir / "ev_charging_location.parquet"
    if not _has_column(loc_path, "candidate_uid"):
        return {"available": False, "n_flagged_synthetic": 0, "n_expected_synthetic": 0, "n_mismatches": 0}
    loc = _read_columns(loc_path, ["candidate_uid", "is_synthetic_location"])
    uid = loc["candidate_uid"].astype(str)
    expected = (
        uid.str.startswith(run_de.HPC_HIGHWAY_CENTER_PREFIX)
        | uid.str.startswith(run_de.SYNTHETIC_CENTER_PREFIX)
    )
    mismatches = int((loc["is_synthetic_location"].astype(bool) != expected).sum())
    return {
        "available": True,
        "n_flagged_synthetic": int(loc["is_synthetic_location"].sum()),
        "n_expected_synthetic": int(expected.sum()),
        "n_mismatches": mismatches,
    }


def build_candidate_uid_integrity(normalized_dir: pathlib.Path) -> dict:
    """Check that, within one use case, a candidate_uid never maps to more than one location_id.

    The location registry keys locations by (use_case, candidate_uid), so the same raw candidate_uid
    may legitimately appear under several use cases (e.g. a home_apartment building reused as a nearby
    street-charging site is a separate deployment). The invariant is therefore only checked within a
    use case: two location_ids for one (use_case, candidate_uid) would mean one real site got two ids.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the ev_charging_location parquet file.

    Returns
    -------
    dict
        Keys available (bool), n_repeated_candidate_uid (candidate_uids occurring in more than one
        row, across use cases) and n_candidate_uid_with_conflicting_location_id (the real problem
        count). If candidate_uid is absent, available is False and the counts are 0.

    Notes
    -----
    - candidate_uid is dropped when restructure_output.py ran with --drop_candidate_uid (last year of a
      scenario chain); the check is then skipped instead of failing.
    """
    loc_path = normalized_dir / "ev_charging_location.parquet"
    if not _has_column(loc_path, "candidate_uid"):
        return {"available": False, "n_repeated_candidate_uid": 0, "n_candidate_uid_with_conflicting_location_id": 0}
    loc = _read_columns(loc_path, ["candidate_uid", "use_case", "location_id"])
    loc = loc.dropna(subset=["candidate_uid"])
    key = loc["use_case"].astype(str) + "::" + loc["candidate_uid"].astype(str)
    n_repeated_uid = int((loc["candidate_uid"].value_counts() > 1).sum())
    distinct_location_ids_per_key = loc.groupby(key)["location_id"].nunique()
    n_key_with_multiple_location_ids = int((distinct_location_ids_per_key > 1).sum())
    return {
        "available": True,
        "n_repeated_candidate_uid": n_repeated_uid,
        "n_candidate_uid_with_conflicting_location_id": n_key_with_multiple_location_ids,
    }


def build_event_location_category_mismatch(normalized_dir: pathlib.Path) -> pd.DataFrame:
    """Count placements whose event use case differs from the use case of the location they were placed at.

    Compares the event's own charging_use_case (ev_event) with ev_mapping_event_location.use_case, which
    is taken from the location, e.g. urban_fast events placed at retail locations through multi-use or
    fallback logic. This is not an error, but reports that group by event category instead of location
    category give different sums per use case for the same data, so the mismatch is made visible.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with ev_event and ev_mapping_event_location parquet files.

    Returns
    -------
    pandas.DataFrame
        Columns charging_use_case (event side), use_case (location side) and n_placements, sorted by
        n_placements descending. Empty if there is no mismatch.

    Notes
    -----
    - The mapping table is streamed in batches and accumulated into a Counter. A single DataFrame.merge()
      over the full table needs a join indexer of the full row count and runs out of memory at
      nationwide scale (billions of rows).
    """
    ev = _read_columns(normalized_dir / "ev_event.parquet", ["event_id", "charging_use_case"])
    ev_use_case = ev.set_index("event_id")["charging_use_case"]
    del ev

    counts = collections.Counter()
    pf = pq.ParquetFile(normalized_dir / "ev_mapping_event_location.parquet")
    for batch in pf.iter_batches(batch_size=5_000_000, columns=["event_id", "use_case"]):
        df = batch.to_pandas()
        mapped_charging_use_case = df["event_id"].map(ev_use_case)
        mismatch_mask = (mapped_charging_use_case != df["use_case"]).to_numpy()
        if mismatch_mask.any():
            counts.update(zip(mapped_charging_use_case[mismatch_mask], df["use_case"][mismatch_mask]))

    return pd.DataFrame(
        [(cu, u, n) for (cu, u), n in counts.items()],
        columns=["charging_use_case", "use_case", "n_placements"],
    ).sort_values("n_placements", ascending=False).reset_index(drop=True)


def build_zero_capacity_locations(normalized_dir: pathlib.Path) -> pd.DataFrame:
    """List locations that have charging points but an average charging capacity of 0 kW.

    Such locations provide points without power, which usually indicates missing capacity data at the
    candidate source rather than real 0 kW charging points.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the ev_charging_location parquet file.

    Returns
    -------
    pandas.DataFrame
        Columns location_id, use_case and charging_points, sorted by use_case.
    """
    loc = _read_columns(normalized_dir / "ev_charging_location.parquet",
                         ["location_id", "use_case", "charging_points", "average_charging_capacity"])
    zero = loc[(loc["charging_points"] > 0) & (loc["average_charging_capacity"] == 0)]
    return zero[["location_id", "use_case", "charging_points"]].sort_values("use_case")


def _style_table(df: pd.DataFrame) -> str:
    """Render a DataFrame as an HTML table with class "data-table" (floats with 4 decimals)."""
    return df.to_html(index=False, border=0, classes="data-table", float_format=lambda x: f"{x:,.4f}")


def write_report(normalized_dir: pathlib.Path, out_path: pathlib.Path) -> None:
    """Run all data-quality checks and write them as one self-contained HTML report.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the normalized parquet tables written by restructure_output.py.
    out_path : pathlib.Path
        Target HTML file.
    """
    normalized_dir = pathlib.Path(normalized_dir)
    gap_table = build_placement_gap_table(normalized_dir)
    zero_power_table = build_zero_power_table(normalized_dir)
    ref_integrity = build_referential_integrity_stats(normalized_dir)
    energy_balance = build_energy_balance_stats(normalized_dir)
    synthetic_check = build_synthetic_location_check(normalized_dir)
    candidate_uid_check = build_candidate_uid_integrity(normalized_dir)
    category_mismatch = build_event_location_category_mismatch(normalized_dir)
    zero_capacity = build_zero_capacity_locations(normalized_dir)

    total_expected = int(gap_table["expected"].sum())
    total_missing = int(gap_table["missing"].sum())
    overall_pct = round(100 * total_missing / total_expected, 4) if total_expected else 0.0
    worst_row = gap_table.iloc[0] if len(gap_table) else None

    html = f"""<!doctype html>
<html lang="de">
<head>
<meta charset="utf-8">
<title>Datenqualitätsbericht</title>
<style>
  body {{ font-family: Arial, Helvetica, sans-serif; margin: 2rem; color: #1a1a1a; background: #fafafa; }}
  h1 {{ font-size: 1.4rem; }}
  h2 {{ font-size: 1.1rem; margin-top: 2rem; border-bottom: 1px solid #ddd; padding-bottom: 0.3rem; }}
  .meta {{ color: #666; font-size: 0.85rem; margin-bottom: 1.5rem; }}
  .stat-row {{ display: flex; gap: 1.5rem; flex-wrap: wrap; margin: 1rem 0 1.5rem; }}
  .stat {{ background: #fff; border: 1px solid #e2e2e2; border-radius: 6px; padding: 0.8rem 1.2rem; min-width: 160px; }}
  .stat .value {{ font-size: 1.4rem; font-weight: 600; }}
  .stat .label {{ font-size: 0.8rem; color: #666; }}
  .stat.warn .value {{ color: #b45309; }}
  .stat.ok .value {{ color: #15803d; }}
  table.data-table {{ border-collapse: collapse; width: 100%; background: #fff; }}
  table.data-table th, table.data-table td {{ border: 1px solid #e2e2e2; padding: 0.4rem 0.7rem; text-align: right; font-size: 0.9rem; }}
  table.data-table th {{ background: #f0f0f0; text-align: right; }}
  table.data-table th:first-child, table.data-table td:first-child {{ text-align: left; }}
  .note {{ color: #666; font-size: 0.85rem; max-width: 60rem; }}
</style>
</head>
<body>
<h1>Datenqualitätsbericht</h1>
<div class="meta">
  Quelle: {normalized_dir}<br>
  Erzeugt: {datetime.datetime.now().isoformat(timespec="seconds")}
</div>

<h2>Übersicht: fehlende Standortzuordnung</h2>
<div class="stat-row">
  <div class="stat {'ok' if overall_pct < 0.5 else 'warn'}">
    <div class="value">{overall_pct}%</div>
    <div class="label">Ladeevents gesamt ohne Standort</div>
  </div>
  <div class="stat">
    <div class="value">{total_missing:,}</div>
    <div class="label">fehlende Platzierungen (von {total_expected:,})</div>
  </div>
  {"" if worst_row is None else f'''<div class="stat warn">
    <div class="value">{worst_row["missing_pct"]}%</div>
    <div class="label">größte Lücke: {worst_row["charging_use_case"]}</div>
  </div>'''}
</div>
<p class="note">
  "expected" = wie oft ein Ladeevent hätte platziert werden sollen (Anzahl gezogener Fahrzeuge für das
  jeweilige Profil). "missing" = expected minus tatsächlich in ev_mapping_event_location vorhandener
  Zuordnungen. Eine größere Lücke bei einem Use Case deutet meist auf Gemeinden hin, die für diesen Use Case
  gar keine echten Kandidatenstandorte haben (siehe run_de.py's SYNTHETIC_CENTER_USE_CASES-Fallback).
</p>
{_style_table(gap_table)}

<h2>0 kW Ladeevents (ausgeschlossen)</h2>
<p class="note">
  Zeilen, die in den SimBEV-Rohdaten einen "location"-Wert &gt;0 Parkzeit tragen, aber
  nominal_charging_capacity_kW = 0 haben - keine echte Ladenachfrage (z.B. ein reiner Parkvorgang an einem
  Standort, der auch Laden ermöglichen würde, oder eine am Rand abgeschnittene Session). Diese Zeilen
  behalten ihre übrigen Profildaten, aber restructure_output.py setzt ihre charging_use_case-Markierung auf
  leer, damit sie nicht fälschlich als unplatzierte Ladeevents erscheinen.
</p>
{_style_table(zero_power_table)}

<h2>Referenzielle Integrität: location_id &lt;-&gt; Platzierungen</h2>
<p class="note">
  Es gibt keinen Fremdschlüssel zwischen den Parquet-Dateien - beide Richtungen werden hier explizit geprüft,
  statt sie anzunehmen. "unused" = Standorte ohne jede Platzierung; "dangling" = Platzierungen, deren
  location_id in ev_charging_location gar nicht existiert (sollte immer 0 sein).
</p>
<div class="stat-row">
  <div class="stat {'ok' if ref_integrity['n_unused_locations'] == 0 else 'warn'}">
    <div class="value">{ref_integrity['n_unused_locations']:,}</div>
    <div class="label">Standorte ohne Platzierung (von {ref_integrity['n_locations']:,})</div>
  </div>
  <div class="stat {'ok' if ref_integrity['n_dangling_location_ids'] == 0 else 'warn'}">
    <div class="value">{ref_integrity['n_dangling_location_ids']:,}</div>
    <div class="label">Platzierungen auf fehlende location_id</div>
  </div>
</div>

<h2>Energiebilanz: Ladung vs. Verbrauch (batterie-seitig)</h2>
<p class="note">
  chargingdemand_battery_kWh (in die Batterie) und consumption_kWh (aus der Batterie) sind beides batterie-seitige
  Größen aus demselben Vorzeichen-Split (siehe restructure_output.py) - sollten bundesweit sehr nah beieinander
  liegen. Das ist NICHT dieselbe Größe wie die netz-seitige Energie im Auswertungs-Workbook
  (run_de.py's energy_grid_kWh) - beide unterscheiden sich bewusst um den Ladewirkungsgrad.
</p>
<div class="stat-row">
  <div class="stat">
    <div class="value">{energy_balance['total_charge_kWh']/1e6:,.1f} GWh</div>
    <div class="label">Gesamt Ladedemand (Batterie)</div>
  </div>
  <div class="stat">
    <div class="value">{energy_balance['total_consumption_kWh']/1e6:,.1f} GWh</div>
    <div class="label">Gesamt Verbrauch (Batterie)</div>
  </div>
  <div class="stat {'ok' if energy_balance['diff_pct'] < 1 else 'warn'}">
    <div class="value">{energy_balance['diff_pct']}%</div>
    <div class="label">Abweichung</div>
  </div>
</div>

<h2>is_synthetic_location: Abdeckung beider Fallback-Präfixe</h2>
<p class="note">
  is_synthetic_location sollte exakt für Standorte mit candidate_uid-Präfix HPC_HIGHWAY_CENTER_PREFIX oder
  SYNTHETIC_CENTER_PREFIX gesetzt sein (siehe run_de.py). Ein Mismatch &gt; 0 bedeutet, die Flag-Logik in
  restructure_output.py deckt nicht (mehr) alle Fallback-Arten ab.
</p>
{"<p class='note'>Nicht verfügbar - candidate_uid wurde für dieses Szenario-Jahr mit --drop_candidate_uid entfernt.</p>" if not synthetic_check['available'] else f'''<div class="stat-row">
  <div class="stat">
    <div class="value">{synthetic_check['n_flagged_synthetic']:,}</div>
    <div class="label">als synthetisch geflaggt</div>
  </div>
  <div class="stat">
    <div class="value">{synthetic_check['n_expected_synthetic']:,}</div>
    <div class="label">tatsächlich synthetisch (candidate_uid-Präfix)</div>
  </div>
  <div class="stat {"ok" if synthetic_check['n_mismatches'] == 0 else "warn"}">
    <div class="value">{synthetic_check['n_mismatches']:,}</div>
    <div class="label">Mismatches</div>
  </div>
</div>'''}

<h2>candidate_uid-Integrität</h2>
<p class="note">
  Das Registry schlüsselt Standorte nach (use_case, candidate_uid), nicht nach candidate_uid allein - derselbe
  candidate_uid darf legitim unter mehreren Use Cases auftauchen (z.B. ein Wohngebäude, dessen Adresse sowohl
  als home_apartment-Standort als auch als nahegelegener public-Straßenladeplatz dient). Kritisch ist nur, wenn
  INNERHALB desselben Use Case derselbe candidate_uid auf mehr als eine location_id zeigt.
</p>
{"<p class='note'>Nicht verfügbar - candidate_uid wurde für dieses Szenario-Jahr mit --drop_candidate_uid entfernt.</p>" if not candidate_uid_check['available'] else f'''<div class="stat-row">
  <div class="stat">
    <div class="value">{candidate_uid_check['n_repeated_candidate_uid']:,}</div>
    <div class="label">candidate_uid-Werte mit &gt;1 Zeile</div>
  </div>
  <div class="stat {"ok" if candidate_uid_check['n_candidate_uid_with_conflicting_location_id'] == 0 else "warn"}">
    <div class="value">{candidate_uid_check['n_candidate_uid_with_conflicting_location_id']:,}</div>
    <div class="label">davon mit widersprüchlicher location_id (echtes Problem)</div>
  </div>
</div>'''}

<h2>Event-Kategorie vs. Standort-Kategorie</h2>
<p class="note">
  Platzierungen, bei denen die Use-Case-Kategorie des Ladeevents von der des tatsächlich genutzten Standorts
  abweicht (z.B. urban_fast-Events auf retail-Standorten via Multi-Use/Fallback). Kein Fehler, aber Berichte,
  die nach der einen statt der anderen Kategorie gruppieren, liefern unterschiedliche Summen für denselben Datensatz.
</p>
{_style_table(category_mismatch) if len(category_mismatch) else '<p class="note">Keine Abweichungen gefunden.</p>'}

<h2>Standorte mit Ladepunkten aber 0 kW Kapazität</h2>
<p class="note">
  average_charging_capacity = 0 bei charging_points &gt; 0 - liefert Punkte ohne Leistung, meist ein Hinweis
  auf fehlende Kapazitätsangabe an der Kandidatenquelle.
</p>
{_style_table(zero_capacity) if len(zero_capacity) else '<p class="note">Keine betroffenen Standorte gefunden.</p>'}

</body>
</html>
"""
    out_path = pathlib.Path(out_path)
    out_path.write_text(html, encoding="utf-8")


def main():
    """Parse the command line and write the data-quality report."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--normalized_dir", required=True)
    parser.add_argument("--out_path", default=None,
                         help="defaults to <normalized_dir>/data_quality_report.html")
    args = parser.parse_args()
    normalized_dir = pathlib.Path(args.normalized_dir)
    out_path = pathlib.Path(args.out_path) if args.out_path else normalized_dir / "data_quality_report.html"
    write_report(normalized_dir, out_path)
    print(f"--- wrote {out_path} ---")


if __name__ == "__main__":
    main()
