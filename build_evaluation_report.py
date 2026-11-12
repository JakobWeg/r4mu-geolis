"""Build the nationwide evaluation report (Excel workbook) from consolidated results.

Input is a completed run_de.py result directory plus the normalized tables written by
restructure_output.py (results/normalized_DE/). The workbook has these sheets:

  RS7_Zusammenfassung - charging points, energy (per year and per day) and installed power per
                        RegioStaR7 type x use case, plus Germany total (from result_summary_DE.csv,
                        see summarize_by_rs7.py).
  Kennzahlen          - number of vehicles and events per RegioStaR7 type plus Germany total, and
                        number of charging events and locations per use case (Germany total).
  Angeschlossene_Leistung_kW / Auslastung_Anzahl - nationwide curves for one representative week
                        per use case: the connected nominal capacity (station_charging_capacity
                        summed over all plugged-in sessions, with a chart) and the number of
                        concurrent sessions.

The power curve is an upper bound, not a load measurement: the real draw of a session tapers as the
battery approaches full SoC.

Only meant to run when ``[analysis] run_evaluation = true`` in config_DE.cfg (checked by
run_de.py / restructure_output.py); this module holds the implementation and can also be run
standalone for re-runs and testing.

Usage:
    python build_evaluation_report.py --result_dir results/_DE_26-08-25_122428 \
        --normalized_dir results/normalized_DE \
        --vehicle_input_file scenario/input_vehicles_2024.xlsx \
        --out results/evaluation_report.xlsx
"""
import argparse
import pathlib

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from openpyxl.chart import LineChart, Reference

import vehicle_input as vi
from summarize_by_rs7 import RS7_CODE, build_summary, SIMULATED_DAYS

# One representative week, chosen away from the year boundaries to avoid New Year's Day and partial-week
# effects. 96 time steps per day (15 min each).
WEEK_START_STEP = 100 * 96
WEEK_END_STEP = WEEK_START_STEP + 7 * 96
# Look-back margin (time steps) so that events starting before the week but overlapping into it (e.g.
# multi-day depot or home sessions) are not cut off; 400 steps = 100 h.
MARGIN_STEPS = 400


def build_kennzahlen(normalized_dir: pathlib.Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute the key-figure tables of the "Kennzahlen" sheet.

    Table A counts sampled vehicle instances and their charging events per RegioStaR7 type (plus a
    DE total row). Table B counts placed charging events and distinct locations per use case.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the normalized parquet tables (ev_pool, ev_mapping_ev_municipality, ev_event,
        ev_mapping_event_location).

    Returns
    -------
    tuple of pandas.DataFrame
        ``(table_a, table_b)``. table_a has columns rs7_id, RegioStaR7, RegioStaR7_Bezeichnung,
        Anzahl_Fahrzeuge, Anzahl_Events_gesamt (sorted by rs7_id, DE total has rs7_id 0). table_b has
        columns Use_Case, Anzahl_Ladeevents, Anzahl_Standorte.

    Notes
    -----
    - ev_event stores each distinct profile's events once, so the events per instance are looked up
      through ev_id; the vehicle count comes from ev_mapping_ev_municipality (one row per instance).
    - ev_mapping_event_location is processed in batches; its row count (billions at 2037/2045 scale)
      must never be materialised at once.
    """
    # ev_pool is profile-level; the sampled vehicle count comes from ev_mapping_ev_municipality
    # (one row per instance), joined back to ev_pool only to get rs7_id.
    pool = pd.read_parquet(normalized_dir / "ev_pool.parquet", columns=["ev_id", "rs7_id"])
    mapping_muni = pd.read_parquet(normalized_dir / "ev_mapping_ev_municipality.parquet", columns=["id", "ev_id"])
    rs7_id_to_label = {v[0]: k for k, v in RS7_CODE.items()}
    rs7_id_to_name = {v[0]: v[1] for v in RS7_CODE.values()}

    instances = mapping_muni.merge(pool, on="ev_id", how="left")
    vehicles_per_rs7 = instances.groupby("rs7_id").size().rename("Anzahl_Fahrzeuge")

    # Events per instance = number of ev_event rows of its (shared) pool profile.
    ev_id_col = pd.read_parquet(normalized_dir / "ev_event.parquet", columns=["ev_id"])["ev_id"]
    events_per_profile = ev_id_col.value_counts()
    del ev_id_col
    events_per_instance = instances["ev_id"].map(events_per_profile)
    events_per_rs7 = events_per_instance.groupby(instances["rs7_id"]).sum().rename("Anzahl_Events_gesamt")

    table_a = pd.concat([vehicles_per_rs7, events_per_rs7], axis=1).reset_index().rename(columns={"index": "rs7_id"})
    table_a["RegioStaR7"] = table_a["rs7_id"].map(rs7_id_to_label)
    table_a["RegioStaR7_Bezeichnung"] = table_a["rs7_id"].map(rs7_id_to_name)
    de_total_a = pd.DataFrame([{
        "rs7_id": 0, "RegioStaR7": "DE_gesamt", "RegioStaR7_Bezeichnung": "Gesamt Deutschland",
        "Anzahl_Fahrzeuge": table_a["Anzahl_Fahrzeuge"].sum(),
        "Anzahl_Events_gesamt": table_a["Anzahl_Events_gesamt"].sum(),
    }])
    table_a = pd.concat([table_a, de_total_a], ignore_index=True)
    table_a = table_a[["rs7_id", "RegioStaR7", "RegioStaR7_Bezeichnung", "Anzahl_Fahrzeuge", "Anzahl_Events_gesamt"]]
    table_a = table_a.sort_values("rs7_id").reset_index(drop=True)

    # Charging events and locations per use case, Germany total only (not split by RS7). Each mapping row
    # is one real placement and carries its own use_case, so a row count per use_case is the number of
    # charging events.
    #
    # Aggregated in batches instead of groupby(...).agg(nunique=...): pandas builds a group-index array
    # of the full row count for nunique, which runs out of memory for billions of mapping rows. The
    # number of distinct (use_case, location_id) pairs is far smaller, so a running deduplicated
    # accumulator keeps memory independent of the table size.
    mapping_path = normalized_dir / "ev_mapping_event_location.parquet"
    parquet_file = pq.ParquetFile(mapping_path)
    ladeevents_by_use_case = pd.Series(dtype="int64")
    distinct_pairs_parts = []
    for batch in parquet_file.iter_batches(columns=["location_id", "use_case"], batch_size=20_000_000):
        chunk = batch.to_pandas()
        ladeevents_by_use_case = ladeevents_by_use_case.add(
            chunk["use_case"].value_counts(), fill_value=0)
        distinct_pairs_parts.append(chunk.drop_duplicates())
        # Re-deduplicate the accumulator once it grows past a threshold so it cannot creep up toward the
        # full row count.
        if len(distinct_pairs_parts) > 1 and sum(len(p) for p in distinct_pairs_parts) > 20_000_000:
            distinct_pairs_parts = [pd.concat(distinct_pairs_parts, ignore_index=True).drop_duplicates()]
    distinct_pairs = pd.concat(distinct_pairs_parts, ignore_index=True).drop_duplicates()
    standorte_by_use_case = distinct_pairs.groupby("use_case").size()

    table_b = pd.DataFrame({
        "Use_Case": ladeevents_by_use_case.index,
        "Anzahl_Ladeevents": ladeevents_by_use_case.to_numpy(dtype="int64"),
    })
    table_b["Anzahl_Standorte"] = table_b["Use_Case"].map(standorte_by_use_case).fillna(0).astype("int64")

    return table_a, table_b


def build_load_curve(normalized_dir: pathlib.Path) -> pd.DataFrame:
    """Compute the connected-capacity and concurrent-session curves of one representative week.

    Selects the charging events (nominal_charging_capacity_kW > 0) that overlap the week
    [WEEK_START_STEP, WEEK_END_STEP), expands them to one row per real vehicle-instance placement via
    ev_mapping_event_location, and builds per use case a difference array (+value at session start,
    -value at session end) whose cumulative sum is the curve. Sessions already running at the start of
    the week are added to a baseline at step 0 instead of being treated as fresh starts.

    Parameters
    ----------
    normalized_dir : pathlib.Path
        Directory with the normalized parquet tables (ev_event, ev_mapping_event_location).

    Returns
    -------
    tuple of pandas.DataFrame
        ``(power_curve, count_curve)``, each with one row per 15-min step of the week (timestep 0..671),
        a ``timestep`` column and one column per use case. power_curve holds the summed
        station_charging_capacity of all plugged-in sessions in kW (nominal, not actual draw) and has an
        additional string column timestamp_in_week; count_curve holds the number of concurrent sessions.

    Notes
    -----
    - The return annotation says ``pd.DataFrame`` but the function returns a tuple.
    - The mapping table is streamed in batches and filtered with ``pc.is_in`` because it can hold
      billions of rows.
    """
    # ev_event stores each profile's events once, so the per-instance sessions come from expanding
    # through ev_mapping_event_location below. park_start/park_time_timesteps equal the original
    # event_start/event_time for charging rows, which is all that is needed here.
    event_cols = pd.read_parquet(
        normalized_dir / "ev_event.parquet",
        columns=["event_id", "park_start_timesteps", "park_time_timesteps", "nominal_charging_capacity_kW"],
        filters=[("park_start_timesteps", "<", WEEK_END_STEP), ("park_start_timesteps", ">", WEEK_START_STEP - MARGIN_STEPS)],
    )
    event_cols = event_cols[event_cols["nominal_charging_capacity_kW"] > 0]
    event_cols = event_cols.rename(columns={
        "park_start_timesteps": "event_start", "park_time_timesteps": "event_time",
        "nominal_charging_capacity_kW": "station_charging_capacity",
    })

    # Stream the (huge) mapping table and keep only the rows of this week's events, so peak memory is one
    # batch plus the small result.
    wanted_ids = pa.array(event_cols["event_id"].to_numpy())
    matched_batches = []
    parquet_file = pq.ParquetFile(normalized_dir / "ev_mapping_event_location.parquet")
    for batch in parquet_file.iter_batches(columns=["event_id", "use_case"], batch_size=20_000_000):
        mask = pc.is_in(batch.column("event_id"), value_set=wanted_ids)
        if pc.any(mask).as_py():
            matched_batches.append(batch.filter(mask))
    mapping = (pa.Table.from_batches(matched_batches).to_pandas() if matched_batches
               else pd.DataFrame({"event_id": pd.array([], dtype="int64"), "use_case": pd.array([], dtype="object")}))

    # One row per real vehicle-instance placement (the same event_id repeats once per instance sharing
    # that profile); use_case comes from the mapping table.
    week_events = mapping.merge(event_cols, on="event_id", how="inner")

    n_steps = WEEK_END_STEP - WEEK_START_STEP
    use_cases = sorted(week_events["use_case"].dropna().unique())
    power_curve = pd.DataFrame({"timestep": np.arange(n_steps)})
    count_curve = pd.DataFrame({"timestep": np.arange(n_steps)})

    for uc in use_cases:
        sub = week_events[week_events["use_case"] == uc]
        # Use the unclipped start/end relative to the week. Sessions with rel_start < 0 are already
        # running at t=0: they go straight into a baseline (no synthetic start event) and only get an end
        # diff if they finish inside the window. Clipping the start to 0 would make them look freshly
        # started and create a spurious spike at the beginning of the week.
        rel_start = sub["event_start"].to_numpy() - WEEK_START_STEP
        rel_end = rel_start + sub["event_time"].to_numpy()
        power = sub["station_charging_capacity"].to_numpy()

        overlaps = rel_end > 0  # normally already guaranteed by the MARGIN_STEPS filter; kept as a safeguard
        rel_start, rel_end, power = rel_start[overlaps], rel_end[overlaps], power[overlaps]

        already_active = rel_start < 0
        baseline_power = power[already_active].sum()
        baseline_count = int(already_active.sum())

        power_diff = np.zeros(n_steps + 1)
        count_diff = np.zeros(n_steps + 1)
        # Already-active sessions: only the (clipped) end diff, no start diff.
        end_clip_active = np.clip(rel_end[already_active], 0, n_steps)
        np.add.at(power_diff, end_clip_active, -power[already_active])
        np.add.at(count_diff, end_clip_active, -1)
        # Sessions that genuinely start inside the window.
        fresh = ~already_active & (rel_start < n_steps)
        starts_f = rel_start[fresh]
        ends_f = np.clip(rel_end[fresh], 0, n_steps)
        power_f = power[fresh]
        np.add.at(power_diff, starts_f, power_f)
        np.add.at(power_diff, ends_f, -power_f)
        np.add.at(count_diff, starts_f, 1)
        np.add.at(count_diff, ends_f, -1)
        power_diff[0] += baseline_power
        count_diff[0] += baseline_count

        power_curve[uc] = np.cumsum(power_diff[:-1])
        count_curve[uc] = np.cumsum(count_diff[:-1])

    power_curve["timestamp_in_week"] = pd.to_timedelta(power_curve["timestep"] * 15, unit="m").astype(str)
    return power_curve, count_curve


def write_report(result_dir: pathlib.Path, normalized_dir: pathlib.Path, vehicle_input_file: str, out_path: pathlib.Path):
    """Build all tables and write them as the evaluation workbook, including a line chart.

    Sheets written: RS7_Zusammenfassung, Kennzahlen (table A at the top, table B below it),
    Angeschlossene_Leistung_kW (with a line chart of the use-case columns below the data) and
    Auslastung_Anzahl.

    Parameters
    ----------
    result_dir : pathlib.Path
        run_de.py result directory containing result_summary_DE.csv.
    normalized_dir : pathlib.Path
        Directory with the normalized parquet tables written by restructure_output.py.
    vehicle_input_file : str
        Vehicle input workbook mapping each AGS to its RegioStaR7 type.
    out_path : pathlib.Path
        Target .xlsx file.
    """
    rs7_summary = build_summary(result_dir, vehicle_input_file)
    kennzahlen_a, kennzahlen_b = build_kennzahlen(normalized_dir)
    power_curve, count_curve = build_load_curve(normalized_dir)

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        rs7_summary.to_excel(writer, index=False, sheet_name="RS7_Zusammenfassung")

        kennzahlen_a.to_excel(writer, index=False, sheet_name="Kennzahlen", startrow=0)
        start_b = len(kennzahlen_a) + 3
        kennzahlen_b.to_excel(writer, index=False, sheet_name="Kennzahlen", startrow=start_b)

        # The sheet name says "connected power" because the curve sums nominal capacity, not the real load
        # (see module docstring); build_dataset_report.py looks the sheet up by this name.
        power_curve.to_excel(writer, index=False, sheet_name="Angeschlossene_Leistung_kW")
        count_curve.to_excel(writer, index=False, sheet_name="Auslastung_Anzahl")

        ws = writer.sheets["Angeschlossene_Leistung_kW"]
        n_rows = len(power_curve)
        n_use_cases = power_curve.shape[1] - 2  # minus timestep, timestamp_in_week
        chart = LineChart()
        chart.title = "Angeschlossene Leistung je Use-Case (Beispielwoche, kW, Nennleistung - keine Lastmessung)"
        chart.y_axis.title = "kW"
        chart.x_axis.title = "Zeitschritt (15 min)"
        data = Reference(ws, min_col=2, max_col=1 + n_use_cases, min_row=1, max_row=n_rows + 1)
        cats = Reference(ws, min_col=1, min_row=2, max_row=n_rows + 1)
        chart.add_data(data, titles_from_data=True)
        chart.set_categories(cats)
        chart.width, chart.height = 30, 15
        ws.add_chart(chart, f"A{n_rows + 3}")

    print(f"--- wrote {out_path} ---")


def main():
    """Parse the command line and write the evaluation workbook."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--result_dir", required=True)
    parser.add_argument("--normalized_dir", required=True)
    parser.add_argument("--vehicle_input_file", default="scenario/input_vehicles_2024.xlsx")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    write_report(pathlib.Path(args.result_dir), pathlib.Path(args.normalized_dir),
                 args.vehicle_input_file, pathlib.Path(args.out))


if __name__ == "__main__":
    main()
