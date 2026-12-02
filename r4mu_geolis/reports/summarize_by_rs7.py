"""Summarise installed charging infrastructure and energy throughput per use case.

The summary is broken down by RegioStaR7 type and once for Germany as a whole. It is built from the
result_summary_DE.csv of a completed run_de.py result directory (per-Gemeinde x use-case
charging_points / energy / installed_power), joined against each Gemeinde's RegioStaR7 type taken from
the vehicle input workbook.

Pipeline position: post-processing of the raw run output. build_summary() is also imported by
build_evaluation_report.py, which writes it as the first sheet of evaluation_report.xlsx. RS7_CODE and
SIMULATED_DAYS are shared constants.

Usage:
    python summarize_by_rs7.py --result_dir results/_DE_26-08-25_122428 \
        --vehicle_input_file scenario/input_vehicles_2024.xlsx \
        --out results/summary_by_rs7.xlsx
"""
import argparse
import pathlib

import pandas as pd

from r4mu_geolis import vehicle_input as vi

# Official BBSR RegioStaR7 codes/labels (see consolidate.py).
RS7_CODE = {
    "SR_Metro": (71, "Metropolen"),
    "SR_Gross": (72, "Regiopolen und Großstädte"),
    "SR_Mitte": (73, "Mittelstädte, städtischer Raum"),
    "SR_Klein": (74, "Kleinstädtischer, dörflicher Raum (Stadtregion)"),
    "LR_Zentr": (75, "Zentrale Stadt (Ländliche Region)"),
    "LR_Mitte": (76, "Städtischer Raum (Ländliche Region)"),
    "LR_Klein": (77, "Kleinstädtischer, dörflicher Raum (Ländliche Region)"),
}

# Maps run_de.py's internal use-case names to the spec names used in the consolidated tables.
# Duplicated from consolidate.py (USE_CASE_SPEC_NAMES) rather than imported, to avoid a circular
# import (consolidate.py imports build_evaluation_report.py, which imports this module). Keep both
# in sync so all sheets of the workbook share one vocabulary.
USE_CASE_SPEC_NAMES = {
    "hpc_urban": "urban_fast",
    "hpc_highway": "highway_fast",
    "public": "street",
}

# SimBEV pool profiles cover a full simulated year; used to turn annual energy into a daily average.
# Fixed rather than derived per Gemeinde because event horizons vary slightly between Gemeinden.
SIMULATED_DAYS = 365


def build_summary(result_dir: pathlib.Path, vehicle_input_file: str) -> pd.DataFrame:
    """Aggregate result_summary_DE.csv by RegioStaR7 type and use case, plus a Germany-wide total.

    Reads per-Gemeinde x use-case rows, renames run_de.py use-case names to the spec names, attaches
    each Gemeinde's RegioStaR7 type via its AGS, sums charging points, grid-side energy and installed
    power per (RegioStaR7, use case) and appends one "DE_gesamt" row per use case (rs7_id 0).
    Rows whose AGS has no RegioStaR7 match are reported with a warning and excluded.

    Parameters
    ----------
    result_dir : pathlib.Path
        run_de.py result directory containing ``result_summary_DE.csv``.
    vehicle_input_file : str
        Vehicle input workbook (e.g. ``scenario/input_vehicles_2024.xlsx``) that maps each AGS to its
        RegioStaR7 type, read through ``vehicle_input.load_municipality_demand``.

    Returns
    -------
    pandas.DataFrame
        One row per (RegioStaR7, Use_Case), sorted by rs7_id and Use_Case, with columns RegioStaR7,
        rs7_id, RegioStaR7_Bezeichnung, Use_Case, Ladepunkte, Energie_Netz_kWh_Jahr (kWh per year),
        Energie_Netz_kWh_pro_Tag (kWh per day), Auslastung_Netz_kWh_pro_LP_Tag (kWh per charging
        point and day) and Installierte_Leistung_kW (kW).

    Notes
    -----
    - All energy columns are grid-side energy (including charging losses), not the battery-side
      chargingdemand_battery_kWh of the consolidated ev_event table. The two differ by the charging
      efficiency, hence the explicit "Netz" in the column names.
    """
    summary = pd.read_csv(result_dir / "result_summary_DE.csv", dtype={"AGS": str})
    # Accept result files from older run_de.py versions that still name the grid-side column "energy".
    if "energy" in summary.columns and "energy_grid_kWh" not in summary.columns:
        summary = summary.rename(columns={"energy": "energy_grid_kWh"})
    # result_summary_DE.csv carries run_de.py's internal use-case names; translate to the spec names.
    summary["use_case"] = summary["use_case"].map(lambda u: USE_CASE_SPEC_NAMES.get(u, u))

    demand_df = vi.load_municipality_demand(vehicle_input_file)
    ags_to_rs7 = demand_df.drop_duplicates("AGS").set_index("AGS")["RegioStaR7"]
    summary["RegioStaR7"] = summary["AGS"].map(ags_to_rs7)

    missing = summary["RegioStaR7"].isna().sum()
    if missing:
        print(f"WARNING: {missing} rows have no RegioStaR7 match (AGS not in {vehicle_input_file}) - excluded")
        summary = summary.dropna(subset=["RegioStaR7"])

    by_rs7 = summary.groupby(["RegioStaR7", "use_case"], as_index=False)[
        ["charging_points", "energy_grid_kWh", "installed_power"]
    ].sum()
    by_rs7["rs7_id"] = by_rs7["RegioStaR7"].map(lambda c: RS7_CODE[c][0])
    by_rs7["RegioStaR7_Bezeichnung"] = by_rs7["RegioStaR7"].map(lambda c: RS7_CODE[c][1])

    de_total = summary.groupby("use_case", as_index=False)[
        ["charging_points", "energy_grid_kWh", "installed_power"]
    ].sum()
    de_total["RegioStaR7"] = "DE_gesamt"
    de_total["rs7_id"] = 0
    de_total["RegioStaR7_Bezeichnung"] = "Gesamt Deutschland"

    result = pd.concat([by_rs7, de_total], ignore_index=True)
    result["energy_pro_tag_kwh"] = (result["energy_grid_kWh"] / SIMULATED_DAYS).round(1)
    # Utilisation indicator: average grid-side energy per charging point and day. Set to 0 instead of
    # inf/NaN when a use case has no charging points in an RS7 type.
    result["auslastung_kwh_pro_lp_tag"] = (
        result["energy_grid_kWh"] / result["charging_points"] / SIMULATED_DAYS
    ).replace([float("inf"), -float("inf")], 0).fillna(0).round(2)
    result = result.rename(columns={
        "use_case": "Use_Case",
        "charging_points": "Ladepunkte",
        "energy_grid_kWh": "Energie_Netz_kWh_Jahr",
        "installed_power": "Installierte_Leistung_kW",
        "energy_pro_tag_kwh": "Energie_Netz_kWh_pro_Tag",
        "auslastung_kwh_pro_lp_tag": "Auslastung_Netz_kWh_pro_LP_Tag",
    })
    result = result[["RegioStaR7", "rs7_id", "RegioStaR7_Bezeichnung", "Use_Case",
                      "Ladepunkte", "Energie_Netz_kWh_Jahr", "Energie_Netz_kWh_pro_Tag",
                      "Auslastung_Netz_kWh_pro_LP_Tag", "Installierte_Leistung_kW"]]
    result = result.sort_values(["rs7_id", "Use_Case"]).reset_index(drop=True)
    return result


def main() -> None:
    """Parse the command line, build the summary and write it as .xlsx (sheet "Ladeinfrastruktur") or CSV."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--result_dir", required=True)
    parser.add_argument("--vehicle_input_file", default="scenario/input_vehicles_2024.xlsx")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    result = build_summary(pathlib.Path(args.result_dir), args.vehicle_input_file)

    out_path = pathlib.Path(args.out)
    if out_path.suffix == ".xlsx":
        result.to_excel(out_path, index=False, sheet_name="Ladeinfrastruktur")
    else:
        result.to_csv(out_path, index=False)
    print(f"--- wrote {out_path} ({len(result)} rows) ---")
    print(result.to_string(index=False))


if __name__ == "__main__":
    main()
