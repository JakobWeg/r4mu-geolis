"""Small helpers shared by the charging-infrastructure pipeline.

The functions used by the pipeline are ``save`` (write the per-use-case result tables as CSV / GeoPackage /
GeoParquet), ``safe_print`` (print that survives broken stdout handles in worker processes) and
``replace_with_retry`` (rename that tolerates short-lived file locks on Windows). The remaining functions
are stand-alone helpers: ``calculate_hpc_locations`` (traffic-based weights for HPC candidates),
``weights_to_dict``, ``plot_occupation_of_charging_points`` and ``rename_charging_locations`` (a one-off
clean-up of a spreadsheet of charging locations, executed when the module is run as a script).
"""
import geopandas as gpd
import pandas as pd
import os
import math
import time
import datetime
from datetime import timedelta

import geopandas as gpd
from shapely.geometry import Point


def replace_with_retry(src, dst, attempts=60, delay=1.0):
    """Rename ``src`` to ``dst`` with ``os.replace``, retrying on ``PermissionError``.

    On Windows a just-written file or directory is often held open for a moment by a virus scanner or
    indexer, which makes the rename fail with "[WinError 5] Access denied". The atomic "write to a temp name,
    then rename" pattern needs the rename to succeed, so the call waits and tries again.

    Parameters
    ----------
    src : str or os.PathLike
        Existing file or directory.
    dst : str or os.PathLike
        Target path; an existing target file is replaced.
    attempts : int
        Maximum number of tries; the last ``PermissionError`` is re-raised.
    delay : float
        Seconds to wait between two tries.
    """
    for attempt in range(attempts):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time.sleep(delay)


def safe_print(*args, **kwargs):
    """Call ``print`` and silently ignore ``OSError``.

    Worker processes started via multiprocessing on Windows can inherit a stdout handle that is not a valid
    console or file handle (e.g. when the run was started from an IDE), so every ``print`` raises
    ``OSError: [Errno 22] Invalid argument``. Losing the console output of such a worker is preferable to
    failing the whole batch job.

    Parameters
    ----------
    *args, **kwargs
        Passed unchanged to ``print``.
    """
    try:
        print(*args, **kwargs)
    except OSError:
        pass

def calculate_hpc_locations(standorte_gdf, linien_gdf, verkehrs_spalte='dtvw_kfz', max_entfernung=200):

    """Weight HPC candidate locations by the traffic on the nearest road and the distance to it.

    For every point the nearest line is found. If it is farther than ``max_entfernung`` the point counts as
    not connected and gets weight 0. Otherwise the raw weight is
    ``0.8 * traffic / max_traffic + 0.2 * (1 - distance / max_entfernung)``. The raw weights are finally
    min-max normalised to [0, 1] (to 1 for all connected points if all raw weights are equal).

    Parameters
    ----------
    standorte_gdf : gpd.GeoDataFrame
        Candidate locations with point geometries.
    linien_gdf : gpd.GeoDataFrame
        Road lines with a traffic-volume column. Gets a temporary column "distanz" (modified in place).
    verkehrs_spalte : str
        Name of the traffic-volume column in ``linien_gdf``; falls back to "AverageTrafficVolume" if the
        column does not exist.
    max_entfernung : float
        Maximum distance to the nearest line in the units of the CRS of ``linien_gdf`` (metres for a projected
        CRS); farther points are marked as not connected.

    Returns
    -------
    gpd.GeoDataFrame
        ``standorte_gdf`` reprojected to the CRS of ``linien_gdf`` with the additional columns
        "gewicht" (normalised weight), "entfernung_zur_linie" (distance to the nearest line), "verkehr"
        (traffic of the nearest line, 0 if not connected) and "keine_linie_im_umkreis" (bool, True if not
        connected).

    Notes
    -----
    - One distance computation against all lines per point: slow for many points and many lines.
    """
    # Common coordinate system

    if verkehrs_spalte not in linien_gdf.columns:
        verkehrs_spalte = "AverageTrafficVolume"

    standorte_gdf = standorte_gdf.to_crs(linien_gdf.crs)

    max_verkehr = linien_gdf[verkehrs_spalte].max()

    rohe_gewichte = []
    entfernungen = []
    markierungen = []
    verkehre = []

    for punkt in standorte_gdf.geometry:
        linien_gdf['distanz'] = linien_gdf.geometry.distance(punkt)
        naechste = linien_gdf.loc[linien_gdf['distanz'].idxmin()]
        entfernung = naechste['distanz']

        if entfernung > max_entfernung:
            rohe_gewichte.append(0)
            verkehre.append(0)
            entfernungen.append(entfernung)
            markierungen.append(True)
        else:
            verkehr = naechste[verkehrs_spalte]
            verkehr_norm = naechste[verkehrs_spalte] / max_verkehr
            entfernung_faktor = 1 - (entfernung / max_entfernung)
            gewicht = 0.8 * verkehr_norm + 0.2 * entfernung_faktor
            rohe_gewichte.append(gewicht)
            entfernungen.append(entfernung)
            markierungen.append(False)
            verkehre.append(verkehr)

    # Normalisation to [0, 1]
    min_wert = min(rohe_gewichte)
    max_wert = max(rohe_gewichte)
    normierte_gewichte = [
        0 if markierungen[i] else (gw - min_wert) / (max_wert - min_wert) if max_wert > min_wert else 1
        for i, gw in enumerate(rohe_gewichte)
    ]

    # Add results
    standorte_gdf['gewicht'] = normierte_gewichte
    standorte_gdf['entfernung_zur_linie'] = entfernungen
    standorte_gdf['verkehr'] = verkehre
    standorte_gdf['keine_linie_im_umkreis'] = markierungen

    return standorte_gdf


def rename_charging_locations():
    """Mark the project-recorded charging locations in a spreadsheet as "without operator contact".

    Reads "Ladestandorte_R4MU.xlsx" from the working directory, prefixes "Beschreibung" with a note that the
    location was recorded by the project team, appends " - ohne Betreiberkontakt" to "Name", cuts everything
    from "=" on in "Ladepunkte" and replaces its third character by "x". Writes the result to
    "Ladestandorte_R4MU_angepasst.xlsx". One-off script helper without parameters.
    """
    df = pd.read_excel("Ladestandorte_R4MU.xlsx")
    df["Beschreibung"] = "Dieser Standort wurde vom Retail4Multi-Use Projektteam erfasst und nicht vom Betreiber selbst hochgeladen - " + df["Beschreibung"].astype(str)
    df["Name"] = df["Name"].astype(str) + " - ohne Betreiberkontakt"
    df["Ladepunkte"] = df["Ladepunkte"].str.replace(r"=.*", "", regex=True)

    df["Ladepunkte"] = df["Ladepunkte"].apply(
        lambda s: s[:2] + "x" + s[3:] if isinstance(s, str) and len(s) > 2 else s)

    df.to_excel("Ladestandorte_R4MU_angepasst.xlsx")
    safe_print("done")


def plot_occupation_of_charging_points(events_df, uc_id, year, scenario):
    """Count simultaneous charging events per use case over time and plot them as stacked areas.

    Builds a time grid from the first event start to the last event end, counts for every time step how
    many events are active per "charging_use_case", writes the counts to
    ``data/dlr_data/results_decomposition/simulierte_ladeevents_kumuliert_<uc_id>.csv`` and saves two stack
    plots in the same directory (the file names of the second one contain scenario and year).

    Parameters
    ----------
    events_df : pd.DataFrame
        Charging events with "event_start", "event_time" (both in time steps) and "charging_use_case".
        Gets an additional column "event_end" (modified in place).
    uc_id : str
        Use case id used in the output file names.
    year : int
        Scenario year used in the file name of the second plot.
    scenario : str
        Scenario name used in the file name of the second plot.

    Notes
    -----
    - Not functional as it stands: ``plt`` (matplotlib.pyplot) is not imported in this module, the first plot
      expects a "retail" column, and the loop over events is very slow for large tables.
    """
    safe_print("start of plotting timeline")

    # Time grid
    start = math.floor(events_df["event_start"].min())
    events_df["event_end"] = events_df["event_start"] + events_df["event_time"]
    end = events_df["event_end"].max()
    zeitindex = list(range(start, end))
    zeitindex_df = pd.DataFrame({'zeitindex': zeitindex})

    # Prepare the time grid
    timeline = pd.DataFrame(index=zeitindex_df["zeitindex"])
    for use_case in events_df["charging_use_case"].unique():
        timeline[use_case] = 0

    # Sort the charging events into the grid
    for _, row in events_df.iterrows():
        ladezeiten = pd.DataFrame(
            list(range(int(round(row["event_start"], 0)),
                       int(round(row["event_end"], 0))))
        )
        for zeit in ladezeiten[0]:
            if zeit in timeline.index:
                timeline.at[zeit, row["charging_use_case"]] += 1

    use_cases = timeline.columns.tolist()

    # Create a new consecutive time step
    timeline = timeline.reset_index(drop=True)  # drop the old index
    timeline["Zeitschritt"] = range(1, len(timeline) + 1)

    timeline.to_csv(
        f"data/dlr_data/results_decomposition/simulierte_ladeevents_kumuliert_{uc_id}.csv",
        index=False
    )

    # Prepare the data for the stack plot
    werte = [timeline[uc].values for uc in use_cases]

    safe_print("start plotting 1")
    plt.figure(figsize=(12, 6))
    plt.stackplot(timeline['Zeitschritt'], timeline['retail'], labels=use_cases)

    plt.title("Gestapelte gleichzeitige Ladeevents pro Use-Case")
    plt.xlabel("Zeitschritt")
    plt.ylabel("Anzahl gleichzeitig ladender Fahrzeuge")
    plt.legend(title="Use-Case")
    plt.grid(True)
    plt.tight_layout()
    plt.savefig(
        f"data/dlr_data/results_decomposition/simulierte_ladeevents_kumuliert_{uc_id}"
    )

    plt.close()
    safe_print("start plotting 2")
    plt.figure(figsize=(12, 6))
    plt.stackplot(timeline['Zeitschritt'], werte, labels=use_cases)

    plt.title("Gestapelte gleichzeitige Ladeevents pro Use-Case")
    plt.xlabel("Zeitschritt")
    plt.ylabel("Anzahl gleichzeitig ladender Fahrzeuge")
    plt.legend(title="Use-Case")
    plt.grid(True)
    plt.tight_layout()
    plt.savefig(
        f"data/dlr_data/results_decomposition/simulierte_ladeevents_kumuliert_{scenario}_{year}_{uc_id}"
    )

def weights_to_dict(weights: pd.DataFrame):
    """Convert a table of OSM tag weights into a dictionary keyed by "key:value".

    Parameters
    ----------
    weights : pd.DataFrame
        Table with the columns "OSM-Key", "OSM-Value" and "weight".

    Returns
    -------
    dict
        Maps ``"<OSM-Key>:<OSM-Value>"`` to the weight, e.g. ``{"shop:supermarket": 3.0}``.
    """
    result = {}
    for i in weights.index:
        osm_key = weights.at[i, "OSM-Key"]
        osm_value = weights.at[i, "OSM-Value"]
        value = weights.at[i, "weight"]
        key = osm_key + ':' + osm_value
        result[key] = value
    return result


def save(data: gpd.GeoDataFrame, uc, dataset_name, uc_dict):
    """Write a result table of one use case to ``uc_dict["result_dir"]``.

    The file name is ``output_<uc>_<dataset_name>.<ext>``. The index is reset in place first. A CSV file is
    written unless ``uc_dict["save_csv"]`` is False; a GeoDataFrame is additionally written as GeoPackage
    (``save_gpkg`` true, the default) or as GeoParquet (``save_gpkg`` false).

    Parameters
    ----------
    data : gpd.GeoDataFrame or pd.DataFrame
        Table to write; a plain DataFrame is only written as CSV.
    uc : str
        Use case id, first part of the file name.
    dataset_name : str
        Dataset name such as "charging-locations" or "charging-events", second part of the file name.
    uc_dict : dict
        Needs ``result_dir`` (existing output directory); optional boolean flags ``save_csv`` and
        ``save_gpkg`` (both default True).

    Notes
    -----
    - With ``save_csv`` false, a plain (non-geo) DataFrame is not written at all.
    """

    filename = 'output_{}_{}'.format(uc, dataset_name)
    data.reset_index(drop=True, inplace=True)
    # The DE-wide pipeline disables the CSV mirror: it duplicates the geometry file (geometry as verbose WKT)
    # and roughly doubles the output size.
    if uc_dict.get("save_csv", True):
        save_path_csv = os.path.join(uc_dict["result_dir"], filename + '.csv')
        data.to_csv(save_path_csv, sep=',', decimal='.')
    if isinstance(data, gpd.GeoDataFrame):
        # The DE-wide pipeline writes GeoParquet instead of GeoPackage: a GeoPackage (SQLite) has a large
        # fixed per-file overhead, which adds up over the many small per-Gemeinde, per-use-case files.
        # restructure_output.py and run_de.py read the parquet files back.
        if uc_dict.get("save_gpkg", True):
            save_path_gpkg = os.path.join(uc_dict["result_dir"], filename + '.gpkg')
            data.to_file(save_path_gpkg, driver="GPKG")
        else:
            save_path_parquet = os.path.join(uc_dict["result_dir"], filename + '.parquet')
            data.to_parquet(save_path_parquet)

def save_data(data: gpd.GeoDataFrame, uc, dataset_name, uc_dict):
    """Write a result table as CSV to ``uc_dict["result_dir"]`` (older variant of ``save``).

    The file name is ``output_<uc>_<dataset_name>.csv``. The index is reset in place first.

    Parameters
    ----------
    data : gpd.GeoDataFrame or pd.DataFrame
        Table to write.
    uc : str
        Use case id, first part of the file name.
    dataset_name : str
        Dataset name, second part of the file name.
    uc_dict : dict
        Needs ``result_dir`` (existing output directory).
    """

    filename = 'output_{}_{}'.format(uc, dataset_name)
    save_path_csv = os.path.join(uc_dict["result_dir"], filename + '.csv')
    save_path_gpkg = os.path.join(uc_dict["result_dir"], filename + '.gpkg')
    data.reset_index(drop=True, inplace=True)
    data.to_csv(save_path_csv, sep=',', decimal='.')


if __name__ == '__main__':
    year = 2045
    scenario = "multi-use-flex"
    rename_charging_locations()