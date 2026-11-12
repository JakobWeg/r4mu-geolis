"""Small helpers shared by the charging-infrastructure pipeline.

``save`` writes the per-use-case result tables (CSV / GeoPackage / GeoParquet), ``safe_print`` is a ``print``
that survives broken stdout handles in worker processes, and ``replace_with_retry`` is a rename that tolerates
short-lived file locks on Windows.
"""
import os
import time

import geopandas as gpd


def replace_with_retry(src: str | os.PathLike, dst: str | os.PathLike, attempts: int = 60, delay: float = 1.0) -> None:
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


def safe_print(*args, **kwargs) -> None:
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


def save(data: gpd.GeoDataFrame, uc: str, dataset_name: str, uc_dict: dict) -> None:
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
        # consolidate.py and run_de.py read the parquet files back.
        if uc_dict.get("save_gpkg", True):
            save_path_gpkg = os.path.join(uc_dict["result_dir"], filename + '.gpkg')
            data.to_file(save_path_gpkg, driver="GPKG")
        else:
            save_path_parquet = os.path.join(uc_dict["result_dir"], filename + '.parquet')
            data.to_parquet(save_path_parquet)
