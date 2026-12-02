"""Download and load German municipality (Gemeinde) boundaries from the BKG VG250 product.

The boundaries (AGS, name, polygon in EPSG:3035) are used by ``run_de.py`` and ``data_de_candidates.py`` to
assign the nationwide candidate locations to Gemeinden. ``download_vg250`` fetches the open data archive
once and stores a slim GeoPackage; ``load_municipalities`` reads it back.

Usage:
    python municipality_boundaries.py     # writes data_DE/municipalities_vg250.gpkg if it does not exist
"""
import pathlib
import shutil
import urllib.request
import zipfile

import geopandas as gpd

from r4mu_geolis import utility

VG250_URL = "https://daten.gdz.bkg.bund.de/produkte/vg/vg250_ebenen_0101/aktuell/vg250_01-01.utm32s.gpkg.ebenen.zip"
VG250_LAYER = "vg250_gem"
TARGET_CRS = 3035


def download_vg250(target_path: pathlib.Path, download_dir: pathlib.Path = None) -> pathlib.Path:
    """Download the VG250 Gemeinden layer and store it as a slim GeoPackage.

    Downloads and unpacks the VG250 archive (about 70 MB) into a temporary directory, keeps the land-based
    Gemeinde polygons with the columns AGS (8-digit string), GEN (name) and geometry, reprojects them to
    ``TARGET_CRS`` and writes them to ``target_path``. The temporary directory is removed afterwards.

    Parameters
    ----------
    target_path : pathlib.Path
        Output GeoPackage. If it already exists, nothing is downloaded.
    download_dir : pathlib.Path, optional
        Temporary download and extraction directory. Default: ``_vg250_download`` next to ``target_path``.

    Returns
    -------
    pathlib.Path
        ``target_path``.

    Raises
    ------
    FileNotFoundError
        If the extracted archive contains no ``.gpkg`` file.
    """
    target_path = pathlib.Path(target_path)
    if target_path.is_file():
        return target_path

    download_dir = pathlib.Path(download_dir) if download_dir else target_path.parent / "_vg250_download"
    download_dir.mkdir(parents=True, exist_ok=True)
    zip_path = download_dir / "vg250.zip"

    if not zip_path.is_file():
        utility.safe_print(f"--- downloading VG250 from {VG250_URL} (~70 MB) ---")
        urllib.request.urlretrieve(VG250_URL, zip_path)

    extract_dir = download_dir / "extracted"
    if not extract_dir.is_dir():
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(extract_dir)

    gpkg_candidates = list(extract_dir.rglob("*.gpkg"))
    if not gpkg_candidates:
        raise FileNotFoundError(f"No .gpkg found in extracted VG250 archive at {extract_dir}")
    source_gpkg = gpkg_candidates[0]

    utility.safe_print(f"--- reading layer '{VG250_LAYER}' from {source_gpkg} ---")
    gemeinden = gpd.read_file(source_gpkg, layer=VG250_LAYER)
    # GF == 4 selects the land area; the layer also holds duplicate entries for water areas.
    gemeinden = gemeinden.loc[gemeinden["GF"] == 4, ["AGS", "GEN", "geometry"]].copy()
    gemeinden["AGS"] = gemeinden["AGS"].astype(str).str.zfill(8)
    gemeinden = gemeinden.to_crs(TARGET_CRS)

    target_path.parent.mkdir(parents=True, exist_ok=True)
    gemeinden.to_file(target_path, driver="GPKG")
    utility.safe_print(f"--- saved {len(gemeinden)} Gemeinden to {target_path} ---")

    shutil.rmtree(download_dir, ignore_errors=True)
    return target_path


def load_municipalities(path: pathlib.Path) -> gpd.GeoDataFrame:
    """Read the Gemeinde GeoPackage written by ``download_vg250``.

    Parameters
    ----------
    path : pathlib.Path
        GeoPackage with the columns AGS, GEN and geometry.

    Returns
    -------
    geopandas.GeoDataFrame
        Gemeinden in EPSG:3035 with ``AGS`` as zero-padded 8-digit string.
    """
    gemeinden = gpd.read_file(path)
    gemeinden["AGS"] = gemeinden["AGS"].astype(str).str.zfill(8)
    return gemeinden


if __name__ == "__main__":
    download_vg250(pathlib.Path("data_DE/municipalities_vg250.gpkg"))
