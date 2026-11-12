"""r4mu-geolis: spatial allocation of charging points and charging events.

The package places the charging events of simulated electric-vehicle driving profiles (SimBEV) onto
candidate charging locations for every German municipality and scenario year, and writes the result as
six normalised Parquet tables.

Pipeline (see ``python -m r4mu_geolis --help``):

1. ``run`` (:mod:`r4mu_geolis.run_de`): per-municipality placement of all charging events (raw result directory).
2. ``consolidate`` (:mod:`r4mu_geolis.consolidate_chunked`): merge the raw results into the normalised tables.
3. ``verify`` (:mod:`r4mu_geolis.verify_year_output`): completeness checks of a consolidated year.
"""

__version__ = "0.1.0"
