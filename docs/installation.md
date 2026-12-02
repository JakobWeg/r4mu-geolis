# Installation

```bash
conda env create -f environment.yml
conda activate r4mu-geolis
pip install -e .
```

The package needs Python 3.11 or newer. It was tested with Python 3.13, pandas 3, numpy 2, geopandas 1.1 and
pyarrow 25.

## Resources

Parts of the pipeline use a lot of memory: the largest cities need more than 100 GB for a single municipality, and a
full nationwide run takes several days. Municipalities with more than 100,000 vehicles are throttled to two
concurrently processed cities (see {doc}`method`). For a first test, run a few small municipalities only
(`--ags`, see {doc}`usage`).

## Optional extras

```bash
pip install -e ".[dev]"    # pytest and ruff
pip install -e ".[docs]"   # Sphinx, to build this documentation
```

To build the documentation locally:

```bash
sphinx-build -b html docs docs/_build/html
```
