"""Sphinx configuration of the r4mu-geolis documentation."""
from importlib import metadata

project = "r4mu-geolis"
author = "r4mu-geolis contributors"
copyright = "2026, r4mu-geolis contributors"
try:
    release = metadata.version("r4mu-geolis")
except metadata.PackageNotFoundError:  # building without an installed package
    release = "0.1.0"
version = release

extensions = [
    "myst_parser",
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "sphinx.ext.intersphinx",
    "sphinx_copybutton",
]

source_suffix = {".md": "markdown", ".rst": "restructuredtext"}
root_doc = "index"
exclude_patterns = ["_build"]

myst_enable_extensions = ["colon_fence", "deflist"]
myst_heading_anchors = 3

# The docstrings follow the numpydoc layout (Parameters / Returns / Notes ...).
napoleon_numpy_docstring = True
napoleon_google_docstring = False
napoleon_use_rtype = False
autodoc_member_order = "bysource"
autodoc_default_options = {"members": True, "show-inheritance": True}
autodoc_typehints = "signature"

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "numpy": ("https://numpy.org/doc/stable/", None),
    "pandas": ("https://pandas.pydata.org/docs/", None),
    "geopandas": ("https://geopandas.org/en/stable/", None),
}

html_theme = "furo"
html_title = "r4mu-geolis"
html_static_path = ["_static"]
