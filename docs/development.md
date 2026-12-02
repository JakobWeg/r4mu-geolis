# Development

## Layout

```text
r4mu_geolis/        the package (run, consolidate, verify, placement algorithms, reports)
scenario/           configuration of the scenario years and the vehicle input
scripts/            run_scenario_chain.sh
tests/              unit tests and the regression check
docs/               this documentation
```

## Tests

```bash
pip install -e ".[dev]"
pytest                                       # unit tests (small synthetic examples)
ruff check r4mu_geolis tests                 # lint
```

## Regression check

Refactorings must not change the results. The regression check re-computes four municipalities (Gyhum, Walldorf,
Unterföhring and Oberhaching; all use cases, including the overflow of one-/two-family houses to apartments) with the
2037 configuration and compares all Parquet outputs exactly:

```bash
bash tests/regression/run_case.sh <label>                # raw run and consolidation, about 6 minutes
python tests/regression/compare_cases.py <label_a> <label_b>
```

It needs the input data and writes to `results/_regress/<label>/`. Do not modify the package while a case is running:
the worker processes import it again when they start.

## Building this documentation

```bash
pip install -e ".[docs]"
sphinx-build -b html docs docs/_build/html
```

The pages are Markdown (MyST); the API reference is generated from the docstrings, which follow the numpydoc layout.
Read the Docs builds the documentation with `.readthedocs.yaml` in the project root.
