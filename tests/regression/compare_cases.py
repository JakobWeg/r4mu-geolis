"""Compare two regression cases (results/_regress/<a> vs <b>) table by table.

Every Parquet file of the raw run (per-Gemeinde use-case outputs, vehicle profiles) and of the
consolidated output is read with pyarrow and compared exactly (schema, values, geometry bytes).
Exit code 0 only if everything is identical.

Usage: python tests/regression/compare_cases.py <label_a> <label_b>
"""
import pathlib
import sys

import pyarrow.parquet as pq


def compare(root_a: pathlib.Path, root_b: pathlib.Path) -> tuple:
    """Return (list of human-readable differences, number of compared files) of two result trees."""
    diffs = []
    files_a = {p.relative_to(root_a) for p in root_a.rglob("*.parquet")}
    files_b = {p.relative_to(root_b) for p in root_b.rglob("*.parquet")}
    for missing in sorted(files_a ^ files_b):
        diffs.append(f"file only in one case: {missing}")
    for rel in sorted(files_a & files_b):
        ta, tb = pq.read_table(root_a / rel), pq.read_table(root_b / rel)
        if ta.schema.names != tb.schema.names:
            diffs.append(f"{rel}: columns differ")
        elif not ta.equals(tb):
            diffs.append(f"{rel}: values differ ({ta.num_rows} vs {tb.num_rows} rows)")
    return diffs, len(files_a & files_b)


def main(label_a: str, label_b: str) -> int:
    base = pathlib.Path("results/_regress")
    diffs, n_files = compare(base / label_a, base / label_b)
    print(f"compared {n_files} Parquet files: {'IDENTICAL' if not diffs else f'{len(diffs)} DIFFERENCES'}")
    for d in diffs[:40]:
        print("  ", d)
    return 1 if diffs else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
