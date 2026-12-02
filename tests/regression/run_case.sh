#!/bin/bash
# Regression case: raw run + consolidation for a few small Gemeinden, written to results/_regress/<label>.
# Usage: bash tests/regression/run_case.sh <label> [<python>]
# Compare two cases with: python tests/regression/compare_cases.py <label_a> <label_b>
set -e
cd "$(dirname "$0")/../.."
LABEL=$1
PY=${2:-./.venv/Scripts/python.exe}
OUT=results/_regress/$LABEL
AGS="03357018 08226095 09184147 09184134"      # Gyhum, Walldorf, Unterfoehring, Oberhaching (all use cases, overflow to apartments)
mkdir -p "$OUT"
export PYTHONIOENCODING=utf-8
$PY -m r4mu_geolis run --config_file config_DE_2037.cfg --ags $AGS --result_dir "$OUT/run" > "$OUT/run.log" 2>&1
$PY -u -m r4mu_geolis consolidate --result_dir "$OUT/run" \
    --vehicle_input_file scenario/input_vehicles_2037.xlsx --out_dir "$OUT/normalized" \
    --location_registry_path "data_DE_new/location_registry_regress_$LABEL.parquet" \
    --config_file scenario/config_DE_2037.cfg --batch_size 20 > "$OUT/consolidate.log" 2>&1
echo "done $LABEL"
