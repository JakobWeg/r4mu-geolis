#!/bin/bash
# Run the scenario chain 2024 -> 2037 -> 2045: per year the raw run, the consolidation into the normalised
# tables and the completeness check. The raw result directory of a year is deleted only after the check passed
# (set KEEP_RAW=1 to keep it). A finished year (results/_chain/done_<year>) is skipped on a re-run, so an
# interrupted chain can simply be started again.
#
# Usage (from the project root):  bash scripts/run_scenario_chain.sh [PYTHON]
# Config files:  scenario/config_DE_<year>.cfg      Outputs:  results/normalized_DE_<year>
set -e
cd "$(dirname "$0")/.."
PY=${1:-python}
YEARS=${YEARS:-"2024 2037 2045"}
MARK=results/_chain
mkdir -p "$MARK"

for year in $YEARS; do
    OUT=results/normalized_DE_${year}
    if [ -f "$MARK/done_${year}" ]; then
        echo "=== [$year] already done, skipping ==="
        continue
    fi

    if [ -f "$MARK/rawdone_${year}" ] && [ -d "$(cat "$MARK/raw_${year}")" ]; then
        RAW_DIR=$(cat "$MARK/raw_${year}")
        echo "=== [$year] raw run already finished: $RAW_DIR ==="
    else
        echo "=== [$year] raw run ($(date)) ==="
        $PY -m r4mu_geolis run --config_file "config_DE_${year}.cfg"
        RAW_DIR=$(ls -td results/_DE_* | head -1)
        echo "$RAW_DIR" > "$MARK/raw_${year}"
        touch "$MARK/rawdone_${year}"
    fi

    echo "=== [$year] consolidation ($(date)) ==="
    $PY -u -m r4mu_geolis consolidate \
        --result_dir "$RAW_DIR" \
        --vehicle_input_file "scenario/input_vehicles_${year}.xlsx" \
        --out_dir "$OUT" \
        --location_registry_path data_DE_new/location_registry.parquet \
        --config_file "scenario/config_DE_${year}.cfg" \
        --batch_size 20

    $PY -m r4mu_geolis verify "${year}" "$OUT" "$RAW_DIR"
    cp "$RAW_DIR/result_summary_DE.csv" "$OUT/result_summary_DE.csv"

    if [ -z "$KEEP_RAW" ]; then
        echo "=== [$year] verified - deleting raw directory $RAW_DIR ==="
        rm -rf "$RAW_DIR"
    fi
    touch "$MARK/done_${year}"
    echo "=== [$year] complete ($(date)) ==="
done
echo "=== chain complete ($(date)) ==="
