#!/usr/bin/env bash
# Runs the whole pipeline in order; every step is idempotent, so the script can be run again at any time.
# Usage: bash src/run_pipeline.sh [LOCAL|ONYXIA]   (default: $PIPELINE_MODE, else LOCAL)
set -euo pipefail
export PIPELINE_MODE="${1:-${PIPELINE_MODE:-LOCAL}}"
cd "$(dirname "$0")/.."
for step in 00_download 01_upload_raw_s3 02_clean 03_transform 04_verify 05_benchmark 06_list_s3; do
  echo
  echo ">>> $step (mode $PIPELINE_MODE)"
  uv run python "src/$step.py"
done
