#!/usr/bin/env bash
# Runs steps 0 to 3 of the pipeline in order. Every step overwrites its output,
# so a failed step can be re-run on its own.
# Usage: export BUCKET=<onyxia_username> && bash src/run_pipeline.sh
set -euo pipefail
cd "$(dirname "$0")"
source config.env
mkdir -p ../logs
ts() { date -Iseconds; }

echo "[$(ts)] step 0: download + upload raw files to S3"
bash 00_download_to_s3.sh 2>&1 | tee ../logs/00_download.log

echo "[$(ts)] step 1: Spark cleaning"
python 01_clean.py 2>&1 | tee ../logs/01_clean.log

echo "[$(ts)] step 2: Spark analysis"
python 02_analyze.py 2>&1 | tee ../logs/02_analyze.log

echo "[$(ts)] step 3: independent DuckDB verification"
python 03_verify.py "s3://${BUCKET}/${RAW_PREFIX}" \
  --results "s3://${BUCKET}/${RESULTS_PREFIX}/top_hubs" 2>&1 | tee ../logs/03_verify.log

echo "[$(ts)] bucket content:"
mc ls --recursive "s3/${BUCKET}/${PREFIX}/" | tee ../logs/bucket.log
echo "[$(ts)] pipeline finished"
