#!/usr/bin/env bash
# Drop a batch of sample files into the landing volumes.
#   scripts/drop_files.sh <catalog> <batch_1|batch_2> [source]
set -euo pipefail
catalog=$1; batch=$2; only=${3:-}
cd "$(dirname "$0")/../sample_data/$batch"
for source in *; do
  [[ -n "$only" && "$only" != "$source" ]] && continue
  echo "-> /Volumes/$catalog/landing/$source"
  databricks fs cp --recursive --overwrite "$source" "dbfs:/Volumes/$catalog/landing/$source"
done
