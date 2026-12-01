#!/usr/bin/env bash
# First deployment into an empty catalog.
#
# A gold job's table-update trigger can only be created once the tables it
# watches exist. So: deploy everything else, load one batch, build gold once,
# then deploy again to add the gold jobs. After this, plain
# `databricks bundle deploy` is enough.
#
#   scripts/bootstrap.sh <catalog> [target]
set -euo pipefail
catalog=$1; target=${2:-dev}
cd "$(dirname "$0")/.."
bundle() { databricks bundle "$@" -t "$target" --var "catalog=$catalog"; }

echo "1/4 deploy schemas, volumes, pipelines and load jobs (gold jobs fail here: their tables do not exist yet)"
bundle deploy || true

echo "2/4 load the first batch of sample files to silver"
scripts/drop_files.sh "$catalog" batch_1
for source in erp crm ads; do bundle run "job_load_$source"; done

echo "3/4 build gold once, in dependency order"
for domain in core sales marketing; do bundle run "pl_gold_$domain"; done

echo "4/4 deploy again: creates the trigger-driven gold jobs"
bundle deploy
