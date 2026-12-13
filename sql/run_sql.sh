#!/usr/bin/env bash
# Runs one or more Trino SQL scripts inside the csc5355-trino container.
#
# Usage (from the repository root, in a shell where `docker` works, e.g. WSL):
#   bash sql/run_sql.sh sql/silver/00_create_silver.sql sql/silver/01_quarantine_invalid_events.sql ...
#
# Scripts may use these placeholders; defaults target the production tables:
#   ${BRONZE_TABLE}   default iceberg.bronze.access_logs_cdc
#   ${SILVER_SCHEMA}  default iceberg.silver
#   ${GOLD_SCHEMA}    default iceberg.gold
# Override them with environment variables to run the same logic against an
# isolated test copy (see sql/tests/).
#
# The Trino CLI stops at the first failing statement and exits non-zero;
# this script then stops too (set -e).
set -euo pipefail

BRONZE_TABLE="${BRONZE_TABLE:-iceberg.bronze.access_logs_cdc}"
SILVER_SCHEMA="${SILVER_SCHEMA:-iceberg.silver}"
GOLD_SCHEMA="${GOLD_SCHEMA:-iceberg.gold}"
TRINO_CONTAINER="${TRINO_CONTAINER:-csc5355-trino}"
OUTPUT_FORMAT="${TRINO_OUTPUT_FORMAT:-ALIGNED}"

if [ "$#" -eq 0 ]; then
  echo "usage: $0 <script.sql> [script.sql ...]" >&2
  exit 2
fi

for f in "$@"; do
  echo ">>> $f  (bronze=$BRONZE_TABLE silver=$SILVER_SCHEMA gold=$GOLD_SCHEMA)" >&2
  sed -e "s|\${BRONZE_TABLE}|${BRONZE_TABLE}|g" \
      -e "s|\${SILVER_SCHEMA}|${SILVER_SCHEMA}|g" \
      -e "s|\${GOLD_SCHEMA}|${GOLD_SCHEMA}|g" "$f" \
    | docker exec -i "$TRINO_CONTAINER" trino --output-format "$OUTPUT_FORMAT"
done
