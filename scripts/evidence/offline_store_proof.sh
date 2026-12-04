#!/usr/bin/env bash
# Print offline store evidence for the stream feature sku_return_24h (reads S3 directly, no cluster needed).
# Usage: AWS_PROFILE=platform URI=s3://platform-<account-id>-lakehouse/feature-store/sku_return_24h/ scripts/evidence/offline_store_proof.sh
# URI = the part directory of the offline PyFlink job; URI=…/sku_return_24h.parquet reads the file from the SQL + pusher version (31/10).
set -euo pipefail
URI=${URI:?set URI, e.g. s3://platform-<account-id>-lakehouse/feature-store/sku_return_24h/}
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

if [[ "$URI" == */ ]]; then
  echo "\$ aws s3 ls $URI --recursive --summarize"
  aws s3 ls "$URI" --recursive --human-readable --summarize | tail -6
  aws s3 cp "$URI" "$TMP/" --recursive --quiet --exclude '*' --include 'part-*.parquet'
  glob="$TMP/**/*.parquet"
else
  echo "\$ aws s3 ls $URI"
  aws s3 ls "$URI" --human-readable
  aws s3 cp "$URI" "$TMP/f.parquet" --quiet
  glob="$TMP/f.parquet"
fi

uv run -q --no-project --with duckdb python -I - "$glob" <<'PY'
import sys, duckdb
f = sys.argv[1]
duckdb.sql("SET TimeZone='UTC'")
show = lambda title, sql: (print(f"\n# {title}"), duckdb.sql(sql.format(f=f)).show(max_rows=20))
show("Totals: files, rows, SKUs, time range (UTC)",
     "select count(distinct filename) n_files, count(*) AS n_rows, count(distinct seller_sku) skus, "
     "min(event_timestamp) first_ts, max(event_timestamp) last_ts from read_parquet('{f}', filename=true)")
show("Last value per SKU — compare with /features (Redis)",
     "select seller_sku, max(event_timestamp) last_ts, arg_max(approved_returns_24h, event_timestamp) last_value "
     "from read_parquet('{f}') where seller_sku in ('BEA-01708','ELE-01084','APP-00042') group by 1 order by 1")
show("History of BEA-01708 (offline keeps every hour, Redis keeps only the latest value)",
     "select distinct event_timestamp, approved_returns_24h from read_parquet('{f}') "
     "where seller_sku='BEA-01708' order by 1 desc limit 8")
PY
