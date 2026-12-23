#!/usr/bin/env bash
# Full batch run on the processing server (decisions.md, 2026-12-19):
# timetables -> decode each UTC day (2 at a time) -> delays per service date
# -> weather -> dbt build -> quality checks -> results to S3 (processed/ only).
# Finished steps leave a marker in data/done/, so a re-run continues where it stopped.
#
# Usage: infra/processor/run_all.sh FIRST_DAY LAST_DAY [FIRST_SERVICE_DATE LAST_SERVICE_DATE]
# Example: infra/processor/run_all.sh 2026-10-26 2026-12-19 2026-10-27 2026-12-18
set -euo pipefail
cd "$(dirname "$0")/../.."

FIRST_DAY=$1
LAST_DAY=$2
FIRST_SERVICE=${3:-$FIRST_DAY}
LAST_SERVICE=${4:-$LAST_DAY}
PY=${PY:-.venv/bin/python}
BUCKET=${BUCKET:-transit-pipeline-raw-161464500203}
PARALLEL=${PARALLEL:-2}
UPLOAD=${UPLOAD:-1}
export PY
# Leave room for Python and the system on the 8 GB server; DuckDB spills the rest to disk.
export DUCKDB_MEMORY_LIMIT=${DUCKDB_MEMORY_LIMIT:-4GB} DBT_THREADS=${DBT_THREADS:-2}

mkdir -p data/done logs
log() { echo "$(date -u +%FT%TZ) $*"; }
days() { local d=$1; while [[ ! "$d" > "$2" ]]; do echo "$d"; d=$(date -u -d "$d + 1 day" +%F); done; }

decode_one() {  # decode one UTC day, then delete its raw files (they stay in S3)
    local day=$1
    [[ -e data/done/decode_$day ]] && return 0
    local start=$SECONDS
    "$PY" -m ingestion.decode_archive --start "$day" --end "$day" > "logs/decode_$day.log" 2>&1 \
        || { echo "decode $day FAILED, see logs/decode_$day.log"; return 1; }
    rm -rf data/raw/raw/city=*/feed=*/date="$day"
    touch "data/done/decode_$day"
    echo "$(date -u +%FT%TZ) decoded $day in $((SECONDS - start)) s"
}
export -f decode_one

log "run $FIRST_DAY..$LAST_DAY, service dates $FIRST_SERVICE..$LAST_SERVICE"

if [[ ! -e data/done/timetables ]]; then
    "$PY" -m ingestion.load_static_gtfs > logs/timetables.log 2>&1
    touch data/done/timetables
    log "timetables loaded"
fi

days "$FIRST_DAY" "$LAST_DAY" | xargs -P "$PARALLEL" -I{} bash -c 'decode_one {}'
log "all days decoded"

for day in $(days "$FIRST_SERVICE" "$LAST_SERVICE"); do
    [[ -e data/done/delays_$day ]] && continue
    start=$SECONDS
    "$PY" -m transform.compute_delays --start "$day" --input data/parquet > "logs/delays_$day.log" 2>&1
    touch "data/done/delays_$day"
    log "delays $day in $((SECONDS - start)) s"
done

"$PY" -m ingestion.load_weather > logs/weather.log 2>&1
log "weather loaded"

(cd dbt && TRANSIT_DUCKDB_PATH=../data/transit.duckdb ../.venv/bin/dbt build > ../logs/dbt.log 2>&1)
log "dbt build done"

# Exit code 1 means a check failed; that is a result, not a reason to stop.
"$PY" -m quality.run_quality --start "$FIRST_DAY" --end "$LAST_SERVICE" --input data/parquet > logs/quality.log 2>&1 || [[ $? == 1 ]]
log "quality checks done"

"$PY" -m transform.export_results --db data/transit.duckdb --out data/results.duckdb > logs/export.log 2>&1
log "results database written"

if [[ "$UPLOAD" == 1 ]]; then
    aws s3 sync data/parquet "s3://$BUCKET/processed/parquet/" --only-show-errors
    aws s3 sync data/quality "s3://$BUCKET/processed/quality/" --only-show-errors --exclude "archive_listing/*"
    aws s3 cp data/results.duckdb "s3://$BUCKET/processed/results.duckdb" --only-show-errors
    aws s3 cp data/transit.duckdb "s3://$BUCKET/processed/transit.duckdb" --only-show-errors
    aws s3 sync logs "s3://$BUCKET/processed/logs/" --only-show-errors
    log "uploaded to s3://$BUCKET/processed/"
fi
log "finished"
