# Transit Pipeline

Qualification work (University of Latvia) by Kyryl Halchevskyi.

**Design and Implementation of a Data Pipeline for Public Transport Schedule Adherence Analysis**

The system collects real-time public transport data (GTFS-Realtime) 24/7 on an AWS EC2 server, replays it through Kafka and Spark, compares it with the static timetable (GTFS) to compute delays, checks data quality, models the results with dbt, and shows them on a Streamlit dashboard.

## Architecture

```
Transit feeds -> collector on EC2 (every 30 s) -> S3 raw archive
Static timetable -> hourly Lambda -> S3 archive
S3 archive -> replay producer -> Kafka -> Spark Structured Streaming -> Parquet
Parquet + timetables (DuckDB) -> delay calculation -> dbt models -> Streamlit dashboard
Lambda + CloudWatch alarms watch the collector; Dagster orchestrates batch steps
```

Cities are configured in [config/cities.yaml](config/cities.yaml). The code contains no city names. All times are stored in UTC.

## Repository layout

| Folder | Contents |
| --- | --- |
| `config/` | city feed URLs, timezones, timetable source |
| `collector/` | collector service for EC2; hourly timetable archive Lambda |
| `monitoring/` | collector health check Lambda |
| `ingestion/` | archive decoder, replay producer, timetable back-fill and loader |
| `streaming/` | Spark streaming job |
| `transform/` | delay calculation (SQL on DuckDB) |
| `dbt/` | dbt models: stop events and punctuality marts |
| `quality/` | data quality checks (Great Expectations) |
| `orchestration/` | Dagster assets, schedules and alerts |
| `dashboard/` | Streamlit dashboard |
| `evaluation/` | performance measurements and findings, with results |
| `infra/` | docker-compose (Kafka, Spark), CloudFormation, Lambda packaging, Kafka topics |
| `tests/` | pytest tests |
| `docs/` | plan, progress log, design decisions, AWS setup |


## Setup (Windows, Python 3.12)

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m pip check
```

Also needed: Docker Desktop (Kafka and Spark run in containers, Java is inside the Spark image) and the AWS CLI with a profile that can read the S3 archive. No credentials are stored in this repository.

Run all commands below from the project root. Data goes to `data/` and checkpoints to `checkpoints/` (both ignored by git).

## Running each part

### 1. Collector (EC2, runs 24/7)

Install and update steps: [docs/aws-setup.md](docs/aws-setup.md). It saves every feed every 30 s to
`s3://transit-pipeline-raw-161464500203/raw/city=<city>/feed=<feed>/date=<UTC date>/<UTC time>.pb.gz`.

### 2. Monitoring and timetable archive (AWS Lambda, CloudFormation)

```powershell
.venv\Scripts\python -m infra.build_lambda
aws cloudformation package --region eu-central-1 --template-file infra/monitoring.yaml --s3-bucket transit-pipeline-deploy-161464500203 --output-template-file build/monitoring-packaged.yaml
aws cloudformation deploy --region eu-central-1 --stack-name transit-monitoring --template-file build/monitoring-packaged.yaml --capabilities CAPABILITY_IAM --parameter-overrides AlertEmail=YOUR_EMAIL
```

Rebuild and redeploy after changing `config/cities.yaml`. The alert email is only given at deploy time, never committed.

### 3. Timetables into DuckDB

```powershell
.venv\Scripts\python -m ingestion.backfill_static_gtfs --since 2026-10-26   # one-off: older versions from the agency's archive
.venv\Scripts\python -m ingestion.load_static_gtfs                          # load every version from S3 into data/transit.duckdb
```

### 4. Kafka

```powershell
docker compose -f infra/docker-compose.yml up -d --wait
.venv\Scripts\python -m infra.create_topics
```

Stop with `docker compose -f infra/docker-compose.yml down`. Adding `-v` also deletes Kafka's messages. Messages are kept for 24 hours.

### 5. Replay the archive into Kafka

```powershell
.venv\Scripts\python -m ingestion.replay_producer --start 2026-11-01 --end 2026-11-03 --speed 0
```

`--speed 1` replays in real time, `60` sixty times faster, `0` as fast as possible. `--live` streams the live feeds instead.

### 6. Spark streaming job

```powershell
docker compose -f infra/docker-compose.yml run --rm spark python3 -m streaming.process_feeds --available-now
```

Without `--available-now` it keeps running and processes new messages every 30 s. Output: `data/stream/`, checkpoint: `checkpoints/process_feeds/`. Other folders can be set with `-e STREAM_OUTPUT_DIR=... -e STREAM_CHECKPOINT_DIR=...`. After a stop or crash, the same command continues where it stopped.

### 7. Delays

```powershell
.venv\Scripts\python -m transform.compute_delays --start 2026-11-01 --end 2026-11-02 --input data/stream
```

Writes the `stop_delays` table in `data/transit.duckdb` and prints a summary. A service date needs the input of that UTC date and the next one. If it stops with "older layout", the table's columns changed: drop `stop_delays` and recompute every date.

### 8. Weather and punctuality models (dbt)

```powershell
.venv\Scripts\python -m ingestion.load_weather
cd dbt
..\.venv\Scripts\dbt build
..\.venv\Scripts\dbt show -s least_punctual_morning_rush --limit 10
..\.venv\Scripts\dbt show -s highest_passenger_impact_peak --limit 10
..\.venv\Scripts\dbt docs generate
..\.venv\Scripts\dbt docs serve --port 8080
cd ..
```

The first command loads hourly temperature, rain and snow from Open-Meteo (no key) for the service dates in `stop_delays` into `weather_hourly`; dbt needs that table. `dbt build` builds the staging views, the intermediate tables and the marts in `data/transit.duckdb`, from `stop_delays`: punctuality per route and day, per stop and per route/weekday/hour (`mart_route_punctuality_daily`, `mart_stop_delays`, `mart_delay_by_hour`), and what delays cost passengers per route and period (`mart_route_passenger_impact`: excess wait, lost minutes, buffer time, severity bands), and punctuality in dry, rainy and snowy hours (`mart_weather_delay`). The on-time window, peak hours, severity bands and the frequent-service limit are vars in `dbt/dbt_project.yml`; override one run with e.g. `--vars "{on_time_late_seconds: 360}"`.

`dbt build` also runs the data tests (keys, accepted values, links to the timetable, sane delay ranges); a failed test stops the models after it. Every model and column is described in the YAML files next to the models; `dbt docs serve` shows these descriptions and the lineage graph at http://localhost:8080.

### 9. Data quality checks

```powershell
.venv\Scripts\python -m quality.run_quality --start 2026-11-01 --end 2026-11-03 --input data/parquet
.venv\Scripts\python -m quality.run_quality --start 2026-10-26 --end 2026-12-15 --checks collection
```

Checks per city and day: gaps in the S3 archive, feed age, impossible vehicle speeds, positions outside the area of the city's stops, and trips not in the timetable (needs `stop_delays` for those dates). Thresholds are in `config/quality.yaml`. Results are added to the `quality_results` table and a Markdown report goes to `data/quality/`; the exit code is 1 if a check failed. The S3 listing is read-only and cached in `data/quality/archive_listing/`.

### 10. Orchestration (Dagster)

```powershell
New-Item -ItemType Directory -Force .dagster | Out-Null; Copy-Item orchestration\dagster.yaml .dagster\
$env:DAGSTER_HOME = (Resolve-Path .dagster).Path
.venv\Scripts\dagster dev -m orchestration.definitions          # UI on http://localhost:3000, schedules and alerts on
.venv\Scripts\dagster asset materialize -m orchestration.definitions --select "group:ingestion or group:transform or group:quality or group:dbt" --partition-range "2026-11-01...2026-11-02"
```

The first two lines are needed once per terminal. The last line runs every step for a date range without the UI. A failed run (a crashed step, a failed dbt test or quality check) sends an email through the monitoring stack's SNS topic, for runs launched by `dagster dev` (UI, schedules); a terminal run reports its failure in the terminal.

### 11. Dashboard (Streamlit)

```powershell
.venv\Scripts\streamlit run dashboard/app.py
```

Opens on http://localhost:8501. Every page except the map reads `data/results.duckdb` if it exists (download it from `s3://transit-pipeline-raw-161464500203/processed/results.duckdb` after the full run), else `data/transit.duckdb`. The map plays a whole local day minute by minute (slider, play/pause, speed); it reads `data/parquet` or `data/stream` and the timetables in `data/transit.duckdb`, and needs internet for the map library (unpkg) and the OpenStreetMap background. Other files: environment variables `RESULTS_DB`, `TIMETABLE_DB`, `MAP_SOURCES` (folders separated by `;`).

### Full data on a temporary EC2 server

Used once for the whole collection period (decisions.md, 2026-12-19). The IAM role uses `infra/aws/processor-s3-policy.json`; the server is an m7i-flex.large with Ubuntu 24.04 and a 100 GB disk.

```powershell
git archive -o build/code.tar.gz HEAD; scp -i $key build/code.tar.gz "ubuntu@${ip}:~/"
ssh -i $key "ubuntu@$ip" "mkdir -p project && tar xzf code.tar.gz -C project && bash project/infra/processor/setup.sh"
ssh -i $key "ubuntu@$ip" "cd project && mkdir -p logs && tmux new -d -s full 'bash infra/processor/run_all.sh 2026-10-26 2026-12-23 2026-10-27 2026-12-22 2>&1 | tee -a logs/full.log'"
```

Arguments: first and last UTC day to decode, first and last service date. Finished steps are skipped on a re-run. Results go to `s3://transit-pipeline-raw-161464500203/processed/`; the laptop needs only `processed/results.duckdb`.

### Batch alternative to steps 4-6

```powershell
.venv\Scripts\python -m ingestion.decode_archive --start 2026-11-01 --end 2026-11-03
```

Decodes the archive straight into `data/parquet/` (same columns). Used as the reference for checking the streaming path.

### Performance measurements

```powershell
.venv\Scripts\python -m evaluation.run_performance
.venv\Scripts\python -m evaluation.analyse_performance
```

Replays the morning of 2 Nov at 1x, 10x, 60x and maximum speed (about 1 hour 10 minutes, needs Docker; the raw files of 2 Nov must be in `data/raw/`). It deletes and recreates the two Kafka topics before each run. The second command writes tables and charts to `evaluation/results/`.

### Findings

```powershell
.venv\Scripts\python -m evaluation.analyse_findings --db data/results.duckdb
```

Completeness and punctuality tables and charts for every city, in `evaluation/results/findings/<city>/`.

## Tests

```powershell
.venv\Scripts\python -m pytest -q
docker compose -f infra/docker-compose.yml run --rm spark python3 -m pytest tests/test_process_feeds.py -q
```

The first runs the laptop tests (Kafka tests need Kafka running). Spark tests run in the container.

## Data sources and licences

- MBTA (Boston) realtime and static GTFS, under the MassDOT Developers License Agreement.
- Rīgas satiksme (Riga) realtime feeds, by permission (not enabled yet); static GTFS from data.gov.lv (CC0).
- Weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0), non-commercial use.
- Map background: © OpenStreetMap contributors.
