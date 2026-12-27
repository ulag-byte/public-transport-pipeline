# Transit Pipeline: Qualification Project

## What this project is

A qualification work (University of Latvia) by Kyryl Halchevskyi.

**Working title:** Design and Implementation of a Data Pipeline for Public Transport Schedule Adherence Analysis

The system collects real-time public transport data (GTFS-Realtime) 24/7 on an AWS EC2 server, streams it through Kafka and Spark on a laptop, compares it with the static timetable (GTFS) to compute delays, checks data quality, models the results with dbt, and shows them on a Streamlit dashboard.

- **Main data source:** Boston, MBTA (no permission needed).
- **Optional second source:** Riga, Rīgas satiksme. They replied with an access application form (key-based access, whitelisted IP). Form sent with Elastic IP 3.79.198.242; disabled until access is granted. Decision deadline: 2026-11-01.
- **Timeline:** code freeze 2026-12-20, defense in January 2027.

## How to work with me (the student)

- I must be able to explain and defend every line at the defense. Explain what you build and why, in plain language.
- Plan first for anything bigger than a small change, and wait for my approval.
- One goal per session. Small, finished, tested steps.
- When I ask "why", give the trade-offs, not just the answer. I put these in docs/decisions.md.
- AI use is allowed in this qualification work. You may draft qualification work text (e.g. the SRS); I review it and must be able to explain everything in it.
- The qualification work has a subsection on the use of generative AI tools (required by the University of Latvia, Senate decision 2-3/8 of 2026-02-23, and by my supervisor). It states honestly which tools were used, for what, to what extent, how the output was verified, and what I did myself. Never hide or play down AI use.
- At the end of a session, remind me to commit, push, and update docs/progress-log.md.

## Design rules (always follow)

1. **No city names in code.** All city details live in `config/cities.yaml`. Code loops over enabled cities.
2. **Every table has a `city` column.**
3. **All timestamps are stored in UTC.** Convert to local time only in the dashboard.
4. **Only standard GTFS / GTFS-Realtime fields.** No city-specific handling.
5. **Raw data is never modified.** The S3 archive keeps the downloaded bytes unchanged, only gzip-compressed (lossless: decompressing gives the original bytes exactly); all processing reads from it.
6. **No secrets in the repository.** AWS credentials come from the AWS CLI profile or environment, never from code or committed files.
7. **No data in git.** Parquet, DuckDB files, and raw .pb files are in .gitignore.

## AWS setup

- Account 161464500203, region `eu-central-1` (Frankfurt), Free plan, $120 credit, ends 2027-03-19.
- EC2 instance `transit-collector` (`i-087f7873326051e0f`): t4g.micro, Ubuntu 24.04 LTS arm64, 8 GiB gp3.
- Elastic IP: `3.79.198.242` (this is the IP Rīgas satiksme whitelists).
- SSH: key pair `transit-key` (.pem kept locally, never committed), security group `launch-wizard-1` allows SSH from the student's IP only. User: `ubuntu`.
- A cost budget already exists.

## Data sources

| City | Feed | URL | Status |
| --- | --- | --- | --- |
| Boston | Vehicle positions | https://cdn.mbta.com/realtime/VehiclePositions.pb | enabled |
| Boston | Trip updates | https://cdn.mbta.com/realtime/TripUpdates.pb | enabled |
| Boston | Static GTFS | https://cdn.mbta.com/MBTA_GTFS.zip | enabled |
| Riga | Vehicle positions | https://saraksti.rigassatiksme.lv/vehicle_positions.pb | disabled (needs permission) |
| Riga | Trip updates | https://saraksti.rigassatiksme.lv/trip_updates.pb | disabled (needs permission) |
| Riga | Static GTFS | data.gov.lv CKAN API, dataset `marsrutu-saraksti-rigas-satiksme-sabiedriskajam-transportam` | open data, CC0 |

- Timezones: Boston `America/New_York`, Riga `Europe/Riga`.
- MBTA use is governed by the MassDOT Developers License Agreement.
- Weather (optional): Open-Meteo, no key, non-commercial use, under 10,000 calls/day, CC BY 4.0 attribution required.
- data.gov.lv CKAN API: `https://data.gov.lv/dati/api/3/action/package_show?id=<dataset>` lists resources with download URLs. No key.

## Architecture

```
Transit feeds -> collector on EC2 (t4g.micro, fixed Elastic IP, every 30 s) -> S3 raw archive
S3 archive -> replay producer -> Kafka -> Spark Structured Streaming -> Parquet + DuckDB
DuckDB -> dbt models (staging, intermediate, marts) -> Streamlit dashboard
Dagster orchestrates batch steps; data quality checks at every stage
```

S3 bucket: `transit-pipeline-raw-161464500203` (eu-central-1). Key layout: `raw/city=<city>/feed=<feed>/date=YYYY-MM-DD/<YYYYMMDDTHHMMSSZ>.pb.gz` (date and timestamp = our fetch time in UTC).

## Folder structure

```
config/cities.yaml      city feed URLs and timezones
collector/              collector service for EC2 (Python + boto3, runs under systemd)
ingestion/              static GTFS loader, archive decoder, replay producer, weather
streaming/              Spark jobs
dbt/                    dbt project (dbt-duckdb)
quality/                Great Expectations checks, quality_results table
orchestration/          Dagster definitions
dashboard/              Streamlit app
infra/                  docker-compose.yml
tests/                  pytest tests
docs/progress-log.md    session log
docs/decisions.md       design decisions and trade-offs
```

## Tech stack and pinned versions

Python 3.12, Java 17 or 21. These versions were tested together and install without conflicts:

```
pyspark==4.1.3
gtfs-realtime-bindings==2.2.0
protobuf==6.33.6
confluent-kafka==2.15.1
dbt-core==1.12.5
dbt-duckdb==1.11.0
duckdb==1.5.6
great_expectations==1.23.2
dagster==1.13.24
dagster-dbt==0.29.24
streamlit==1.64.0
lightgbm==4.7.0
openmeteo-requests==1.7.5
```

Kafka: official `apache/kafka` Docker image, 4.x, single broker.

## Known pitfalls (verified)

- **protobuf conflict:** gtfs-realtime-bindings 3.0.0 needs protobuf >= 7, but dbt needs protobuf < 7. Keep gtfs-realtime-bindings at 2.2.0.
- **Kafka 4.x has no ZooKeeper.** Use KRaft mode. Ignore tutorials with a ZooKeeper container.
- **Spark 4 needs Java 17+ and Scala 2.13 artifacts.** Kafka connector: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3`, matching the Spark version exactly.
- **Spark 4 has ANSI mode on by default:** invalid casts throw errors. Use `try_cast` on feed data.
- **Great Expectations 1.x API differs completely from 0.x.** Use docs and examples from 2025 onward only.
- **dbt tests** go under the `data_tests:` key in schema files.
- **The collector runs on EC2, not Lambda,** because Rīgas satiksme whitelists one IP and Lambda has no fixed IP. Never use a NAT gateway for this (about $30+/month).
- **Trips past midnight:** GTFS stop times can exceed 24:00:00. The delay calculation must handle the service date correctly.
- **AWS Free plan:** the account closes automatically on 2027-03-19 (or when the $120 credit runs out). Download the S3 archive before then. Never release the Elastic IP. Never use Amazon MSK (managed Kafka); it would use up the credits quickly.

## Definitions

- **Delay:** actual or predicted arrival time minus scheduled arrival time, in seconds. Positive = late.
- **On time:** between 1 minute early and 5 minutes late (to be justified in the qualification work; keep it configurable).
