# Transit Pipeline

Qualification project (Computer Science bachelor's programme, University of Latvia) by Kyryl Halchevskyi.

**Design and Implementation of a Data Pipeline for Public Transport Punctuality Analysis**

The system collects real-time public transport data (GTFS-Realtime) 24/7 on an AWS EC2 server, replays it through Kafka and Spark, compares it with the static timetable (GTFS) to compute delays, checks data quality, models the results with dbt, and shows them on a Streamlit dashboard.

## Architecture

```
Transit feeds -> collector on EC2 (every 30 s) -> S3 raw archive
S3 archive -> replay producer -> Kafka -> Spark Structured Streaming -> Parquet + DuckDB
DuckDB -> dbt models (staging, intermediate, marts) -> Streamlit dashboard
Dagster orchestrates batch steps; data quality checks at every stage
```

Cities are configured in [config/cities.yaml](config/cities.yaml). The code contains no city names.

## Repository layout

| Folder | Contents |
| --- | --- |
| `config/` | city feed URLs and timezones |
| `collector/` | collector service for EC2 |
| `ingestion/` | static GTFS loader, archive decoder, replay producer |
| `streaming/` | Spark jobs |
| `dbt/` | dbt project (dbt-duckdb) |
| `quality/` | data quality checks |
| `orchestration/` | Dagster definitions |
| `dashboard/` | Streamlit app |
| `infra/` | docker-compose.yml |
| `tests/` | pytest tests |
| `docs/` | progress log and design decisions |

## Setup (Windows, Python 3.12)

```
py -3.12 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip check
```

Later stages also need Java 17 or 21 (Spark) and Docker (Kafka, Dagster).

## Data sources and licences

- MBTA (Boston) realtime and static GTFS, under the MassDOT Developers License Agreement.
- Rīgas satiksme (Riga) realtime feeds, by permission (not enabled yet); static GTFS from data.gov.lv (CC0).
