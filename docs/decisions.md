# Design decisions

Each entry: what was decided, why, and what was rejected. These feed the design chapter of the write-up.

## Early October 2026: Topic: real-time public transport pipeline
- **Decision:** a data engineering project that collects GTFS-Realtime data and turns it into punctuality metrics.
- **Why:** covers ingestion, streaming, storage, modelling, quality and orchestration; produces measurable results (latency, throughput, completeness) and real findings.
- **Rejected:** lakehouse vs warehouse benchmark (safer but less interesting to demo); data quality framework alone (narrower).
- **Framing:** a data engineering project; the delay findings are the use case that proves the pipeline works.

## 2026-10-13 Title without a city name
- **Decision:** "Design and Implementation of a Data Pipeline for Public Transport Punctuality Analysis". No city, no "ridership".
- **Why:** Riga access was uncertain; the title must stay true whichever data source is used. Ridership (e-ticket data) was dropped from the core scope.

## 2026-10-18 City-agnostic design, Boston first
- **Decision:** one config file per city (`config/cities.yaml`), a `city` column in every table, UTC everywhere, standard GTFS fields only. Boston (MBTA) is the main source; Riga is added through config if approved.
- **Why:** MBTA needs no permission, so work starts immediately; Riga can be added mid-project without a rewrite. Handling two cities is also a strength to show at the defense.

## 2026-10-18 Collect in the cloud, process on the laptop
- **Decision:** collection runs 24/7 in AWS and stores raw files in S3; Kafka, Spark, dbt, Dagster and the dashboard run locally in Docker.
- **Why:** a laptop collecting for three months would leave gaps (sleep, restarts, Wi-Fi). Keeping raw files lets the pipeline replay any period at any speed, which also drives the evaluation.
- **Rejected:** managed Kafka on AWS (MSK), far too expensive for the $120 credit.

## 2026-10-22 Collector on EC2 instead of Lambda
- **Decision:** a t4g.micro EC2 instance (Ubuntu 24.04 Arm, Frankfurt) with a fixed Elastic IP (3.79.198.242), running the collector as a systemd service.
- **Why:** Rīgas satiksme's access form requires one IP address to whitelist. Lambda has no fixed outgoing IP.
- **Rejected:** Lambda behind a NAT gateway with an Elastic IP (works, but about $30+/month).
- **Cost:** about $11/month (instance about $7, public IPv4 about $3.65, storage under $1), covered by credits.
- **Trade-off:** a server can crash, unlike Lambda. Mitigated with systemd auto-restart and monitoring.

## Early October 2026: Verified library versions
- **Decision:** pin the versions in CLAUDE.md (tested together on Python 3.12).
- **Why:** gtfs-realtime-bindings 3.0.0 requires protobuf 7+, but dbt requires protobuf below 7; 2.2.0 decodes identically. Dagster chosen over Airflow because Airflow's Docker setup needs at least 4 GB of memory before Kafka and Spark are added.
