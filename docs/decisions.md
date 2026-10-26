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

## 2026-10-26 Store raw feed files gzip-compressed
- **Decision:** the collector gzip-compresses each downloaded file before saving it to S3 (`.pb.gz`).
- **Why:** measured on 2026-10-26: VehiclePositions 86 KB, TripUpdates 1.0 MB per fetch, about 2-3 GB/day raw. gzip shrinks both about 2.7x. The archive is downloaded several times (decoding, replays, final backup), and AWS charges about $0.09/GB for downloads above 100 GB/month; compressed, a month of data stays under that limit. Storage cost also drops about 2.7x.
- **Raw data rule still holds:** gzip is lossless, so decompressing gives exactly the bytes the feed sent. The gzip header timestamp is set to 0, so the same input always gives the same compressed file.
- **Rejected:** storing uncompressed (simplest, but downloads could cost more than the server); dropping repeated identical files (would hide stale feeds, which the quality checks need to detect).

## 2026-10-26 Collector permissions: write-only IAM role
- **Decision:** the EC2 server gets an IAM role that can only `s3:PutObject` under `raw/` in the archive bucket. No access keys on the server.
- **Why:** least privilege. If the server were compromised, the attacker could add files but not read, list or delete the archive. EC2 supplies short-lived credentials for the role automatically, so there is no long-lived secret to leak.
- **Rejected:** copying the laptop's access keys to the server (long-lived secret, full account access).

## 2026-10-26 Deploy the collector with scp, not git clone
- **Decision:** copy `collector/` and `config/` to the server with scp.
- **Why:** the GitHub repository is private; cloning on the server would need GitHub credentials stored there. The collector is two small files plus config, so copying is simple.
- **Trade-off:** the server copy can drift from git. Mitigation: always deploy from a committed state and note the commit in the progress log.

## Early October 2026: Verified library versions
- **Decision:** pin the versions in CLAUDE.md (tested together on Python 3.12).
- **Why:** gtfs-realtime-bindings 3.0.0 requires protobuf 7+, but dbt requires protobuf below 7; 2.2.0 decodes identically. Dagster chosen over Airflow because Airflow's Docker setup needs at least 4 GB of memory before Kafka and Spark are added.
