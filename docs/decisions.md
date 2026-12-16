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

## 2026-11-01 Riga decision postponed
- **Decision:** the Nov 1 Riga decision moves to 2026-11-08. Boston stays the only enabled city until then.
- **Why:** the supervisor asked the university IT department to arrange server access; their answer is expected this week. Waiting costs nothing, because the code is city-agnostic and Riga is switched on in config only.
- **Fallback (unchanged):** Boston only, Riga as future work.
- **Open question:** Rīgas satiksme whitelisted the Elastic IP 3.79.198.242. If university IT means collecting from their own server, the IP changes, and either the form must be updated or the collector would run in two places.

## 2026-11-02 Keep every static timetable version
- **Decision:** each static GTFS load is tagged with its `feed_version` (from `feed_info.txt`, or a hash of the zip if missing) and kept next to older versions. Loading the same version again replaces it. The downloaded zip is also kept unchanged under `data/static/`.
- **Why:** MBTA republishes its timetable often (the current one is "version D" of Fall 2026). Realtime data from a given day must be compared with the timetable that was valid on that day, not with whatever is newest when the delays are computed.
- **Rejected:** keeping only the latest version (simpler, but delays for older days could be computed against the wrong timetable).
- **Trade-off:** a bigger DuckDB file (one MBTA version is about 3 million stop times), and the delay calculation (Session 9) must pick the right version.
- **Limitation:** collection started on 2026-10-26, but the first timetable was loaded on 2026-11-02. Whether the earlier days need an older MBTA version must be checked in Session 9.

## 2026-11-02 Static timetable columns stay text
- **Decision:** GTFS columns are loaded as the exact text from the CSV files. Only the columns the pipeline needs are converted: coordinates (DOUBLE), `stop_sequence` (INTEGER) and calendar dates (DATE). For arrival and departure times, integer `*_seconds` columns (seconds since the start of the service day) are added next to the original text. Only standard GTFS columns are loaded (design rule 4).
- **Why:** automatic type guessing can damage values (an ID like `01` becomes the number 1) and can differ between cities. Text keeps the data as published. Conversions are strict, so a malformed value stops the load instead of silently becoming NULL. Seconds instead of a time type, because GTFS times can go past 24:00 (`25:13:00` = 1:13 AM the next day, still on the same service day).
- **Also:** the CSV format is set explicitly (comma, `"` quotes, RFC 4180), not guessed. DuckDB's guess comes from a sample of the first rows; MBTA's trips.txt has no quoted values for its first ~38,000 rows, so the guess was "no quoting" and the load failed at the first quoted headsign.
- **Rejected:** letting DuckDB detect the types (fewer casts later, but unpredictable).

## 2026-11-02 Decoded realtime tables (Parquet)
- **Decision:** the archive decoder flattens each feed into one table: `vehicle_positions` (one row per vehicle per file) and `trip_update_stop_times` (one row per predicted stop per trip per file). Trip-level columns are repeated on every stop row. A trip update with no stop predictions (e.g. a cancelled trip) still gets one row, so cancellations are not lost. Every row keeps `fetched_at` (our time) and `feed_timestamp` (the feed's time), both UTC. Optional fields that are not sent are NULL, never 0. Enum values are stored as names (`STOPPED_AT`).
- **Why:** flat tables are what Spark, dbt and DuckDB query easily. Repeating trip columns costs little in Parquet (dictionary encoding + zstd): one weekday of trip updates is 69 million rows in 427 MB, smaller than the 756 MB of gzip files it came from.
- **Duplicates:** a file whose feed timestamp equals the previous file's (the feed did not change) is counted but not written again. The raw archive keeps it, so stale feeds stay detectable. On the two decoded days there were none: MBTA refreshes faster than our 30 s interval.
- **Layout:** `data/parquet/<table>/city=<city>/date=<UTC fetch date>/data.parquet`, one file per table, city and day. Decoding a day again replaces the file (written to a temporary file first, swapped in only when complete).
- **Consequence:** a UTC day is not a local day (the Boston partition `date=2026-10-27` runs from 20:00 on Oct 26 to 19:59 on Oct 27, local time). Analysis by local service day must read two partitions.
- **Rejected:** writing every duplicate file's rows (exact copies, removed later anyway); one Parquet file per input file (5,760 small files per day, slow to query); writing Parquet through DuckDB (clumsy for writing a day in batches). pyarrow is pinned in requirements.txt because the code imports it directly.

## 2026-11-02 Keep processing on the laptop for now; decide on a cloud processing server at Session 7
- **Question:** should more of the project (Kafka, Spark, dbt, Dagster, dashboard) run on AWS instead of the laptop?
- **Facts (2026-11-02):** laptop has 16 GB RAM, 8 cores / 12 threads (i5-12450HX), 48 GB free disk. AWS forecast for November about $12; $116 credit left; the Free plan account closes on 2027-03-19, so about $55 more will be spent by then at the current rate (about $60 headroom). Two decoded days already take about 2 GB locally; keeping raw files and every prediction for the whole collection period (about 56 days) would need about 60-70 GB.
- **Decision:** keep processing on the laptop (as in the 2026-10-18 decision). Fix the disk limit instead of moving to the cloud: (1) treat `data/raw/` as a cache and delete it after decoding (S3 keeps the originals); (2) reduce trip updates for analysis to the last prediction per trip and stop instead of every prediction every 30 s (to be designed in Session 9; roughly 100x fewer rows). Re-evaluate in Session 7 with measured memory and disk use while Kafka and Spark run together.
- **Fallback:** a second EC2 instance with 8 GB RAM (e.g. t4g.large) and a larger disk, started only for work sessions and stopped afterwards: roughly $3-5/month this way, but about $55+/month if left running 24/7. Benefits: no laptop load, free S3-to-EC2 transfer in the same region. Instance availability on the Free plan and current prices must be checked before choosing it.
- **Rejected for now:** moving everything to AWS. It costs setup time on a tight schedule, a forgotten running instance would use up the credit, development and web UIs would go through SSH, and everything disappears on 2027-03-19 (the archive has to be downloaded anyway). Never use managed services (MSK, EMR); they are far too expensive for the credit.

## 2026-11-09 Boston as the only data source; Riga as an adaptation case
- **Decision:** Boston (MBTA) is the only realtime data source. Riga realtime access is most likely not coming (decision date 2026-11-08 passed without access).
- **Supervisor's recommendation (call on 2026-11-03):** even without Riga realtime data, the qualification work can explain how the system would be adapted to work with Riga's data, using whatever Riga files are available (e.g. the open static GTFS on data.gov.lv and the format of their realtime feeds).
- **Why this is fine:** the code is already city-agnostic (no city names in code, everything in `config/cities.yaml`, a `city` column in every table), and the static GTFS loader already supports Riga's CKAN source. Riga stays in the config as `enabled: false`; if access arrives later, it can still be switched on.
- **Consequence:** the qualification work compares the two cities' data (formats, fields, what would need to change) instead of comparing their punctuality.

## 2026-11-09 Kafka: one broker in Docker, two topics
- **Decision:** one Kafka broker (official `apache/kafka:4.3.2` image) in KRaft mode, defined in `infra/docker-compose.yml`. Two topics, `vehicle_positions` and `trip_updates`, created by `infra/create_topics.py` with 3 partitions, replication factor 1, 24 h retention, a size cap of about 5 GB per topic, and 1 h / 256 MB segments. Topic auto-creation is off.
- **Why KRaft:** Kafka 4.x has no ZooKeeper; the broker also acts as its own controller. One container instead of two.
- **Why 4.3.2:** a bug-fix release of a line that has been out since May 2026, instead of 4.4.0, released 2.5 weeks earlier.
- **Why one topic per feed type, not per city:** the city is part of every message's key and content (design rule 1: no city names in code or topic names). Adding a city adds messages, not topics.
- **Why 3 partitions:** messages are keyed by city + vehicle or trip ID, so one vehicle's or trip's messages stay in order inside one partition; Spark can read 3 partitions in parallel. More gives no benefit on one laptop.
- **Why 24 h retention + size cap:** Kafka is only the transport; the S3 archive is the permanent copy, so any period can be replayed again. The cap stops a long, fast replay from filling the disk. Small segments make both limits take effect promptly (Kafka deletes whole segment files and never the one it is writing to).
- **Network:** the port is published on 127.0.0.1 only (not reachable from the network, so no passwords needed), and clients use `127.0.0.1`, not `localhost`. Found while testing: on Windows `localhost` is tried as IPv6 first, which cost about 2 s per connection and made a 3 s availability check fail.
- **Memory:** Java heap 1 GB, container limit 1.5 GB, leaving room for Spark (decision of 2026-11-02).
- **Trade-off:** one broker means no fault tolerance. Acceptable: if Kafka is lost, the data is replayed from S3.

## 2026-11-09 Replay producer: one JSON message per entity, original times inside the message
- **Decision:** `ingestion/replay_producer.py` merges both feeds' archive files into one timeline ordered by our fetch time and sends every GTFS-Realtime entity as one JSON message: one per vehicle (`vehicle_positions`, key `city:vehicle_id`) and one per trip update with its stop predictions as a list inside (`trip_updates`, key `city:trip_id`). Field names match the Parquet tables. `--speed` paces the replay (60 = one day in 24 min, 0 = as fast as possible); `--live` sends the real feeds every 30 s through the same code.
- **Why one message per entity:** it is GTFS-Realtime's own unit, and one trip's predictions belong together. About 5.4 million messages per day instead of about 70 million (one per stop). Spark splits the stop list into rows.
- **Rejected:** one message per stop (13x more messages and keys for no benefit).
- **Duplicates are sent as they are:** the replay delivers exactly what the live feed delivered; removing duplicates is the streaming job's task (Session 8), which can then be tested on realistic input.
- **Kafka's message timestamp = time of sending.** The topics delete messages older than 24 h by that timestamp; stamping messages with their original (weeks-old) time would make Kafka delete them at once. The original times travel inside the message (`fetched_at`, `feed_timestamp`), and Spark uses them as event time.
- **Producer settings:** zstd compression (one day of trip updates is about 0.95 GB in Kafka, far below the 5 GB cap), idempotent producer with acks=all (a send retried after a network error is stored only once), 100 ms batching.
- **Measured:** about 233x real time at full speed (first 400 files, evening), so speed 60 has a large margin.

## 2026-11-17 Spark runs in Docker, not directly on Windows
- **Decision:** the Spark job runs in a container built from the official `apache/spark:4.1.3-scala2.13-java21-python3-ubuntu` image (`infra/spark/Dockerfile`), started on demand from `infra/docker-compose.yml`. The Kafka connector JARs (`spark-sql-kafka-0-10_2.13` 4.1.3, its token provider, `kafka-clients` 3.9.1, `commons-pool2` 2.12.1, versions from the connector's Maven POM) are baked into the image and checked against their SHA-1 from Maven Central.
- **Why:** Spark on Windows cannot write files without Hadoop's `winutils.exe`/`hadoop.dll`, which are only distributed by third parties. The container also needs no Java install on the laptop (it has Java 21) and runs Spark the way a Linux server would.
- **Consequences:** Kafka got a second listener for containers (`kafka:29092`, not published to the laptop); the project folder is mounted into the container, so output lands in `data/stream/` where DuckDB reads it. The container has Python 3.10 (the laptop has 3.12), so the job's code must stay compatible with 3.10. Spark tests run inside the container and are skipped on the laptop.
- **Trade-off:** writing through Docker into a Windows folder is slower than native disk access (see the 2026-11-17 throughput note in the progress log).
- **Rejected:** Spark directly on Windows (unofficial binaries, Java install); a Spark cluster (pointless on one laptop).

## 2026-11-17 Streaming job: restart without loss or duplicates; rejected rows kept
- **Decision:** `streaming/process_feeds.py` reads both topics and processes them in micro-batches with `foreachBatch`. Each batch writes into its own `batch=<id>` folder with dynamic partition overwrite. The checkpoint records each batch's Kafka offsets before it runs and its completion after.
- **Why (exactly-once output):** after a crash, Spark runs the unfinished batch again with the same offsets and the same batch id, and the overwrite replaces anything half-written instead of adding to it. Tested: killing the job in the middle of batch 5 and restarting gave output identical to the batch decoder of Session 4 (counts, row-by-row and exact checksums).
- **Rejected:** Spark's built-in file sink. It is also exactly-once, but only for readers that use its `_spark_metadata` log; DuckDB and dbt read the Parquet files directly and would see leftover files of an interrupted batch as duplicates.
- **Parsing:** every JSON field is read as text and converted with `try_cast`, because Spark 4's ANSI mode stops the whole job on one bad value with a plain cast. A value that does not convert becomes a reason for rejection, not a crash. Timestamps are converted from Unix seconds in UTC (`spark.sql.session.timeZone=UTC`), and `date` is the UTC date of `fetched_at`.
- **Rejected rows:** rows that fail a check (invalid JSON, missing city or fetched_at, a value that does not convert, missing or impossible coordinates) go to `data/stream/rejected/` with the reason and the original JSON, so the share of rejected data can be reported later. On Oct 27 no real row was rejected; the rules are proven by tests with deliberately broken input.
- **Trade-offs:** every batch makes new small folders; in a long live run these would need compacting later. `maxOffsetsPerTrigger` (300,000 messages) bounds the memory per batch.

## 2026-11-18 Duplicates and late data: 10-minute watermark on fetched_at
- **Decision:** before the per-batch checks, the job removes duplicates with `dropDuplicatesWithinWatermark`. A duplicate = same topic, city, `entity_id` and `feed_timestamp` as a message already seen (the feed was fetched again without having changed, or a message was sent twice). Event time = `fetched_at`; watermark = newest `fetched_at` seen minus 10 minutes (`--watermark`, configurable). Messages older than the watermark are dropped as too late, and every batch logs how many duplicates and too-late messages were dropped.
- **Why `fetched_at` as event time, not `feed_timestamp`** (changed from the first plan): a re-fetched, unchanged feed has the *same* `feed_timestamp` but a *new* `fetched_at`, so `feed_timestamp` belongs in the duplicate key, and `dropDuplicatesWithinWatermark` allows the event-time column to be outside the key. `fetched_at` is also always present (a missing one is already a rejection reason) and comes from our own collector's clock; `feed_timestamp` is optional in GTFS-Realtime and comes from each city's server.
- **Why `dropDuplicatesWithinWatermark`, not `dropDuplicates`:** `dropDuplicates` on a stream only forgets keys if the event-time column is part of the key, which is not the case here; without forgetting, the remembered keys would grow forever. Within-watermark forgets a key once the watermark has passed its time plus the delay.
- **Why 10 minutes (trade-off):** a longer watermark accepts later messages, but Spark must remember more keys (memory, larger checkpoint) and a message's final status is known later. A shorter one is lighter but drops more late data. In this pipeline messages arrive in fetch order (the replay sends them in that order; live, they are seconds old), so 10 minutes (20 fetch cycles) is far more than needed for normal delays, while the state stays small: about 3,800 messages per minute, so about 40,000 keys in live operation. Measured when catching up a full day: up to 1.5 million keys (the topic read ahead keeps its keys until the slower topic catches up), and the run finished within the container's 5 GB limit (memory use itself was not measured).
- **One watermark per topic, the lowest one counts** (found in testing): the first version had one watermark for both topics. In the full-day test (Oct 27 replayed at full speed) it dropped 606,280 trip-update messages (11.8 million stop rows) as "too late", although nothing in the data was late. Cause: when catching up a backlog, Spark reads Kafka by message count, not by time, and the two feeds have different message rates over the day (e.g. at night many trip predictions but few vehicles), so one topic's event time ran hours ahead of the other's and pushed the shared watermark past it. Now each topic has its own Kafka reader and watermark, and Spark uses the minimum (`spark.sql.streaming.multipleWatermarkPolicy=min`). A test reproduces the case (one topic an hour ahead) and fails with the policy `max`. Catching up is not rare here: every replay, and every restart after the laptop was off, is one.
- **Trade-off of `min`:** if one feed stops (e.g. a trip updates outage) its watermark stops, so the other topic's remembered keys grow and nothing is dropped as late until the feed returns. Preferred over `max`, which would silently drop the slower topic's data.
- **Protecting the watermark:** the watermark only moves forward, so one message with a wrong time far in the future would make every later message "too late". Messages whose `fetched_at` is more than 1 minute after their Kafka send time are impossible (a feed is sent after it is fetched), so they skip deduplication and are rejected with the reason "fetched_at after kafka_timestamp". Messages that cannot be placed in event time at all (not JSON, no city, entity_id or fetched_at) also skip deduplication and reach the rejected table as before. (Changed on 2026-12-14: they now pass through deduplication without an event time.)
- **Consequences:** deduplication state is stored in the checkpoint, so a changed query needs a new checkpoint folder (Spark refuses to resume a stateful query from an incompatible checkpoint). Too-late messages are counted in the log, not stored; if they ever appear in real data, storing them can be added.
- **Rejected:** deduplicating later in dbt only (duplicates would be stored and counted in every intermediate table); no watermark (state grows forever).
- **Correction (2026-12-12):** catching up three days (1-3 Nov) ran out of memory at 2.4 million keys (3 GB Java heap). The state does not fit for multi-day catch-ups; fixed on 2026-12-14 (below).

## 2026-11-30 Collector monitoring outside the server
- **Decision:** a Lambda function (`monitoring/collector_check.py`), run by EventBridge every 5 minutes, lists the newest archive files and sends the number of unhealthy feeds to CloudWatch. An alarm (2 checks in a row) emails through SNS on failure and on recovery.
- **Why outside the server:** it also notices a dead server or failing S3 writes, which the collector could not report itself. If the check stops running, the missing metric also raises the alarm.
- **Why not email from the Lambda:** it would send one email every 5 minutes during an outage; the alarm sends one per state change.
- **Thresholds, from the archive (26 Oct - 30 Nov, about 100,700 files per feed):** stopped = newest file older than 5 min (largest gap seen: 66 s); empty = under 100 bytes gzipped (one real case of 20 bytes; smallest valid file 371 bytes, 5 vehicles at about 3 a.m.); frozen = 10 identical files (no two consecutive files were ever identical).
- **Limitations:** a feed that keeps a fresh header timestamp but stops updating its vehicles is not detected. After a change in `cities.yaml` the package must be rebuilt and redeployed.
- **Packaging:** Lambda has no YAML library, so the enabled feeds are packaged as JSON. The code goes to a separate bucket, so nothing but raw data is in the archive bucket. The Lambda can list the archive but not read or change it.
- **Server alarms:** hardware check = email only (AWS already recovers the instance by itself); operating system check = reboot and email.
- **Why CloudFormation:** the setup is reviewable, repeatable and removable. Trade-off: one more tool to learn.
- **Rejected:** a heartbeat metric sent by the collector (needs a change on the server and does not look at the files themselves).

## 2026-12-08 Timetable archive in S3, checked every hour
- **Decision:** a second Lambda (`collector/static_archive.py`), run every hour, saves each enabled city's static GTFS zip unchanged to `raw/city=<city>/feed=static_gtfs/date=<UTC date>/<UTC time>.zip` when it has changed. Same bucket and layout as the realtime archive (design rule 5).
- **Why:** MBTA publishes a new timetable every 2-6 days (11 versions between 23 Oct and 7 Dec), and only the version loaded on 2 Nov was kept. Each delay must be compared with the timetable valid on that day.
- **Why hourly, not daily:** a version can be replaced within days, and a daily check could miss one. A conditional request (If-None-Match / If-Modified-Since, standard HTTP) makes an unchanged check cost one small response ("304 Not Modified") instead of a 37 MB download. A SHA-256 comparison also skips identical bytes served with new headers.
- **Failures:** no automatic retries (the next hour retries); an alarm emails after two failed hours in a row. One failing city does not stop the others.
- **Permissions:** the Lambda can add and read timetable files only, not the realtime archive.
- **Not covered:** a version replaced within the same hour. The days before this archive (26 Oct - 8 Dec) are filled once from MBTA's own archive of past versions (Session 9); that list is MBTA's own format, not standard GTFS, so it stays a documented one-off step, not pipeline code.
- **Next:** the loader reads the timetables from this archive instead of downloading them itself (Session 9).

## 2026-12-12 Delay calculation (Session 9)
- **Timetable back-fill:** MBTA's 14 archived versions covering 26 Oct - now were copied once, unchanged, to `raw/city=boston/feed=static_gtfs_backfill/<feed_start_date>.zip`, with MBTA's validity dates as metadata (`ingestion/backfill_static_gtfs.py`, run by hand; the list's URL is the optional `archive_list` in cities.yaml). Separate prefix so the hourly Lambda's "newest copy" logic is unaffected. The loader now reads only from S3 (design rule 5).
- **Which version for which day:** our own hourly copy counts from the first local day after it was fetched (the version live at the start of that day) until a newer copy; MBTA's copies use MBTA's dates. Own copies win, then the newest. Trade-off: MBTA's archive keeps the *last* version that covered a date, published days later, not necessarily the one live that day. Checked rather than assumed: on 27 Oct, 0 trips were missing from the chosen version.
- **Scheduled time:** GTFS times count from "noon minus 12 h" local time on the service date. Scheduled UTC = (12:00 local on the service date, in UTC) - 12 h + seconds. This handles times past 24:00 and both daylight-saving days (on 1 Nov 2026 the day's zero point is 01:00 local; counting from midnight would make every stop one hour off). Tests cover both DST days. The service date comes from the feed's `start_date` (present in 100% of rows).
- **"Actual" arrival = last prediction:** MBTA trip updates are predictions only (no delay field) and a stop leaves the feed once the vehicle has passed it, so the last prediction seen per (trip, service date, stop) is taken as the arrival (arrival time, else departure time). If that last prediction was made more than 120 s before the time it predicts, the stop left the feed for another reason (data ended, trip dropped) and gets no delay ("no observed arrival"). On 27 Oct only 0.5% of stops fell between 120 and 300 s, so the exact limit matters little.
- **Validation against vehicle positions:** for 243,394 stops on 27 Oct, the last prediction was within 60 s of the vehicle's first STOPPED_AT report at that stop in 94.8% of cases (median difference -8 s). Vehicle positions were rejected as the main source: sampled every 30 s, only the current stop, and not every mode reports STOPPED_AT.
- **Nothing dropped:** every stop row keeps a match_status (observed, no observed arrival, added trip, cancelled, skipped, stop/trip not in timetable, no timetable for date), for the completeness figures.
- **Not in this step:** the on-time window (1 min early to 5 min late) is applied in dbt (Session 11).
- **Where:** one SQL query (`transform/stop_delays.sql`) run by `transform/compute_delays.py` over DuckDB, so it can move into dbt almost unchanged. Rejected: computing delays inside the Spark stream (the "last prediction" is only known after the stop has left the feed, and every timetable change would need a re-run anyway).
- **Pitfall:** DuckDB shows TIMESTAMPTZ values in the laptop's time zone (Riga); the delay code sets `TimeZone = 'UTC'`.
- **One UTC day is not one service day:** a Boston service day spans two UTC dates, so a complete service day needs the following UTC date too.
- **Open:** a full day takes ~36 min through Spark, so the whole period (~47 days) would take ~28 h. To decide before Session 18 (overnight runs or the batch decoder).

## 2026-12-14 Streaming job: deduplication state in RocksDB, each message read once (Session 10)
- **Problem:** Spark's default state store keeps every remembered key in the Java heap (and keeps more than one version of it). When catching up several days, vehicle positions run ahead of trip updates in event time, and with the "min" watermark their keys are kept until trip updates catch up: 2.4 million keys exhausted the 3 GB heap.
- **Decision:** RocksDB state store (built into Spark): keys on the local disk, native memory capped at 512 MB, only the changes written to the checkpoint per batch (changelog checkpointing). Any backlog now fits; the trade-off is somewhat slower state access and a new checkpoint format (an old checkpoint cannot be resumed).
- **Rejected:** more heap (only moves the limit); reading fewer vehicle messages per batch so both topics move together in time (fixes the cause, but the ratio between the feeds changes over the day, so it is never exact). Can be added later if speed matters.
- **Each message read once:** the earlier version had two branches over the same Kafka stream (placeable messages through deduplication, unplaceable ones around it), so Spark read every message twice. Now all messages go through deduplication: unplaceable ones get no event time (Spark neither uses it for the watermark nor drops it as late) and a key of their own Kafka position (partition/offset), so each passes exactly once and still reaches the rejected table. A test checks the number of rows read and that broken JSON arriving after the watermark has moved is still rejected.
- **Result:** 1-3 Nov replayed, Spark killed during batch 6 and resumed from the checkpoint: output identical to the batch decoder (same row counts and the same checksum over all columns of every row), peak 2.69 million keys, no memory error.

## 2026-12-14 Topic creation waits until the broker serves the topic
- **Problem:** in KRaft mode Kafka confirms a new topic when the controller has recorded it; the broker starts serving it slightly later (several seconds when the laptop is busy). A second `create_topics` run in that gap failed with "already exists", and a producer started at once could not find the topic.
- **Decision:** `ensure_topics` waits (up to its timeout) until the broker lists the new topics with their partitions, and treats "already exists" as an existing topic whose settings are applied.
- **Trade-off:** creating topics takes a fraction of a second longer; in return, a script can use a topic straight after creating it.

## 2026-12-16 dbt models and punctuality (Session 11)
- **Where dbt starts:** at the `stop_delays` table, not the raw Parquet. The delay calculation stays in `transform/` (Python + one SQL query) because it needs run parameters (date range, input folders, the 120 s limit) and already has tested handling of past-midnight trips, DST days and timetable versions. Trade-off: the dbt lineage graph starts at `stop_delays`; the pipeline has two layers, calculation (transform/) and modelling (dbt). Rejected: rewriting the calculation in dbt (about 2 h, and every check of Session 9 would have to be repeated).
- **Layers:** staging views (one per source table: `stg_stop_delays`, `stg_routes`, `stg_stops`, `stg_cities`), one intermediate table (`int_stop_events`: observed arrivals with route, mode, stop name, local hour, punctuality class) and three mart tables (per route and day, per stop, per route/weekday/hour). Intermediate and marts are tables so the dashboard reads them quickly; staging stays views (no copies).
- **On time:** from 1 min early to 5 min late, inclusive (`-60 <= delay <= 300` s); early and late outside it. Configurable as dbt vars. Early counts as not on time because a bus leaving early is missed by passengers who arrive on time. Sources to check and cite for this window (not yet verified): the Transit Capacity and Quality of Service Manual (TCRP Report 165) and MBTA's own Service Delivery Policy, which uses its own windows per mode.
- **Local time without city names:** `transform/compute_delays.py` writes a `cities(city, timezone)` table from config/cities.yaml; dbt converts the UTC scheduled time to a local hour only for grouping. The weekday comes from the service date (a 00:30 trip of Friday's service counts as Friday). Stored times stay UTC.
- **Mode** from the standard GTFS `route_type` (0 light rail, 1 subway, 2 rail, 3 bus, 4 ferry; anything else "other").
- **Morning rush:** weekdays, scheduled local time 07:00-09:59 (vars); routes with fewer than 200 observed stop events are left out of rankings.
- **Testing:** pytest runs `dbt build` as a separate process on a tiny database (dbt-duckdb keeps the file open until its process ends, so an in-process run blocks the test from reading the result).
- **Privacy:** dbt's anonymous usage statistics are switched off in `dbt_project.yml`.

## 2026-12-16 Passenger impact metrics (Session 11b)
- **Why:** the on-time share counts every arrival the same and ignores how often a route runs. The supervisor asked for an own metric system: whether delays matter to passengers, and when. Three levels: (1) the operator's view, on-time share (Session 11); (2) what a passenger loses; (3) when it matters (periods, severity, impact per route).
- **Periods:** weekday AM peak 07-10, weekday PM peak 16-19, weekday off-peak, weekend (scheduled local hour; weekday from the service date). Vars.
- **Frequent vs infrequent:** frequent if the route's median planned gap between trips at a stop is at most 12 min (5+ per hour, the usual dividing line, e.g. TfL's). Passengers on frequent routes arrive at random and feel the wait; on infrequent routes they plan by the timetable and feel delays and missed trips.
- **Excess waiting time (frequent routes):** average wait with the real gaps minus average wait with the planned gaps, where average wait for random arrivals = sum(gap^2) / (2 * sum(gap)). Captures bunching and cancellations, which the average delay hides. Per route, direction, stop, service date and local hour; the mart weights windows by scheduled trips. An hour with a trip that was never observed is left out (the missing arrival would look like a long gap). First version used whole periods as windows: one unobserved trip removed ~10 h, leaving 11 subway off-peak windows; hourly windows give 1,709.
- **Lost minutes per arrival (infrequent routes; computed for all):** late = the delay; missed = the planned gap to the next trip; otherwise 0. Missed = left more than 1 min early, judged by the departure (else the arrival) and only where boarding is allowed (GTFS `pickup_type` <> 1). Found when checking: with arrivals only, ferries "lost" ~20 min per arrival, because they arrive early and wait, or arrive early at the last stop. Only 7% of early ferry arrivals and 28% of early subway arrivals also departed early (buses: 100%, light rail: 82%). `stop_delays` therefore now also holds the scheduled and predicted departure and `pickup_type` (all standard GTFS fields); `compute_delays.py` refuses to write into a table with an older layout. Recomputed 27 Oct and 1-2 Nov: identical rows and medians.
- **Buffer time:** 95th percentile minus median delay: how much earlier to leave to be on time 19 times out of 20 (unpredictability, which commuters feel more than a steady delay).
- **Severity bands:** missed (early); not noticed (up to 1 min late); noticed (1-5 min); disruptive (5-10 min); severe (over 10 min). Vars.
- **Impact score:** lost minutes summed over all arrivals per service day, by period. Busier routes weigh more because they have more arrivals; this stands in for ridership, which GTFS does not have. Analysis `highest_passenger_impact_peak` ranks routes by it in the weekday peaks.
- **Assumptions to state:** random passenger arrivals on frequent routes, timetable-based arrivals on infrequent ones; demand ~ number of scheduled trips; one passenger per arrival; the next trip after a missed one is assumed to run on time; trips that never appeared in the feed, and trips cancelled as a whole (no stops listed), are missing from the planned gaps (Session 18 completeness). Routes with one trip per stop and day have no gaps and no frequency class.
- **Sources to check and cite (not verified here):** TfL's Excess Waiting Time definition; TCQSM (TCRP Report 165) on headway- vs schedule-based reliability; FHWA Buffer Time Index; studies on how much longer waiting time is perceived than riding time.
- **First finding (3 days only):** the routes costing commuters most (70, 34E, 240, 28, 66: about 15,000-20,000 lost minutes per weekday in the peaks) are not the least punctual ones (451, 52, 38): 451 has the lowest on-time share but few trips. Blue Line, Mon 2 Nov: 26 cancelled trips around midday raised the average wait at its stops from 3.4 to about 9 min, visible in excess wait but not in the on-time share.

## 2026-12-16 dbt data tests and documentation (Session 12)
- **What is tested (69 tests):** keys are unique at the real grain of each table (e.g. city, service date, trip, start time, stop sequence); key columns are not empty; status, punctuality, severity, period and mode only take known values; every city exists in the `cities` table; every observed arrival has its scheduled stop and its route is in that day's timetable; delays exist exactly for observed rows; `int_stop_events` keeps every observed row; shares lie between 0 and 1 and add up to 1; lost minutes, buffer time and planned gaps are never negative.
- **No city names in tests:** the city is checked with a relationships test against `cities`, not `accepted_values: [boston]` (design rule 1).
- **Error vs warning:** a delay over 12 h fails the build (a wrong service date or timetable match, e.g. 24 h off); over 2 h only warns, because real disruptions reach that (32 arrivals in the 3 days, the long disruptions seen in Session 9).
- **No dbt packages:** the two tests dbt lacks (uniqueness of several columns together, a relationship over several columns) are small generic tests in `dbt/tests/generic/` instead of `dbt_utils`, which would need `dbt deps` (an internet download) and one more pinned version.
- **Found by the tests:** 13 rows in `stop_delays` without a stop. They are trips cancelled as a whole; GTFS-Realtime then lists no stops, so the stop columns are rightly empty and the not-empty test skips cancelled rows. Consequence for Session 11b: such trips are missing from the planned gaps, so excess wait on those days is slightly understated.
- **Tests of the tests:** a pytest plants a duplicate key, an unknown status, a 25 h delay and an unknown city, and checks that exactly the matching tests fail. It runs `dbt run` then `dbt test`, because `dbt build` skips everything after a failed test.
- **Documentation:** every model and column has a description in YAML next to the models; a script checked that every real column is described and no description names a column that does not exist. `dbt docs serve` shows them with the lineage graph.

## Early October 2026: Verified library versions
- **Decision:** pin the versions in CLAUDE.md (tested together on Python 3.12).
- **Why:** gtfs-realtime-bindings 3.0.0 requires protobuf 7+, but dbt requires protobuf below 7; 2.2.0 decodes identically. Dagster chosen over Airflow because Airflow's Docker setup needs at least 4 GB of memory before Kafka and Spark are added.
