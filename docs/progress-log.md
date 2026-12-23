# Progress log

Newest entries at the bottom. A few lines per session: what was done, what broke, what was decided, what's next.

## Early October 2026 (before 2026-10-12): Topic and feasibility
- Chose the topic: data pipeline for public transport punctuality analysis.
- Checked that every data source is free and reachable (MBTA feeds, Open-Meteo, data.gov.lv).
- Tested the core stack together in a clean environment: GTFS-Realtime decoding, Spark 4.1 streaming with watermarks, dbt + DuckDB, Great Expectations 1.x, Dagster.
- Found and fixed a protobuf version conflict (gtfs-realtime-bindings pinned to 2.2.0).

## 2026-10-12 to 2026-10-13: Riga data access
- Riga's static schedules and e-ticket data are open data (CC0) on data.gov.lv. Real-time feeds exist but are not published as open data.
- Emailed Rīgas satiksme (info@rigassatiksme.lv) on 2026-10-13 asking permission to collect the real-time feeds.
- Submitted the working title for the application (Latvian and English).

## 2026-10-18: Plan
- No reply from Rīgas satiksme yet. Decided to build city-agnostic, with Boston first.
- Decided to collect data in AWS (24/7) and process locally.
- Wrote the week-by-week plan (docs/plan.md) and CLAUDE.md.

## 2026-10-21: Supervisor and follow-up
- Emailed a potential supervisor.
- Sent a follow-up to Rīgas satiksme. They replied with an access application form (case 2026/187545): key-based access to GTFS static and real-time data, from one IP address.

## 2026-10-22: AWS setup
- Used the existing AWS account (Free plan, $120 credit, $0 used, ends 2027-03-19). A budget alert already exists.
- Launched EC2 instance `transit-collector` (t4g.micro, Ubuntu 24.04 Arm, Frankfurt), SSH allowed from my IP only.
- Allocated and attached Elastic IP 3.79.198.242.
- Problem: the form needs a fixed IP, and Lambda has none. Switched the collector design from Lambda to EC2.
- Signed the Rīgas satiksme form with eParaksts and sent it with the IP.
- Next: Session 1 (project setup) and Session 2 (collector on EC2), target 2026-10-25.

## 2026-10-26 (Session 1): Project setup
- Moved the project from the planning chat to Claude Code; old Lambda-era CLAUDE.md and plan archived outside the repo.
- Created the folder skeleton, config/cities.yaml (Boston enabled, Riga disabled), requirements.txt, .gitignore, .gitattributes, README.md.
- Python 3.12 virtual environment: all pinned packages installed, `pip check` reports no broken requirements. Pinned pyyaml 6.0.3, boto3 1.43.118, pytest 9.1.1.
- Added .gitattributes so files for the Linux server keep LF line endings when edited on Windows.
- Fixed the git commit email (was misspelled).
- Note: Java on the laptop is 8; Spark 4 needs 17 or 21 (install before Session 7).
- Next: Session 2, collector on EC2 (one day behind the 2026-10-25 target).

## 2026-10-26 (Session 2): Collector on EC2, data collection started
- Built collector/collector.py: every 30 s downloads all feeds of enabled cities in parallel, gzip-compresses them, saves to S3 under raw/city=/feed=/date=/<UTC timestamp>.pb.gz. One failing feed doesn't stop the others. Runs as systemd service `transit-collector` (restart on crash, start at boot). 4 pytest tests pass.
- Measured feed sizes: VehiclePositions ~86 KB, TripUpdates ~1 MB per fetch; gzip shrinks both ~2.7x. Decided to store gzip-compressed (download costs; see decisions.md).
- AWS: created bucket transit-pipeline-raw-161464500203 (private, encrypted) and write-only IAM role transit-collector-role, attached to the server. No access keys on the server. Steps in docs/aws-setup.md.
- Verified the SSH host key fingerprint against the server's boot log before first connecting.
- **Boston collection started 2026-10-26 19:37:50 UTC.** Reboot test passed: service came back by itself; only one 30 s round lost during the reboot.
- Next: check files are still arriving tomorrow morning; Session 3 (collector health check, static GTFS into DuckDB).

## 2026-11-01: Collector check, Riga postponed
- S3 console: a date folder for every day from 10-26 to 11-01, new files every 30 s for both feeds. Collector is fine.
- Riga: university IT (asked by the supervisor) has not answered yet. Decision postponed to 2026-11-08 (see decisions.md).
- US daylight saving time ended on 2026-11-01 (01:00-02:00 Boston time happened twice). Archive is in UTC so nothing was lost; a test case for the delay calculation in Session 9.

## 2026-11-02 (Session 3): Health check, static timetable in DuckDB
- Health check, 6 full days (10-27 to 11-01): 2,880 files per feed per day (one every 30 s) except one missing file on 10-30 (trip updates) and one on 10-31 (vehicle positions): 2 failed fetches out of 34,560, never a whole round.
- Daily volume (gzip): weekdays ~63 MB vehicle positions + ~756 MB trip updates = ~0.82 GB/day; Saturday ~0.58 GB, Sunday ~0.46 GB (less service). The small Sunday files were normal. About 22 GB/month.
- Cost estimate: S3 write requests ~172,800/month ≈ $0.93/month; storage grows ~22 GB/month ≈ $0.54 more per month each month (≈ $2.4/month by March with ~100 GB). Download limit: 100 GB/month free; a full backup in January (~55 GB) fits, but by March 19 the archive is ~100 GB, so download in parts across months.
- Decoded one file (2026-10-27 12:00 UTC, vehicle positions): valid GTFS-Realtime 2.0, 812 vehicles, all with a trip_id, feed timestamp 2 s before our fetch.
- Built ingestion/load_static_gtfs.py: downloads each enabled city's GTFS zip (keeps it under data/static/), loads standard GTFS files into DuckDB (data/transit.duckdb) with city and feed_version, keeps all versions. Riga's CKAN lookup is written (newest ZIP of 72 monthly resources) but Riga stays disabled. ingestion/config.py reads cities.yaml for the laptop side. 10 new tests, 14 pass in total.
- Problem: DuckDB guessed "no quoting" for MBTA trips.txt and failed at row 38,639. Fixed by setting the CSV format explicitly (decisions.md).
- MBTA feed version "Fall 2026, 2026-10-30T17:51:33+00:00, version D": 10,275 stops, 400 routes, 114,326 trips, 2,891,137 stop times. Loads in ~5 s.
- Done-when: on Tuesday 2026-11-03 the Red Line runs 474 trips (237 each direction), using calendar + calendar_dates.
- Usefulness check (one vehicle-positions and two trip-updates files against the timetable):
  - Vehicle positions (2026-11-02 11:00 local): 556 vehicles, all route_ids and stop_ids exist in the timetable, 95% of trip_ids (the rest are probably extra or added trips). Positions are ~9 s old. Coordinates span the whole MBTA region (commuter rail reaches Rhode Island and Worcester).
  - Trip updates: ~25,000 stop-time predictions per file, 99% of trip_ids and 100% of stop_ids found. 99%+ of predictions match a scheduled stop time on trip_id + stop_sequence.
  - Hand-computed delays look realistic (median +9 s, 90% between about -6 and +7 min; Orange Line examples within a minute of schedule). The timezone handling is right: an off-by-one-hour mistake would show up as delays around +-3600 s.
  - MBTA does not send the optional `delay` field (0%), only predicted times. Our own delay calculation is therefore required; the Session 9 "compare with the feed's delay" step is not possible for MBTA.
  - The Oct 27 file matches the Oct 30 timetable at 99.5%, so the timetable-version question looks minor for these days. Still to check over the whole period in Session 9.
  - Trip updates are *predictions* for upcoming stops, not observed arrivals. Session 9 must define the "actual" arrival (e.g. the last prediction before the vehicle passed the stop).
  - 33 of 24,127 predictions on 2026-11-02 were more than 1 hour off schedule. To investigate in Session 9 (real long delays or wrong matches).
- Next: Session 4, decode the archive into Parquet.

## 2026-11-02 (Session 4): Archive decoded into Parquet
- Built ingestion/decode_archive.py: downloads a day range from S3 into data/raw/ (16 threads, skips files already on disk), decodes with gtfs-realtime-bindings 2.2.0, writes vehicle_positions and trip_update_stop_times Parquet per city and UTC date, reports empty / duplicate / failed files. 5 new tests (19 in total). Pinned pyarrow 25.0.1.
- Tue 2026-10-27: 2 x 2,880 files, 0 empty, 0 duplicate, 0 failed. Vehicle positions 1,474,584 rows (24.5 MB); trip updates 69,037,798 rows (427 MB). Download 3 min, decode 7 min on the laptop.
- Sun 2026-11-01 (DST day): 2 x 2,880 files, all clean. 850,029 + 39,511,967 rows (15 + 234 MB). 6.5 min in total.
- Done-when: active vehicles per hour on Oct 27 (local time): ~30 at 03:00, 857 at 07:00 (morning peak), ~650 midday, 906 at 17:00 (evening peak). Sunday: at most ~510.
- DST seen in the data: on Nov 1 the local hour 01:00 contains 240 files instead of 120, because that hour happened twice. Grouping by local time merged two real hours; the UTC data is correct. Group by UTC in the pipeline and convert only for display (design rule 3).
- Oct 27 trip updates: 17,249 trips, 507 cancelled, 719 added (not in the timetable), 2.4 million skipped-stop rows. MBTA never fills the delay fields (confirms the Session 3 check) but does fill arrival_uncertainty.
- Next: Session 5, Kafka in Docker (install Docker and Java 17/21 first).

## 2026-11-03: Supervisor call
- Presented the project, progress (Sessions 1-4), the AWS setup and the data checks.
- Recommendations: choose analysis methods and metrics carefully, and consider defining own metrics to evaluate both how well the system works and how punctual public transport is.
- Riga: realtime access probably won't happen. Boston alone is fine; the qualification work can explain how the system would be adapted for Riga's data (see decisions.md, 2026-11-09).
- From now on: a short written progress report to the supervisor every 2 weeks. Next one: 16-22 November.
- Session 5 (planned for 4-5 Nov) was postponed; Sessions 5 and 6 moved to 2026-11-09.

## 2026-11-09 (Session 5): Kafka in Docker
- Riga decision made: Boston only, Riga as an adaptation case (decisions.md).
- Docker Desktop installed (engine 29.8.0). Java is still 8: install 17 or 21 before Session 7.
- infra/docker-compose.yml: one Kafka 4.3.2 broker in KRaft mode, port 9092 on 127.0.0.1 only, data in a Docker volume, 1 GB heap. Starts with one command and is healthy in about 20 s.
- infra/create_topics.py: vehicle_positions and trip_updates, 3 partitions, 24 h retention, ~5 GB cap per topic. Safe to run again (second run only re-applies settings).
- tests/test_kafka.py: 3 tests against the real broker (topic settings, running twice, message round trip), each on its own temporary topic; skipped automatically when Kafka is not running. 22 tests in total.
- Problem: the first test run skipped all Kafka tests although Kafka was running. Cause: on Windows "localhost" is tried as IPv6 first, which costs ~2 s per connection, and the check gave up after 3 s. Fixed by using 127.0.0.1 everywhere (also made the Kafka tests 2x faster).
- Done-when: Kafka starts with `docker compose -f infra/docker-compose.yml up -d`, a test message is sent and read back, topics survive a container restart.

## 2026-11-09 (Session 6): Replay producer
- Built ingestion/replay_producer.py: replays archived files (local cache, missing days downloaded from S3) in fetch-time order across both feeds, one JSON message per entity, keyed by city + vehicle or trip ID, paced by --speed; --live streams the real feeds. Original times inside the message, Kafka timestamp = send time (see decisions.md).
- Moved the hand-built test feeds into tests/feed_builders.py (shared by the decoder and replay tests). 7 new tests: message content and keys, cancelled trip, timeline order, pacing with a fake clock, and a replay into temporary Kafka topics. 29 tests in total.
- Smoke test: 400 real files at full speed: 15.6 files/s, about 233x real time, 0 errors.
- Done-when: Tue 2026-10-27 replayed at speed 60 in exactly 24.0 min (at most 0.4 s behind schedule, 0 delivery errors). Kafka holds 1,474,584 vehicle_positions and 3,950,218 trip_updates messages, exactly the entity counts of the Session 4 Parquet tables (two independent paths over the same archive agree). Partitions are evenly filled. On disk: ~100 MB vehicle positions, ~950 MB trip updates (zstd). Kafka used ~680 MB of its 1.5 GB memory limit.
- Note: Kafka deletes these messages after 24 h (by design). Session 7 replays again as needed.
- Next: install Java 17 or 21, then Session 7 (Spark consumer). Supervisor report due 16-22 Nov.

## 2026-11-16: Schedule
- No sessions in the week of 9-15 Nov. Plan: Sessions 7 and 8 on 17 Nov, Session 9 later that week, Session 10 on ~23 Nov. The streaming milestone moves from 22 Nov to about 24 Nov; the optional weather session (16) is dropped to absorb the delay.

## 2026-11-17 (Session 7): Spark streaming job
- Decision: Spark runs in Docker (official Spark 4.1.3 image with Java 21), not on Windows; rejected rows are kept in their own table (decisions.md).
- Built infra/spark/Dockerfile (Kafka connector JARs pinned and checksum-checked), a `spark` service in docker-compose.yml (started on demand), a second Kafka listener for containers (kafka:29092), and streaming/process_feeds.py (Kafka -> parse with explicit schema -> try_cast -> one row per stop -> checks -> Parquet per city / UTC date / batch, rejected rows separately, checkpointed).
- tests/test_process_feeds.py: 5 tests run inside the Spark container (typing and UTC, bad rows rejected with the right reason, one row per stop including a cancelled trip, one bad stop rejects only that stop, re-running a batch replaces it). On the laptop they are skipped. 34 tests in total.
- Problems: the container's PYTHONPATH replaced the image's PySpark path (fixed by listing both); broken JSON produced a long list of reasons (now one reason, "invalid JSON").
- Done-when (restart test): replayed Oct 27 into empty topics at full speed (6.4 min, 5,424,802 messages). Started the Spark job, killed the container while batch 5 was running (5 batches finished), restarted it. Result: 19 batches, 1,474,584 vehicle rows and 69,037,798 stop rows, exactly the Session 4 numbers; 0 duplicates; vehicle positions identical row by row; trip update checksums identical (exact integer sums). 0 real rows rejected. A second run with nothing new exits cleanly and writes nothing.
- Throughput: about 2.3 min per batch of 300,000 messages (~2,200 messages/s, ~30,000 stop rows/s); a full day takes about 45 min, ~30x real time. Likely bottleneck: writing Parquet through Docker into a Windows folder. To measure properly in Session 17.
- Note: PowerShell 5.1 reports a program's stderr lines (Spark's log warnings) as errors and exit code 255; Spark's real exit code was 0.

## 2026-11-18 (Session 8): Duplicates and late data
- Decision: 10-minute watermark (configurable, `--watermark`) on `fetched_at`; duplicate = same topic, city, entity_id and feed_timestamp; `dropDuplicatesWithinWatermark` (decisions.md). Changed from the first plan (watermark on feed_timestamp), because a re-fetched unchanged feed keeps its feed_timestamp, so that belongs in the key.
- Built in streaming/process_feeds.py: deduplication before the per-batch checks, one Kafka reader and watermark per topic, a new rejection reason "fetched_at after kafka_timestamp" (an impossible time that would push the watermark forward), and a log line per batch with duplicates dropped, too-late messages dropped, keys remembered and the watermark.
- Tests: 4 new Spark tests (9 in the container): duplicates within and across batches, a 5-minute-late message kept, a 15-minute-late one dropped, invalid and impossible-time messages rejected without moving the watermark, one topic read ahead not making the other late, and the log line. 29 laptop tests pass, 9 skipped (run in the container).
- Problem found by the full-day test: the first version (one watermark for both topics) dropped 606,280 trip-update messages (11.8 million stop rows) as too late, although nothing was late. When catching up, Spark reads both topics by message count, and the feeds have different rates over the day, so vehicle positions ran hours ahead in event time. Fixed with one watermark per topic and the minimum policy; the new test fails with the old behaviour.
- Done-when (full-day test after the fix): Oct 27 replayed at full speed (7.2 min), streaming job with --available-now: 14 batches in 35.8 min, 1,474,584 vehicle rows and 69,037,798 stop rows, exactly the Session 4 numbers; vehicle rows identical row by row, trip update exact integer checksums equal; 0 duplicates, 0 too-late, 0 rejected (this day has no duplicate files). Up to 1.5 million keys remembered while catching up.
- Test output folders data/stream_s8, data/stream_s8b and their checkpoints are local only (ignored by git) and can be deleted.
- Next: Session 9 (delay calculation). Supervisor report to send.
- Correction (2026-11-30): the kill-and-restart test was done with the Session 7 version only, not after deduplication state was added. Also, the job reads every Kafka message twice (two branches), and the log halves the count. Both to be handled in Session 10.

## 2026-11-30: Collector monitoring (extra session)
- Schedule: no sessions 19-29 Nov. Nothing is skipped, weather included: 12 sessions until 20 Dec, 4 a week.
- Archive scan: both feeds complete since 26 Oct apart from a few missed rounds (largest gap 66 s), no repeated files, one empty file (trip updates, 30 Oct 06:17 UTC). Tiny files at night are normal.
- Built monitoring/collector_check.py (stopped / empty / frozen), monitoring/build_package.py and infra/monitoring.yaml (Lambda, EventBridge, CloudWatch alarms, SNS). 15 new tests.
- Checked: laptop tests pass (Kafka and Spark tests skipped, code unchanged); on the real archive the check reports healthy now and "stopped" for a time one hour ahead.
- Deployed (stack transit-monitoring, 19:01 UTC). The first three scheduled checks ran 5 minutes apart and found 0 problems (95 MB memory, about 0.4 s each); all three alarms are OK and the email subscription is confirmed.
- Right after the deployment the feed alarm fired by itself (no metric yet = failure) and went back to OK after the first check; CloudWatch sent both notifications to SNS. So the alarm and its missing-data rule work; a real feed failure was only tested with a fake S3.
- Not done: no live failure test (student's decision).
- Next: daily timetable archive (Lambda). Supervisor report due by 6 Dec.

## 2026-12-08: Timetable archive (extra session)
- No sessions 1-7 Dec. Plan to 20 Dec: one session a day, two on 12 and 13 Dec, buffer 17-20 Dec; nothing skipped.
- Found: MBTA publishes a new timetable every 2-6 days; the current one is "Winter 2027" (7 Dec). MBTA's own archive of past versions covers every day since 26 Oct.
- Built collector/static_archive.py (hourly, conditional download, saved only when changed) and added it to infra/monitoring.yaml with an alarm. monitoring/build_package.py became infra/build_lambda.py (one package for both Lambdas, config as cities.json). 6 new tests; 46 laptop tests pass.
- Checked against the real MBTA server without saving: the full download is 36.9 MB, and a repeated request returns 304 Not Modified.
- Deployed: the first run saved "Winter 2027" (36.9 MB, 1.6 s, 149 MB memory; same SHA-256 as the laptop download), the second returned "not modified" and saved nothing. All four alarms OK; the monitoring check keeps working with the new package.
- Next: Session 9 (delay calculation), starting with filling the timetable gap from MBTA's archive. Supervisor report overdue (was due by 6 Dec).

## 2026-12-12 (Session 9): Delay calculation
- Schedule: no sessions 9-11 Dec. Remaining: Sessions 10-18 in 13-19 Dec, two a day on 13 and 14 Dec, 20 Dec buffer and code freeze.
- Timetables: ingestion/backfill_static_gtfs.py copied MBTA's 14 archived versions (26 Oct - now) to S3 unchanged (`feed=static_gtfs_backfill/`, run once by the student). ingestion/load_static_gtfs.py now loads every S3 copy (own hourly copies + back-fill) and records which service dates each copy is for (gtfs_version_validity); the old download code is gone. 15 distinct versions loaded. The hourly Lambda had already caught two new versions (10 and 11 Dec).
- Built transform/stop_delays.sql + transform/compute_delays.py: last prediction per (trip, service date, stop) = actual arrival; scheduled time from "noon minus 12 h" local time; every row kept with a match_status (decisions.md).
- Tests: 7 delay tests (last prediction, 25:10, fall-back and spring-forward days, stop left the feed early, unmatched rows, version choice and re-run) and 2 new loader tests. 58 laptop tests pass.
- Results (input: batch-decoded Parquet of 1-3 Nov; 27 Oct from the Session 8 stream output):
  - Timetable match: 0 trips missing on 27 Oct, 14 and 41 (0.01%) on 1 and 2 Nov.
  - Observed arrivals: 94.4% of stop rows on Mon 2 Nov, 90.6% on Sun 1 Nov; "no observed arrival" ~1% on complete days (6.3% on 27 Oct, whose data ends at 20:00 local).
  - Median delay: +146 s (27 Oct), +119 s (1 Nov), +110 s (2 Nov). On 27 Oct by mode: bus +159 s, subway +120 s, rail +83 s, light rail +12 s.
  - Validation: the last prediction is within 60 s of the vehicle's first STOPPED_AT report in 94.8% (27 Oct, 243,394 stops) and 94.2% (1 Nov) of cases, median difference -8 s.
  - DST (1 Nov): no jump in the median delay at 06:00 UTC; 10 stops 55-65 min off (16 on the normal Monday).
  - Hand check: 5 random stops read straight from stop_times.txt in the zip, all scheduled times exact.
  - Outliers (the Session 3 question): 70 stops over 1 h on 27 Oct, each consistent along a whole trip (e.g. a Green-E trip ~2 h late at all 9 stops): real disruptions, not wrong matches (those would be exactly 1 h or 24 h off).
  - Done-when, 10 most delayed routes on Mon 2 Nov (mean delay, at least 200 observed stops; 180 routes in total): all buses. 451 (+15.7 min), 37 (+9.1), 36 (+7.7), 76 (+7.3), 436 (+7.0), 17 (+7.0), 435 (+6.6), 114 (+6.6), 31 (+6.0), 428 (+5.9).
- Problems:
  - Docker Desktop did not start after the laptop was shut down: a leftover `.stale` socket file from 17 Nov blocked a rename in `%LOCALAPPDATA%\Docker\run`. Fixed by deleting the `.stale` files (not "Reset to factory defaults", which deletes all volumes).
  - Spark, 3-day replay (1-3 Nov): the resume after a shutdown worked (batch 0 kept, batches 1-10 processed, 0 duplicates, 0 too late), but batch 11 failed with Java OutOfMemoryError at 2.4 million remembered keys. Cause: vehicle positions are read about 2.5 times faster in event time than trip updates, and with the min watermark policy their keys are kept until trip updates catch up. Over one day this peaked at 1.5 million keys; over three days it does not fit in 3 GB. Fix to be decided (Session 10).
- Next: fix the Spark memory problem and redo the multi-day restart test (Session 10). Supervisor report.

## 2026-12-14 (Session 10): Spark memory fix, restart test, README
- Spark keeps its deduplication keys in RocksDB (on disk, native memory capped at 512 MB) instead of the Java heap. Each Kafka message is now read once: messages that can't be placed in time pass through deduplication with no event time and a key of their own Kafka position (decisions.md).
- Restart test, 1-3 Nov (13.2 million messages): replay 18 min; Spark killed on purpose during batch 6 and resumed from the checkpoint (33 batches, about 1.5 h in total). 0 duplicates, 0 too late, 0 rejected. Peak 2.69 million keys (the old version ran out of memory at 2.4 million).
- Output identical to the batch decoder: 3,707,324 vehicle rows and 172,713,921 stop rows, same checksum over all shared columns of every row.
- Found by the full test run: creating a topic and using it straight away could fail (the broker serves a new topic a moment after Kafka confirms it; seconds when the laptop is busy). infra/create_topics.py now waits until the topic is served. Kafka tests passed 20 times in a row under load.
- Tests: 3 new back-fill script tests; Spark test checks each message is read once. 61 laptop tests pass (9 Spark tests skipped there, all 9 pass in the container).
- README rewritten with the commands for every part. Shorter comments in the Spark job.
- Problem: Docker Desktop crashed at start again (leftover `.stale` socket file) and recovered by restarting itself.
- Next: Session 11, dbt models and punctuality metrics (on-time window configurable, default 1 min early to 5 min late).

## 2026-12-16 (Session 11): dbt models and punctuality
- Schedule: Sessions 11-13 today (14 if time allows), 14-16 Thu, 17-18 Fri, Sat buffer, Sun 20 Dec code freeze.
- dbt project in dbt/ (dbt-duckdb, reads stop_delays in data/transit.duckdb): 4 staging views, int_stop_events, marts per route and day, per stop, per route/weekday/local hour; analysis least_punctual_morning_rush. `dbt build` takes about 10 s for 3 days.
- On time = 1 min early to 5 min late (dbt vars). City timezones come from a new `cities` table written by compute_delays.py.
- Checks: all 1,021,858 observed rows carried through, each with route and stop name; medians per day identical to Session 9 (+146, +119, +110 s); the same top-10 routes by mean delay on 2 Nov; local hour checked by hand (EDT and EST days); window edges -61/-60/300/301 s classified correctly.
- First results (27 Oct, 1-2 Nov): on time about 56-61% for buses, 68-77% subway, 71-76% rail, 48-54% light rail (35-45% of light rail stops early). Least punctual in the weekday morning rush (2 weekdays only): buses 451, 52, 38, 36, 435, 31, then Green Line E (mostly early).
- Tests: 2 dbt tests (window edges, local hour, configurable window). 59 laptop tests pass (Kafka not running, so its 4 tests were skipped).
- Next: Session 12, dbt tests and docs.

## 2026-12-16 (Session 11b, added): Passenger impact metrics
- Own metric system on top of the on-time share (supervisor's request): periods (weekday AM/PM peak, off-peak, weekend), excess waiting time for frequent routes, lost minutes per arrival (late = delay, missed = wait for the next trip), buffer time (p95 - median), severity bands, and lost minutes per weekday as an impact score. New dbt models int_scheduled_stops, int_wait_windows, mart_route_passenger_impact and analysis highest_passenger_impact_peak.
- Found while checking: early *arrivals* are not missed trips for subway, rail and ferries (they wait, or it is the last stop). stop_delays now keeps departure times and GTFS pickup_type; recomputed the 3 days with identical results. Ferry lost minutes fell from ~20 to 1-3 per arrival.
- Found while checking: whole-period windows threw away too much (11 subway off-peak windows); hourly windows give 1,709.
- Results (3 days): lost minutes per arrival in the weekday peaks: bus 6.7-7.8, light rail 4.1-4.6, rail 3.6-4.6, subway 2.9-3.4, ferry 1.1-1.4. Most costly routes for commuters: 70, 34E, 240, 28, 66 (not the least punctual ones). Blue Line disruption on 2 Nov (26 cancelled trips) shows in excess wait.
- Tests: 6 new dbt scenarios checked by hand (bunching: excess wait exactly 50 s; missed trip = 30 min; early arrival that departs on time is not missed; periods in local time; unobserved hour excluded; buffer time) and 1 new delay test (departure kept apart from arrival). 66 laptop tests pass (Kafka tests skipped, Docker off).
- Next: Session 12, dbt tests and docs (include a uniqueness test on the stop_delays key).

## 2026-12-16 (Session 12): dbt tests and documentation
- 69 data tests run with every `dbt build`: unique keys, not-empty keys, accepted values, city in `cities`, arrivals linked to their scheduled stop and the day's timetable, delays only for observed rows, row counts kept, shares in 0-1 adding up to 1, no negative minutes, delays over 12 h fail, over 2 h warn. Two small own generic tests instead of the dbt_utils package.
- On the real data: all pass; the warning reports 32 arrivals over 2 h late (real disruptions).
- Found: 13 trips cancelled as a whole have no stop (valid GTFS-Realtime); the test now allows that, and the missing planned gaps are noted for Session 11b.
- New pytest plants four faults (duplicate key, unknown status, 25 h delay, unknown city); each is caught by the matching test. 67 laptop tests pass (Kafka tests skipped, Docker off).
- Every model and column described; checked by script against the real columns. Docs site with lineage graph: `dbt docs serve` (screenshot for the write-up: student).
- Next: Session 13, data quality layer (Great Expectations).

## 2026-12-16 (Session 13): Data quality layer
- quality/checks.py + quality/run_quality.py: five checks per city and day (archive gaps from the S3 listing, feed age, impossible speeds, positions outside the stops' area, trips not in the timetable), computed in DuckDB and validated with Great Expectations 1.x. Thresholds in config/quality.yaml. Results appended to `quality_results`; Markdown report in data/quality/.
- Tests: clean data passes; five injected faults each fail exactly their own check. 76 laptop tests pass (Kafka tests skipped, Docker off).
- Fixed while checking: days were taken from each vehicle report's own time, which created extra "days" from reports sent before midnight; now the UTC fetch day.
- Results: S3 archive complete on every full day 27 Oct - 15 Dec (288,002 files, no gap over 90 s); only 26 Oct fails (collection started 19:36 UTC). 27 Oct and 1-3 Nov: all checks pass (feeds at most 4 s old, 0.03-0.04% impossible moves, unknown trips at most 0.05%).
- Next: Session 14, Dagster.

## 2026-12-19: Full data on EC2 (extra session)
- Built infra/processor/ (setup.sh, run_all.sh), infra/aws/processor-s3-policy.json and transform/export_results.py (small results database for the dashboard; 9.7 MB for 4 days). 1 new test.
- Temporary server transit-processor (m7i-flex.large, the largest Free plan type; 100 GB) with a role that can read raw/ and write only processed/. Code copied with git archive (private repository, no token on the server).
- Checked: 27 Oct on the server gives exactly the laptop's results (1,474,584 + 69,037,798 rows, 389,942 stop_delays rows, median +146 s). About 7.5 min per day (download 37 s instead of 3 min).
- Full run started: UTC days 26 Oct - 19 Dec, delays for service dates 27 Oct - 18 Dec, then dbt, quality checks and upload to processed/. Results still to check (Session 18).

## 2026-12-19 (Session 14): Dagster
- orchestration/definitions.py: assets for the timetable tables, decoded UTC days, stop delays per service date (depends on the decoded days before, on and after it), every dbt model (dagster-dbt) and the quality results with 6 asset checks. Schedules: timetables 00:00 UTC, decoding 01:00 UTC, the rest follows when its inputs exist. One run at a time. dagster-webserver 1.13.24 added (the UI).
- Alert: a run-failure sensor publishes to the monitoring stack's SNS topic (email); topic read from the stack, no ARN or password in code.
- Changed from plan.md: decoding daily, not hourly; Dagster in the laptop environment, not Docker (decisions.md).
- Done-when: one command ran every step for 2 Nov (decode 6 min, delays 45 s, quality 14 s, dbt 36 s); results identical (454,520 stop_delays rows, median +110 s; 1,021,858 events); all quality checks passed. Alert test: a run with a deliberately strict speed limit failed only the impossible_speed check; the sensor sent the email and it arrived.
- Found: a terminal `asset materialize` run is not seen by the failure sensor (only runs launched by Dagster); documented.
- Tests: 4 new (dependencies, service date needs D-1..D+1, quality check results, alert message with a fake SNS).
- Next: Session 15, dashboard.

## 2026-12-19 (Session 15): Dashboard
- dashboard/ (Streamlit): vehicle map at any moment (decoded archive or streaming output), punctuality ranking and weekday/hour heatmap, passenger impact page with plain-language explanations, data quality page with collection gaps. City selector from the `cities` table, all times local.
- Map delay = predicted arrival at the next stop minus the timetable; bands from the dbt vars. Colours checked with a colour-vision-deficiency validator.
- Checked in the browser: all four pages. Route 451 on 2 Nov 19.8% on time over 450 stop events (same as from stop_delays); 784 vehicles on the map at 08:15 on 2 Nov, exactly the vehicles that reported then.
- Fixed while checking: the collection-gaps chart stacked both feeds (now one row per feed); the Session 14 alert-test results (deliberately strict limit) were deleted from the local quality_results so they do not show as real failures.
- Tests: 7 new (next-stop delay and the 2-minute rule, band limits, local time, each page with Streamlit's AppTest).
- Playable map (student's request): the whole local day prepared in one query (about 15 s, cached) and played in the browser: slider 00:00-23:59, play/pause, one-minute steps, speed 1-30 min/s, live counts per delay band. Frames equal the single-moment query at 5 sample minutes. Background: OpenStreetMap tiles (Carto's tiles now need a key or did not load in the component).
- Next: download results.duckdb when the EC2 run finishes; Session 16, weather.

## 2026-12-23 (Session 16): Weather, and the full run repaired
- Full EC2 run: all 55 UTC days and 53 service dates finished on 19 Dec, then dbt was killed for lack of memory while building int_stop_events, before the upload. Fix: DuckDB limited to 4 GB and dbt to 2 threads on the server (decisions.md). Checked on the laptop with 20 million rows over 54 dates and a 2.5 GB limit: dbt build finished in 5 min, no errors.
- Weather: ingestion/load_weather.py (Open-Meteo, hourly), stg_weather, mart_weather_delay, a dashboard page, a Dagster asset, a step in run_all.sh.
- Fixed: the Passenger impact page found no periods in the real data (wrong names on the page and in its test).
- The laptop's service dates are all dry, so the weather finding needs the full data.
- Next: resume the EC2 run with 19-22 Dec; Session 17, performance.
- The resumed run decoded up to 23 Dec, computed 57 service dates and built int_stop_events within the memory limit, then a dbt test stopped it: 181 delays over 12 h, caused by faults in the live feed. Fix: status `implausible time` for arrivals more than 6 h off (302 of 21.4 million; decisions.md). Only the 10 affected service dates need recomputing.

## 2026-12-23 (Session 17): Performance
- evaluation/run_performance.py and analyse_performance.py: seven runs (1x with 30 s and 10 s batches, 10x, 60x, maximum; two repeated on the container's own disk). Tables and charts in evaluation/results/. The replay producer accepts a time window (--from/--to); the Spark job can save each batch's metrics.
- Results: real time and 10x keep up (median latency 38 s; 16 s with 10 s batches); 60x falls behind. Capacity about 2,400-2,600 messages/s, about 35 times real time.
- Bottleneck: calculation under high load (8 parallel tasks busy); in small batches the shared Windows folder (15.6 s per batch, 3.7 s on the container's disk). Details in decisions.md.
- Tests: 105 laptop tests (Kafka running) and 9 Spark tests pass.
- Next: Session 18, completeness and findings, with the full data from the server.

## 2026-12-23 (Session 18): Completeness and findings
- Full EC2 run finished: 58 UTC days (26 Oct - 22 Dec) plus part of 23 Dec decoded, 57 service dates, dbt 91 tests and models passed with 1 expected warning, results in S3 (`processed/`). The laptop has results.duckdb (13 MB).
- mart_match_status_daily, mart_mode_punctuality, evaluation/analyse_findings.py (tables and 9 charts), docs/findings.md.
- Checked: on-time share and median per mode computed directly from stop_delays on the server are identical to the mart.
- Changed after seeing the full data: route rankings no longer punish arriving early and waiting, and frequent routes are ranked by excess wait (decisions.md).
- Weather finding (Session 16): commuter rail about a minute later in rain; no reliable effect for buses.
- The planned code freeze of 20 Dec moved to 23 Dec: the full run stopped twice (memory, then faults in the live feed) and all sessions were kept.
- Next: write the software requirements specification.
