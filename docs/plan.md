# Project plan (October 19, 2026 to January 3, 2027)

Two sessions a week (one midweek, one weekend), about 3 to 4 hours each. Each session: goal, prompt, "done when" check.

**Session routine:**
1. Open the project in Claude Code (it reads CLAUDE.md automatically).
2. Paste the session prompt. For bigger tasks, plan first and approve the plan.
3. Run what was built and check the "done when" condition.
4. Understanding check: "Explain what we built today as if I'm defending it, then ask me 3 questions."
5. Commit and push to GitHub.
6. Add a few lines to docs/progress-log.md.

## Milestones

| Date | Milestone |
| --- | --- |
| Oct 25 | Boston collector running 24/7 on EC2 |
| Nov 1 | Riga decision: enable if Rīgas satiksme granted access, otherwise Boston only |
| Nov 22 | Streaming pipeline with delays done |
| Dec 6 | dbt models, quality checks, Dagster done |
| Dec 20 | Dashboard and evaluation done, code freeze |
| Jan 3 | Write-up, slides, demo ready |

## Phase 1: Setup and data collection (Weeks 1-2)

### Week 1 (Oct 19-25)

**Session 1: Project setup**

Install Git, Python 3.12, VS Code, Claude Code (Docker and Java can wait until November). Create a private GitHub repository `transit-pipeline` with CLAUDE.md in the root.

> Read CLAUDE.md. Set up the project skeleton: the folder structure, a Python 3.12 virtual environment, requirements.txt with the pinned versions from CLAUDE.md, .gitignore (including *.pem, data files, .env), README.md, docs/progress-log.md and docs/decisions.md (keep the existing content). Create config/cities.yaml with Boston enabled and Riga disabled, using the feed URLs from CLAUDE.md. Plan first, then build.

*Done when:* the repository is on GitHub, the virtual environment installs, and `pip check` reports no problems.

**Session 2: Collector on EC2**

Already done on October 22: AWS account, budget, EC2 server and Elastic IP (see CLAUDE.md, "AWS setup").

> Build the collector in collector/ to run on the EC2 server. It reads the enabled cities from config/cities.yaml, downloads each city's vehicle positions and trip updates every 30 seconds, and saves the raw bytes to S3 as raw/city=<city>/feed=<feed>/date=YYYY-MM-DD/<UTC timestamp>.pb. One failing feed must not stop the others; log all errors. Run it as a systemd service that restarts automatically. Then walk me through, step by step: creating the S3 bucket in eu-central-1, an IAM role for the EC2 instance that can only write to that bucket (no access keys on the server), connecting to the server with SSH, installing the collector, and checking its logs.

*Done when:* new Boston files appear in S3 every 30 seconds for both feeds, the service survives a server reboot, and files are still arriving the next morning.

### Week 2 (Oct 26 - Nov 1)

**Session 3: Static schedules**

First, a health check: files per day, file sizes, estimated S3 cost per month.

> Write ingestion/load_static_gtfs.py. It downloads each enabled city's static GTFS zip and loads stops, routes, trips, stop_times, calendar and calendar_dates into DuckDB tables, with a city column and a feed_version column. Add pytest tests.

*Done when:* the Boston schedule is in DuckDB and you can answer "how many trips does the Red Line run on a weekday?" with one query.

**Session 4: Decoding the archive**

> Write ingestion/decode_archive.py. It downloads a date range of raw .pb files from S3, decodes them with gtfs-realtime-bindings 2.2.0, and flattens vehicle positions and trip update stop-time events into Parquet files partitioned by city and date. Keep both the feed's own timestamp and our fetch timestamp. Report how many files were empty, duplicated, or failed to decode.

*Done when:* one full day of Boston data is in Parquet and you can count active vehicles per hour.

**November 1: Riga decision.** If access is granted: enable Riga in config, put the key on the server (never in git), restart the collector. If not: Boston only.

## Phase 2: Streaming pipeline (Weeks 3-5)

### Week 3 (Nov 2-8)

**Session 5: Kafka in Docker**

> Create infra/docker-compose.yml with a single Kafka 4.x broker in KRaft mode using the official apache/kafka image (no ZooKeeper). Add a script that creates the topics vehicle_positions and trip_updates. Explain each setting.

*Done when:* Kafka starts with one command and you can send and read a test message.

**Session 6: Replay producer**

> Write ingestion/replay_producer.py. It reads archived feed files (from S3 or a local copy) in time order and publishes each decoded entity to the right Kafka topic as JSON, keyed by city and vehicle or trip ID. Add a --speed option (1 = real time, 10 = ten times faster, ...) and a --live mode that polls the real feed URLs instead of the archive.

*Done when:* replaying one day at speed 60 fills both topics in about 24 minutes.

### Week 4 (Nov 9-15)

**Session 7: Spark consumer**

> Write streaming/process_feeds.py with PySpark 4.1.3 Structured Streaming. It reads both Kafka topics, parses the JSON with an explicit schema, cleans it (try_cast for numbers, drop impossible coordinates, convert all times to UTC), and writes Parquet partitioned by city and date with checkpointing. Use spark-sql-kafka-0-10_2.13:4.1.3. Explain how checkpointing makes the job restartable.

*Done when:* the job survives a stop and restart without losing or duplicating data, and output counts match the replay.

**Session 8: Late and duplicate data**

> Add watermarking and deduplication to the Spark job. Deduplicate on city, entity ID and feed timestamp, with a configurable watermark. Write a test that replays out-of-order data and checks the result.

*Done when:* the test passes and you can explain the watermark trade-off (latency vs waiting for late data). Note it in docs/decisions.md.

### Week 5 (Nov 16-22)

**Session 9: Delay calculation**

> Add delay computation: join trip update stop-time events with the static schedule from DuckDB on trip_id and stop_id, handling the service date correctly (including trips past midnight). Compute delay_seconds as actual or predicted time minus scheduled time. Where the feed provides a delay field, compare the two and report how often they disagree.

*Done when:* you can show the 10 most delayed routes for one day and spot-check delays against the timetable.

**Session 10: Tests and cleanup**

> Review the pipeline so far. Add pytest tests for the decoder, the delay calculation (including the midnight case) and config loading. Remove dead code, add docstrings, update README.md with how to run each part.

*Done when:* all tests pass and someone could run the pipeline from the README alone.

## Phase 3: Modeling, quality, orchestration (Weeks 6-7)

### Week 6 (Nov 23-29)

**Session 11: dbt staging and marts**

> Set up a dbt project in dbt/ using dbt-duckdb, reading the Parquet output. Build staging models, intermediate models (stop events with delays) and marts: route punctuality per day (share of stop events between 1 minute early and 5 minutes late), average delay per stop, and delay by hour and weekday. Explain the punctuality definition and how to justify it.

*Done when:* `dbt build` runs and answers "which routes are least punctual in the morning rush?"

**Session 11b (added 2026-12-16): Passenger impact metrics**

> Own metric system on top of the on-time share: periods (weekday peaks, off-peak, weekend), excess waiting time for frequent routes, lost minutes per arrival for infrequent ones, buffer time, severity bands and an impact score per route.

*Done when:* `dbt build` ranks routes by what their delays cost commuters, with every metric checked by hand in a test.

**Session 12: dbt tests and docs**

> Add dbt tests: not_null and unique keys, accepted values for city, relationships between stop events and the schedule, and a custom test that delays are in a sane range. Describe every model and column and generate the dbt docs site.

*Done when:* all tests pass; screenshot the lineage graph for the qualification work.

### Week 7 (Nov 30 - Dec 6)

**Session 13: Data quality layer**

> Build quality/ with Great Expectations 1.x (1.x API only). Check for: missing collection intervals (gaps in the S3 archive), stale feeds, impossible speeds between consecutive positions, vehicles outside the city area, and trip IDs not in the schedule. Store each result with a timestamp in a quality_results table.

*Done when:* a quality report is produced and deliberately injected bad records are caught. Keep the results for the evaluation.

**Session 14: Dagster**

> Set up Dagster in orchestration/ with assets for static GTFS refresh (daily), archive decoding (hourly), dbt build and quality checks, with dependencies. Add it to docker-compose, plus an alert when a quality check fails.

*Done when:* a full run completes with no manual steps; screenshot the asset graph.

## Phase 4: Dashboard and evaluation (Weeks 8-9)

### Week 8 (Dec 7-13)

**Session 15: Dashboard**

> Build a Streamlit app in dashboard/ reading from DuckDB, with a city selector and local times. Pages: live map of vehicles coloured by delay, route punctuality rankings with date and hour filters, and a data quality page with check results and collection gaps.

*Done when:* all three pages work on the full data and load in a few seconds.

**Session 16: Weather (optional, only if on schedule)**

> Add ingestion/load_weather.py using Open-Meteo (no key, well under 10,000 calls/day). Load hourly temperature, precipitation and snowfall per city into DuckDB, add a dbt mart joining weather with hourly delay, and a dashboard chart comparing dry vs rainy/snowy hours. Credit Open-Meteo (CC BY 4.0).

*Done when:* you can state one finding. Skip this session if behind schedule.

### Week 9 (Dec 14-20)

**Session 17: Performance**

> Write an evaluation script that replays the same day at speeds 1, 10, 60 and maximum, measuring end-to-end latency, throughput, Spark batch durations and CPU/memory. Save CSV results and charts.

*Done when:* you have a results table and can explain the bottleneck.

**Session 18: Completeness and findings**

> Compute data completeness over the whole collection period (share of intervals with data, gaps and causes, share of trip updates matched to the schedule, share rejected by quality checks). Summarize punctuality findings: worst routes, worst hours, weekday vs weekend. Produce final charts.

*Done when:* all numbers and charts for the results chapter exist. **Code freeze December 20.**

## Phase 5: Write-up and defense (Weeks 10-11)

### Week 10 (Dec 21-27)

Write in this order: design and implementation, evaluation and results, background, introduction and conclusion. Use Claude Code for outlines and fact-checks only; write the text yourself.

### Week 11 (Dec 28 - Jan 3)

- [ ] Finish and proofread the write-up, check formatting rules
- [ ] Slides: problem, architecture, demo, results, conclusion
- [ ] Record a backup demo video
- [ ] Rehearse twice with a timer
- [ ] Final README, clean repo, tests passing
- [ ] Download the full S3 archive (AWS account closes March 19, 2027)
- [ ] Decide whether to keep the collector running until the defense

## Risks

| Risk | Warning sign | Fallback |
| --- | --- | --- |
| Collector stops silently | No new S3 files for an hour | Check S3 every few days; add a CloudWatch alarm |
| AWS costs higher than expected | Budget alert | Fetch every 60 s, or compress files |
| Rīgas satiksme never grants access | Nothing by Nov 1 | Boston only; Riga as future work |
| Laptop too slow | Freezing, Docker using all memory | Run components one at a time; plain Python consumer instead of Spark |
| Falling behind | A "done when" missed | Drop weather first, simplify dashboard; never cut evaluation |
| Losing work | | Push every session; download S3 archive in Week 11 |
