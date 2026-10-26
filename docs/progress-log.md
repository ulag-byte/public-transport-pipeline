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
