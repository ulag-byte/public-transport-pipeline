"""Run the data quality checks, validate them with Great Expectations, store the results.

Each check gives one row per city and day (quality/checks.py); Great Expectations checks
its observed_value against the threshold in config/quality.yaml. Results are appended
with a timestamp to quality_results in DuckDB and written as a Markdown report to
data/quality/. Exit code 1 if any check failed.

Usage:
    python -m quality.run_quality --start 2026-11-01 --end 2026-11-03 --input data/parquet
    python -m quality.run_quality --start 2026-10-26 --end 2026-12-15 --checks collection
"""

import argparse
import os
import sys
import uuid
from datetime import date, datetime, timezone
from functools import partial
from pathlib import Path

import duckdb
import pandas as pd
import yaml

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")  # no usage statistics; before the import
import great_expectations as gx  # noqa: E402

from ingestion.config import load_enabled_cities  # noqa: E402
from ingestion.decode_archive import ARCHIVE_BUCKET, ARCHIVE_REGION  # noqa: E402
from quality import checks  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = PROJECT_ROOT / "data" / "transit.duckdb"
QUALITY_DIR = PROJECT_ROOT / "data" / "quality"
CONFIG = PROJECT_ROOT / "config" / "quality.yaml"
ALL_CHECKS = ["collection", "freshness", "speed", "area", "timetable"]

# Check name -> (config section, threshold key, "min" or "max" allowed value)
THRESHOLDS = {
    "archive coverage": ("collection", "min_coverage", "min"),
    "feed freshness": ("freshness", "min_fresh_share", "min"),
    "impossible speed": ("speed", "max_impossible_share", "max"),
    "position outside area": ("area", "max_outside_share", "max"),
    "trips not in timetable": ("timetable", "max_unknown_trip_share", "max"),
}

RESULT_COLUMNS = ["run_id", "run_at", "city", "stage", "check_name", "day", "success", "observed_value",
                  "threshold", "unexpected_count", "total_count", "expectation", "details"]


class Validator:
    """Great Expectations 1.x: one in-memory context, one pandas data source."""

    def __init__(self):
        context = gx.get_context(mode="ephemeral")
        asset = context.data_sources.add_pandas("quality").add_dataframe_asset("summaries")
        self.batches = asset.add_batch_definition_whole_dataframe("summary")

    def validate(self, summary, threshold, bound):
        """success per row: observed_value present and within the threshold."""
        summary = summary.reset_index(drop=True)
        limits = {"min_value": threshold} if bound == "min" else {"max_value": threshold}
        expectation = gx.expectations.ExpectColumnValuesToBeBetween(column="observed_value", **limits)
        batch = self.batches.get_batch(batch_parameters={"dataframe": summary})
        result = batch.validate(expectation, result_format="COMPLETE")
        failed = set(result.result.get("unexpected_index_list") or [])
        summary["success"] = [i not in failed and pd.notna(v) for i, v in enumerate(summary["observed_value"])]
        summary["threshold"] = threshold
        summary["expectation"] = f"expect_column_values_to_be_between({bound}={threshold})"
        return summary


def run_checks(con, city, start, end, config, input_dirs, list_fetch_times, feeds, selected):
    """All selected checks for one city; returns summaries and the names of checks without data."""
    summaries, skipped = [], []
    if "collection" in selected:
        summaries.append(checks.check_collection(list_fetch_times, city, feeds, start, end, config["collection"]))
    tables = {feed: checks.register_parquet(con, input_dirs, checks.FEED_TABLES[feed][0], city, start, end)
              for feed in feeds}
    if "freshness" in selected:
        for feed in feeds:
            if tables[feed]:
                summaries.append(checks.check_freshness(con, city, feed, config["freshness"]))
            else:
                skipped.append(f"feed freshness ({feed})")
    for name, check in [("speed", checks.check_speed), ("area", checks.check_area)]:
        if name in selected:
            if tables.get("vehicle_positions"):
                summaries.append(check(con, city, config[name]))
            else:
                skipped.append(name)
    if "timetable" in selected:
        summaries.append(checks.check_timetable(con, city, start, end, config["timetable"]))
    return summaries, skipped


def validate_all(summaries, config):
    validator = Validator()
    results = []
    for summary in summaries:
        if summary.empty:
            continue
        section, key, bound = THRESHOLDS[summary["check_name"].iloc[0].split(" (")[0]]
        results.append(validator.validate(summary, config[section][key], bound))
    return pd.concat(results, ignore_index=True) if results else pd.DataFrame(columns=RESULT_COLUMNS)


def save_results(con, results, run_id, run_at):
    results = results.assign(run_id=run_id, run_at=run_at)[RESULT_COLUMNS]
    con.execute("""CREATE TABLE IF NOT EXISTS quality_results (
        run_id VARCHAR, run_at TIMESTAMP, city VARCHAR, stage VARCHAR, check_name VARCHAR, day DATE,
        success BOOLEAN, observed_value DOUBLE, threshold DOUBLE, unexpected_count BIGINT, total_count BIGINT,
        expectation VARCHAR, details VARCHAR)""")
    con.register("new_results", results)
    con.execute("INSERT INTO quality_results SELECT * FROM new_results")
    con.unregister("new_results")
    return results


def report(results, run_id, run_at, start, end, skipped):
    """Markdown: a summary per check, then every failed day."""
    lines = ["# Data quality report", "",
             f"Run `{run_id}` at {run_at:%Y-%m-%d %H:%M} UTC, days {start} to {end}.", "",
             "| City | Check | Days | Passed | Failed | Worst value | Threshold |", "|---|---|---|---|---|---|---|"]
    for (city, check), group in results.groupby(["city", "check_name"], sort=False):
        bound = THRESHOLDS[check.split(" (")[0]][2]
        worst = group["observed_value"].min() if bound == "min" else group["observed_value"].max()
        lines.append(f"| {city} | {check} | {len(group)} | {group['success'].sum()} | {(~group['success']).sum()} "
                     f"| {worst:.4f} | {bound} {group['threshold'].iloc[0]} |")
    if skipped:
        lines += ["", "Not checked (no data in the input): " + ", ".join(sorted(set(skipped))) + "."]
    failed = results[~results["success"]].sort_values(["check_name", "day"])
    lines += ["", f"## Failed ({len(failed)})", ""]
    if len(failed):
        lines += ["| Day | City | Check | Value | Unexpected / total | Details |", "|---|---|---|---|---|---|"]
        lines += [f"| {r.day} | {r.city} | {r.check_name} | {r.observed_value:.4f} | "
                  f"{r.unexpected_count} / {r.total_count} | {r.details} |" for r in failed.itertuples()]
    else:
        lines.append("None.")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first day (UTC date / service date)")
    parser.add_argument("--end", type=date.fromisoformat, help="last day (default: --start)")
    parser.add_argument("--input", nargs="+", default=["data/parquet"], help="decoded or streamed Parquet folder(s)")
    parser.add_argument("--checks", nargs="+", choices=ALL_CHECKS, default=ALL_CHECKS)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--bucket", default=ARCHIVE_BUCKET)
    parser.add_argument("--config", default=CONFIG, help="thresholds (default config/quality.yaml)")
    args = parser.parse_args()
    end = args.end or args.start

    with open(args.config, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    lister = None
    if "collection" in args.checks:
        import boto3  # only needed for the S3 listing
        s3 = boto3.client("s3", region_name=ARCHIVE_REGION)
        lister = partial(checks.archive_fetch_times, s3, args.bucket, cache_dir=QUALITY_DIR / "archive_listing")

    con = duckdb.connect(str(args.db))
    con.execute("SET TimeZone = 'UTC'")
    if limit := os.environ.get("DUCKDB_MEMORY_LIMIT"):  # small servers: spill to disk earlier
        con.execute(f"SET memory_limit = '{limit}'")
    summaries, skipped = [], []
    for city, city_config in load_enabled_cities().items():
        found, missing = run_checks(con, city, args.start, end, config, args.input, lister,
                                    list(city_config["realtime_feeds"]), args.checks)
        summaries += found
        skipped += [f"{city}: {name}" for name in missing]

    run_id, run_at = uuid.uuid4().hex[:12], datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    results = save_results(con, validate_all(summaries, config), run_id, run_at)
    text = report(results, run_id, run_at, args.start, end, skipped)
    QUALITY_DIR.mkdir(parents=True, exist_ok=True)
    path = QUALITY_DIR / f"report_{run_at:%Y%m%dT%H%M%SZ}.md"
    path.write_text(text, encoding="utf-8")
    print(text)
    print(f"Saved {len(results)} results to quality_results and the report to {path}")
    return 0 if results["success"].all() else 1


if __name__ == "__main__":
    sys.exit(main())
