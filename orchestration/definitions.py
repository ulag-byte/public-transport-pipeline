"""The batch pipeline as Dagster assets (decisions.md, 2026-12-19).

Each asset runs the same command-line step as the README, so Dagster adds order,
scheduling and alerts, not new processing logic. Start the UI with:
    dagster dev -m orchestration.definitions
"""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import boto3
import dagster as dg
import duckdb
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from ingestion.decode_archive import ARCHIVE_REGION

ROOT = Path(__file__).resolve().parent.parent
ALERT_STACK, ALERT_TOPIC = "transit-monitoring", "Alerts"

# One partition per UTC day (decoding, quality) or service date (delays).
days = dg.DailyPartitionsDefinition(start_date="2026-10-26", timezone="UTC")
one_run = dg.BackfillPolicy.single_run()  # a date range runs as one command, as the scripts accept ranges

QUALITY_CHECKS = ["archive coverage", "feed freshness (vehicle_positions)", "feed freshness (trip_updates)",
                  "impossible speed", "position outside area", "trips not in timetable"]


def db_path():
    return Path(os.environ.get("TRANSIT_DUCKDB_PATH", ROOT / "data" / "transit.duckdb")).resolve()


def run_step(context, module, *args, ok_codes=(0,)):
    """Run `python -m module args` from the project root; its output goes to the Dagster log."""
    command = [sys.executable, "-m", module, *map(str, args)]
    context.log.info(" ".join(command[1:]))
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    for line in (result.stdout + result.stderr).splitlines()[-60:]:
        context.log.info(line)
    if result.returncode not in ok_codes:
        raise dg.Failure(f"{module} exited with code {result.returncode}")
    return result.returncode


def day_range(context):
    r = context.partition_key_range
    return r.start, r.end


GTFS_TABLES = ["gtfs_routes", "gtfs_stops", "gtfs_trips", "gtfs_stop_times", "gtfs_version_validity"]


@dg.multi_asset(name="gtfs_timetables", backfill_policy=one_run, specs=[
    dg.AssetSpec(table, group_name="ingestion", automation_condition=dg.AutomationCondition.on_cron("0 0 * * *"),
                 description="From every timetable version in the S3 archive (load_static_gtfs).")
    for table in GTFS_TABLES])
def gtfs_timetables(context):
    run_step(context, "ingestion.load_static_gtfs", "--db", db_path())
    for table in GTFS_TABLES:  # the data is in DuckDB; nothing for Dagster to store
        yield dg.MaterializeResult(asset_key=table)


cities = dg.AssetSpec("cities", group_name="transform",
                      description="City and timezone, written by compute_delays from config/cities.yaml.")


@dg.asset(group_name="ingestion", partitions_def=days, backfill_policy=one_run,
          automation_condition=dg.AutomationCondition.on_cron("0 1 * * *"),
          description="One UTC day of the raw S3 archive decoded into Parquet (decode_archive).")
def decoded_feeds(context):
    start, end = day_range(context)
    run_step(context, "ingestion.decode_archive", "--start", start, "--end", end)
    return dg.MaterializeResult(metadata={"days": f"{start} to {end}"})


@dg.asset(group_name="transform", partitions_def=days, backfill_policy=one_run,
          automation_condition=dg.AutomationCondition.eager(),
          deps=[*GTFS_TABLES,
                # a service date's trips run past midnight, and predictions start the day before
                dg.AssetDep(decoded_feeds, partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=1))],
          description="Delay per trip and stop for one service date (compute_delays).")
def stop_delays(context):
    start, end = day_range(context)
    run_step(context, "transform.compute_delays", "--start", start, "--end", end,
             "--input", "data/parquet", "--db", db_path())
    return dg.MaterializeResult(metadata={"service dates": f"{start} to {end}"})


@dg.asset(group_name="ingestion", backfill_policy=one_run, automation_condition=dg.AutomationCondition.eager(),
          deps=["gtfs_stops", stop_delays],
          description="Hourly weather for the service dates in stop_delays, from Open-Meteo (load_weather).")
def weather_hourly(context):
    run_step(context, "ingestion.load_weather", "--db", db_path())
    return dg.MaterializeResult()


def check_name(label):
    return re.sub(r"[^a-z0-9]+", "_", label.lower()).strip("_")


def latest_quality_results(db):
    con = duckdb.connect(str(db), read_only=True)
    try:
        rows = con.execute("""
            SELECT check_name, CAST(day AS VARCHAR), success, details FROM quality_results
            WHERE run_id = (SELECT arg_max(run_id, run_at) FROM quality_results) ORDER BY check_name, day""").fetchall()
    finally:
        con.close()
    return rows


def check_results(rows):
    """One AssetCheckResult per quality check: passed if every checked day passed."""
    results = []
    for label in QUALITY_CHECKS:
        mine = [r for r in rows if r[0] == label]
        failed = [f"{day}: {details}" for _, day, success, details in mine if not success]
        results.append(dg.AssetCheckResult(
            check_name=check_name(label), passed=not failed,
            metadata={"days checked": len(mine), "failed days": "; ".join(failed) or "none"}))
    return results


class QualityConfig(dg.Config):
    config_file: str = "config/quality.yaml"  # another file only to test the alert


@dg.asset(group_name="quality", partitions_def=days, backfill_policy=one_run,
          automation_condition=dg.AutomationCondition.eager(), deps=[decoded_feeds, stop_delays],
          check_specs=[dg.AssetCheckSpec(check_name(label), asset="quality_results", description=label)
                       for label in QUALITY_CHECKS],
          description="Data quality checks per day, appended to the quality_results table (run_quality).")
def quality_results(context, config: QualityConfig):
    start, end = day_range(context)
    run_step(context, "quality.run_quality", "--start", start, "--end", end, "--input", "data/parquet",
             "--db", db_path(), "--config", config.config_file, ok_codes=(0, 1))  # 1 = a check failed
    results = check_results(latest_quality_results(db_path()))
    yield dg.MaterializeResult(check_results=results)
    failed = [r.check_name for r in results if not r.passed]
    if failed:  # fail the run, so the failure sensor sends an alert
        raise dg.Failure(f"quality checks failed: {', '.join(failed)}")


class Translator(DagsterDbtTranslator):
    """dbt sources become the Dagster assets that write them."""
    def get_asset_key(self, dbt_resource_props):
        if dbt_resource_props["resource_type"] == "source":
            return dg.AssetKey(dbt_resource_props["name"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props):
        return "dbt"

    def get_automation_condition(self, dbt_resource_props):
        return dg.AutomationCondition.eager()


# dbt from the same environment, also when the venv is not activated
DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt"
dbt_project = DbtProject(project_dir=ROOT / "dbt", profiles_dir=ROOT / "dbt")
if not dbt_project.manifest_path.exists() or os.environ.get("DAGSTER_IS_DEV_CLI"):
    # dbt parse writes target/manifest.json, which lists the models and tests
    subprocess.run([DBT, "parse", "--quiet"], cwd=ROOT / "dbt", check=True)


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=Translator(), backfill_policy=one_run)
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """dbt build: every model and data test; a failing test fails the run."""
    os.environ["TRANSIT_DUCKDB_PATH"] = str(db_path())
    yield from dbt.cli(["build"], context=context).stream()


def alert_message(job_name, run_id, failure):
    subject = f"Transit pipeline: run failed ({job_name})"[:100]
    body = f"Dagster run {run_id} of {job_name} failed.\n\n{failure}\n\nDetails: Dagster UI, run {run_id}."
    return subject, body


def topic_arn(cloudformation):
    """The monitoring stack's alert topic, so no ARN is written in code."""
    detail = cloudformation.describe_stack_resource(StackName=ALERT_STACK, LogicalResourceId=ALERT_TOPIC)
    return detail["StackResourceDetail"]["PhysicalResourceId"]


def send_alert(sns, cloudformation, job_name, run_id, failure):
    subject, body = alert_message(job_name, run_id, failure)
    sns.publish(TopicArn=topic_arn(cloudformation), Subject=subject, Message=body)


@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.RUNNING, minimum_interval_seconds=30)
def email_on_failure(context: dg.RunFailureSensorContext):
    """Any failed run (a step crashed, a dbt test or a quality check failed) emails the student via SNS."""
    send_alert(boto3.client("sns", region_name=ARCHIVE_REGION),
               boto3.client("cloudformation", region_name=ARCHIVE_REGION),
               context.dagster_run.job_name, context.dagster_run.run_id, context.failure_event.message)


defs = dg.Definitions(
    assets=[gtfs_timetables, cities, decoded_feeds, stop_delays, weather_hourly,
            quality_results, dbt_models],
    resources={"dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=DBT)},
    sensors=[email_on_failure,
             dg.AutomationConditionSensorDefinition("pipeline_automation", target=dg.AssetSelection.all(),
                                                    default_status=dg.DefaultSensorStatus.RUNNING)],
)
