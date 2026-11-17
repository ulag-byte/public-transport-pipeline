"""Spark Structured Streaming job: Kafka messages -> clean Parquet tables.

Reads the vehicle_positions and trip_updates topics (filled by
ingestion/replay_producer.py), and for every micro-batch:
  1. parses the JSON with an explicit schema (every field read as text first),
  2. converts the fields to their types with try_cast (Spark 4's ANSI mode
     would stop the whole job on one bad value with a plain cast); Unix seconds
     become UTC timestamps,
  3. splits each trip update's stop list into one row per stop (a trip with no
     stops, e.g. a cancelled one, keeps one row with empty stop columns),
  4. checks every row. Rows that pass go to
       data/stream/vehicle_positions/city=<city>/date=<UTC date>/batch=<id>/
       data/stream/trip_update_stop_times/city=<city>/date=<UTC date>/batch=<id>/
     rows that fail go to data/stream/rejected/ with the reason.

The tables have the same columns as decode_archive.py's, plus kafka_timestamp
(when the message was sent to Kafka) and processed_at (when this job wrote it),
for measuring latency later.

Restart without losing or duplicating data:
  - The checkpoint (checkpoints/process_feeds/) records, before each batch,
    which Kafka offsets it covers, and after it, that it was written. After a
    stop or crash the job continues from the last finished batch.
  - A batch that was interrupted is run again with the same offsets and the
    same batch id. Each batch writes to its own batch=<id> folders and replaces
    them (dynamic partition overwrite), so a re-run replaces a half-written
    batch instead of adding to it.

Usage (inside the Spark container, see infra/docker-compose.yml):
    python3 -m streaming.process_feeds                  run until stopped
    python3 -m streaming.process_feeds --available-now  process what is in Kafka now, then stop
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
OUTPUT_DIR = os.environ.get("STREAM_OUTPUT_DIR", "data/stream")
CHECKPOINT_DIR = os.environ.get("STREAM_CHECKPOINT_DIR", "checkpoints/process_feeds")

# Topic -> output table.
TOPIC_TABLES = {"vehicle_positions": "vehicle_positions", "trip_updates": "trip_update_stop_times"}

# Field -> type after conversion. "timestamp" fields arrive as Unix seconds.
# Fields not listed stay text.
TRIP_TYPES = {
    "city": "string",
    "fetched_at": "timestamp",
    "feed_timestamp": "timestamp",
    "entity_id": "string",
    "trip_id": "string",
    "route_id": "string",
    "direction_id": "int",
    "start_date": "string",
    "start_time": "string",
    "trip_schedule_relationship": "string",
}

VEHICLE_POSITION_TYPES = {
    **TRIP_TYPES,
    "vehicle_id": "string",
    "vehicle_label": "string",
    "latitude": "double",
    "longitude": "double",
    "bearing": "float",
    "speed": "float",
    "current_stop_sequence": "int",
    "stop_id": "string",
    "current_status": "string",
    "occupancy_status": "string",
    "vehicle_timestamp": "timestamp",
}

TRIP_UPDATE_TYPES = {
    **TRIP_TYPES,
    "vehicle_id": "string",
    "trip_update_timestamp": "timestamp",
    "trip_delay": "int",
}

STOP_TIME_UPDATE_TYPES = {
    "stop_sequence": "int",
    "stop_id": "string",
    "arrival_time": "timestamp",
    "arrival_delay": "int",
    "arrival_uncertainty": "int",
    "departure_time": "timestamp",
    "departure_delay": "int",
    "departure_uncertainty": "int",
    "stop_schedule_relationship": "string",
}


def text_schema(fields):
    """JSON schema reading every field as text; the conversion happens afterwards
    with try_cast, so a bad value can be detected and reported."""
    return T.StructType([T.StructField(name, T.StringType()) for name in fields])


VEHICLE_POSITION_SCHEMA = text_schema(VEHICLE_POSITION_TYPES)
TRIP_UPDATE_SCHEMA = T.StructType(
    text_schema(TRIP_UPDATE_TYPES).fields
    + [T.StructField("stop_time_updates", T.ArrayType(text_schema(STOP_TIME_UPDATE_TYPES)))]
)


def convert(column_name, target_type):
    """Text -> target type, NULL if it doesn't convert (never an error)."""
    column = F.col(column_name)
    if target_type == "timestamp":
        return F.timestamp_seconds(column.try_cast("bigint"))
    if target_type == "string":
        return column
    return column.try_cast(target_type)


def conversion_problems(types):
    """One message per field that had a value which did not convert."""
    return [
        F.when(F.col(name).isNotNull() & convert(name, t).isNull(), F.lit(f"invalid {name}"))
        for name, t in types.items()
        if t != "string"
    ]


def checked(df, types, extra_problems):
    """Convert the text columns in `types` and add a `reason` column
    ('' = row is valid, else the problems found, separated by '; ')."""
    problems = [
        F.when(F.col("city").isNull(), F.lit("missing city")),
        F.when(F.col("fetched_at").isNull(), F.lit("missing fetched_at")),
        *conversion_problems(types),
        *extra_problems,
    ]
    # A message that isn't JSON at all gets just this one reason.
    invalid_json = F.get_json_object("raw_json", "$").isNull()
    reason = F.when(invalid_json, F.lit("invalid JSON")).otherwise(F.concat_ws("; ", *problems))
    return df.select(
        *[c for c in df.columns if c not in types],
        *[convert(name, t).alias(name) for name, t in types.items()],
        reason.alias("reason"),
    )


def kafka_columns():
    """The Kafka metadata every output row keeps."""
    return [
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ]


def parse(df, schema):
    """Kafka rows -> one column per JSON field, plus the raw JSON text."""
    raw = df.select(*kafka_columns(), F.col("value").cast("string").alias("raw_json"))
    return raw.select("*", F.from_json("raw_json", schema).alias("m")).select(
        "source_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw_json", "m.*"
    )


def clean_vehicle_positions(kafka_df):
    """Kafka rows of vehicle_positions -> rows with a `reason` column."""
    df = parse(kafka_df, VEHICLE_POSITION_SCHEMA)
    lat = F.col("latitude").try_cast("double")
    lon = F.col("longitude").try_cast("double")
    coordinate_problem = F.when(
        lat.isNull() | lon.isNull(), F.lit("missing coordinates")
    ).when(
        (F.abs(lat) > 90) | (F.abs(lon) > 180) | ((lat == 0) & (lon == 0)), F.lit("impossible coordinates")
    )
    return checked(df, VEHICLE_POSITION_TYPES, [coordinate_problem])


def clean_trip_updates(kafka_df):
    """Kafka rows of trip_updates -> one row per stop, with a `reason` column."""
    df = parse(kafka_df, TRIP_UPDATE_SCHEMA)
    trip_columns = [c for c in df.columns if c != "stop_time_updates"]
    # explode_outer keeps a trip with an empty stop list as one row (stop columns NULL).
    df = df.select(*trip_columns, F.explode_outer("stop_time_updates").alias("stu"))
    df = df.select(*trip_columns, *[F.col(f"stu.{name}").alias(name) for name in STOP_TIME_UPDATE_TYPES])
    return checked(df, {**TRIP_UPDATE_TYPES, **STOP_TIME_UPDATE_TYPES}, [])


def output_columns(df, types, processed_at):
    """The table's columns, in a fixed order, plus date (UTC) and batch for partitioning."""
    return df.select(
        *types,
        "kafka_timestamp",
        F.lit(processed_at).cast("timestamp").alias("processed_at"),
        F.to_date("fetched_at").alias("date"),
    )


def rejected_columns(df, table, processed_at):
    return df.select(
        F.lit(table).alias("source_table"),
        "city",
        "fetched_at",
        "source_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "reason",
        "raw_json",
        F.lit(processed_at).cast("timestamp").alias("processed_at"),
    )


def split_batch(kafka_df, processed_at):
    """One micro-batch of Kafka rows -> {table name: (DataFrame, partition columns)}."""
    vp = clean_vehicle_positions(kafka_df.filter(F.col("topic") == "vehicle_positions"))
    tu = clean_trip_updates(kafka_df.filter(F.col("topic") == "trip_updates"))
    valid, rejected = F.col("reason") == "", F.col("reason") != ""
    return {
        "vehicle_positions": (
            output_columns(vp.filter(valid), VEHICLE_POSITION_TYPES, processed_at), ["city", "date"]),
        "trip_update_stop_times": (
            output_columns(tu.filter(valid), {**TRIP_UPDATE_TYPES, **STOP_TIME_UPDATE_TYPES}, processed_at),
            ["city", "date"]),
        "rejected": (
            rejected_columns(vp.filter(rejected), "vehicle_positions", processed_at).unionByName(
                rejected_columns(tu.filter(rejected), "trip_update_stop_times", processed_at)),
            ["source_table"]),
    }


def write_batch(kafka_df, batch_id, output_dir=OUTPUT_DIR):
    """foreachBatch handler: write one micro-batch, replacing any earlier
    (interrupted) attempt of the same batch id."""
    processed_at = kafka_df.sparkSession.sql("SELECT current_timestamp()").first()[0]
    kafka_df.persist()
    try:
        for table, (df, partitions) in split_batch(kafka_df, processed_at).items():
            (df.withColumn("batch", F.lit(batch_id))
               .write.mode("overwrite")                 # with dynamic mode: only this batch's folders
               .partitionBy(*partitions, "batch")
               .parquet(f"{output_dir}/{table}"))
    finally:
        kafka_df.unpersist()


def spark_session(app_name="process_feeds"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        # All times in UTC (design rule 3); also decides the `date` partition.
        .config("spark.sql.session.timeZone", "UTC")
        # "overwrite" replaces only the partitions being written (this batch's).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # A laptop has a few cores; the default of 200 shuffle tasks is for clusters.
        .config("spark.sql.shuffle.partitions", "8")
        # No _SUCCESS marker files in the output folders.
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--available-now", action="store_true",
                        help="process everything in Kafka now, then stop")
    parser.add_argument("--trigger-seconds", type=int, default=30, help="seconds between micro-batches")
    parser.add_argument("--max-offsets", type=int, default=300_000,
                        help="at most this many Kafka messages per micro-batch (bounds memory)")
    args = parser.parse_args()

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", ",".join(TOPIC_TABLES))
        # A new job (no checkpoint yet) starts at the oldest message Kafka still has.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )
    writer = stream.writeStream.foreachBatch(write_batch).option("checkpointLocation", CHECKPOINT_DIR)
    writer = writer.trigger(availableNow=True) if args.available_now else \
        writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    query = writer.start()
    print(f"streaming from {BOOTSTRAP_SERVERS} into {OUTPUT_DIR}, checkpoint {CHECKPOINT_DIR}", flush=True)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
