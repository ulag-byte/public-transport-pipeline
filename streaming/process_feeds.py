"""Spark Structured Streaming job: Kafka messages -> clean Parquet tables.

Reads the vehicle_positions and trip_updates topics (filled by
ingestion/replay_producer.py), first removes duplicate and too-late messages
(see "Duplicates and late data" below), and for every micro-batch:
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

Duplicates and late data:
  - A duplicate is a message with the same topic, city, entity_id and
    feed_timestamp as one already seen: the same feed content fetched twice
    (the feed was not updated between two fetches) or sent twice.
  - Event time is fetched_at (when our collector downloaded the feed). Spark
    remembers the keys it has seen (state, stored in the checkpoint) and
    forgets a key once the watermark has passed it. Each topic's watermark is
    its newest fetched_at minus --watermark (default 10 minutes); the job uses
    the lowest of the two.
  - A message whose fetched_at is older than the watermark arrives too late:
    Spark drops it. The number dropped is printed after every batch.
  - Messages that cannot be placed in event time (not JSON, no city, entity_id
    or fetched_at, or fetched_at later than the Kafka send time) skip this step,
    so they can neither move the watermark nor be lost; the checks below then
    send them to the rejected table.

Usage (inside the Spark container, see infra/docker-compose.yml):
    python3 -m streaming.process_feeds                  run until stopped
    python3 -m streaming.process_feeds --available-now  process what is in Kafka now, then stop
"""

import argparse
import functools
import json
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
OUTPUT_DIR = os.environ.get("STREAM_OUTPUT_DIR", "data/stream")
CHECKPOINT_DIR = os.environ.get("STREAM_CHECKPOINT_DIR", "checkpoints/process_feeds")

# Topic -> output table.
TOPIC_TABLES = {"vehicle_positions": "vehicle_positions", "trip_updates": "trip_update_stop_times"}

# How late (in fetched_at time) a message may arrive and still be processed.
WATERMARK_DELAY = "10 minutes"

# fetched_at may be at most this much later than the Kafka send time (clock
# differences); more means the time is wrong, since a feed is sent after it is fetched.
CLOCK_TOLERANCE = "INTERVAL 1 MINUTE"

# Columns of Spark's Kafka source that this job uses.
KAFKA_SCHEMA = T.StructType([
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("timestamp", T.TimestampType()),
    T.StructField("value", T.BinaryType()),
])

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
        F.when(fetched_after_sending(convert("fetched_at", "timestamp"), F.col("kafka_timestamp")),
               F.lit("fetched_at after kafka_timestamp")),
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


def fetched_after_sending(fetched_at, kafka_timestamp):
    """True if a message claims to be fetched after it was sent: its time is wrong."""
    return fetched_at > kafka_timestamp + F.expr(CLOCK_TOLERANCE)


def deduplicated(topic_streams, delay=WATERMARK_DELAY):
    """Streaming Kafka rows, one stream per topic -> one stream without
    duplicates and too-late messages.

    Each topic gets its own watermark, and Spark uses the lowest of them
    (spark.sql.streaming.multipleWatermarkPolicy = min). With one shared
    watermark, a topic that is read ahead in event time (normal when catching
    up a backlog: Spark reads by message count, and the feeds have different
    message rates over the day) would make the other topic's messages look late."""
    return functools.reduce(DataFrame.unionByName, [deduplicated_topic(s, delay) for s in topic_streams])


def deduplicated_topic(kafka_df, delay):
    """One topic's stream -> the same rows without duplicates and too-late messages.

    Only the key fields are read from the JSON here; the full parsing and
    checks happen per micro-batch in split_batch()."""
    value = F.col("value").cast("string")

    def field(name):
        return F.get_json_object(value, f"$.{name}")

    fetched_at = F.timestamp_seconds(field("fetched_at").try_cast("bigint"))
    keys = kafka_df.select(
        *KAFKA_SCHEMA.names,
        field("city").alias("key_city"),
        field("entity_id").alias("key_entity_id"),
        # Without a feed timestamp only identical fetches count as duplicates.
        F.coalesce(field("feed_timestamp"), F.concat(F.lit("fetched "), field("fetched_at"))).alias("key_feed_time"),
        fetched_at.alias("event_time"),
    )
    placeable = (
        F.col("key_city").isNotNull() & F.col("key_entity_id").isNotNull() & F.col("event_time").isNotNull()
        & ~fetched_after_sending(F.col("event_time"), F.col("timestamp"))
    )
    unique = (
        keys.filter(placeable)
        .withWatermark("event_time", delay)
        .dropDuplicatesWithinWatermark(["topic", "key_city", "key_entity_id", "key_feed_time"])
    )
    # coalesce(..., False): a NULL condition (e.g. no JSON at all) counts as not placeable.
    unplaceable = keys.filter(~F.coalesce(placeable, F.lit(False)))
    return unique.select(*KAFKA_SCHEMA.names).unionByName(unplaceable.select(*KAFKA_SCHEMA.names))


def progress_summary(progress):
    """One log line from a streaming progress report (its JSON as a dict)."""
    ops = [op for op in progress.get("stateOperators", []) if op.get("operatorName", "").startswith("dedup")]
    duplicates = sum(op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for op in ops)
    late = sum(op.get("numRowsDroppedByWatermark", 0) for op in ops)
    keys = sum(op.get("numRowsTotal", 0) for op in ops)
    # Each source row is counted once per branch that reads it (deduplicated and
    # unplaceable), so numInputRows is twice the number of Kafka messages.
    messages = progress["numInputRows"] // 2
    return (
        f"batch {progress['batchId']}: {messages:,} messages in, {duplicates:,} duplicates dropped, "
        f"{late:,} too late dropped, {keys:,} keys remembered, "
        f"watermark {progress.get('eventTime', {}).get('watermark', '-')}"
    )


class ProgressLogger(StreamingQueryListener):
    """Prints progress_summary() after every micro-batch."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        print(progress_summary(json.loads(event.progress.json)), flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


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
        # Several watermarks (one per topic): use the lowest (Spark's default, set to be explicit).
        .config("spark.sql.streaming.multipleWatermarkPolicy", "min")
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
                        help="at most this many Kafka messages per topic per micro-batch (bounds memory)")
    parser.add_argument("--watermark", default=WATERMARK_DELAY,
                        help=f"how late a message may arrive, in fetched_at time (default {WATERMARK_DELAY})")
    args = parser.parse_args()

    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())

    # One reader per topic, so each topic has its own watermark (see deduplicated()).
    streams = [
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        # A new job (no checkpoint yet) starts at the oldest message Kafka still has.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
        for topic in TOPIC_TABLES
    ]
    writer = (deduplicated(streams, args.watermark).writeStream
              .foreachBatch(write_batch).option("checkpointLocation", CHECKPOINT_DIR))
    writer = writer.trigger(availableNow=True) if args.available_now else \
        writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    query = writer.start()
    print(f"streaming from {BOOTSTRAP_SERVERS} into {OUTPUT_DIR}, checkpoint {CHECKPOINT_DIR}", flush=True)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
