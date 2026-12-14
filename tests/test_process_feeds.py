"""Tests for the Spark streaming job's parsing, cleaning and writing.

They need Spark (Java 17+), so they run inside the Spark container:
    docker compose -f infra/docker-compose.yml run --rm spark python3 -m pytest tests/test_process_feeds.py
On the laptop itself (no SPARK_HOME) they are skipped.

Input is a small DataFrame shaped like Spark's Kafka source (topic, partition,
offset, timestamp, value), so no Kafka is needed.
"""

import json
import os
from datetime import datetime, timezone

import pytest

pytestmark = pytest.mark.skipif(
    "SPARK_HOME" not in os.environ,
    reason="Spark tests run in the Spark container (docker compose ... run --rm spark python3 -m pytest ...)",
)

T0 = int(datetime(2026, 10, 27, 12, 0, 23, tzinfo=timezone.utc).timestamp())


@pytest.fixture(scope="module")
def spark():
    from streaming.process_feeds import spark_session

    session = spark_session("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def kafka_rows(spark, messages):
    """[(topic, message dict or raw text), ...] -> DataFrame like Spark's Kafka source."""
    from pyspark.sql import types as T

    schema = T.StructType([
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
        T.StructField("value", T.BinaryType()),
    ])
    rows = [
        (topic, 0, i, datetime(2026, 11, 17, 18, 0, tzinfo=timezone.utc),
         bytearray((m if isinstance(m, str) else json.dumps(m)).encode()))
        for i, (topic, m) in enumerate(messages)
    ]
    return spark.createDataFrame(rows, schema)


def vehicle(**changes):
    message = {
        "city": "city_a", "fetched_at": T0, "feed_timestamp": T0 - 3, "entity_id": "v1",
        "trip_id": "T1", "route_id": "R1", "direction_id": 0, "start_date": "20261027",
        "start_time": None, "trip_schedule_relationship": "SCHEDULED",
        "vehicle_id": "v1", "vehicle_label": "1234", "latitude": 42.35, "longitude": -71.06,
        "bearing": None, "speed": 8.5, "current_stop_sequence": 3, "stop_id": "S1",
        "current_status": "STOPPED_AT", "occupancy_status": None, "vehicle_timestamp": T0 - 10,
    }
    message.update(changes)
    return message


def trip_update(stops, **changes):
    message = {
        "city": "city_a", "fetched_at": T0, "feed_timestamp": T0 - 3, "entity_id": "e1",
        "trip_id": "T1", "route_id": "R1", "direction_id": 1, "start_date": "20261027",
        "start_time": None, "trip_schedule_relationship": None, "vehicle_id": "v1",
        "trip_update_timestamp": T0 - 5, "trip_delay": None, "stop_time_updates": stops,
    }
    message.update(changes)
    return message


def stop(sequence, stop_id, arrival):
    return {"stop_sequence": sequence, "stop_id": stop_id, "arrival_time": arrival, "arrival_delay": None,
            "arrival_uncertainty": 30, "departure_time": None, "departure_delay": None,
            "departure_uncertainty": None, "stop_schedule_relationship": "SCHEDULED"}


def tables(spark, messages):
    from streaming.process_feeds import split_batch

    out = split_batch(kafka_rows(spark, messages), datetime(2026, 11, 17, 18, 0, 5, tzinfo=timezone.utc))
    return {name: df.collect() for name, (df, _) in out.items()}


def test_valid_vehicle_position_is_typed_and_in_utc(spark):
    result = tables(spark, [("vehicle_positions", vehicle())])

    assert result["rejected"] == []
    [row] = result["vehicle_positions"]
    assert row.fetched_at == datetime(2026, 10, 27, 12, 0, 23)  # Spark returns UTC (session time zone)
    assert row.latitude == 42.35 and row.direction_id == 0 and row.speed == 8.5
    assert row.bearing is None
    assert str(row.date) == "2026-10-27"


def test_bad_vehicle_positions_are_rejected_with_a_reason(spark):
    result = tables(spark, [
        ("vehicle_positions", vehicle(entity_id="zero", latitude=0, longitude=0)),
        ("vehicle_positions", vehicle(entity_id="far", latitude=142.0)),
        ("vehicle_positions", vehicle(entity_id="text", latitude="north")),
        ("vehicle_positions", vehicle(entity_id="nocity", city=None)),
        ("vehicle_positions", "{this is not json"),
        ("vehicle_positions", vehicle(entity_id="ok")),
    ])

    assert [r.entity_id for r in result["vehicle_positions"]] == ["ok"]
    reasons = sorted(r.reason for r in result["rejected"])
    assert reasons == sorted([
        "impossible coordinates",
        "impossible coordinates",
        "invalid latitude; missing coordinates",
        "invalid JSON",
        "missing city",
    ])
    assert all(r.source_table == "vehicle_positions" and r.raw_json for r in result["rejected"])


def test_trip_update_becomes_one_row_per_stop(spark):
    result = tables(spark, [
        ("trip_updates", trip_update([stop(1, "S1", T0 + 60), stop(2, "S2", T0 + 180)])),
        ("trip_updates", trip_update([], entity_id="e2", trip_id="T2", trip_schedule_relationship="CANCELED")),
    ])

    rows = sorted(result["trip_update_stop_times"], key=lambda r: (r.trip_id, r.stop_sequence or 0))
    assert [(r.trip_id, r.stop_sequence, r.stop_id) for r in rows] == [
        ("T1", 1, "S1"), ("T1", 2, "S2"), ("T2", None, None),
    ]
    assert rows[0].arrival_time == datetime(2026, 10, 27, 12, 1, 23)
    assert rows[0].arrival_uncertainty == 30
    assert rows[2].trip_schedule_relationship == "CANCELED"
    assert result["rejected"] == []


def test_one_bad_stop_rejects_only_that_stop(spark):
    result = tables(spark, [("trip_updates", trip_update([stop(1, "S1", T0 + 60), stop(2, "S2", "soon")]))])

    assert [r.stop_id for r in result["trip_update_stop_times"]] == ["S1"]
    [rejected] = result["rejected"]
    assert rejected.reason == "invalid arrival_time"
    assert rejected.source_table == "trip_update_stop_times"


def test_rerunning_a_batch_replaces_it_instead_of_adding(spark, tmp_path):
    from streaming.process_feeds import write_batch

    batch = kafka_rows(spark, [("vehicle_positions", vehicle(entity_id=f"v{i}")) for i in range(5)])
    write_batch(batch, 7, output_dir=str(tmp_path))
    write_batch(batch, 7, output_dir=str(tmp_path))   # interrupted batch run again
    write_batch(kafka_rows(spark, [("vehicle_positions", vehicle(entity_id="v9"))]), 8, output_dir=str(tmp_path))

    written = spark.read.parquet(str(tmp_path / "vehicle_positions"))
    assert written.count() == 6
    assert sorted(r.batch for r in written.select("batch").distinct().collect()) == [7, 8]
    assert written.filter("city = 'city_a' AND date = '2026-10-27'").count() == 6


def test_fetched_after_sending_is_rejected(spark):
    sent = int(datetime(2026, 11, 17, 18, 0, tzinfo=timezone.utc).timestamp())   # kafka_rows' send time
    result = tables(spark, [
        ("vehicle_positions", vehicle(entity_id="future", fetched_at=sent + 3600)),
        ("vehicle_positions", vehicle(entity_id="clock", fetched_at=sent + 30)),    # within the tolerance
    ])

    assert [r.entity_id for r in result["vehicle_positions"]] == ["clock"]
    assert [r.reason for r in result["rejected"]] == ["fetched_at after kafka_timestamp"]


def test_progress_summary():
    from streaming.process_feeds import progress_summary

    line = progress_summary({
        "batchId": 4, "numInputRows": 600000, "eventTime": {"watermark": "2026-10-27T11:50:23.000Z"},
        "stateOperators": [
            {"operatorName": "dedupeWithinWatermark", "numRowsTotal": 11000,
             "numRowsDroppedByWatermark": 2, "customMetrics": {"numDroppedDuplicateRows": 7}},
            {"operatorName": "dedupeWithinWatermark", "numRowsTotal": 30000,
             "numRowsDroppedByWatermark": 0, "customMetrics": {"numDroppedDuplicateRows": 1}},
        ],
    })
    assert line == ("batch 4: 600,000 messages in, 8 duplicates dropped, 2 too late dropped, "
                    "41,000 keys remembered, watermark 2026-10-27T11:50:23.000Z")


class Stream:
    """The real job's steps (deduplicated -> write_batch) on a file source
    instead of Kafka. add() puts new messages in; run() processes everything
    new and stops, keeping state (seen keys, watermark) in the checkpoint like
    the real job."""

    def __init__(self, spark, tmp_path, delay="10 minutes"):
        from streaming.process_feeds import TOPIC_TABLES

        self.spark, self.delay, self.offset = spark, delay, 0
        self.output, self.checkpoint = str(tmp_path / "output"), str(tmp_path / "checkpoint")
        # One source folder per topic, like the job's one Kafka reader per topic.
        self.sources = {topic: tmp_path / "source" / topic for topic in TOPIC_TABLES}
        for folder in self.sources.values():
            folder.mkdir(parents=True)
        self.progress = []

    def add(self, messages):
        df = kafka_rows(self.spark, messages)
        # Unique offsets, like Kafka (kafka_rows numbers from 0 each time).
        df = df.withColumn("offset", df["offset"] + self.offset)
        self.offset += len(messages)
        for topic, folder in self.sources.items():
            df.filter(df["topic"] == topic).write.mode("append").parquet(str(folder))

    def run(self):
        from streaming.process_feeds import KAFKA_SCHEMA, deduplicated, write_batch

        streams = [self.spark.readStream.schema(KAFKA_SCHEMA).parquet(str(f)) for f in self.sources.values()]
        query = (
            deduplicated(streams, self.delay)
            .writeStream.foreachBatch(lambda df, batch_id: write_batch(df, batch_id, output_dir=self.output))
            .option("checkpointLocation", self.checkpoint)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        self.progress += query.recentProgress

    def rows(self, table):
        return self.spark.read.parquet(f"{self.output}/{table}").collect()

    def total(self, metric):
        """Sum of a dedup metric over all batches run so far."""
        def value(op):
            return op.numRowsDroppedByWatermark if metric == "late" else \
                op.customMetrics.get("numDroppedDuplicateRows", 0)
        return sum(value(op) for p in self.progress for op in p.stateOperators)


def minutes(m):
    """Unix seconds, m minutes after T0."""
    return int(T0 + 60 * m)


def test_duplicates_and_late_messages_are_dropped(spark, tmp_path):
    stream = Stream(spark, tmp_path)

    # Batch 1 at about T0. v1's feed was fetched twice without changing (same
    # feed_timestamp): a duplicate. The trip update e1 shares entity id "v1"
    # but is another topic, so it is not a duplicate. One message is not JSON.
    stream.add([
        ("vehicle_positions", vehicle(entity_id="v1", fetched_at=minutes(0), feed_timestamp=minutes(0) - 3)),
        ("vehicle_positions", vehicle(entity_id="v1", fetched_at=minutes(0.5), feed_timestamp=minutes(0) - 3)),
        ("vehicle_positions", vehicle(entity_id="v2", fetched_at=minutes(0.5), feed_timestamp=minutes(0.5) - 2)),
        ("trip_updates", trip_update([stop(1, "S1", minutes(5))], entity_id="v1",
                                     fetched_at=minutes(0), feed_timestamp=minutes(0) - 3)),
        ("vehicle_positions", "{not json"),
    ])
    stream.run()
    # Watermark now: newest fetched_at (0.5 min) - 10 min = -9.5 min.

    # Batch 2. v1 again with a new feed_timestamp: new data. The batch-1
    # duplicate arrives once more: dropped using the remembered key. v3 is
    # 5 minutes late (after the watermark): kept. v4 is 15 minutes late (before
    # the watermark): dropped. "future" claims a fetch time in 2030: rejected,
    # and it must not move the watermark.
    stream.add([
        ("vehicle_positions", vehicle(entity_id="v1", fetched_at=minutes(20), feed_timestamp=minutes(20) - 3)),
        ("vehicle_positions", vehicle(entity_id="v1", fetched_at=minutes(1), feed_timestamp=minutes(0) - 3)),
        ("vehicle_positions", vehicle(entity_id="v3", fetched_at=minutes(-5), feed_timestamp=minutes(-5) - 3)),
        ("vehicle_positions", vehicle(entity_id="v4", fetched_at=minutes(-15), feed_timestamp=minutes(-15) - 3)),
        ("vehicle_positions", vehicle(entity_id="future", fetched_at=minutes(60 * 24 * 1500))),
    ])
    stream.run()
    # Watermark now: 20 - 10 = 10 min (not 2030 minus 10 minutes).

    # Batch 3: v5 is 5 minutes behind the newest message: still accepted. Broken
    # JSON after the watermark has moved on is still rejected, not dropped as late.
    stream.add([("vehicle_positions", vehicle(entity_id="v5", fetched_at=minutes(15), feed_timestamp=minutes(15) - 3)),
                ("vehicle_positions", "{not json either")])
    stream.run()

    kept = sorted((r.entity_id, int(r.fetched_at.timestamp() - T0) // 60) for r in stream.rows("vehicle_positions"))
    assert kept == [("v1", 0), ("v1", 20), ("v2", 0), ("v3", -5), ("v5", 15)]
    assert [r.entity_id for r in stream.rows("trip_update_stop_times")] == ["v1"]
    assert sorted(r.reason for r in stream.rows("rejected")) == \
        ["fetched_at after kafka_timestamp", "invalid JSON", "invalid JSON"]
    assert stream.total("duplicates") == 2
    assert stream.total("late") == 1
    # Each message is read once (the earlier two-branch version read it twice).
    assert sum(p.numInputRows for p in stream.progress) == 12


def test_a_topic_read_ahead_does_not_make_the_other_late(spark, tmp_path):
    """Found in the full-day run: with one shared watermark, vehicle positions
    read an hour ahead made trip updates of the same time look late. Each topic
    has its own watermark and the lowest one counts."""
    stream = Stream(spark, tmp_path)
    stream.add([
        ("vehicle_positions", vehicle(entity_id=f"v{m}", fetched_at=minutes(m), feed_timestamp=minutes(m)))
        for m in (0, 30, 60)
    ] + [("trip_updates", trip_update([], entity_id="e0", fetched_at=minutes(0), feed_timestamp=minutes(0)))])
    stream.run()
    # Vehicles are at 60 min, trip updates only at 0 min.
    stream.add([("trip_updates", trip_update([], entity_id="e5", fetched_at=minutes(5), feed_timestamp=minutes(5)))])
    stream.run()

    assert sorted(r.entity_id for r in stream.rows("trip_update_stop_times")) == ["e0", "e5"]
    assert len(stream.rows("vehicle_positions")) == 3
    assert stream.total("late") == 0
