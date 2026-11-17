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
