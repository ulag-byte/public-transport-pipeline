"""Tests for the replay producer.

The message, timeline and pacing tests need no Kafka. The last test replays
into temporary topics on the local broker and is skipped if Kafka isn't running.
"""

import json
import uuid

import pytest
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient
from google.transit import gtfs_realtime_pb2 as rt

from infra.create_topics import BOOTSTRAP_SERVERS, ensure_topics
from ingestion.replay_producer import (
    PRODUCER_CONFIG,
    Pacer,
    Sender,
    archive_timeline,
    replay,
    trip_update_messages,
    vehicle_position_messages,
)
from tests.feed_builders import DAY, trip_update_feed, unix, vehicle_feed, write_raw


def parse(data):
    feed = rt.FeedMessage()
    feed.ParseFromString(data)
    return feed


def test_vehicle_messages_are_keyed_by_city_and_vehicle():
    feed = parse(vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.35, -71.06), ("v2", "T2", 42.36, -71.05)]))

    messages = list(vehicle_position_messages("city_a", unix(12, 0, 23), feed))

    assert [key for key, _ in messages] == ["city_a:v1", "city_a:v2"]
    first = messages[0][1]
    assert first["city"] == "city_a"
    assert first["fetched_at"] == unix(12, 0, 23)
    assert first["feed_timestamp"] == unix(12, 0, 20)
    assert (first["vehicle_id"], first["trip_id"], first["current_status"]) == ("v1", "T1", "STOPPED_AT")
    assert first["bearing"] is None  # not sent in the feed -> null, not 0
    json.dumps(first)  # must be valid JSON


def test_trip_update_is_one_message_with_its_stops_inside():
    feed = parse(trip_update_feed(unix(12, 0, 20)))

    messages = dict(trip_update_messages("city_a", unix(12, 0, 23), feed))

    assert list(messages) == ["city_a:T1", "city_a:T2"]
    stops = messages["city_a:T1"]["stop_time_updates"]
    assert [(s["stop_sequence"], s["stop_id"], s["arrival_time"]) for s in stops] == [
        (1, "S1", unix(12, 1, 20)), (2, "S2", unix(12, 3, 20)),
    ]
    assert stops[0]["departure_time"] is None
    cancelled = messages["city_a:T2"]
    assert cancelled["trip_schedule_relationship"] == "CANCELED"
    assert cancelled["stop_time_updates"] == []


def test_timeline_merges_feeds_in_fetch_time_order(tmp_path):
    write_raw(tmp_path, "trip_updates", "20261027T120053Z", trip_update_feed(unix(12, 0, 50)))
    write_raw(tmp_path, "vehicle_positions", "20261027T120023Z", vehicle_feed(unix(12, 0, 20), []))
    write_raw(tmp_path, "vehicle_positions", "20261027T120053Z", vehicle_feed(unix(12, 0, 50), []))
    write_raw(tmp_path, "trip_updates", "20261027T120023Z", trip_update_feed(unix(12, 0, 20)))
    cities = {"city_a": {"realtime_feeds": {"vehicle_positions": "x", "trip_updates": "y"}}}

    timeline = archive_timeline(cities, [DAY], tmp_path)

    assert [(t - unix(12, 0, 0), feed) for t, _, feed, _ in timeline] == [
        (23, "trip_updates"), (23, "vehicle_positions"), (53, "trip_updates"), (53, "vehicle_positions"),
    ]


def test_timeline_can_be_cut_to_a_time_window(tmp_path):
    for second in (23, 53):
        write_raw(tmp_path, "trip_updates", f"20261027T1200{second}Z", trip_update_feed(unix(12, 0, second)))
    cities = {"city_a": {"realtime_feeds": {"trip_updates": "y"}}}
    timeline = archive_timeline(cities, [DAY], tmp_path, start=unix(12, 0, 23), end=unix(12, 0, 53))
    assert [t for t, *_ in timeline] == [unix(12, 0, 23)]  # start included, end not


class FakeClock:
    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(round(seconds, 3))
        self.now += seconds


def test_pacer_plays_30_seconds_in_half_a_second_at_speed_60():
    clock = FakeClock()
    pacer = Pacer(60, clock=clock.time, sleep=clock.sleep)

    pacer.wait_for(0)     # first file: sent at once
    pacer.wait_for(30)    # 30 s of data later -> 0.5 s later
    pacer.wait_for(60)

    assert clock.slept == [0.5, 0.5]


def test_pacer_reports_how_far_behind_it_is():
    clock = FakeClock()
    pacer = Pacer(60, clock=clock.time, sleep=clock.sleep)
    pacer.wait_for(0)
    clock.now += 2.0  # sending the first file took 2 s

    behind = pacer.wait_for(30)  # was due after 0.5 s

    assert behind == pytest.approx(1.5)
    assert clock.slept == []


def test_speed_zero_never_waits():
    clock = FakeClock()
    pacer = Pacer(0, clock=clock.time, sleep=clock.sleep)
    for t in (0, 30, 60):
        assert pacer.wait_for(t) == 0
    assert clock.slept == []


def kafka_is_running():
    try:
        AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS}).list_topics(timeout=5)
        return True
    except KafkaException:
        return False


@pytest.mark.skipif(not kafka_is_running(), reason="Kafka is not running")
def test_replay_into_kafka(tmp_path):
    write_raw(tmp_path, "vehicle_positions", "20261027T120023Z",
              vehicle_feed(unix(12, 0, 20), [("v1", "T1", 42.0, -71.0), ("v2", "T2", 42.1, -71.1)]))
    write_raw(tmp_path, "vehicle_positions", "20261027T120053Z",
              vehicle_feed(unix(12, 0, 50), [("v1", "T1", 42.01, -71.0)]))
    write_raw(tmp_path, "trip_updates", "20261027T120023Z", trip_update_feed(unix(12, 0, 20)))
    write_raw(tmp_path, "trip_updates", "20261027T120053Z", b"", compress=True)  # empty file
    cities = {"city_a": {"realtime_feeds": {"vehicle_positions": "x", "trip_updates": "y"}}}

    suffix = uuid.uuid4().hex[:8]
    topics = {"vehicle_positions": f"test_vp_{suffix}", "trip_updates": f"test_tu_{suffix}"}
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    ensure_topics(admin, topics=list(topics.values()))
    try:
        sender = Sender(Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, **PRODUCER_CONFIG}), topics)
        report = replay(archive_timeline(cities, [DAY], tmp_path), sender, Pacer(0), progress=lambda _: None)

        assert report["sent"] == {topics["vehicle_positions"]: 3, topics["trip_updates"]: 2}
        assert (report["empty"], report["failed"], report["delivery_errors"]) == (1, 0, 0)

        consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"test-{suffix}",
            "auto.offset.reset": "earliest",
        })
        consumer.subscribe([topics["vehicle_positions"]])
        received = []
        try:
            for _ in range(30):
                msg = consumer.poll(1.0)
                if msg is not None and not msg.error():
                    received.append((msg.key().decode(), json.loads(msg.value())))
                if len(received) == 3:
                    break
        finally:
            consumer.close()

        # v1's two positions share a key, so they are in one partition, in order.
        v1 = [m["latitude"] for key, m in received if key == "city_a:v1"]
        assert v1 == pytest.approx([42.0, 42.01], abs=1e-4)
    finally:
        for future in admin.delete_topics(list(topics.values()), operation_timeout=10).values():
            try:
                future.result()
            except KafkaException:
                pass
