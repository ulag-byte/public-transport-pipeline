"""Tests against the local Kafka broker (infra/docker-compose.yml).

Skipped automatically when Kafka isn't running, so the normal test run never
depends on Docker. Each test uses its own temporary topic and deletes it
afterwards; the real topics are never touched.
"""

import json
import uuid

import pytest
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, ConfigResource

from infra.create_topics import BOOTSTRAP_SERVERS, TOPIC_CONFIG, ensure_topics


def kafka_is_running():
    # A generous limit: a check that gives up too early skips the tests
    # although Kafka is running, which looks like a pass.
    try:
        AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS}).list_topics(timeout=5)
        return True
    except KafkaException:
        return False


pytestmark = pytest.mark.skipif(
    not kafka_is_running(),
    reason="Kafka is not running (start it: docker compose -f infra/docker-compose.yml up -d)",
)


@pytest.fixture
def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})


@pytest.fixture
def temp_topic(admin):
    name = f"test_{uuid.uuid4().hex[:12]}"
    yield name
    for future in admin.delete_topics([name], operation_timeout=10).values():
        try:
            future.result()
        except KafkaException:
            pass  # the test may have failed before creating it


def test_topics_are_created_with_partitions_and_retention(admin, temp_topic):
    created, updated = ensure_topics(admin, topics=[temp_topic])
    assert (created, updated) == ([temp_topic], [])

    metadata = admin.list_topics(topic=temp_topic, timeout=10).topics[temp_topic]
    assert len(metadata.partitions) == 3

    configs = admin.describe_configs([ConfigResource("topic", temp_topic)])
    values = next(iter(configs.values())).result()
    for name, expected in TOPIC_CONFIG.items():
        assert values[name].value == expected


def test_running_twice_creates_nothing_new(admin, temp_topic):
    ensure_topics(admin, topics=[temp_topic])
    created, updated = ensure_topics(admin, topics=[temp_topic])
    assert (created, updated) == ([], [temp_topic])


def test_message_round_trip(admin, temp_topic):
    ensure_topics(admin, topics=[temp_topic])
    message = {"city": "city_a", "vehicle_id": "v1", "latitude": 42.35}

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    producer.produce(temp_topic, key="city_a:v1", value=json.dumps(message))
    assert producer.flush(10) == 0  # 0 = every message delivered

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": f"test-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([temp_topic])
    try:
        received = None
        for _ in range(30):
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                received = msg
                break
    finally:
        consumer.close()

    assert received is not None, "no message read back within 30 s"
    assert received.key() == b"city_a:v1"
    assert json.loads(received.value()) == message
