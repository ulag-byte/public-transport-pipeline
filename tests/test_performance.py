import json

import pandas as pd
import pytest

from evaluation import analyse_performance as a
from evaluation.run_performance import megabytes


def progress(batch, second, messages, ms):
    return json.dumps({"batchId": batch, "timestamp": f"2026-12-23T12:00:{second:02d}.000Z", "numInputRows": messages,
                       "durationMs": {"triggerExecution": ms, "addBatch": ms // 2},
                       "stateOperators": [{"numRowsTotal": 7}]})


@pytest.fixture()
def batches():
    # Batch 0 runs 12:00:00-12:00:10, batch 1 12:00:30-12:00:50; an empty trigger is ignored.
    return a.batch_table([progress(0, 0, 100, 10_000), progress(1, 30, 300, 20_000), progress(2, 59, 0, 5)], 0)


def test_batches_use_the_laptop_clock(batches):
    assert list(batches["messages"]) == [100, 300]
    assert list(batches["end"] - batches["start"]) == [10, 20]
    ahead = a.batch_table([progress(0, 0, 100, 10_000)], clock_offset=2)  # container clock 2 s ahead
    assert batches["start"][0] - ahead["start"][0] == 2


def test_latency_runs_until_the_batch_is_finished(batches):
    t0 = batches["start"][0]
    sent = pd.DataFrame({"batch": [0, 1, 1], "sent": [t0 - 5, t0 + 1, t0 + 29]})
    assert list(a.latencies(sent, batches)) == [15, 49, 21]


def test_backlog_is_what_no_finished_batch_has_processed(batches):
    t0 = batches["start"][0]
    samples = pd.DataFrame({"time": [t0 + 5, t0 + 10, t0 + 40, t0 + 60], "messages_in_kafka": [100, 250, 400, 450]})
    assert list(a.backlog(samples, batches)) == [100, 150, 300, 50]


def test_throughput_counts_only_the_time_spark_worked(batches):
    t0 = batches["start"][0]
    samples = pd.DataFrame({"time": [t0, t0 + 40], "backlog": [10, 20], "kafka_cpu": [10.0, 30.0],
                            "spark_cpu": [100.0, 300.0], "kafka_mb": [500.0, 600.0], "spark_mb": [1.0, 2.0]})
    info = {"run": "10x", "messages_sent": 400, "replay_started": t0, "replay_ended": t0 + 40}
    row = a.summarise(info, samples, batches, pd.Series([1.0, 3.0]))
    assert row["sent_per_second"] == 10
    assert row["processed_per_busy_second"] == pytest.approx(400 / 30)
    assert (row["backlog_at_end"], row["spark_cpu_mean"], row["kafka_mb_max"]) == (20, 200, 600)


def test_docker_memory_text():
    assert (megabytes("1.5GiB"), megabytes("512MiB")) == (1536, 512)
