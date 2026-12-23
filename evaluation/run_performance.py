"""Measure the streaming path (replay -> Kafka -> Spark -> Parquet) at several speeds.

Every run starts at the same moment of the archive, on empty topics, with its own
output folder (data/perf/<run>/). Needs Docker Desktop. DELETES and recreates the two
Kafka topics before each run (they only hold copies; the archive is in S3).
Then: python -m evaluation.analyse_performance

Usage:
    python -m evaluation.run_performance                 all runs, about 1 hour
    python -m evaluation.run_performance --only 10x 60x
"""
import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from infra.create_topics import BOOTSTRAP_SERVERS, PARTITIONS, TOPICS, ensure_topics

ROOT = Path(__file__).resolve().parent.parent
PERF_DIR = ROOT / "data" / "perf"
COMPOSE = ["docker", "compose", "-f", str(ROOT / "infra" / "docker-compose.yml")]
SPARK_CONTAINER = "perf-spark"
DATA_START = datetime(2026, 11, 2, 12, 0, tzinfo=timezone.utc)  # a Monday morning peak
SAMPLE_SECONDS = 5
DRAIN_SECONDS = 75  # after the last message: time for the batches in progress to finish

# speed: times real time (0 = no waiting); seconds: how long the replay lasts.
# backlog_hours: fill Kafka first, then let Spark work through it at full speed.
# container_disk: write inside the container instead of the shared Windows folder.
RUNS = {
    "1x": {"speed": 1, "trigger": 30, "seconds": 900},
    "1x_10s_batches": {"speed": 1, "trigger": 10, "seconds": 300},
    "1x_container_disk": {"speed": 1, "trigger": 10, "seconds": 300, "container_disk": True},
    "10x": {"speed": 10, "trigger": 30, "seconds": 900},
    "60x": {"speed": 60, "trigger": 30, "seconds": 600},
    "max": {"speed": 0, "backlog_hours": 3},
    "max_container_disk": {"speed": 0, "backlog_hours": 3, "container_disk": True},
}


def run(command, **kwargs):
    return subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", **kwargs)


def checked_run(command):
    result = run(command)
    if result.returncode:
        raise RuntimeError(f"{' '.join(command)}\n{result.stderr[-2000:]}")
    return result.stdout


def reset_topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    existing = [t for t in TOPICS if t in admin.list_topics(timeout=10).topics]
    if existing:
        for future in admin.delete_topics(existing, operation_timeout=30).values():
            future.result()
        while set(existing) & set(admin.list_topics(timeout=10).topics):
            time.sleep(0.5)
        time.sleep(2)
    ensure_topics(admin)


def messages_in_kafka(consumer):
    return sum(consumer.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1]
               for t in TOPICS for p in range(PARTITIONS))


def clock_offset():
    """Container clock minus laptop clock in seconds: Kafka times come from the
    laptop (producer), Spark's from the container."""
    before = time.time()
    container = float(checked_run(["docker", "exec", "kafka", "date", "+%s.%N"]))
    return container - (before + time.time()) / 2


def megabytes(text):
    """'1.5GiB' -> 1536.0"""
    for unit, factor in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024)):
        if text.endswith(unit):
            return float(text[:-3]) * factor
    return 0.0


def container_stats():
    """{container: (CPU %, memory MB)}; 100% = one logical CPU."""
    stats = {}
    for line in run(["docker", "stats", "--no-stream", "--format", "{{.Name}};{{.CPUPerc}};{{.MemUsage}}"]).stdout.splitlines():
        name, cpu, memory = line.split(";")
        if name in ("kafka", SPARK_CONTAINER) and cpu.endswith("%") and cpu != "--":
            stats[name] = (float(cpu.rstrip("%")), megabytes(memory.split(" / ")[0]))
    return stats


def start_spark(name, spec, folder):
    base = f"/tmp/{name}" if spec.get("container_disk") else f"data/perf/{name}"
    mode = ["--trigger-seconds", str(spec["trigger"])] if "trigger" in spec else ["--available-now"]
    checked_run([*COMPOSE, "run", "-d", "--name", SPARK_CONTAINER,
                 "-e", f"STREAM_OUTPUT_DIR={base}/output", "-e", f"STREAM_CHECKPOINT_DIR={base}/checkpoint",
                 "-e", f"STREAM_METRICS_FILE=data/perf/{name}/batches.jsonl",
                 "spark", "python3", "-m", "streaming.process_feeds", *mode])
    while "streaming from" not in (log := run(["docker", "logs", SPARK_CONTAINER]).stdout):
        if not spark_running():
            raise RuntimeError(f"Spark did not start: {log[-1000:]}")
        time.sleep(1)


def spark_running():
    return run(["docker", "inspect", "-f", "{{.State.Running}}", SPARK_CONTAINER]).stdout.strip() == "true"


def start_replay(spec, folder):
    length = timedelta(hours=spec["backlog_hours"]) if "backlog_hours" in spec else \
        timedelta(seconds=spec["seconds"] * spec["speed"])
    log = open(folder / "replay.log", "w", encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, "-m", "ingestion.replay_producer", "--no-download", "--speed", str(spec["speed"]),
         "--from", f"{DATA_START:%Y-%m-%dT%H:%M}", "--to", f"{DATA_START + length:%Y-%m-%dT%H:%M}"],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUNBUFFERED": "1"})


def measure(name, spec, consumer):
    folder = PERF_DIR / name
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    run(["docker", "rm", "-f", SPARK_CONTAINER])
    reset_topics()
    info = {"run": name, **spec, "clock_offset_s": clock_offset()}
    backlog_run = "backlog_hours" in spec

    if backlog_run:
        info["replay_started"] = time.time()
        if start_replay(spec, folder).wait():
            raise RuntimeError(f"replay failed, see {folder / 'replay.log'}")
        info["replay_ended"] = time.time()
        start_spark(name, spec, folder)
        replay = None
    else:
        start_spark(name, spec, folder)
        info["replay_started"] = time.time()
        replay = start_replay(spec, folder)

    with open(folder / "samples.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["time", "messages_in_kafka", "kafka_cpu", "kafka_mb", "spark_cpu", "spark_mb"])
        while True:
            started = time.time()
            stats = container_stats()
            writer.writerow([time.time(), messages_in_kafka(consumer),
                             *stats.get("kafka", ("", "")), *stats.get(SPARK_CONTAINER, ("", ""))])
            f.flush()
            if replay and "replay_ended" not in info and replay.poll() is not None:
                info["replay_ended"] = time.time()
                if replay.returncode:
                    raise RuntimeError(f"replay failed, see {folder / 'replay.log'}")
            if not spark_running():
                break  # a backlog run stops by itself when everything is processed
            if not backlog_run and time.time() - info.get("replay_ended", time.time()) > DRAIN_SECONDS:
                break
            time.sleep(max(0, SAMPLE_SECONDS - (time.time() - started)))

    exit_code = run(["docker", "inspect", "-f", "{{.State.ExitCode}}", SPARK_CONTAINER]).stdout.strip()
    logs = run(["docker", "logs", SPARK_CONTAINER])
    (folder / "spark.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
    if not spark_running() and (not backlog_run or exit_code != "0"):
        raise RuntimeError(f"Spark stopped (code {exit_code}), see {folder / 'spark.log'}")
    run(["docker", "rm", "-f", SPARK_CONTAINER])
    info["messages_sent"] = messages_in_kafka(consumer)
    (folder / "run.json").write_text(json.dumps(info, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", nargs="+", choices=RUNS, default=list(RUNS))
    parser.add_argument("--seconds", type=int, help="shorter runs, only to try the script")
    args = parser.parse_args()

    checked_run([*COMPOSE, "up", "-d", "--wait", "kafka"])
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP_SERVERS, "group.id": "performance", "enable.auto.commit": False})
    for name in args.only:
        spec = dict(RUNS[name])
        if args.seconds:
            spec.update({"backlog_hours": args.seconds / 3600} if "backlog_hours" in spec else {"seconds": args.seconds})
        print(f"{datetime.now():%H:%M:%S} {name}: started", flush=True)
        measure(name, spec, consumer)
        print(f"{datetime.now():%H:%M:%S} {name}: finished", flush=True)
    consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
