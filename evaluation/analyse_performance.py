"""Turn the measurements of run_performance into tables and charts in evaluation/results/.

Usage:
    python -m evaluation.analyse_performance
"""
import json
import sys
from datetime import datetime
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd

from evaluation.run_performance import PERF_DIR, RUNS

RESULTS_DIR = Path(__file__).parent / "results"
WARM_UP_SECONDS = 60  # batches started earlier include Spark's start-up and are left out
BLUE = "#257de0"


def batch_table(lines, clock_offset):
    """One row per micro-batch from Spark's progress reports; times in laptop clock (Unix seconds)."""
    rows = []
    for p in map(json.loads, lines):
        if not p["numInputRows"]:
            continue
        d = p["durationMs"]
        start = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp() - clock_offset
        rows.append({"batch": p["batchId"], "start": start, "end": start + d["triggerExecution"] / 1000,
                     "messages": p["numInputRows"], "seconds": d["triggerExecution"] / 1000,
                     "work_seconds": d.get("addBatch", 0) / 1000,
                     "keys": sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", []))})
    return pd.DataFrame(rows).drop_duplicates("batch", keep="last")


def latencies(sent, batches):
    """Seconds from a message's arrival in Kafka to the end of its batch, when its rows can be read.
    Messages still waiting when the run ends have no latency, so an overloaded run looks better than it is.
    sent: one row per message with `batch` and `sent` (Unix seconds)."""
    return (sent.merge(batches[["batch", "end"]], on="batch").eval("end - sent"))


def sent_messages(folder):
    """Batch and Kafka time of every message in the output (one row per message, not per stop)."""
    parts = []
    for table in ("vehicle_positions", "trip_update_stop_times"):
        if list((folder / "output" / table).glob("**/*.parquet")):
            parts.append(duckdb.sql(f"""
                SELECT DISTINCT entity_id, fetched_at, batch, epoch(kafka_timestamp) AS sent
                FROM read_parquet('{(folder / 'output' / table).as_posix()}/**/*.parquet', hive_partitioning = true)
                """).df()[["batch", "sent"]])
    return pd.concat(parts) if parts else pd.DataFrame(columns=["batch", "sent"])


def backlog(samples, batches):
    """Messages in Kafka that no finished batch has processed yet, at every sample."""
    done = [batches.loc[batches["end"] <= t, "messages"].sum() for t in samples["time"]]
    return samples["messages_in_kafka"] - done


def summarise(info, samples, batches, latency):
    replay_seconds = info["replay_ended"] - info["replay_started"]
    during = samples[samples["time"] >= batches["start"].min()]
    row = {
        "run": info["run"],
        "messages_sent": info["messages_sent"],
        "sent_per_second": info["messages_sent"] / replay_seconds,
        "batches": len(batches),
        # what Spark can process per second of work, not how much arrived
        "processed_per_busy_second": batches["messages"].sum() / batches["seconds"].sum(),
        "median_batch_seconds": batches["seconds"].median(),
        "max_batch_seconds": batches["seconds"].max(),
        # reading, calculating and writing the rows; the rest is Spark's bookkeeping
        "work_share": batches["work_seconds"].sum() / batches["seconds"].sum(),
    }
    if "backlog_hours" not in info:
        at_end = samples.loc[samples["time"] <= info["replay_ended"] + 5, "backlog"]
        row["backlog_at_end"] = at_end.iloc[-1]
    if latency is not None and len(latency):
        row |= {"latency_median_s": latency.median(), "latency_p95_s": latency.quantile(0.95),
                "latency_max_s": latency.max()}
    for column in ("kafka_cpu", "spark_cpu"):
        row[f"{column}_mean"] = during[column].mean()
    for column in ("kafka_mb", "spark_mb"):
        row[f"{column}_max"] = during[column].max()
    return row


def load_run(folder):
    info = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    batches = batch_table((folder / "batches.jsonl").read_text(encoding="utf-8").splitlines(), info["clock_offset_s"])
    samples = pd.read_csv(folder / "samples.csv")
    samples["backlog"] = backlog(samples, batches)
    latency = None
    if "backlog_hours" in info:
        steady = batches
    else:
        steady = batches[batches["start"] >= info["replay_started"] + WARM_UP_SECONDS]
        if (folder / "output").exists():  # a container_disk run leaves no output to read
            latency = latencies(sent_messages(folder), steady)
    origin = info["replay_started"] if "backlog_hours" not in info else batches["start"].min()
    for table in (batches, samples):
        table.insert(0, "run", info["run"])
    batches["minute"] = (batches["start"] - origin) / 60
    samples["minute"] = (samples["time"] - origin) / 60
    return summarise(info, samples, steady, latency), batches, samples


def charts(summary, batches, samples):
    timed = [r for r in summary["run"] if not r.startswith("max")]
    in_order = alt.Y("run:N", sort=list(summary["run"]), title=None)
    lag = samples[samples["run"].isin(timed) & (samples["minute"] >= 0)]
    yield "backlog", alt.Chart(lag).mark_line(color=BLUE, strokeWidth=2).encode(
        x=alt.X("minute:Q", title="Minutes since the replay started"),
        y=alt.Y("backlog:Q", title="Messages waiting"),
        facet=alt.Facet("run:N", sort=timed, columns=2, title=None),
    ).properties(width=300, height=140).resolve_scale(y="independent", x="independent")

    delay = summary[summary["run"].isin(timed)].dropna(subset="latency_median_s").melt("run", ["latency_median_s", "latency_p95_s"], "measure", "seconds")
    delay["measure"] = delay["measure"].map({"latency_median_s": "median", "latency_p95_s": "95th percentile"})
    base = alt.Chart(delay).encode(x=alt.X("seconds:Q", title="Seconds from Kafka to readable Parquet"),
                                   y=alt.Y("measure:N", sort=["median", "95th percentile"], title=None))
    yield "latency", alt.layer(base.mark_bar(color=BLUE, size=14, cornerRadiusEnd=4),
                               base.mark_text(align="left", dx=4).encode(text=alt.Text("seconds:Q", format=",.0f"))
                               ).properties(width=420, height=50).facet(row=alt.Row("run:N", sort=timed, title=None, header=alt.Header(labelAngle=0, labelAlign="left")))

    base = alt.Chart(summary).encode(x=alt.X("processed_per_busy_second:Q", title="Messages processed per second of batch time"),
                                     y=in_order)
    yield "throughput", alt.layer(base.mark_bar(color=BLUE, size=16, cornerRadiusEnd=4),
                                  base.mark_text(align="left", dx=4).encode(
                                      text=alt.Text("processed_per_busy_second:Q", format=",.0f"))
                                  ).properties(width=420, height=180)

    yield "batch_time", alt.Chart(batches).mark_circle(color=BLUE, size=60, opacity=0.7).encode(
        x=alt.X("messages:Q", title="Messages in the batch"), y=alt.Y("seconds:Q", title="Batch time (s)"),
        facet=alt.Facet("run:N", sort=list(summary["run"]), columns=3, title=None),
    ).properties(width=200, height=140).resolve_scale(x="independent", y="independent")


def main():
    rows, all_batches, all_samples = [], [], []
    for name in RUNS:
        if (PERF_DIR / name / "run.json").exists():
            row, batches, samples = load_run(PERF_DIR / name)
            rows.append(row), all_batches.append(batches), all_samples.append(samples)
    if not rows:
        print("no measurements: run evaluation.run_performance first", file=sys.stderr)
        return 1
    summary, batches, samples = pd.DataFrame(rows), pd.concat(all_batches), pd.concat(all_samples)
    RESULTS_DIR.mkdir(exist_ok=True)
    for name, table in (("summary", summary), ("batches", batches), ("samples", samples)):
        table.round(3).to_csv(RESULTS_DIR / f"{name}.csv", index=False)
    for name, chart in charts(summary, batches, samples):
        chart.save(RESULTS_DIR / f"{name}.png", scale_factor=2)
    print(summary.round(2).T.to_string(header=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
