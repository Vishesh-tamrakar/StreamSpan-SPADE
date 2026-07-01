#!/usr/bin/env python3
import csv
import json
import os
import re
import subprocess
import time
from pathlib import Path


BASE = Path(__file__).resolve().parents[1]
CONFIG_PATH = BASE / "config.properties"
OUT_DIR = BASE / "scratch" / "flink_deltadelta_table"
RESULTS_JSON = OUT_DIR / "results.json"
RESULTS_MD = OUT_DIR / "results_table.md"
KAFKA_TOPICS = "/tmp/kafka_2.13-3.9.1/bin/kafka-topics.sh"
FLINK = "/opt/flink/bin/flink"
FLINK_CONF_DIR = str(BASE / "flink_conf")
FLINK_LOG_DIR = "/tmp/flink-log"
DATASET_VERSION = os.environ.get("DATASET_VERSION", "v1").lower()
REPLAY_SCRIPT = BASE / "replay_dataset_to_kafka.py"

PARTITIONS = 12
WINDOW_MS = 1000
DELTA = "1"
L = "1"
LS = "1"
LE = "1"
TAU = "1"
DELTA_DELTAS = ["0.1", "0.01", "1"]
SCENARIOS = ["A", "X"]
STRATEGIES = [("adwin", "ADWIN"), ("proposed", "PROPOSED")]

if DATASET_VERSION not in {"v1", "v2", "v3"}:
    raise ValueError("DATASET_VERSION must be one of: v1, v2, v3")


def run_cmd(args, cwd=BASE, timeout=180, check=False):
    env = os.environ.copy()
    env["FLINK_CONF_DIR"] = FLINK_CONF_DIR
    env["FLINK_LOG_DIR"] = FLINK_LOG_DIR
    res = subprocess.run(
        args,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and res.returncode != 0:
        raise RuntimeError(
            f"Command failed ({res.returncode}): {' '.join(args)}\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    return res


def active_job_ids():
    res = run_cmd([FLINK, "list"], timeout=45)
    ids = []
    for line in res.stdout.splitlines():
        if "RUNNING" in line or "RESTARTING" in line or "CREATED" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                ids.append(match.group(1))
    return ids


def cancel_jobs():
    for job_id in active_job_ids():
        run_cmd([FLINK, "cancel", job_id], timeout=45)
    deadline = time.time() + 20
    while time.time() < deadline and active_job_ids():
        time.sleep(0.5)


def list_topics():
    return run_cmd([KAFKA_TOPICS, "--bootstrap-server", "localhost:9092", "--list"], timeout=45).stdout.splitlines()


def delete_topic(topic):
    if topic in list_topics():
        run_cmd([KAFKA_TOPICS, "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic], timeout=45)
        deadline = time.time() + 30
        while time.time() < deadline and topic in list_topics():
            time.sleep(0.5)


def create_topic(topic):
    delete_topic(topic)
    run_cmd(
        [
            KAFKA_TOPICS,
            "--bootstrap-server",
            "localhost:9092",
            "--create",
            "--topic",
            topic,
            "--partitions",
            str(PARTITIONS),
            "--replication-factor",
            "1",
        ],
        timeout=45,
        check=True,
    )


def dataset_csv(scenario):
    return BASE / "datasets" / DATASET_VERSION / f"dataset_{scenario}.csv"


def replay_dataset(scenario, topic):
    return run_cmd(
        [
            "python3",
            str(REPLAY_SCRIPT),
            "--dataset-version",
            DATASET_VERSION,
            "--scenario",
            scenario,
            "--topic",
            topic,
            "--bootstrap-server",
            "localhost:9092",
        ],
        cwd=BASE,
        timeout=180,
        check=True,
    )


def set_config(strategy, run_id, scenario, topic, topic_out, delta_delta, metrics_path):
    keep = []
    skip = {
        "watermark.strategy",
        "run.id",
        "scenario.id",
        "topics.input",
        "topics.output",
        "window.size.ms",
        "adwin.delta",
        "adwin.deltaDelta",
        "adwin.deltadelta",
        "threshold.l",
        "threshold.l_s",
        "threshold.l_c",
        "threshold.tau",
        "warmup.limit",
        "kafka.bootstrap.servers",
        "metrics.path",
        "flink.parallelism",
        "kafka.group.id",
        "dataset.version",
        "dataset.path",
    }
    for line in CONFIG_PATH.read_text().splitlines():
        if "=" not in line:
            keep.append(line)
            continue
        key = line.split("=", 1)[0].strip()
        if key not in skip:
            keep.append(line)

    values = [
        "kafka.bootstrap.servers=localhost:9092",
        f"dataset.version={DATASET_VERSION}",
        f"dataset.path={dataset_csv(scenario)}",
        f"watermark.strategy={strategy}",
        f"run.id={run_id}",
        f"scenario.id={scenario}",
        f"topics.input={topic}",
        f"topics.output={topic_out}",
        f"window.size.ms={WINDOW_MS}",
        f"adwin.delta={DELTA}",
        f"adwin.deltaDelta={delta_delta}",
        f"threshold.l={L}",
        f"threshold.l_s={LS}",
        f"threshold.l_c={LE}",
        f"threshold.tau={TAU}",
        "warmup.limit=30",
        f"metrics.path={metrics_path}",
        f"flink.parallelism={PARTITIONS}",
        f"kafka.group.id=watermark-processor-{run_id}",
    ]
    CONFIG_PATH.write_text("\n".join(keep + values) + "\n")


def wait_running(timeout=45):
    deadline = time.time() + timeout
    while time.time() < deadline:
        ids = active_job_ids()
        if ids:
            return ids[0]
        time.sleep(0.5)
    return None


def submit_job():
    res = run_cmd(["./run.sh", "dependencies"], timeout=120, check=True)
    match = re.search(r"JobID\s+([0-9a-f]{32})", res.stdout + res.stderr)
    return match.group(1) if match else wait_running()


def to_int(row, key):
    try:
        return int(float(row.get(key) or 0))
    except ValueError:
        return 0


def to_float(row, key):
    try:
        return float(row.get(key) or 0.0)
    except ValueError:
        return 0.0


def parse_metrics(metrics_path, run_id, strategy_label, scenario, delta_delta):
    status_rows = []
    window_delays = []
    with metrics_path.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") != run_id:
                continue
            if row.get("strategy", "").endswith("-window"):
                window_delays.append(to_float(row, "avg_window_delay"))
            else:
                status_rows.append(row)

    slots = [0] * PARTITIONS
    finals = [None] * PARTITIONS
    for row in status_rows:
        count = to_int(row, "total_processed_events")
        candidates = [(count - last, idx) for idx, last in enumerate(slots) if count > last]
        if candidates:
            _, idx = min(candidates)
        else:
            idx = slots.index(min(slots))
        slots[idx] = count
        finals[idx] = row

    final_rows = [row for row in finals if row]
    processed = sum(to_int(row, "total_processed_events") for row in final_rows)
    dropped = sum(to_int(row, "dropped_events") for row in final_rows)
    drift = sum(to_int(row, "drift_count") for row in final_rows)
    throughputs = [to_float(row, "throughput") for row in status_rows if to_float(row, "throughput") > 0]
    delay = sum(window_delays) / len(window_delays) if window_delays else 0.0

    return {
        "Strategy": strategy_label,
        "Scen.": scenario,
        "Win": WINDOW_MS,
        "DeltaDelta": float(delta_delta),
        "l": 1.0 if strategy_label == "ADWIN" else "-",
        "ls": "-" if strategy_label == "ADWIN" else 1.0,
        "le": "-" if strategy_label == "ADWIN" else 1.0,
        "tau": "-" if strategy_label == "ADWIN" else 1.0,
        "Processed": processed,
        "Drop %": (dropped * 100.0 / processed) if processed else 0.0,
        "Tput": sum(throughputs) / len(throughputs) if throughputs else 0.0,
        "Delay": delay,
        "Drift": drift,
        "run_id": run_id,
        "metrics_path": str(metrics_path),
        "status_rows": len(status_rows),
        "window_fires": len(window_delays),
    }


def write_table(rows):
    header = "| Strategy | Scen. | Win | ∆δ | l | ls | le | τ | Processed | Drop % | Tput | Delay | Drift |"
    sep = "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    lines = [header, sep]
    for row in rows:
        lines.append(
            "| {} | {} | {} | {:.2g} | {} | {} | {} | {} | {} | {:.2f} | {:.0f} | {:.1f} | {} |".format(
                row["Strategy"],
                row["Scen."],
                row["Win"],
                row["DeltaDelta"],
                row["l"],
                row["ls"],
                row["le"],
                row["tau"],
                row["Processed"],
                row["Drop %"],
                row["Tput"],
                row["Delay"],
                row["Drift"],
            )
        )
    RESULTS_MD.write_text("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def run_one(strategy, label, scenario, delta_delta):
    dd_tag = delta_delta.replace(".", "p")
    run_id = f"flink-{strategy}-{scenario}-{DATASET_VERSION}-w{WINDOW_MS}-delta1-dd{dd_tag}-l1"
    topic = f"topic-{run_id}"
    topic_out = f"{topic}-out"
    run_dir = OUT_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = run_dir / "metrics.csv"
    if metrics_path.exists():
        metrics_path.unlink()

    print(f"\n=== {label} scen={scenario} win={WINDOW_MS} deltaDelta={delta_delta} ===", flush=True)
    cancel_jobs()
    create_topic(topic)
    create_topic(topic_out)
    set_config(strategy, run_id, scenario, topic, topic_out, delta_delta, metrics_path)
    job_id = submit_job()
    if not job_id:
        raise RuntimeError(f"{run_id}: Flink job did not start")
    print(f"job_id={job_id}", flush=True)

    replay_dataset(scenario, topic)
    print("producer_done=true", flush=True)

    last_size = -1
    stable_since = None
    deadline = time.time() + 90
    while time.time() < deadline:
        if metrics_path.exists():
            size = metrics_path.stat().st_size
            if size > 0 and size == last_size:
                stable_since = stable_since or time.time()
                if time.time() - stable_since >= 8:
                    break
            else:
                stable_since = None
                last_size = size
        time.sleep(1)

    row = parse_metrics(metrics_path, run_id, label, scenario, delta_delta)
    row["job_id"] = job_id
    print(json.dumps(row, indent=2), flush=True)
    cancel_jobs()
    delete_topic(topic)
    delete_topic(topic_out)
    return row


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if RESULTS_JSON.exists():
        rows = json.loads(RESULTS_JSON.read_text())
    else:
        rows = []
    done = {row["run_id"] for row in rows}
    try:
        for scenario in SCENARIOS:
            for delta_delta in DELTA_DELTAS:
                for strategy, label in STRATEGIES:
                    dd_tag = delta_delta.replace(".", "p")
                    run_id = f"flink-{strategy}-{scenario}-{DATASET_VERSION}-w{WINDOW_MS}-delta1-dd{dd_tag}-l1"
                    if run_id not in done:
                        rows.append(run_one(strategy, label, scenario, delta_delta))
                        RESULTS_JSON.write_text(json.dumps(rows, indent=2) + "\n")
                        done.add(run_id)
                    write_table(rows)
    finally:
        cancel_jobs()
    write_table(rows)


if __name__ == "__main__":
    main()
