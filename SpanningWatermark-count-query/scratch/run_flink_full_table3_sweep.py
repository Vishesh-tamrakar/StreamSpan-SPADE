#!/usr/bin/env python3
import csv
import json
import os
import re
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle


BASE = Path(__file__).resolve().parents[1]
CONFIG_PATH = BASE / "config.properties"
SWEEP_LABEL = os.environ.get("TABLE3_SWEEP_LABEL", "flink_full_table3_sweep")
PDF_BASENAME = os.environ.get("TABLE3_PDF_BASENAME", "flink_full_table3_results.pdf")
OUT_DIR = BASE / "scratch" / SWEEP_LABEL
RESULTS_JSON = OUT_DIR / "results.json"
RESULTS_MD = OUT_DIR / "results_table.md"
SUMMARY_MD = OUT_DIR / "results_summary.md"
RESULTS_PDF = OUT_DIR / PDF_BASENAME
KAFKA_TOPICS = "/tmp/kafka_2.13-3.9.1/bin/kafka-topics.sh"
KAFKA_DELETE_RECORDS = "/tmp/kafka_2.13-3.9.1/bin/kafka-delete-records.sh"
KAFKA_GET_OFFSETS = "/tmp/kafka_2.13-3.9.1/bin/kafka-get-offsets.sh"
FLINK = "/opt/flink/bin/flink"
TASKMANAGER = "/opt/flink/bin/taskmanager.sh"
FLINK_CONF_DIR = os.environ.get("FLINK_CONF_DIR", str(BASE / "flink_conf"))
FLINK_LOG_DIR = "/tmp/flink-log"
KAFKA_ADMIN_TIMEOUT = int(os.environ.get("KAFKA_ADMIN_TIMEOUT", "180"))
CLEAN_RUN_DIRS = os.environ.get("TABLE3_KEEP_RUN_DIRS", "0").strip().lower() not in {"1", "true", "yes"}
TASKMANAGER_RESTART_EVERY = int(os.environ.get("TABLE3_TASKMANAGER_RESTART_EVERY", "10"))
DATASET_VERSIONS = [
    s.strip().lower()
    for s in os.environ.get("DATASET_VERSIONS", os.environ.get("DATASET_VERSION", "v1")).split(",")
    if s.strip()
]
REPLAY_SCRIPT = BASE / "replay_dataset_to_kafka.py"

PARTITIONS = 10
DELTA = "1"
DELTA_DELTAS = ["1", "0.1", "0.01"]
THRESHOLDS = ["1", "0.1", "0.01"]
TAUS = ["1", "0.5", "0.1"]
WINDOWS = [100, 1000]
SCENARIOS = [s.strip().upper() for s in os.environ.get("TABLE3_SCENARIOS", "A,X").split(",") if s.strip()]
STRATEGIES = [s.strip().lower() for s in os.environ.get("TABLE3_STRATEGIES", "adwin,proposed").split(",") if s.strip()]
EXPECTED_SIGNAL_COUNTS = {}
KNOWN_TOPICS = set()

if any(version not in {"v1", "v2", "v3"} for version in DATASET_VERSIONS):
    raise ValueError("DATASET_VERSIONS/DATASET_VERSION must contain only: v1, v2, v3")
if any(s not in {"A", "X"} for s in SCENARIOS):
    raise ValueError("TABLE3_SCENARIOS must contain only A and/or X")
if any(s not in {"adwin", "proposed"} for s in STRATEGIES):
    raise ValueError("TABLE3_STRATEGIES must contain only adwin and/or proposed")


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


def tag(value):
    return value.replace(".", "p")


def fmt_num(value, places=1):
    if value == "-":
        return "-"
    return f"{float(value):.{places}f}"


def active_job_ids():
    try:
        res = run_cmd([FLINK, "list"], timeout=8)
    except subprocess.TimeoutExpired:
        return []
    ids = []
    for line in res.stdout.splitlines():
        if "RUNNING" in line or "RESTARTING" in line or "CREATED" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                ids.append(match.group(1))
    return ids


def rest_json(path, timeout=2):
    with urllib.request.urlopen(f"http://127.0.0.1:8081{path}", timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def available_task_slots():
    try:
        payload = rest_json("/taskmanagers")
    except (OSError, urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return 0
    return sum(int(tm.get("slotsNumber", 0)) for tm in payload.get("taskmanagers", []))


def wait_for_taskmanager_slots(timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        slots = available_task_slots()
        if slots >= PARTITIONS:
            return slots
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {PARTITIONS} Flink task slots")


def taskmanager_pids():
    res = run_cmd(["jps", "-l"], timeout=8)
    pids = []
    for line in res.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1] == "org.apache.flink.runtime.taskexecutor.TaskManagerRunner":
            pids.append(parts[0])
    return pids


def stop_taskmanagers():
    for pid in taskmanager_pids():
        run_cmd(["kill", pid], timeout=10)
    deadline = time.time() + 20
    while time.time() < deadline:
        if not taskmanager_pids():
            return
        time.sleep(0.5)


def start_taskmanager_foreground():
    env = os.environ.copy()
    env["FLINK_CONF_DIR"] = FLINK_CONF_DIR
    env["FLINK_LOG_DIR"] = FLINK_LOG_DIR
    log_path = OUT_DIR / "taskmanager-restarts.log"
    log = log_path.open("ab", buffering=0)
    subprocess.Popen(
        [TASKMANAGER, "start-foreground"],
        cwd=str(BASE),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
        close_fds=True,
    )


def restart_taskmanager():
    print(
        f"\n[HARNESS] Restarting TaskManager to release session-cluster metaspace; "
        f"waiting for {PARTITIONS} slots.",
        flush=True,
    )
    stop_taskmanagers()
    time.sleep(3)
    start_taskmanager_foreground()
    slots = wait_for_taskmanager_slots()
    print(f"[HARNESS] TaskManager ready with {slots} slots.\n", flush=True)


def cancel_jobs(job_id=None):
    job_ids = [job_id] if job_id else active_job_ids()
    for job_id in job_ids:
        run_cmd([FLINK, "cancel", job_id], timeout=45)
    if job_id:
        return
    deadline = time.time() + 20
    while time.time() < deadline and active_job_ids():
        time.sleep(0.5)


def list_topics():
    last_error = None
    for attempt in range(1, 4):
        try:
            return run_cmd(
                [KAFKA_TOPICS, "--bootstrap-server", "localhost:9092", "--list"],
                timeout=KAFKA_ADMIN_TIMEOUT,
                check=True,
            ).stdout.splitlines()
        except (subprocess.TimeoutExpired, RuntimeError) as exc:
            last_error = exc
            print(f"    !! kafka topic list failed (attempt {attempt}/3): {exc}", flush=True)
            time.sleep(5 * attempt)
    raise last_error


def delete_topic(topic):
    if topic in list_topics():
        run_cmd([KAFKA_TOPICS, "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic], timeout=KAFKA_ADMIN_TIMEOUT)
        deadline = time.time() + KAFKA_ADMIN_TIMEOUT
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
        timeout=KAFKA_ADMIN_TIMEOUT,
        check=True,
    )


def ensure_topic(topic):
    if topic in KNOWN_TOPICS:
        return
    if topic in list_topics():
        KNOWN_TOPICS.add(topic)
        return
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
        timeout=KAFKA_ADMIN_TIMEOUT,
        check=True,
    )
    KNOWN_TOPICS.add(topic)


def topic_end_offsets(topic):
    res = run_cmd(
        [
            KAFKA_GET_OFFSETS,
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            topic,
        ],
        timeout=KAFKA_ADMIN_TIMEOUT,
        check=True,
    )
    offsets = {}
    for line in res.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) != 3 or parts[0] != topic:
            continue
        offsets[int(parts[1])] = int(parts[2])
    for partition in range(PARTITIONS):
        offsets.setdefault(partition, 0)
    return offsets


def clear_topic(topic):
    ensure_topic(topic)
    offsets = topic_end_offsets(topic)
    offsets_path = OUT_DIR / f"{topic}-delete-records.json"
    payload = {
        "partitions": [
            {"topic": topic, "partition": partition, "offset": offset}
            for partition, offset in sorted(offsets.items())
        ],
        "version": 1,
    }
    offsets_path.write_text(json.dumps(payload))
    run_cmd(
        [
            KAFKA_DELETE_RECORDS,
            "--bootstrap-server",
            "localhost:9092",
            "--offset-json-file",
            str(offsets_path),
        ],
        timeout=KAFKA_ADMIN_TIMEOUT,
        check=True,
    )


def dataset_csv(dataset_version, scenario):
    return BASE / "datasets" / dataset_version / f"dataset_{scenario}.csv"


def expected_signal_count(dataset_version, scenario):
    key = (dataset_version, scenario)
    if key not in EXPECTED_SIGNAL_COUNTS:
        with dataset_csv(dataset_version, scenario).open() as f:
            EXPECTED_SIGNAL_COUNTS[key] = max(sum(1 for _ in f) - 1, 0)
    return EXPECTED_SIGNAL_COUNTS[key]


def replay_dataset(dataset_version, scenario, topic):
    return run_cmd(
        [
            "python3",
            str(REPLAY_SCRIPT),
            "--dataset-version",
            dataset_version,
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


def set_config(dataset_version, strategy, run_id, scenario, topic, topic_out, window_ms, delta_delta, l_value, ls_value, le_value, tau, metrics_path):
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
    keep = []
    for line in CONFIG_PATH.read_text().splitlines():
        if "=" not in line:
            keep.append(line)
            continue
        key = line.split("=", 1)[0].strip()
        if key not in skip:
            keep.append(line)

    values = [
        "kafka.bootstrap.servers=localhost:9092",
        f"dataset.version={dataset_version}",
        f"dataset.path={dataset_csv(dataset_version, scenario)}",
        f"watermark.strategy={strategy}",
        f"run.id={run_id}",
        f"scenario.id={scenario}",
        f"topics.input={topic}",
        f"topics.output={topic_out}",
        f"window.size.ms={window_ms}",
        f"adwin.delta={DELTA}",
        f"adwin.deltaDelta={delta_delta}",
        f"threshold.l={l_value}",
        f"threshold.l_s={ls_value}",
        f"threshold.l_c={le_value}",
        f"threshold.tau={tau}",
        "warmup.limit=100",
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


def parse_metrics(metrics_path, run_id, row_meta):
    status_rows = []
    window_delays = []
    completion_rows_by_marker = {}
    with metrics_path.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") != run_id:
                continue
            if row.get("strategy") == "RUN_COMPLETE":
                marker_id = row.get("topic") or f"unknown-{len(completion_rows_by_marker)}"
                completion_rows_by_marker[marker_id] = row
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
    metric_rows = list(completion_rows_by_marker.values()) or final_rows
    long_span_blocks = sum(to_int(row, "long_span_drift_block_count") for row in metric_rows)
    long_span_passes = sum(to_int(row, "long_span_drift_pass_count") for row in metric_rows)
    long_span_total = long_span_blocks + long_span_passes
    long_span_block_rate = (long_span_blocks / long_span_total) if long_span_total else 0.0

    return {
        **row_meta,
        "Processed": processed,
        "Drop %": (dropped * 100.0 / processed) if processed else 0.0,
        "Tput": sum(throughputs) / len(throughputs) if throughputs else 0.0,
        "Delay": sum(window_delays) / len(window_delays) if window_delays else 0.0,
        "Drift": drift,
        "run_id": run_id,
        "metrics_path": str(metrics_path),
        "status_rows": len(status_rows),
        "window_fires": len(window_delays),
        "LongSpanBlocks": long_span_blocks,
        "LongSpanPasses": long_span_passes,
        "LongSpanBlockRate": long_span_block_rate,
    }


def completion_processed(metrics_path, run_id):
    if not metrics_path.exists():
        return 0
    completions = {}
    with metrics_path.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") != run_id or row.get("strategy") != "RUN_COMPLETE":
                continue
            marker_id = row.get("topic") or f"unknown-{len(completions)}"
            completions[marker_id] = max(
                completions.get(marker_id, 0),
                to_int(row, "total_processed_events"),
            )
    return sum(completions.values())


def wait_for_run_complete(metrics_path, run_id, expected_signals):
    deadline = time.time() + 90
    last_seen = 0
    while time.time() < deadline:
        processed = completion_processed(metrics_path, run_id)
        last_seen = max(last_seen, processed)
        if processed >= expected_signals:
            return
        time.sleep(0.25)
    raise RuntimeError(
        f"{run_id}: timed out waiting for RUN_COMPLETE markers "
        f"({last_seen}/{expected_signals} signals)"
    )


def format_table(rows):
    header = "| Dataset | Strategy | Scen. | Win | ∆δ | l | ls | le | τ | Processed | Drop % | Tput | Delay | Drift | LS Block | LS Pass | LS Block Rate |"
    sep = "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    lines = [header, sep]
    for row in rows:
        lines.append(
            "| {} | {} | {} | {} | {:.2g} | {} | {} | {} | {} | {} | {:.3f} | {:.0f} | {:.1f} | {} | {} | {} | {:.3f} |".format(
                row["Dataset"],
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
                row.get("LongSpanBlocks", 0),
                row.get("LongSpanPasses", 0),
                row.get("LongSpanBlockRate", 0.0),
            )
        )
    return "\n".join(lines) + "\n"


def param_summary(row):
    return (
        f"Win={row['Win']}, ∆δ={row['DeltaDelta']:.2g}, l={fmt_num(row['l'])}, "
        f"ls={fmt_num(row['ls'])}, le={fmt_num(row['le'])}, τ={fmt_num(row['tau'])}"
    )


def group_rows(rows):
    grouped = {}
    for row in rows:
        key = (row["Dataset"], row["Scen."], row["Strategy"], row["Win"])
        grouped.setdefault(key, []).append(row)
    return grouped


def best_rows_summary(rows):
    summary = []
    for (dataset, scenario, strategy, window), group in sorted(group_rows(rows).items()):
        min_drop = min(group, key=lambda r: (r["Drop %"], r["Delay"], r["run_id"]))
        min_delay = min(group, key=lambda r: (r["Delay"], r["Drop %"], r["run_id"]))
        summary.append({
            "Dataset": f"{dataset}/{scenario}",
            "Strategy": strategy,
            "Win": window,
            "Runs": len(group),
            "Min Drop %": min_drop["Drop %"],
            "Min Drop Params": param_summary(min_drop),
            "Min Delay": min_delay["Delay"],
            "Min Delay Params": param_summary(min_delay),
        })
    return summary


def final_summary(rows):
    summary = []
    for (dataset, scenario, strategy, window), group in sorted(group_rows(rows).items()):
        avg_drop = sum(row["Drop %"] for row in group) / len(group)
        avg_delay = sum(row["Delay"] for row in group) / len(group)
        avg_long_span_blocks = sum(row.get("LongSpanBlocks", 0) for row in group) / len(group)
        avg_long_span_passes = sum(row.get("LongSpanPasses", 0) for row in group) / len(group)
        avg_long_span_block_rate = sum(row.get("LongSpanBlockRate", 0.0) for row in group) / len(group)
        min_drop = min(group, key=lambda r: (r["Drop %"], r["Delay"], r["run_id"]))
        min_delay = min(group, key=lambda r: (r["Delay"], r["Drop %"], r["run_id"]))
        summary.append({
            "Dataset": f"{dataset}/{scenario}",
            "Strategy": strategy,
            "Win": window,
            "Runs": len(group),
            "Avg Drop %": avg_drop,
            "Min Drop %": min_drop["Drop %"],
            "Min Drop Params": param_summary(min_drop),
            "Avg Delay": avg_delay,
            "Min Delay": min_delay["Delay"],
            "Min Delay Params": param_summary(min_delay),
            "Avg LS Block": avg_long_span_blocks,
            "Avg LS Pass": avg_long_span_passes,
            "Avg LS Block Rate": avg_long_span_block_rate,
        })
    return summary


def format_progress_summary(rows):
    lines = [
        "| Dataset | Strategy | Win | Runs | Min Drop % | Params for Min Drop % | Min Window Delay | Params for Min Window Delay |",
        "|---|---|---:|---:|---:|---|---:|---|",
    ]
    for row in best_rows_summary(rows):
        lines.append(
            "| {Dataset} | {Strategy} | {Win} | {Runs} | {drop:.3f} | {drop_params} | {delay:.1f} | {delay_params} |".format(
                **row,
                drop=row["Min Drop %"],
                drop_params=row["Min Drop Params"],
                delay=row["Min Delay"],
                delay_params=row["Min Delay Params"],
            )
        )
    return "\n".join(lines) + "\n"


def format_final_summary(rows):
    lines = [
        "| Dataset | Strategy | Win | Runs | Avg Drop % | Min Drop % | Params for Min Drop % | Avg Window Delay | Min Window Delay | Params for Min Window Delay | Avg LS Block | Avg LS Pass | Avg LS Block Rate |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|---|---:|---:|---:|",
    ]
    for row in final_summary(rows):
        lines.append(
            "| {Dataset} | {Strategy} | {Win} | {Runs} | {avg_drop:.3f} | {min_drop:.3f} | {drop_params} | {avg_delay:.1f} | {min_delay:.1f} | {delay_params} | {avg_ls_block:.2f} | {avg_ls_pass:.2f} | {avg_ls_block_rate:.3f} |".format(
                **row,
                avg_drop=row["Avg Drop %"],
                min_drop=row["Min Drop %"],
                drop_params=row["Min Drop Params"],
                avg_delay=row["Avg Delay"],
                min_delay=row["Min Delay"],
                delay_params=row["Min Delay Params"],
                avg_ls_block=row["Avg LS Block"],
                avg_ls_pass=row["Avg LS Pass"],
                avg_ls_block_rate=row["Avg LS Block Rate"],
            )
        )
    return "\n".join(lines) + "\n"


def print_progress_summary(rows, completed):
    print(f"\n[PROGRESS SUMMARY after {completed} runs]", flush=True)
    print(format_progress_summary(rows), flush=True)


def write_outputs(rows):
    RESULTS_JSON.write_text(json.dumps(rows, indent=2) + "\n")
    RESULTS_MD.write_text(format_table(rows))
    SUMMARY_MD.write_text(
        "# Progress Minima\n\n"
        + format_progress_summary(rows)
        + "\n# Final Average and Minima\n\n"
        + format_final_summary(rows)
    )
    build_pdf(rows)


def build_pdf(rows):
    font = "Helvetica"
    bold = "Helvetica-Bold"
    font_path = Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf")
    bold_path = Path("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf")
    if font_path.exists() and bold_path.exists():
        pdfmetrics.registerFont(TTFont("DejaVu", str(font_path)))
        pdfmetrics.registerFont(TTFont("DejaVu-Bold", str(bold_path)))
        font = "DejaVu"
        bold = "DejaVu-Bold"

    doc = SimpleDocTemplate(
        str(RESULTS_PDF),
        pagesize=landscape(A4),
        rightMargin=8 * mm,
        leftMargin=8 * mm,
        topMargin=8 * mm,
        bottomMargin=8 * mm,
        title="Flink Full Table 3 Sweep Results",
    )
    styles = getSampleStyleSheet()
    styles["Title"].fontName = bold
    styles["Normal"].fontName = font
    story = [
        Paragraph("Spanning Watermark - Full Table 3 Flink Evaluation", styles["Title"]),
        Paragraph(
            "ADWIN naive baseline and PROPOSED RMSD strategy. Config sweep: delta=1; ∆δ in {1, 0.1, 0.01}; l, ls, le in {1, 0.1, 0.01}; τ in {1, 0.5, 0.1}; windows 100 ms and 1000 ms.",
            styles["Normal"],
        ),
        Spacer(1, 4 * mm),
    ]
    data = [["Dataset", "Strategy", "Scen.", "Win", "∆δ", "l", "ls", "le", "τ", "Processed", "Drop %", "Tput", "Delay", "Drift", "LS Block", "LS Pass", "LS Rate"]]
    for row in rows:
        data.append([
            row["Dataset"],
            row["Strategy"],
            row["Scen."],
            str(row["Win"]),
            f"{row['DeltaDelta']:.2g}",
            fmt_num(row["l"]),
            fmt_num(row["ls"]),
            fmt_num(row["le"]),
            fmt_num(row["tau"]),
            str(row["Processed"]),
            f"{row['Drop %']:.3f}",
            f"{row['Tput']:.0f}",
            f"{row['Delay']:.1f}",
            str(row["Drift"]),
            str(row.get("LongSpanBlocks", 0)),
            str(row.get("LongSpanPasses", 0)),
            f"{row.get('LongSpanBlockRate', 0.0):.3f}",
        ])
    table = Table(
        data,
        repeatRows=1,
        colWidths=[13 * mm, 22 * mm, 11 * mm, 12 * mm, 11 * mm, 9 * mm, 9 * mm, 9 * mm, 9 * mm, 21 * mm, 15 * mm, 15 * mm, 16 * mm, 14 * mm, 13 * mm, 13 * mm, 14 * mm],
    )
    table.setStyle(TableStyle([
        ("FONTNAME", (0, 0), (-1, -1), font),
        ("FONTNAME", (0, 0), (-1, 0), bold),
        ("FONTSIZE", (0, 0), (-1, -1), 5.8),
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E9EEF7")),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#A0A7B2")),
        ("ALIGN", (1, 1), (-1, -1), "RIGHT"),
        ("ALIGN", (0, 1), (0, -1), "LEFT"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F8FAFC")]),
        ("TOPPADDING", (0, 0), (-1, -1), 2.2),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2),
    ]))
    story.append(table)
    story.append(Spacer(1, 5 * mm))
    story.append(Paragraph("Average and Minimum Summary", styles["Title"]))
    story.append(Spacer(1, 2 * mm))

    small = styles["Normal"].clone("Small")
    small.fontName = font
    small.fontSize = 5.4
    small.leading = 6.0
    summary_data = [[
        "Dataset",
        "Strategy",
        "Win",
        "Runs",
        "Avg Drop %",
        "Min Drop %",
        "Params for Min Drop %",
        "Avg Delay",
        "Min Delay",
        "Params for Min Delay",
        "Avg LS Block",
        "Avg LS Pass",
        "Avg LS Rate",
    ]]
    for row in final_summary(rows):
        summary_data.append([
            row["Dataset"],
            row["Strategy"],
            str(row["Win"]),
            str(row["Runs"]),
            f"{row['Avg Drop %']:.3f}",
            f"{row['Min Drop %']:.3f}",
            Paragraph(row["Min Drop Params"], small),
            f"{row['Avg Delay']:.1f}",
            f"{row['Min Delay']:.1f}",
            Paragraph(row["Min Delay Params"], small),
            f"{row['Avg LS Block']:.2f}",
            f"{row['Avg LS Pass']:.2f}",
            f"{row['Avg LS Block Rate']:.3f}",
        ])
    summary_table = Table(
        summary_data,
        repeatRows=1,
        colWidths=[15 * mm, 19 * mm, 10 * mm, 9 * mm, 15 * mm, 15 * mm, 40 * mm, 15 * mm, 15 * mm, 40 * mm, 13 * mm, 13 * mm, 13 * mm],
    )
    summary_table.setStyle(TableStyle([
        ("FONTNAME", (0, 0), (-1, -1), font),
        ("FONTNAME", (0, 0), (-1, 0), bold),
        ("FONTSIZE", (0, 0), (-1, -1), 5.8),
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E9EEF7")),
        ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#A0A7B2")),
        ("ALIGN", (2, 1), (5, -1), "RIGHT"),
        ("ALIGN", (7, 1), (8, -1), "RIGHT"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F8FAFC")]),
        ("TOPPADDING", (0, 0), (-1, -1), 2.2),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2),
    ]))
    story.append(summary_table)
    doc.build(story)


def planned_runs():
    for dataset_version in DATASET_VERSIONS:
        for scenario in SCENARIOS:
            for window_ms in WINDOWS:
                for delta_delta in DELTA_DELTAS:
                    for threshold in THRESHOLDS:
                        if "adwin" in STRATEGIES:
                            yield {
                                "dataset_version": dataset_version,
                                "strategy": "adwin",
                                "label": "ADWIN",
                                "scenario": scenario,
                                "window": window_ms,
                                "delta_delta": delta_delta,
                                "l": threshold,
                                "ls": "-",
                                "le": "-",
                                "tau": "-",
                                "l_cfg": threshold,
                                "ls_cfg": threshold,
                                "le_cfg": threshold,
                                "tau_cfg": "1",
                            }
                        if "proposed" in STRATEGIES:
                            for tau in TAUS:
                                yield {
                                    "dataset_version": dataset_version,
                                    "strategy": "proposed",
                                    "label": "PROPOSED",
                                    "scenario": scenario,
                                    "window": window_ms,
                                    "delta_delta": delta_delta,
                                    "l": "-",
                                    "ls": threshold,
                                    "le": threshold,
                                    "tau": tau,
                                    "l_cfg": threshold,
                                    "ls_cfg": threshold,
                                    "le_cfg": threshold,
                                    "tau_cfg": tau,
                                }


def run_id_for(plan):
    return (
        f"full-{plan['strategy']}-{plan['scenario']}-{plan['dataset_version']}-w{plan['window']}"
        f"-dd{tag(plan['delta_delta'])}-l{tag(plan['l_cfg'])}"
        f"-ls{tag(plan['ls_cfg'])}-le{tag(plan['le_cfg'])}-tau{tag(plan['tau_cfg'])}"
    )


def cleanup_run_dir(run_id):
    if CLEAN_RUN_DIRS:
        shutil.rmtree(OUT_DIR / run_id, ignore_errors=True)


def run_one(plan, index, total):
    run_id = run_id_for(plan)
    topic = (
        f"topic-reuse-{plan['strategy']}-{plan['scenario']}-"
        f"{plan['dataset_version']}-w{plan['window']}"
    )
    topic_out = f"{topic}-out"
    run_dir = OUT_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = run_dir / "metrics.csv"
    if metrics_path.exists():
        metrics_path.unlink()

    print(
        f"[{index}/{total}] {plan['label']} dataset={plan['dataset_version']}/{plan['scenario']} win={plan['window']} "
        f"∆δ={plan['delta_delta']} l={plan['l']} ls={plan['ls']} le={plan['le']} tau={plan['tau']}",
        flush=True,
    )
    clear_topic(topic)
    clear_topic(topic_out)
    set_config(
        plan["dataset_version"],
        plan["strategy"],
        run_id,
        plan["scenario"],
        topic,
        topic_out,
        plan["window"],
        plan["delta_delta"],
        plan["l_cfg"],
        plan["ls_cfg"],
        plan["le_cfg"],
        plan["tau_cfg"],
        metrics_path,
    )
    job_id = submit_job()
    if not job_id:
        raise RuntimeError(f"{run_id}: Flink job did not start")
    replay_dataset(plan["dataset_version"], plan["scenario"], topic)
    wait_for_run_complete(
        metrics_path,
        run_id,
        expected_signal_count(plan["dataset_version"], plan["scenario"]),
    )

    row = parse_metrics(
        metrics_path,
        run_id,
        {
            "Strategy": plan["label"],
            "Scen.": plan["scenario"],
            "Dataset": plan["dataset_version"],
            "Win": plan["window"],
            "DeltaDelta": float(plan["delta_delta"]),
            "l": float(plan["l"]) if plan["l"] != "-" else "-",
            "ls": float(plan["ls"]) if plan["ls"] != "-" else "-",
            "le": float(plan["le"]) if plan["le"] != "-" else "-",
            "tau": float(plan["tau"]) if plan["tau"] != "-" else "-",
        },
    )
    row["job_id"] = job_id
    print(
        "    -> Processed={Processed} Drop={drop:.3f}% Tput={tput:.0f} Delay={delay:.1f} Drift={Drift}".format(
            **row,
            drop=row["Drop %"],
            tput=row["Tput"],
            delay=row["Delay"],
        ),
        flush=True,
    )
    cancel_jobs(job_id)
    return row


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    plans = list(planned_runs())
    if RESULTS_JSON.exists():
        rows = json.loads(RESULTS_JSON.read_text())
    else:
        rows = []
    done = {row["run_id"] for row in rows}
    try:
        if TASKMANAGER_RESTART_EVERY and available_task_slots() < PARTITIONS:
            restart_taskmanager()
        for index, plan in enumerate(plans, start=1):
            run_id = run_id_for(plan)
            if run_id in done:
                continue
            row = run_one(plan, index, len(plans))
            rows.append(row)
            done.add(run_id)
            write_outputs(rows)
            cleanup_run_dir(run_id)
            if len(rows) % 10 == 0:
                print_progress_summary(rows, len(rows))
                if TASKMANAGER_RESTART_EVERY and len(rows) % TASKMANAGER_RESTART_EVERY == 0:
                    restart_taskmanager()
    finally:
        cancel_jobs()
        write_outputs(rows)

    print(f"completed_rows={len(rows)}")
    print(RESULTS_MD)
    print(RESULTS_PDF)
    print("\n[FINAL SUMMARY]")
    print(format_final_summary(rows))
    print(SUMMARY_MD)


if __name__ == "__main__":
    main()
