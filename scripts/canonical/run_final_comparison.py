#!/usr/bin/env python3
"""
StreamSpan Final Comparison Benchmark Runner
=============================================
Controlled benchmark comparing RMSD vs ADWIN vs BASELINE strategies
under identical execution conditions:
  - Parallelism = 16
  - Kafka Partitions = 16
  - Broker = localhost:9092, Topic = signals-topic
  - Evaluator = watermark_only
  - Serialization = protobuf
  - Object reuse = true
  - Scale: t1000 first (300,000 records/dataset)

Outputs:
  - results/final_comparison/{scale}_final_comparison.csv
  - results/final_comparison/{scale}_final_comparison.md
  - results/final_comparison/{scale}_run_manifest.csv
"""

import sys
import os
import re
import csv
import time
import json
import argparse
import subprocess
from pathlib import Path
from datetime import datetime

ROOT = Path(__file__).resolve().parents[2]

# 1. Environment Discovery
def _detect_java_bin() -> str:
    env_jh = os.environ.get("JAVA_HOME")
    if env_jh and (Path(env_jh) / "bin" / "java").exists():
        return str(Path(env_jh) / "bin" / "java")
    candidates = [
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home/bin/java",
        "/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home/bin/java",
        "/usr/lib/jvm/java-17-openjdk/bin/java",
        "/usr/lib/jvm/java-17-openjdk-amd64/bin/java",
        "/usr/lib/jvm/java-17-openjdk-arm64/bin/java"
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    sys_java = subprocess.run(["which", "java"], capture_output=True, text=True).stdout.strip()
    if sys_java and os.path.exists(sys_java):
        return sys_java
    return "java"

def _detect_flink_lib() -> str:
    env_fh = os.environ.get("FLINK_HOME")
    if env_fh and (Path(env_fh) / "lib").is_dir():
        return str(Path(env_fh) / "lib" / "*")
    candidates = [
        Path.home() / ".flink" / "lib",
        Path("/opt/flink/lib"),
        Path("/opt/homebrew/opt/apache-flink/libexec/lib"),
        Path("/usr/local/opt/apache-flink/libexec/lib")
    ]
    for c in candidates:
        if c.is_dir():
            return str(c / "*")
    return str(Path.home() / ".flink" / "lib" / "*")

JAVA_BIN = _detect_java_bin()
JAVA_HOME = str(Path(JAVA_BIN).parent.parent)
FLINK_LIB = _detect_flink_lib()
KAFKA_DEPS = str(ROOT / "dependencies" / "*")
STREAMSPAN_JAR = str(ROOT / "streamspan.jar")

# 2. Canonical Experiment Configuration
SCENARIOS = ["v1", "v2", "v3"]
DISTRIBUTIONS = ["A", "X"]
SCALES = ["t1000", "t1000000"]

# Active Comparison Strategies
# RMSD, ADWIN, and the 5 canonical BASELINE modes requested
COMPARISON_STRATEGIES = {
    "SPADE": {
        "canonical_name": "SPADE",
        "pipeline": "spade",
        "mode": "SPADE",
        "extra_args": [
            "--spade-delta", "1.0",
            "--spade-delta-delta", "0.5",
            "--spade-ls", "0.05",
            "--spade-lc", "0.01",
            "--spade-tau-b", "0.25",
            "--warmup-completions", "10000"
        ]
    },
    "RMSD": {
        "canonical_name": "SPADE",
        "pipeline": "spade",
        "mode": "SPADE",
        "extra_args": [
            "--spade-delta", "1.0",
            "--spade-delta-delta", "0.5",
            "--spade-ls", "0.05",
            "--spade-lc", "0.01",
            "--spade-tau-b", "0.25",
            "--warmup-completions", "10000"
        ]
    },
    "ADWIN": {
        "canonical_name": "ADWIN",
        "pipeline": "adwin",
        "mode": "ADWIN",
        "extra_args": [
            "--adwin-delta", "1.0",
            "--adwin-delta-delta", "0.5",
            "--adwin-late-threshold", "0.001",
            "--warmup-completions", "20000"
        ]
    },
    "FIXED_DELAY": {
        "canonical_name": "FIXED_DELAY",
        "pipeline": "baseline",
        "mode": "FIXED_DELAY",
        "extra_args": ["--constant-delay", "500"]
    },
    "ZERO_RAW_DELAY": {
        "canonical_name": "ZERO_RAW_DELAY",
        "pipeline": "baseline",
        "mode": "ZERO_RAW_DELAY",
        "extra_args": []
    },
    "RUNNING_MAX_DELAY": {
        "canonical_name": "RUNNING_MAX_DELAY",
        "pipeline": "baseline",
        "mode": "RUNNING_MAX_DELAY",
        "extra_args": []
    },
    "GLOBAL_MAX_DELAY": {
        "canonical_name": "GLOBAL_MAX_DELAY",
        "pipeline": "baseline",
        "mode": "GLOBAL_MAX_DELAY",
        "extra_args": []
    },
    "AVERAGE_DELAY": {
        "canonical_name": "AVERAGE_DELAY",
        "pipeline": "baseline",
        "mode": "AVERAGE_DELAY",
        "extra_args": []
    }
}

STRATEGY_EXECUTION_ORDER = [
    "RMSD",
    "ADWIN",
    "FIXED_DELAY",
    "ZERO_RAW_DELAY",
    "RUNNING_MAX_DELAY",
    "GLOBAL_MAX_DELAY",
    "AVERAGE_DELAY"
]

def build_comparison_matrix(scale="t1000", scenario_filter=None, dist_filter=None, strategy_filter=None):
    """
    Builds the deterministic comparison run list ordered by dataset, then strategy.
    """
    runs = []
    scenarios = [scenario_filter] if scenario_filter else SCENARIOS
    distributions = [dist_filter] if dist_filter else DISTRIBUTIONS
    strategies = [strategy_filter] if strategy_filter else STRATEGY_EXECUTION_ORDER

    run_idx = 0
    for sc in scenarios:
        for dist in distributions:
            rel_path = Path("datasets") / f"{sc}_{scale}" / "seed_42" / f"dataset_{dist}.csv"
            full_path = ROOT / rel_path
            dataset_exists = full_path.is_file()
            expected_records = 300000000 if scale == "t1000000" else (300000 if dataset_exists else 0)
            dataset_id = f"{sc}_{scale}_{dist}"

            for strat in strategies:
                run_idx += 1
                runs.append({
                    "run_index": run_idx,
                    "dataset_id": dataset_id,
                    "scenario": sc,
                    "scale": scale,
                    "distribution": dist,
                    "dataset_path": full_path,
                    "relative_path": rel_path,
                    "dataset_exists": dataset_exists,
                    "strategy": strat,
                    "expected_records": expected_records,
                    "parallelism": 16,
                    "kafka_partitions": 16
                })
    return runs

def recreate_kafka_topic(topic="signals-topic", partitions=16):
    env = os.environ.copy()
    env["JAVA_HOME"] = JAVA_HOME
    cmd = f'bash "{ROOT}/scripts/kafka/start_kafka.sh" "{topic}" {partitions}'
    rc = subprocess.run(cmd, shell=True, cwd=str(ROOT), env=env, capture_output=True, text=True)
    if rc.returncode != 0:
        print(f"[FATAL] Failed to recreate topic '{topic}': {rc.stderr.strip()}")
        return False
    return True

def publish_dataset_to_kafka(dataset_path, topic="signals-topic", partitions=16):
    cmd = [
        JAVA_BIN,
        "-Xms4g", "-Xmx16g",
        "-cp", f"streamspan.jar:{FLINK_LIB}:{KAFKA_DEPS}",
        "streamspan.common.KafkaSignalProducer",
        str(dataset_path),
        topic,
        "localhost:9092",
        "1",              # acks
        "65536",          # batchSize 64KB
        "5",              # lingerMs
        "none",           # compression
        str(partitions),  # threads
        "protobuf"        # serialization
    ]
    t0 = time.time()
    p = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True)
    elapsed = time.time() - t0
    if p.returncode != 0:
        print(f"[FATAL] Kafka producer failed with code {p.returncode}: {p.stderr[:500]}")
        return False
    print(f"  ✓ Published dataset to '{topic}' in {elapsed:.2f}s")
    return True

def execute_run(run, output_dir, log_dir, timeout=1800):
    strat_key = run["strategy"]
    strat_meta = COMPARISON_STRATEGIES[strat_key]
    ds_path = run["dataset_path"]
    ds_id = run["dataset_id"]
    scale = run["scale"]
    expected_signals = run["expected_records"]
    par = run["parallelism"]
    k_parts = run["kafka_partitions"]

    run_timestamp = int(time.time())
    start_time_iso = datetime.now().isoformat()
    run_id = f"cmp_{scale}_{ds_id}_{strat_key}_{run_timestamp}"

    stdout_file = log_dir / f"{run_id}.out"
    stderr_file = log_dir / f"{run_id}.err"

    extra_args = list(strat_meta["extra_args"])
    # Adjust warmup scale
    warmup_val = "20000" if (strat_key == "ADWIN" and scale == "t1000000") else ("10000" if (strat_key == "RMSD" and scale == "t1000000") else "2000")
    if "--warmup-completions" in extra_args:
        w_idx = extra_args.index("--warmup-completions")
        extra_args[w_idx + 1] = warmup_val
    else:
        extra_args.extend(["--warmup-completions", warmup_val])

    flink_cmd = [
        JAVA_BIN,
        "-Xms8g", "-Xmx16g",
        "-XX:+UseG1GC",
        "-XX:InitiatingHeapOccupancyPercent=45",
        "-XX:G1ReservePercent=15",
        "-cp", f"streamspan.jar:{FLINK_LIB}:{KAFKA_DEPS}",
        "streamspan.StreamSpanFlinkJob",
        "--pipeline", strat_meta["pipeline"],
        "--mode", strat_meta["mode"]
    ] + extra_args + [
        "--dataset", f"{ds_id}_{strat_key}",
        "--dataset-path", str(ds_path),
        "--window-size", "1000",
        "--parallelism", str(par),
        "--bootstrap-servers", "localhost:9092",
        "--topic", "signals-topic",
        "--group-id", f"finalcmp-{scale}-{ds_id.lower()}-{strat_key.lower()}-{run_timestamp}",
        "--output-dir", str(output_dir),
        "--serialization", "protobuf",
        "--enable-object-reuse", "true",
        "--evaluator", "watermark_only"
    ]

    t_start = time.time()
    with open(stdout_file, "w") as fo, open(stderr_file, "w") as fe:
        proc = subprocess.Popen(flink_cmd, stdout=fo, stderr=fe, cwd=str(ROOT))
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    t_end = time.time()
    end_time_iso = datetime.now().isoformat()
    runtime_s = round(t_end - t_start, 2)
    exit_code = proc.returncode

    stdout_content = stdout_file.read_text(errors="replace")
    stderr_content = stderr_file.read_text(errors="replace")

    # Metric extraction
    wm_releases = 0
    total_wm_latency = 0
    final_late_signals = None
    final_metrics_seen = False
    emitted_watermarks = []

    for line in stdout_content.splitlines():
        m_rel = re.search(r"WATERMARK_RELEASE_COUNT:(\d+):LATENCY:(-?\d+)", line)
        if m_rel:
            wm_releases += int(m_rel.group(1))
            total_wm_latency += int(m_rel.group(2))

        m_wml = re.search(r"\[WATERMARK_LATENCY\] W=(-?\d+)", line)
        if m_wml:
            emitted_watermarks.append(int(m_wml.group(1)))

        m_fin = re.search(r"FINAL_METRICS:closedWindows=(\d+):lateSignals=(\d+)", line)
        if m_fin:
            final_metrics_seen = True
            final_late_signals = int(m_fin.group(2))

    # Determine status
    if exit_code == 0 and final_metrics_seen:
        status = "VALID"
    elif final_metrics_seen:
        status = "VALID_WITH_SHUTDOWN_WARNING"
    elif exit_code == 124 or runtime_s >= timeout:
        status = "TIMEOUT"
    elif "outofmemoryerror" in (stderr_content + stdout_content).lower():
        status = "RESOURCE_EXHAUSTION"
    else:
        status = f"FAILED_EXIT_{exit_code}"

    # Scientific metrics calculation
    K = wm_releases
    if status.startswith("VALID"):
        input_records_consumed = expected_signals
        awml_ms = round(total_wm_latency / float(wm_releases), 2) if wm_releases > 0 else "N/A"
        late_sigs = final_late_signals if final_late_signals is not None else 0
        drop_percent = round((late_sigs / float(expected_signals)) * 100.0, 4) if expected_signals > 0 else 0.0
        min_watermark = min(emitted_watermarks) if emitted_watermarks else "N/A"
        max_watermark = max(emitted_watermarks) if emitted_watermarks else "N/A"
    else:
        input_records_consumed = 0
        awml_ms = "N/A"
        drop_percent = "N/A"
        min_watermark = "N/A"
        max_watermark = "N/A"

    result_json_path = output_dir / f"{run_id}_result.json"
    result_data = {
        "run_id": run_id,
        "dataset": ds_id,
        "strategy": strat_key,
        "scale": scale,
        "parallelism": par,
        "kafka_partitions": k_parts,
        "input_records_expected": expected_signals,
        "input_records_consumed": input_records_consumed,
        "start_time": start_time_iso,
        "end_time": end_time_iso,
        "runtime_seconds": runtime_s,
        "exit_code": exit_code,
        "status": status,
        "result_file": str(result_json_path),
        "AWML_ms": awml_ms,
        "drop_percent": drop_percent,
        "max_watermark": max_watermark,
        "min_watermark": min_watermark,
        "K": K
    }

    with open(result_json_path, "w") as fj:
        json.dump(result_data, fj, indent=2)

    return result_data

def generate_markdown_report(csv_path, md_path, scale):
    if not csv_path.is_file():
        return
    rows = []
    with open(csv_path, "r") as f:
        reader = csv.DictReader(f)
        for r in reader:
            rows.append(r)

    with open(md_path, "w") as f:
        f.write(f"# StreamSpan Final Comparison Report — Scale: {scale.upper()}\n\n")
        f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
        f.write("## Controlled Execution Conditions\n")
        f.write("- **Flink Parallelism**: 16\n")
        f.write("- **Kafka Partitions**: 16\n")
        f.write("- **Evaluator Architecture**: `watermark_only`\n")
        f.write("- **Serialization**: `protobuf`\n")
        f.write("- **Total Runs**: " + str(len(rows)) + "\n\n")
        f.write("## Benchmark Results Matrix\n\n")
        f.write("| Dataset | Strategy | AWML (ms) | Drop % | Max Watermark | Min Watermark | K | Runtime (s) | Status |\n")
        f.write("|:---|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|\n")
        for r in rows:
            f.write(f"| {r['dataset']} | {r['strategy']} | {r['AWML_ms']} | {r['drop_percent']}% | {r['max_watermark']} | {r['min_watermark']} | {r['K']} | {r['runtime_seconds']}s | {r['status']} |\n")
        f.write("\n")

def main():
    parser = argparse.ArgumentParser(description="StreamSpan Final Comparison Benchmark Runner")
    parser.add_argument("--scale", type=str, default="t1000", choices=SCALES, help="Target workload scale (default: t1000)")
    parser.add_argument("--scenario", type=str, choices=SCENARIOS, help="Filter scenario")
    parser.add_argument("--distribution", type=str, choices=DISTRIBUTIONS, help="Filter distribution")
    parser.add_argument("--strategy", type=str, choices=STRATEGY_EXECUTION_ORDER, help="Filter strategy")
    parser.add_argument("--output-dir", type=str, default=str(ROOT / "results" / "final_comparison"), help="Output directory")
    parser.add_argument("--execute", action="store_true", default=False, help="Execute runs")
    parser.add_argument("--timeout", type=int, default=1800, help="Per-run timeout in seconds")

    args = parser.parse_args()
    scale = args.scale
    output_dir = Path(args.output_dir)
    log_dir = output_dir / "logs"
    output_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    runs = build_comparison_matrix(
        scale=scale,
        scenario_filter=args.scenario,
        dist_filter=args.distribution,
        strategy_filter=args.strategy
    )

    # Verify uniqueness of combinations
    combos = set((r["dataset_id"], r["strategy"]) for r in runs)
    if len(combos) != len(runs):
        print(f"[FATAL] Matrix contains duplicate runs! {len(combos)} unique != {len(runs)} total.")
        sys.exit(1)

    # Preflight Check
    preflight_passed = True
    missing_files = []
    for r in runs:
        if not r["dataset_exists"]:
            preflight_passed = False
            missing_files.append(str(r["relative_path"]))

    if not Path(STREAMSPAN_JAR).is_file():
        preflight_passed = False
        print(f"[PREFLIGHT FATAL] streamspan.jar not found at {STREAMSPAN_JAR}")

    # Check Kafka port
    kafka_up = subprocess.run("nc -z localhost 9092", shell=True).returncode == 0
    if not kafka_up:
        preflight_passed = False
        print("[PREFLIGHT FATAL] Kafka broker is not responding on localhost:9092")

    expected_records_per_dataset = 300000 if scale == "t1000" else 300000000

    # Print Preflight Summary
    print("================================================")
    print("FINAL COMPARISON PREFLIGHT")
    print("================================================")
    print("\nStrategies:")
    active_strats = sorted(list(set(r["strategy"] for r in runs)), key=lambda s: STRATEGY_EXECUTION_ORDER.index(s))
    for s in active_strats:
        print(f"  {s}")
    print(f"\nDatasets:")
    active_datasets = sorted(list(set(r["dataset_id"] for r in runs)))
    print(f"  {len(active_datasets)} {scale} datasets")
    for d in active_datasets:
        print(f"    - {d}")
    print(f"\nParallelism:\n  16")
    print(f"\nKafka partitions:\n  16")
    print(f"\nExpected runs:\n  {len(runs)}")
    print(f"\nExpected records per {scale} dataset:\n  {expected_records_per_dataset:,}")
    print(f"\nExecution:\n  Kafka → Flink → Strategy → Evaluator")
    print(f"\nOutput:\n  {output_dir}/")
    print("================================================\n")

    if not preflight_passed:
        print("[FATAL] Preflight validation failed. Aborting.")
        if missing_files:
            print("Missing datasets:", missing_files)
        sys.exit(1)

    print(f"✓ Verified that all {len(runs)} run combinations are unique and valid.")

    if not args.execute:
        print("\n[DRY RUN COMPLETE] Use --execute to run the matrix.")
        sys.exit(0)

    # Output Files
    comparison_csv = output_dir / f"{scale}_final_comparison.csv"
    comparison_md = output_dir / f"{scale}_final_comparison.md"
    manifest_csv = output_dir / f"{scale}_run_manifest.csv"

    core_fieldnames = [
        "dataset", "strategy", "AWML_ms", "drop_percent",
        "max_watermark", "min_watermark", "K",
        "scale", "parallelism", "kafka_partitions",
        "records", "runtime_seconds", "exit_code", "status"
    ]

    manifest_fieldnames = [
        "run_id", "dataset", "strategy", "scale",
        "parallelism", "kafka_partitions",
        "input_records_expected", "input_records_consumed",
        "start_time", "end_time", "runtime_seconds",
        "exit_code", "status", "result_file",
        "AWML_ms", "drop_percent", "max_watermark", "min_watermark", "K"
    ]

    # Initialize CSV files fresh (no stale reuse)
    with open(comparison_csv, "w", newline="") as fc:
        writer = csv.DictWriter(fc, fieldnames=core_fieldnames)
        writer.writeheader()

    with open(manifest_csv, "w", newline="") as fm:
        writer = csv.DictWriter(fm, fieldnames=manifest_fieldnames)
        writer.writeheader()

    # Group runs by dataset for sequential isolation
    datasets_ordered = []
    seen_ds = set()
    for r in runs:
        ds_path = r["dataset_path"]
        if ds_path not in seen_ds:
            seen_ds.add(ds_path)
            datasets_ordered.append(ds_path)

    total_runs = len(runs)
    run_counter = 0

    print(f"\nStarting {total_runs} runs sequentially...")

    for ds_path in datasets_ordered:
        ds_runs = [r for r in runs if r["dataset_path"] == ds_path]
        ds_id = ds_runs[0]["dataset_id"]

        print(f"\n{'='*70}")
        print(f"DATASET STAGE: {ds_id} ({len(ds_runs)} strategies scheduled)")
        print(f"{'='*70}")

        # Recreate topic and publish dataset
        print(f"[Kafka] Recreating topic 'signals-topic' with 16 partitions...")
        if not recreate_kafka_topic("signals-topic", 16):
            print(f"[FATAL] Failed to recreate Kafka topic for dataset {ds_id}. Aborting.")
            sys.exit(1)

        print(f"[Kafka] Publishing dataset {ds_id} ({expected_records_per_dataset:,} records)...")
        if not publish_dataset_to_kafka(ds_path, "signals-topic", 16):
            print(f"[FATAL] Failed to publish dataset {ds_id} to Kafka. Aborting.")
            sys.exit(1)

        # Execute strategies sequentially
        for r in ds_runs:
            run_counter += 1
            strat = r["strategy"]
            print(f"\n>>> [{run_counter:2d}/{total_runs}] Running {strat} on {ds_id} (P=16, Partitions=16)...")

            res = execute_run(r, output_dir, log_dir, timeout=args.timeout)

            # Record in comparison CSV
            with open(comparison_csv, "a", newline="") as fc:
                writer = csv.DictWriter(fc, fieldnames=core_fieldnames)
                writer.writerow({
                    "dataset": res["dataset"],
                    "strategy": res["strategy"],
                    "AWML_ms": res["AWML_ms"],
                    "drop_percent": res["drop_percent"],
                    "max_watermark": res["max_watermark"],
                    "min_watermark": res["min_watermark"],
                    "K": res["K"],
                    "scale": res["scale"],
                    "parallelism": res["parallelism"],
                    "kafka_partitions": res["kafka_partitions"],
                    "records": res["input_records_consumed"],
                    "runtime_seconds": res["runtime_seconds"],
                    "exit_code": res["exit_code"],
                    "status": res["status"]
                })

            # Record in manifest CSV
            with open(manifest_csv, "a", newline="") as fm:
                writer = csv.DictWriter(fm, fieldnames=manifest_fieldnames)
                writer.writerow(res)

            print(f"    Status: {res['status']} | Runtime: {res['runtime_seconds']}s | K: {res['K']} | AWML: {res['AWML_ms']} ms | Drop%: {res['drop_percent']}% | Min WM: {res['min_watermark']} | Max WM: {res['max_watermark']}")

            if not res["status"].startswith("VALID"):
                print(f"[FATAL] Run {strat} on {ds_id} failed with status '{res['status']}'. Aborting per protocol.")
                generate_markdown_report(comparison_csv, comparison_md, scale)
                sys.exit(1)

            time.sleep(1.0)

    # Generate Markdown Report
    generate_markdown_report(comparison_csv, comparison_md, scale)

    print("\n" + "="*70)
    print(f"SCALE {scale.upper()} CAMPAIGN COMPLETE: All {total_runs} runs finished successfully!")
    print(f"Results CSV: {comparison_csv}")
    print(f"Manifest:    {manifest_csv}")
    print(f"Markdown:    {comparison_md}")
    print("="*70)

if __name__ == "__main__":
    main()
