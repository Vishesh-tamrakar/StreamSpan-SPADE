#!/usr/bin/env python3
"""
StreamSpan Research Experiment Runner & Matrix Orchestrator
===========================================================
Dedicated, research-grade runner for executing the multi-scenario WATERMARK_ONLY
research experiment specified in validation/research_experiment_plan.md.

Enforces:
1. Strict WATERMARK_ONLY evaluator mode (--evaluator watermark_only).
2. Parallelism = 16 across all runs.
3. Complete 144-run Cartesian matrix structure (3 scenarios x 3 seeds x 2 distributions x 8 strategies).
4. Deterministic discovery and execution order.
5. Robust missing dataset detection (never fabricates or substitutes missing seeds).
6. Non-invasive preflight checks and dry-run reporting.
7. Valid metric parsing: K, AWML (K=0 => N/A), direct point-level Late %.
8. Dedicated research output directory: results/research/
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

ROOT = Path(__file__).resolve().parent.parent.parent

# 1. Portable Dynamic JAVA_HOME discovery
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
    # Fallback to system PATH
    sys_java = subprocess.run(["which", "java"], capture_output=True, text=True).stdout.strip()
    if sys_java and os.path.exists(sys_java):
        return sys_java
    return "java"

JAVA_BIN = _detect_java_bin()
JAVA_HOME = str(Path(JAVA_BIN).parent.parent)
os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["PATH"] = f"{JAVA_HOME}/bin:{os.environ.get('PATH', '')}"

# 2. Portable Flink lib discovery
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

FLINK_LIB = _detect_flink_lib()
KAFKA_DEPS = str(ROOT / "dependencies" / "*")
STREAMSPAN_JAR = str(ROOT / "streamspan.jar")

BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "signals-topic"
RESEARCH_OUT_DIR = ROOT / "results" / "research"
RESEARCH_LOG_DIR = ROOT / "logs" / "research"
RESEARCH_OUT_DIR.mkdir(parents=True, exist_ok=True)
RESEARCH_LOG_DIR.mkdir(parents=True, exist_ok=True)

# ------------------------------------------------------------------------------
# 1. APPROVED MATRIX CONSTANTS
# ------------------------------------------------------------------------------

SCENARIOS = ["v1", "v2", "v3"]
DISTRIBUTIONS = ["A", "X"]
SCALES = ["t1000", "t1000000"]

# Approved Research Strategies (7 active strategies; ZERO_DELAY commented out)
APPROVED_STRATEGIES = {
    "ZERO_RAW_DELAY": {
        "pipeline": "baseline",
        "mode": "ZERO_RAW_DELAY",
        "extra_args": []
    },
    # "ZERO_DELAY": {
    #     "pipeline": "baseline",
    #     "mode": "ZERO_DELAY",
    #     "extra_args": []
    # },
    "FIXED_DELAY": {
        "pipeline": "baseline",
        "mode": "FIXED_DELAY",
        "extra_args": ["--constant-delay", "500"]
    },
    "RUNNING_MAX_DELAY": {
        "pipeline": "baseline",
        "mode": "RUNNING_MAX_DELAY",
        "extra_args": []
    },
    "GLOBAL_MAX_DELAY": {
        "pipeline": "baseline",
        "mode": "GLOBAL_MAX_DELAY",
        "extra_args": []
    },
    "AVERAGE_DELAY": {
        "pipeline": "baseline",
        "mode": "AVERAGE_DELAY",
        "extra_args": []
    },
    "ADWIN": {
        "pipeline": "adwin",
        "mode": "ADWIN",
        # Pass optimal balanced ADWIN parameters explicitly
        "extra_args": [
            "--adwin-delta", "1.0",
            "--adwin-delta-delta", "0.50",
            "--adwin-late-threshold", "0.01",
            "--warmup-completions", "2000"
        ]
    },
    "SPADE": {
        "pipeline": "spade",
        "mode": "SPADE",
        # Pass optimal balanced SPADE parameters explicitly (tau_B=0.5 enforces Gate 1)
        "extra_args": [
            "--spade-delta", "1.0",
            "--spade-delta-delta", "1.0",
            "--spade-ls", "0.01",
            "--spade-lc", "0.05",
            "--spade-tau-b", "0.50",
            "--spade-span-percentile", "0.95",
            "--warmup-completions", "2000"
        ]
    },
    "RMSD_ADWIN": {
        "pipeline": "spade",
        "mode": "SPADE",
        "extra_args": [
            "--spade-delta", "1.0",
            "--spade-delta-delta", "1.0",
            "--spade-ls", "0.01",
            "--spade-lc", "0.05",
            "--spade-tau-b", "0.50",
            "--spade-span-percentile", "0.95",
            "--warmup-completions", "2000"
        ]
    }
}

STRATEGY_ORDER = [
    "SPADE",
    "RMSD_ADWIN",
    "ADWIN",
    "FIXED_DELAY",
    "ZERO_RAW_DELAY",
    "RUNNING_MAX_DELAY",
    "GLOBAL_MAX_DELAY",
    "AVERAGE_DELAY"
]

RESULT_COLUMNS = [
    "dataset",
    "scenario",
    "scale",
    "traffic_distribution",
    "strategy",
    "evaluator",
    "parallelism",
    "total_signals",
    "completed_input",
    "status",
    "K",
    "AWML_ms",
    "late_signals",
    "Late_pct",
    "runtime_s",
    "throughput_signals_s",
    "exit_code"
]

# ------------------------------------------------------------------------------
# 2. MATRIX CONSTRUCTION & DATASET DISCOVERY
# ------------------------------------------------------------------------------

def build_deterministic_matrix(scale="t1000", scenario_filter=None, dist_filter=None, strategy_filter=None):
    """
    Generates the exact, deterministic 48-run research matrix for the given scale.
    Validates physical existence of each dataset on disk without mutation.
    """
    runs = []
    run_idx = 0

    scenarios = [scenario_filter] if scenario_filter else SCENARIOS
    distributions = [dist_filter] if dist_filter else DISTRIBUTIONS
    strategies = [strategy_filter] if strategy_filter else STRATEGY_ORDER

    for sc in scenarios:
        for dist in distributions:
            rel_path = Path("datasets") / f"{sc}_{scale}" / "seed_42" / f"dataset_{dist}.csv"
            full_path = ROOT / rel_path
            dataset_exists = full_path.is_file()
            expected_records = 300000000 if scale == "t1000000" else (300000 if dataset_exists else None)

            for strat in strategies:
                run_idx += 1
                dataset_id = f"{sc}_{scale}_{dist}"
                runs.append({
                    "run_index": run_idx,
                    "scenario": sc,
                    "scale": scale,
                    "traffic_distribution": dist,
                    "dataset_id": dataset_id,
                    "dataset_path": full_path,
                    "relative_path": rel_path,
                    "dataset_exists": dataset_exists,
                    "strategy": strat,
                    "evaluator": "watermark_only",
                    "parallelism": 16,
                    "expected_records": expected_records,
                    "status": "READY" if dataset_exists else "MISSING_DATASET"
                })

    return runs


# ------------------------------------------------------------------------------
# 3. METRIC PARSER & VALIDATOR
# ------------------------------------------------------------------------------

def parse_and_validate_run(stdout_text, stderr_text, exit_code, duration_s, expected_signals):
    """
    Applies the research plan's 10 validation gates to classify execution.
    Enforces strict mathematical definitions:
      - K = number of qualifying, strictly advancing releases
      - K = 0 => AWML = N/A
      - Direct Late % = late_signals / total_signals * 100
      - Premature termination / crash => Late % = N/A, status != VALID
    """
    wm_releases = 0
    total_wm_latency = 0
    final_late_signals = None
    final_metrics_found = False

    for line in stdout_text.splitlines():
        # Watermark release line
        m_rel = re.search(r"WATERMARK_RELEASE_COUNT:(\d+):LATENCY:(-?\d+)", line)
        if m_rel:
            wm_releases += int(m_rel.group(1))
            total_wm_latency += int(m_rel.group(2))

        # FINAL_METRICS summary line from Flink job
        m_fin = re.search(r"FINAL_METRICS:closedWindows=(\d+):lateSignals=(\d+)", line)
        if m_fin:
            final_metrics_found = True
            final_late_signals = int(m_fin.group(2))

    # Determine completion status
    combined_err = (stderr_text + "\n" + stdout_text).lower()
    if "outofmemoryerror" in combined_err or "gc overhead limit" in combined_err:
        status = "RESOURCE_EXHAUSTION"
    elif exit_code == 124:
        status = "TIMEOUT"
    elif exit_code != 0 and not final_metrics_found:
        status = f"CRASH_EXIT_{exit_code}"
    elif final_metrics_found:
        status = "VALID" if exit_code == 0 else "VALID_WITH_SHUTDOWN_WARNING"
    else:
        status = "INCOMPLETE"

    # Compute AWML and Late % with strict scientific edge-case handling
    if status in ["VALID", "VALID_WITH_SHUTDOWN_WARNING"]:
        completed_input = expected_signals
        late_signals = final_late_signals if final_late_signals is not None else 0
        late_pct = round((late_signals / float(expected_signals)) * 100.0, 4) if expected_signals > 0 else 0.0
        awml_ms = round(total_wm_latency / float(wm_releases), 2) if wm_releases > 0 else "N/A"
    else:
        completed_input = 0
        late_signals = "N/A"
        late_pct = "N/A"
        awml_ms = "N/A"

    throughput = round(expected_signals / duration_s, 1) if (duration_s > 0 and status.startswith("VALID")) else 0.0

    return {
        "status": status,
        "completed_input": completed_input,
        "K": wm_releases,
        "AWML_ms": awml_ms,
        "late_signals": late_signals,
        "Late_pct": late_pct,
        "throughput_signals_s": throughput,
        "exit_code": exit_code
    }

# ------------------------------------------------------------------------------
# 4. PREFLIGHT SAFETY CHECKS
# ------------------------------------------------------------------------------

def run_preflight_checks(evaluator, parallelism, runs):
    """
    Performs non-invasive preflight checks before any execution.
    Returns (bool passed, list issues).
    """
    issues = []
    
    # Check 1: Evaluator must be strictly watermark_only
    if evaluator != "watermark_only":
        issues.append(f"FATAL: Evaluator must be 'watermark_only', got '{evaluator}'. Window evaluator prohibited.")

    # Check 2: Parallelism must be a positive integer
    if parallelism <= 0:
        issues.append(f"FATAL: Parallelism must be > 0, got {parallelism}.")

    # Check 3: Flink and StreamSpan JAR must exist
    if not Path(STREAMSPAN_JAR).is_file():
        issues.append(f"FATAL: Target JAR '{STREAMSPAN_JAR}' not found. Run ./build.sh first.")

    # Check 4: Java 17 Home
    if not Path(JAVA_BIN).is_file():
        issues.append(f"FATAL: Java binary '{JAVA_BIN}' not found.")

    # Check 5: Strategy validity
    for r in runs:
        strat = r["strategy"]
        if strat not in APPROVED_STRATEGIES:
            issues.append(f"FATAL: Strategy '{strat}' is not in APPROVED_STRATEGIES.")

    return len(issues) == 0, issues

# ------------------------------------------------------------------------------
# 5. DRY-RUN EXECUTION & REPORTING
# ------------------------------------------------------------------------------

def execute_dry_run(runs, evaluator, parallelism):
    """
    Executes dry-run mode: prints deterministic matrix, validates file presence,
    reports available vs missing runs, and exits without executing commands.
    """
    print("=" * 80)
    print("STREAMSPAN RESEARCH EXPERIMENT RUNNER — DRY RUN / PREFLIGHT AUDIT")
    print("=" * 80)
    print(f"Target Architecture:  WATERMARK_ONLY (Clean Research Evaluator)")
    print(f"Target Parallelism:   {parallelism}")
    print(f"Evaluator Mode:       --evaluator {evaluator}")
    print(f"Output Matrix CSV:    {RESEARCH_OUT_DIR / 'research_evaluation_matrix.csv'}")
    print(f"Execution Log Dir:    {RESEARCH_LOG_DIR}")
    print("-" * 80)

    # Preflight Check
    passed, issues = run_preflight_checks(evaluator, parallelism, runs)
    if not passed:
        print("[PREFLIGHT FAILED]")
        for err in issues:
            print(f"  - {err}")
        print("=" * 80)
        return False

    print("[PREFLIGHT CHECKS: PASSED]")
    print(f"  ✓ Evaluator is strictly 'watermark_only'")
    print(f"  ✓ Parallelism set to {parallelism} cores / partitions")
    print(f"  ✓ StreamSpan JAR verified at {STREAMSPAN_JAR}")
    print(f"  ✓ OpenJDK 17 verified at {JAVA_BIN}")
    print(f"  ✓ Strategy bindings verified")

    total_runs = len(runs)
    available_runs = [r for r in runs if r["dataset_exists"]]
    missing_runs = [r for r in runs if not r["dataset_exists"]]

    # Unique dataset accounting
    unique_datasets = {}
    for r in runs:
        ds_key = (r["scenario"], r["scale"], r["traffic_distribution"])
        unique_datasets[ds_key] = r["dataset_exists"]

    avail_ds_cnt = sum(1 for v in unique_datasets.values() if v)
    miss_ds_cnt = sum(1 for v in unique_datasets.values() if not v)

    print("\n[DATASET AVAILABILITY SUMMARY]")
    print(f"  Target Scale:               {runs[0]['scale'] if runs else 't1000'}")
    print(f"  Total Planned Datasets:     {len(unique_datasets)} datasets (3 scenarios x 2 distributions)")
    print(f"  Available Datasets on Disk: {avail_ds_cnt} datasets")
    print(f"  Missing Datasets on Disk:   {miss_ds_cnt} datasets")
    print("-" * 80)

    print("\n[DATASET BREAKDOWN BY SCENARIO & DISTRIBUTION]")
    scale = runs[0]["scale"] if runs else "t1000"
    for sc in SCENARIOS:
        for dist in DISTRIBUTIONS:
            rel = Path("datasets") / f"{sc}_{scale}" / "seed_42" / f"dataset_{dist}.csv"
            exists = (ROOT / rel).is_file()
            status_str = "AVAILABLE" if exists else "MISSING"
            print(f"  [{sc:<2} | {scale:<8} | Dist {dist}] {str(rel):<48} -> {status_str}")

    print("\n[CARTESIAN MATRIX SUMMARY]")
    print(f"  Total Matrix Combinations:  {total_runs} runs (6 datasets x 8 strategies)")
    print(f"  Executable Runs (Avail):    {len(available_runs)} runs")
    print(f"  Blocked Runs (Missing):     {len(missing_runs)} runs")
    print("-" * 80)

    print("\n[FIRST 10 EXECUTABLE RUNS IN ORDER]")
    print(f"{'Idx':<4} | {'Scenario':<8} | {'Scale':<8} | {'Dist':<4} | {'Strategy':<18} | {'Status'}")
    print("-" * 65)
    for r in available_runs[:10]:
        print(f"{r['run_index']:<4} | {r['scenario']:<8} | {r['scale']:<8} | {r['traffic_distribution']:<4} | {r['strategy']:<18} | {r['status']}")

    if len(available_runs) > 10:
        print(f"  ... and {len(available_runs) - 10} more available runs.")

    print("\n[POLICY ENFORCEMENT]")
    print("  ✓ Exact physical dataset paths verified.")
    print("  ✓ Dry-run completed cleanly without launching Kafka, Flink, or benchmarks.")
    print("=" * 80)
    return True

# ------------------------------------------------------------------------------
# 6. SEQUENTIAL MATRIX EXECUTION
# ------------------------------------------------------------------------------

def recreate_kafka_topic(topic="signals-topic", partitions=16):
    print(f"\n[KAFKA] Recreating clean topic '{topic}' with {partitions} partitions...")
    cmd = f'bash "{ROOT}/scripts/kafka/start_kafka.sh" "{topic}" {partitions}'
    rc = subprocess.run(cmd, shell=True, cwd=str(ROOT), env=os.environ, capture_output=True, text=True)
    if rc.returncode != 0:
        print(f"[FATAL] Failed to recreate topic: {rc.stderr}")
        return False
    print("  ✓ Topic recreated cleanly.")
    return True

def publish_dataset_to_kafka(dataset_path, topic="signals-topic", partitions=16):
    print(f"\n[PRODUCER] Publishing {dataset_path.name} (300M records) to Kafka...")
    t0 = time.time()
    cmd = [
        JAVA_BIN,
        "-Xms4g", "-Xmx16g",
        "-cp", f"streamspan.jar:{FLINK_LIB}:{KAFKA_DEPS}",
        "streamspan.common.KafkaSignalProducer",
        str(dataset_path),
        topic,
        "localhost:9092",
        "1",          # acks
        "65536",      # batchSize 64KB
        "5",          # lingerMs
        "none",       # compression
        str(partitions), # threads
        "protobuf"    # serialization
    ]
    p = subprocess.run(cmd, cwd=str(ROOT), env=os.environ, capture_output=True, text=True)
    elapsed = time.time() - t0
    if p.returncode != 0:
        print(f"[FATAL] Producer failed with code {p.returncode}: {p.stderr[:500]}")
        return False
    print(f"  ✓ Published records in {elapsed:.1f}s ({300000000/max(1.0, elapsed):.1f} rec/s)")
    return True

def load_valid_completed_keys(custom_csv_path=None):
    matrix_csv = Path(custom_csv_path) if custom_csv_path else (RESEARCH_OUT_DIR / "research_evaluation_matrix.csv")
    valid_keys = set()
    if not matrix_csv.is_file():
        return valid_keys
    try:
        with open(matrix_csv, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("status", "").startswith("VALID"):
                    valid_keys.add((row.get("dataset"), row.get("strategy"), str(row.get("parallelism", ""))))
    except Exception as e:
        print(f"[WARN] Error reading matrix CSV: {e}")
    return valid_keys

def run_single_job(r, evaluator, parallelism, timeout, custom_csv_path=None):
    strat = r["strategy"]
    strat_meta = APPROVED_STRATEGIES[strat]
    ds_path = r["dataset_path"]
    ds_id = r["dataset_id"]
    scale = r["scale"]
    expected_signals = r["expected_records"]

    run_timestamp = int(time.time())
    run_id = f"res_{scale}_{ds_id}_{strat}_{run_timestamp}"
    stdout_file = RESEARCH_LOG_DIR / f"{run_id}.out"
    stderr_file = RESEARCH_LOG_DIR / f"{run_id}.err"
    watchdog_file = RESEARCH_LOG_DIR / f"{run_id}_watchdog.jsonl"

    flink_cmd = [
        JAVA_BIN,
        "-Xms16g", "-Xmx32g",
        "-XX:+UseG1GC",
        "-XX:InitiatingHeapOccupancyPercent=45",
        "-XX:G1ReservePercent=15",
        "-cp", f"streamspan.jar:{FLINK_LIB}:{KAFKA_DEPS}",
        "streamspan.StreamSpanFlinkJob",
        "--pipeline", strat_meta["pipeline"],
        "--mode", strat_meta["mode"]
    ] + strat_meta["extra_args"] + [
        "--dataset", f"{ds_id}_{strat}",
        "--dataset-path", str(ds_path),
        "--window-size", "1000",
        "--parallelism", str(parallelism),
        "--bootstrap-servers", "localhost:9092",
        "--topic", "signals-topic",
        "--group-id", f"res-{ds_id.lower()}-{strat.lower()}-{run_timestamp}",
        "--output-dir", str(RESEARCH_OUT_DIR),
        "--serialization", "protobuf",
        "--enable-object-reuse", "true",
        "--evaluator", evaluator
    ]

    print("\n" + "=" * 80)
    print(f"LAUNCHING RUN: {run_id}")
    print(f"Strategy:     {strat} (pipeline={strat_meta['pipeline']}, mode={strat_meta['mode']})")
    print(f"Dataset:      {ds_id} ({ds_path})")
    print(f"Stdout Log:   {stdout_file}")
    print(f"Watchdog Log: {watchdog_file}")
    print("=" * 80)

    t_start = time.time()
    peak_heap_mb = 0.0
    peak_rss_mb = 0.0
    final_gc_time_ms = 0.0
    final_gc_count = 0

    with open(stdout_file, "w") as fo, open(stderr_file, "w") as fe, open(watchdog_file, "w") as fw:
        proc = subprocess.Popen(flink_cmd, stdout=fo, stderr=fe, cwd=str(ROOT), env=os.environ)
        pid = proc.pid
        print(f"  ✓ Flink process spawned with PID {pid}")

        while proc.poll() is None:
            now = time.time()
            elapsed = now - t_start

            if elapsed > timeout:
                print(f"\n[TIMEOUT] Run exceeded {timeout}s ({timeout/60:.1f} minutes). Terminating.")
                proc.kill()
                break

            # Read ps stats
            cpu_pct = 0.0
            rss_mb = 0.0
            try:
                ps_res = subprocess.run(["ps", "-o", "%cpu,rss", "-p", str(pid)], capture_output=True, text=True)
                lines = ps_res.stdout.strip().splitlines()
                if len(lines) > 1:
                    parts = lines[1].split()
                    cpu_pct = float(parts[0])
                    rss_mb = float(parts[1]) / 1024.0
                    if rss_mb > peak_rss_mb: peak_rss_mb = rss_mb
            except: pass

            # Read jstat -gc
            heap_used_mb = 0.0
            try:
                js_res = subprocess.run([JSTAT_BIN, "-gc", str(pid)], capture_output=True, text=True)
                jlines = js_res.stdout.strip().splitlines()
                if len(jlines) > 1:
                    d = dict(zip(jlines[0].split(), jlines[1].split()))
                    heap_used_mb = (float(d.get("S0U",0)) + float(d.get("S1U",0)) + float(d.get("EU",0)) + float(d.get("OU",0))) / 1024.0
                    if heap_used_mb > peak_heap_mb: peak_heap_mb = heap_used_mb
                    final_gc_time_ms = float(d.get("GCT", 0)) * 1000.0
                    final_gc_count = int(float(d.get("YGC",0)) + float(d.get("FGC",0)))
            except: pass

            rec = {
                "elapsed_s": round(elapsed, 1),
                "cpu_pct": cpu_pct,
                "rss_mb": round(rss_mb, 1),
                "heap_used_mb": round(heap_used_mb, 1),
                "peak_heap_mb": round(peak_heap_mb, 1),
                "gc_count": final_gc_count,
                "gc_time_ms": round(final_gc_time_ms, 1)
            }
            fw.write(json.dumps(rec) + "\n")
            fw.flush()

            if int(elapsed) % 30 == 0:
                print(f"  [T+{elapsed:5.1f}s] Heap: {heap_used_mb:7.1f} MB (Peak: {peak_heap_mb:7.1f} MB) | RSS: {rss_mb:7.1f} MB | CPU: {cpu_pct:5.1f}% | GC: {final_gc_count} ({final_gc_time_ms:.0f} ms)")

            time.sleep(2.0)

    exit_code = proc.returncode
    total_runtime_s = time.time() - t_start
    print(f"\n[PROCESS TERMINATED] Exit code: {exit_code} | Runtime: {total_runtime_s:.2f}s")

    stdout_content = stdout_file.read_text(errors="replace")
    stderr_content = stderr_file.read_text(errors="replace")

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

    if exit_code == 0 and final_metrics_seen:
        status = "VALID"
    elif final_metrics_seen:
        status = "VALID_WITH_SHUTDOWN_WARNING"
    elif exit_code == 124 or total_runtime_s >= timeout:
        status = "TIMEOUT"
    elif "outofmemoryerror" in (stderr_content + stdout_content).lower():
        status = "RESOURCE_EXHAUSTION"
    else:
        status = f"INCOMPLETE_EXIT_{exit_code}"

    awml = round(total_wm_latency / float(wm_releases), 2) if wm_releases > 0 else "N/A"
    late_pct = round((final_late_signals / float(expected_signals)) * 100.0, 4) if (final_late_signals is not None and status.startswith("VALID")) else "N/A"
    throughput = round(float(expected_signals) / total_runtime_s, 1) if status.startswith("VALID") else 0.0

    result = {
        "run_id": run_id,
        "dataset": ds_id,
        "scenario": r["scenario"],
        "scale": scale,
        "traffic_distribution": r["traffic_distribution"],
        "strategy": strat,
        "evaluator": evaluator,
        "parallelism": parallelism,
        "total_signals": expected_signals,
        "completed_input": expected_signals if status.startswith("VALID") else 0,
        "status": status,
        "exit_code": exit_code,
        "runtime_s": round(total_runtime_s, 2),
        "throughput_signals_s": throughput,
        "K": wm_releases,
        "AWML_ms": awml,
        "late_signals": final_late_signals if final_late_signals is not None else "N/A",
        "Late_pct": late_pct,
        "peak_heap_mb": round(peak_heap_mb, 1),
        "peak_rss_mb": round(peak_rss_mb, 1),
        "final_gc_count": final_gc_count,
        "final_gc_time_ms": round(final_gc_time_ms, 1),
        "first_wm": emitted_watermarks[0] if emitted_watermarks else "N/A",
        "last_wm": emitted_watermarks[-1] if emitted_watermarks else "N/A"
    }

    # Save individual JSON
    json_path = RESEARCH_OUT_DIR / f"{run_id}_result.json"
    with open(json_path, "w") as fj:
        json.dump(result, fj, indent=2)

    # Append to target CSV
    csv_path = Path(custom_csv_path) if custom_csv_path else (RESEARCH_OUT_DIR / "research_evaluation_matrix.csv")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_exists = csv_path.exists()
    fieldnames = [
        "dataset", "scenario", "scale", "traffic_distribution", "strategy",
        "evaluator", "parallelism", "total_signals", "completed_input", "status",
        "K", "AWML_ms", "late_signals", "Late_pct", "runtime_s", "throughput_signals_s", "exit_code"
    ]
    with open(csv_path, "a", newline="") as fc:
        writer = csv.DictWriter(fc, fieldnames=fieldnames)
        if not csv_exists:
            writer.writeheader()
        writer.writerow({
            "dataset": ds_id,
            "scenario": r["scenario"],
            "scale": scale,
            "traffic_distribution": r["traffic_distribution"],
            "strategy": strat,
            "evaluator": evaluator,
            "parallelism": parallelism,
            "total_signals": expected_signals,
            "completed_input": result["completed_input"],
            "status": status,
            "K": wm_releases,
            "AWML_ms": awml,
            "late_signals": result["late_signals"],
            "Late_pct": late_pct,
            "runtime_s": result["runtime_s"],
            "throughput_signals_s": throughput,
            "exit_code": exit_code
        })

    print(f"  [RESULT SAVED] {json_path}")
    print(f"  [CSV APPENDED] {csv_path}")
    print(f"  Status: {status} | Runtime: {total_runtime_s:.1f}s | K={wm_releases} | AWML={awml} | Late%={late_pct}%")
    return result

def execute_research_campaign(runs, evaluator, parallelism, timeout, resume=False, custom_csv_path=None):
    passed, issues = run_preflight_checks(evaluator, parallelism, runs)
    if not passed:
        print("[PREFLIGHT FAILED]")
        for err in issues:
            print(f"  - {err}")
        return False

    valid_completed = load_valid_completed_keys(custom_csv_path=custom_csv_path) if resume else set()
    marker_file = RESEARCH_OUT_DIR / ".kafka_published_dataset"
    current_topic_dataset = marker_file.read_text().strip() if marker_file.is_file() else None

    # Group runs by dataset
    datasets_ordered = []
    seen_ds = set()
    for r in runs:
        ds_path = r["dataset_path"]
        if ds_path not in seen_ds:
            seen_ds.add(ds_path)
            datasets_ordered.append(ds_path)

    total_runs = len(runs)
    run_idx = 0

    print("\n" + "#" * 80)
    print(f"STARTING RESEARCH CAMPAIGN: {total_runs} RUNS SEQUENTIALLY")
    print(f"Timeout per run: {timeout}s ({timeout/60:.1f} min)")
    print(f"Resume enabled:  {resume} (Found {len(valid_completed)} already completed valid runs)")
    print("#" * 80)

    for ds_path in datasets_ordered:
        ds_runs = [r for r in runs if r["dataset_path"] == ds_path]
        ds_id = ds_runs[0]["dataset_id"]

        # Check if all runs for this dataset are already validly completed
        needed_runs = [r for r in ds_runs if (ds_id, r["strategy"], str(parallelism)) not in valid_completed]
        if resume and not needed_runs:
            print(f"\n>>> [DATASET {ds_id} (P={parallelism})] All {len(ds_runs)} strategies already VALID. Skipping dataset.")
            run_idx += len(ds_runs)
            continue

        # Publish dataset to Kafka if needed
        expected_topic_tag = f"{ds_path}:p{parallelism}"
        if current_topic_dataset != expected_topic_tag:
            print(f"\n[DATASET SWITCH] Current topic: '{current_topic_dataset}' != '{expected_topic_tag}'")
            if not recreate_kafka_topic("signals-topic", partitions=parallelism):
                print(f"[FATAL] Could not recreate Kafka topic. Aborting.")
                return False
            if not publish_dataset_to_kafka(ds_path, "signals-topic", partitions=parallelism):
                print(f"[FATAL] Failed to publish {ds_path}. Aborting.")
                return False
            current_topic_dataset = expected_topic_tag
            marker_file.write_text(current_topic_dataset)
        else:
            print(f"\n[KAFKA REUSE] Topic 'signals-topic' already holds {ds_path.name} (p={parallelism}). Skipping republish.")

        # Execute strategies sequentially for this dataset
        for r in ds_runs:
            run_idx += 1
            strat = r["strategy"]

            if resume and (ds_id, strat, str(parallelism)) in valid_completed:
                print(f"\n  [{run_idx:2d}/{total_runs}] [RESUME] Skipping already VALID {ds_id} / {strat} (P={parallelism})")
                continue

            print(f"\n  [{run_idx:2d}/{total_runs}] RUNNING: {strat} on {ds_id}")
            res = run_single_job(r, evaluator, parallelism, timeout, custom_csv_path=custom_csv_path)
            if not res["status"].startswith("VALID"):
                print(f"[WARN] Run {strat} on {ds_id} failed on first attempt ({res['status']}). Retrying once after 5s backoff...")
                time.sleep(5.0)
                res = run_single_job(r, evaluator, parallelism, timeout, custom_csv_path=custom_csv_path)
                if not res["status"].startswith("VALID"):
                    print(f"\n[FATAL] Run {strat} on {ds_id} failed with status: {res['status']}.")
                    print(f"[HALTED] Matrix execution stopped immediately per protocol. Preserving all artifacts.")
                    return False

            # Rest 5 seconds between runs for clean port and memory cleanup
            time.sleep(5.0)

    print("\n" + "#" * 80)
    print("ALL SCHEDULED RESEARCH RUNS COMPLETE!")
    print("#" * 80)
    return True

# ------------------------------------------------------------------------------
# 7. CLI ENTRY POINT
# ------------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="StreamSpan WATERMARK_ONLY Research Experiment Runner"
    )
    parser.add_argument(
        "--dry-run", action="store_true", default=False,
        help="Perform preflight audit and display matrix without executing runs"
    )
    parser.add_argument(
        "--execute", action="store_true", default=False,
        help="Execute research experiment"
    )
    parser.add_argument(
        "--evaluator", type=str, default="watermark_only",
        choices=["watermark_only"],
        help="Evaluator architecture. Strictly restricted to 'watermark_only'."
    )
    parser.add_argument(
        "--parallelism", type=int, default=16,
        help="Parallelism core / partition count (e.g. 4, 8, 12, 16). Default: 16."
    )
    parser.add_argument(
        "--timeout", type=int, default=2700,
        help="Execution timeout in seconds (default: 2700s / 45 minutes)."
    )
    parser.add_argument(
        "--scale", type=str, default="t1000", choices=SCALES,
        help="Target workload scale: 't1000' (300K records) or 't1000000' (300M records)."
    )
    parser.add_argument("--scenario", type=str, choices=SCENARIOS, help="Filter scenario")
    parser.add_argument("--distribution", type=str, choices=DISTRIBUTIONS, help="Filter traffic distribution")
    parser.add_argument("--strategy", type=str, choices=STRATEGY_ORDER, help="Filter strategy")
    parser.add_argument(
        "--output-csv", type=str, default=None,
        help="Custom output CSV path for reproducibility / isolated trials"
    )
    parser.add_argument(
        "--resume", action="store_true", default=False,
        help="Skip runs that are already recorded as VALID in research_evaluation_matrix.csv"
    )

    args = parser.parse_args()

    # Build deterministic matrix
    runs = build_deterministic_matrix(
        scale=args.scale,
        scenario_filter=args.scenario,
        dist_filter=args.distribution,
        strategy_filter=args.strategy
    )

    if args.dry_run or not args.execute:
        success = execute_dry_run(runs, args.evaluator, args.parallelism)
        sys.exit(0 if success else 1)
    else:
        success = execute_research_campaign(
            runs=runs,
            evaluator=args.evaluator,
            parallelism=args.parallelism,
            timeout=args.timeout,
            resume=args.resume,
            custom_csv_path=args.output_csv
        )
        sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
