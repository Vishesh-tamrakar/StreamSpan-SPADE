#!/usr/bin/env python3
"""
StreamSpan High-Throughput (t1000000) Parameter Sweep Matrix Runner
==================================================================
Runs the systematic hyperparameter sweep across all 6 t1000000 datasets:
  - v1_t1000000_A, v1_t1000000_X
  - v2_t1000000_A, v2_t1000000_X
  - v3_t1000000_A, v3_t1000000_X

Sweep Grids:
1. RMSD Configurations:
   - tau_B (Gate 1 Queue Incompleteness): [0.10, 0.25, 0.50, 0.75, 1.00]
   - ls (Gate 2 Late Start Tolerance): [0.01, 0.05, 0.10, 0.75]
   - lc (Gate 3 Late Completed Span Tolerance): [0.01, 0.02, 0.05, 0.10]
   - delta_delta (Sensitivity Damping): [0.5, 1.0]
   - warmup: [2000, 10000, 50000]

2. ADWIN Configurations:
   - delta_delta: [0.25, 0.50, 0.75]
   - l (late threshold): [0.001, 0.01, 0.05, 0.10, 0.20]
   - warmup: [2000, 20000]

Outputs:
- results/parameter_sweep_t1000000/T1000000_PARAMETER_SWEEP_RESULTS.csv
- results/parameter_sweep_t1000000/T1000000_PARAMETER_SWEEP_SUMMARY.md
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

# Dynamic Java & Dependency Discovery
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

JAVA_BIN = _detect_java_bin()
JAVA_HOME = str(Path(JAVA_BIN).parent.parent)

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
CP = f"{STREAMSPAN_JAR}:{FLINK_LIB}:{KAFKA_DEPS}"

OUT_DIR = ROOT / "results" / "parameter_sweep_t1000000"
OUT_DIR.mkdir(parents=True, exist_ok=True)
SWEEP_CSV = OUT_DIR / "T1000000_PARAMETER_SWEEP_RESULTS.csv"
SWEEP_MD = OUT_DIR / "T1000000_PARAMETER_SWEEP_SUMMARY.md"

DATASETS = {
    "v1_t1000000_A": ROOT / "datasets/v1_t1000000/seed_42/dataset_A.csv",
    "v1_t1000000_X": ROOT / "datasets/v1_t1000000/seed_42/dataset_X.csv",
    "v2_t1000000_A": ROOT / "datasets/v2_t1000000/seed_42/dataset_A.csv",
    "v2_t1000000_X": ROOT / "datasets/v2_t1000000/seed_42/dataset_X.csv",
    "v3_t1000000_A": ROOT / "datasets/v3_t1000000/seed_42/dataset_A.csv",
    "v3_t1000000_X": ROOT / "datasets/v3_t1000000/seed_42/dataset_X.csv",
}

ALL_DATASET_KEYS = list(DATASETS.keys())

def recreate_kafka_topic(parallelism=16, topic="signals-topic"):
    env = os.environ.copy()
    env["JAVA_HOME"] = JAVA_HOME
    env["PATH"] = f"{JAVA_HOME}/bin:" + env.get("PATH", "")
    cmd = f'bash "{ROOT}/scripts/kafka/start_kafka.sh" "{topic}" {parallelism}'
    subprocess.run(cmd, shell=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def publish_dataset(dataset_path, parallelism=16, topic="signals-topic"):
    cmd = [
        JAVA_BIN, "-Xms4g", "-Xmx8g", "-cp", CP,
        "streamspan.common.KafkaSignalProducer",
        str(dataset_path), topic, "localhost:9092",
        "1", "65536", "5", "none", str(parallelism), "protobuf"
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def parse_run_output(stdout_text, total_records=300000000):
    wm_releases = 0
    total_wm_latency = 0
    late_signals = 0
    max_wm = None
    min_wm = None
    
    for line in stdout_text.splitlines():
        m_rel = re.search(r"WATERMARK_RELEASE_COUNT:(\d+):LATENCY:(-?\d+)", line)
        if m_rel:
            wm_releases += int(m_rel.group(1))
            total_wm_latency += int(m_rel.group(2))
        if "FINAL_METRICS" in line:
            m_late = re.search(r"lateSignals=(\d+)", line)
            if m_late:
                late_signals = int(m_late.group(1))
            m_max = re.search(r"maxWatermark=(-?\d+)", line)
            if m_max:
                max_wm = int(m_max.group(1))
            m_min = re.search(r"minWatermark=(-?\d+)", line)
            if m_min:
                min_wm = int(m_min.group(1))
                
    awml_s = (total_wm_latency / wm_releases / 1000.0) if wm_releases > 0 else float("nan")
    drop_pct = (late_signals / float(total_records)) * 100.0 if total_records > 0 else 0.0
    return {
        "AWML_s": awml_s,
        "Drop_pct": drop_pct,
        "K": wm_releases,
        "late_signals": late_signals,
        "max_wm": max_wm,
        "min_wm": min_wm
    }

def run_single_sweep_point(dataset_key, algo, params, parallelism=16):
    ds_path = DATASETS[dataset_key]
    if not ds_path.exists():
        print(f"[ERROR] Dataset path does not exist: {ds_path}")
        return None
        
    topic = "signals-topic"
    recreate_kafka_topic(parallelism, topic)
    publish_dataset(ds_path, parallelism, topic)
    
    cmd = [
        JAVA_BIN, "-Xms6g", "-Xmx12g", "-XX:+UseG1GC", "-cp", CP,
        "streamspan.StreamSpanFlinkJob",
        "--dataset", dataset_key,
        "--dataset-path", str(ds_path),
        "--window-size", "1000",
        "--parallelism", str(parallelism),
        "--bootstrap-servers", "localhost:9092",
        "--topic", topic,
        "--group-id", f"grp-sweep-{time.time()}",
        "--serialization", "protobuf",
        "--enable-object-reuse", "true",
        "--evaluator", "watermark_only"
    ]
    
    if algo == "RMSD":
        cmd.extend([
            "--pipeline", "rmsd_adwin",
            "--mode", "RMSD_ADWIN",
            "--rmsd-delta", "1.0",
            "--rmsd-delta-delta", str(params.get("delta_delta", 1.0)),
            "--rmsd-ls", str(params.get("ls", 0.75)),
            "--rmsd-lc", str(params.get("lc", 0.05)),
            "--rmsd-tau-b", str(params.get("tau_b", 0.50)),
            "--warmup-completions", str(params.get("warmup", 2000))
        ])
    elif algo == "ADWIN":
        cmd.extend([
            "--pipeline", "adwin",
            "--mode", "ADWIN",
            "--adwin-delta", str(params.get("delta", 1.0)),
            "--adwin-delta-delta", str(params.get("delta_delta", 0.5)),
            "--adwin-late-threshold", str(params.get("l", 0.01)),
            "--warmup-completions", str(params.get("warmup", 2000))
        ])
        
    t0 = time.time()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    runtime = time.time() - t0
    
    if proc.returncode == 0:
        metrics = parse_run_output(proc.stdout)
        metrics["runtime_s"] = runtime
        return metrics
    else:
        print(f"\n[ERROR] Run failed with returncode {proc.returncode}:\n{proc.stderr[:500]}")
        return None

def get_configurations(algo, mode="targeted"):
    """
    Returns the parameter configuration list for the specified algorithm and mode.
    """
    if algo == "RMSD":
        if mode == "targeted":
            # Targeted high-throughput grid: key Pareto tradeoff points
            return [
                # Conservative high-throughput protections
                {"tau_b": 0.10, "ls": 0.05, "lc": 0.01, "delta_delta": 0.5, "warmup": 10000, "desc": "Conservative Safe"},
                {"tau_b": 0.25, "ls": 0.05, "lc": 0.01, "delta_delta": 0.5, "warmup": 10000, "desc": "Balanced High-Throughput"},
                {"tau_b": 0.50, "ls": 0.05, "lc": 0.02, "delta_delta": 0.5, "warmup": 5000, "desc": "Adaptive Dynamic"},
                {"tau_b": 0.50, "ls": 0.10, "lc": 0.05, "delta_delta": 1.0, "warmup": 2000, "desc": "Standard Responsive"},
                {"tau_b": 0.75, "ls": 0.10, "lc": 0.05, "delta_delta": 1.0, "warmup": 2000, "desc": "Aggressive Low Latency"},
                {"tau_b": 1.00, "ls": 0.75, "lc": 0.05, "delta_delta": 1.0, "warmup": 2000, "desc": "Default Unconstrained"},
            ]
        elif mode == "canonical":
            # 25-point canonical grid mirroring t1000 parameter sweep
            configs = []
            for tau_b in [0.1, 0.25, 0.5, 0.667, 0.833, 0.909, 0.952, 0.980, 1.0]:
                configs.append({"tau_b": tau_b, "ls": 0.75, "lc": 0.05, "delta_delta": 1.0, "warmup": 2000, "desc": f"tau_B={tau_b}"})
            for ls in [0.05, 0.2, 0.5, 0.9]:
                configs.append({"tau_b": 0.5, "ls": ls, "lc": 0.05, "delta_delta": 1.0, "warmup": 2000, "desc": f"ls={ls}"})
            for lc in [0.01, 0.02, 0.1]:
                configs.append({"tau_b": 0.5, "ls": 0.75, "lc": lc, "delta_delta": 1.0, "warmup": 2000, "desc": f"lc={lc}"})
            for delta_d in [0.5]:
                configs.append({"tau_b": 0.5, "ls": 0.75, "lc": 0.05, "delta_delta": delta_d, "warmup": 2000, "desc": f"dd={delta_d}"})
            return configs
    elif algo == "ADWIN":
        if mode == "targeted":
            return [
                {"delta_delta": 0.50, "l": 0.001, "delta": 1.0, "warmup": 20000, "desc": "Tight Lateness Bound"},
                {"delta_delta": 0.50, "l": 0.01, "delta": 1.0, "warmup": 2000, "desc": "Standard ADWIN"},
                {"delta_delta": 0.50, "l": 0.05, "delta": 1.0, "warmup": 2000, "desc": "Permissive Lateness"},
                {"delta_delta": 0.25, "l": 0.01, "delta": 1.0, "warmup": 10000, "desc": "Heavy Sensitivity Damping"},
                {"delta_delta": 0.75, "l": 0.01, "delta": 1.0, "warmup": 2000, "desc": "Light Damping"},
            ]
        elif mode == "canonical":
            configs = []
            for dd in [0.25, 0.5, 0.75]:
                for l in [0.001, 0.005, 0.01, 0.05, 0.1, 0.2]:
                    configs.append({"delta_delta": dd, "l": l, "delta": 1.0, "warmup": 2000, "desc": f"dd={dd},l={l}"})
            return configs
    return []

def main():
    parser = argparse.ArgumentParser(description="Comprehensive High-Throughput (t1000000) Parameter Sweep Matrix Runner")
    parser.add_argument("--datasets", default="all", help="Target datasets: 'all' or comma-separated list (e.g. 'v1_t1000000_A,v1_t1000000_X')")
    parser.add_argument("--algo", default="BOTH", choices=["RMSD", "ADWIN", "BOTH"], help="Algorithm to sweep")
    parser.add_argument("--grid", default="targeted", choices=["targeted", "canonical"], help="Parameter sweep grid mode")
    parser.add_argument("--parallelism", type=int, default=16, help="Flink parallelism (default: 16)")
    args = parser.parse_args()

    target_datasets = ALL_DATASET_KEYS if args.datasets == "all" else [d.strip() for d in args.datasets.split(",") if d.strip() in DATASETS]
    
    fieldnames = [
        "dataset", "algorithm", "description", "RMSD_deltaDelta", "RMSD_ls", "RMSD_lc", "RMSD_tau_B",
        "ADWIN_deltaDelta", "ADWIN_l", "warmup", "AWML_s", "Drop_pct", "K", "runtime_s", "timestamp"
    ]
    
    file_exists = SWEEP_CSV.exists()
    csv_file = open(SWEEP_CSV, mode="a" if file_exists else "w", newline="")
    writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
    if not file_exists:
        writer.writeheader()
        csv_file.flush()

    total_tasks = 0
    algos_to_run = ["RMSD", "ADWIN"] if args.algo == "BOTH" else [args.algo]
    for a in algos_to_run:
        cfgs = get_configurations(a, args.grid)
        total_tasks += len(target_datasets) * len(cfgs)

    print(f"================================================================================")
    print(f" STREAMSPAN HIGH-THROUGHPUT (t1000000) PARAMETER SWEEP MATRIX")
    print(f" Datasets ({len(target_datasets)}): {', '.join(target_datasets)}")
    print(f" Algorithms: {', '.join(algos_to_run)} | Grid Mode: {args.grid} | Parallelism: {args.parallelism}")
    print(f" Total Runs in Matrix: {total_tasks}")
    print(f" Output Destination: {SWEEP_CSV}")
    print(f"================================================================================")

    completed_runs = 0
    t_start_all = time.time()

    for ds_key in target_datasets:
        print(f"\n>>>>>>>>>>>> DATASET: {ds_key} <<<<<<<<<<<<")
        for algo in algos_to_run:
            cfgs = get_configurations(algo, args.grid)
            print(f"\n--- Strategy: {algo} ({len(cfgs)} points) on {ds_key} ---")
            
            for idx, cfg in enumerate(cfgs, 1):
                completed_runs += 1
                desc = cfg.get("desc", f"Point {idx}")
                print(f"[{completed_runs}/{total_tasks}] Running {algo} [{desc}] on {ds_key} ... ", end="", flush=True)
                
                res = run_single_sweep_point(ds_key, algo, cfg, args.parallelism)
                if res:
                    print(f"DONE ({res['runtime_s']:.1f}s) | AWML: {res['AWML_s']:.2f}s | Drop%: {res['Drop_pct']:.4f}% | K: {res['K']}")
                    row = {
                        "dataset": ds_key,
                        "algorithm": f"Canonical {algo}",
                        "description": desc,
                        "RMSD_deltaDelta": cfg.get("delta_delta", "") if algo == "RMSD" else "",
                        "RMSD_ls": cfg.get("ls", "") if algo == "RMSD" else "",
                        "RMSD_lc": cfg.get("lc", "") if algo == "RMSD" else "",
                        "RMSD_tau_B": cfg.get("tau_b", "") if algo == "RMSD" else "",
                        "ADWIN_deltaDelta": cfg.get("delta_delta", "") if algo == "ADWIN" else "",
                        "ADWIN_l": cfg.get("l", "") if algo == "ADWIN" else "",
                        "warmup": cfg.get("warmup", 2000),
                        "AWML_s": f"{res['AWML_s']:.4f}" if res['AWML_s'] is not None else "",
                        "Drop_pct": f"{res['Drop_pct']:.4f}",
                        "K": res["K"],
                        "runtime_s": f"{res['runtime_s']:.2f}",
                        "timestamp": datetime.now().isoformat()
                    }
                    writer.writerow(row)
                    csv_file.flush()
                else:
                    print("FAILED!")

    csv_file.close()
    elapsed_total = time.time() - t_start_all
    print(f"\n================================================================================")
    print(f" Matrix Execution Completed in {elapsed_total/60.0:.2f} minutes.")
    print(f" Full results written to: {SWEEP_CSV}")
    print(f"================================================================================")

if __name__ == "__main__":
    main()
