#!/usr/bin/env python3
import os
import time
import re
import subprocess
import csv
import json
import argparse
import shlex
from datetime import datetime

# Path Configuration
BASE_DIR = os.getcwd()
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
DATASET_ROOT = os.path.join(BASE_DIR, "datasets")
REPLAY_SCRIPT = os.path.join(BASE_DIR, "replay_dataset_to_kafka.py")
METRICS_LOG_PATH = os.path.join(BASE_DIR, "metrics_log.csv")
FLINK_CONF_DIR = os.path.join(BASE_DIR, "flink_conf")
RUNS_DIR = os.path.join(BASE_DIR, "scratch", "runs")

os.makedirs(RUNS_DIR, exist_ok=True)

def run_cmd(cmd, cwd=None, wait=True):
    env = os.environ.copy()
    env["FLINK_CONF_DIR"] = FLINK_CONF_DIR
    print(f"[{datetime.now().strftime('%H:%M:%S')}] [RUNNING] {cmd}")
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, env=env, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def dataset_csv(dataset_version, scenario):
    return os.path.join(DATASET_ROOT, dataset_version, f"dataset_{scenario}.csv")


def dataset_signal_count(dataset_version, scenario):
    path = dataset_csv(dataset_version, scenario)
    with open(path, "r", newline="") as f:
        return max(0, sum(1 for _ in f) - 1)


def replay_dataset(dataset_version, scenario, topic, signal_limit=None):
    cmd = (
        f"python3 {shlex.quote(REPLAY_SCRIPT)} "
        f"--dataset-version {shlex.quote(dataset_version)} "
        f"--scenario {shlex.quote(scenario)} "
        f"--topic {shlex.quote(topic)} "
        "--bootstrap-server localhost:9092"
    )
    if signal_limit is not None:
        cmd += f" --limit {int(signal_limit)}"
    return run_cmd(cmd, cwd=BASE_DIR)


def update_flink_config(strategy, run_id, scenario_id, topic, window_ms, delta, l_val, tau, metrics_path, dataset_version, delta_delta=0.1):
    props = {
        "max_event_size.enabled": "true",
        "max_event_size.learning.enabled": "true",
        "max_event_size.warmup.completions": "100",
        "max_event_size.percentile": "0.99",
        "max_event_size.safety.multiplier": "1.2",
        "max_event_size.min.ms": "1000",
        "max_event_size.max.ms": "60000",
        "max_event_size.default.ms": "10000",
        "watermark.strategy": strategy,
        "run.id": run_id,
        "scenario.id": scenario_id,
        "dataset.version": dataset_version,
        "dataset.path": dataset_csv(dataset_version, scenario_id),
        "topics.input": topic,
        "window.size.ms": str(window_ms),
        "adwin.delta": str(delta),
        "adwin.deltaDelta": str(delta_delta),
        "threshold.l_s": str(l_val),
        "threshold.l_c": str(l_val),
        "threshold.tau": str(tau),
        "warmup.limit": "30",
        "kafka.bootstrap.servers": "localhost:9092",
        "metrics.path": metrics_path,
        "flink.parallelism": "12"
    }
    with open(CONFIG_PATH, "w") as f:
        for k, v in props.items():
            f.write(f"{k}={v}\n")

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    jobs_cancelled = 0
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                run_cmd(f"/opt/flink/bin/flink cancel {match.group(1)}")
                jobs_cancelled += 1
    if jobs_cancelled > 0:
        time.sleep(3)

def check_flink_active():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    return "RUNNING" in stdout

def verify_kafka_topic(topic_name):
    ret, stdout, _ = run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic {topic_name}")
    if ret != 0:
        return False, "Topic describe command failed"
    # Check for 12 partitions
    match = re.search(r"PartitionCount:\s*12", stdout)
    if not match:
        return False, f"Partition count is not 12. Describe output:\n{stdout}"
    return True, "OK"

def reconstruct_subtask_traces(rows):
    sorted_rows = sorted(rows, key=lambda r: int(r.get("elapsed_ms", 0)))
    subtasks = [[] for _ in range(12)]
    
    for row in sorted_rows:
        try:
            ev = int(row.get("total_processed_events", 0))
        except ValueError:
            continue
            
        best_idx = -1
        min_diff = float('inf')
        for idx in range(12):
            last_ev = int(subtasks[idx][-1].get("total_processed_events", 0)) if subtasks[idx] else 0
            if ev > last_ev:
                diff = ev - last_ev
                if diff < min_diff:
                    min_diff = diff
                    best_idx = idx
                    
        if best_idx != -1:
            subtasks[best_idx].append(row)
        else:
            last_evs = [int(subtasks[idx][-1].get("total_processed_events", 0)) if subtasks[idx] else 0 for idx in range(12)]
            lowest_idx = last_evs.index(min(last_evs))
            subtasks[lowest_idx].append(row)
            
    return subtasks

def validate_and_detect_anomalies(rows, window_rows, strategy, scenario, delta, l_val, tau, num_events, generator_logs):
    critical_errors = []
    validation_warnings = []
    anomaly_warnings = []
    
    # 1. Critical System Errors (Abort Gates)
    if "LEADER_NOT_AVAILABLE" in generator_logs:
        critical_errors.append("LEADER_NOT_AVAILABLE errors detected in data generator logs")
    
    if not rows:
        critical_errors.append("No metrics rows generated for this run")
        return critical_errors, validation_warnings, anomaly_warnings

    # 2. Scientific Validation Warnings
    # - windows are firing
    window_fires = len(window_rows)
    if window_fires == 0:
        validation_warnings.append("Zero window fires occurred during the run")

    # - avg_window_delay > 0
    avg_delay = 0.0
    if window_rows:
        delays = [float(r["avg_window_delay"]) for r in window_rows if float(r["avg_window_delay"]) > 0]
        if delays:
            avg_delay = sum(delays) / len(delays)
    if avg_delay <= 0.0:
        validation_warnings.append(f"Average window delay is non-positive ({avg_delay} ms)")

    # - no 0L timestamps
    for row in rows:
        try:
            wm = int(row.get("emitted_watermark", 0))
            ideal = int(row.get("ideal_watermark", 0))
            if wm == 0 or ideal == 0:
                validation_warnings.append("Timestamp of 0L detected in emitted or ideal watermark")
                break
        except ValueError:
            pass

    # - watermarks advance monotonically per subtask
    subtask_traces = reconstruct_subtask_traces(rows)
    for idx, trace in enumerate(subtask_traces):
        last_wm = None
        for row in trace:
            try:
                wm = int(row.get("emitted_watermark", 0))
                if wm == -9223372036854775808:  # Long.MIN_VALUE
                    continue
                if last_wm is not None and wm < last_wm:
                    validation_warnings.append(f"Watermark rollback detected in subtask {idx}: {wm} < {last_wm}")
                    break
                last_wm = wm
            except ValueError:
                pass

    # 3. Anomaly Detection Warnings
    # - stalled windows / watermark stagnation
    max_stagnation = 0
    for row in rows:
        try:
            max_stagnation = max(max_stagnation, int(row.get("stagnation_duration_ms", 0)))
        except ValueError:
            pass
    if max_stagnation > 15000:  # 15 seconds
        anomaly_warnings.append(f"Watermark stagnation detected: max stagnation {max_stagnation} ms > 15s")

    # - quasi-periodic drift or extremely high drift
    total_drifts = 0
    for trace in subtask_traces:
        if trace:
            try:
                total_drifts += int(trace[-1].get("drift_count", 0))
            except ValueError:
                pass
    if total_drifts > 1000:
        anomaly_warnings.append(f"Extremely high drift count detected: {total_drifts} drifts across all subtasks")

    # - saturated RMSD normalization
    if strategy == "proposed":
        saturated_count = 0
        total_obs = 0
        for row in rows:
            try:
                d = float(row.get("normalized_delay", 0.0))
                total_obs += 1
                if d >= 0.99 or d <= 0.01:
                    saturated_count += 1
            except ValueError:
                pass
        if total_obs > 0 and (saturated_count / total_obs) > 0.8:
            anomaly_warnings.append(f"Saturated RMSD normalization detected: {saturated_count}/{total_obs} rows saturated near 0 or 1")

    # - unrealistically perfect metrics
    total_signals = sum(int(trace[-1].get("total_processed_events", 0)) for trace in subtask_traces if trace)
    total_dropped = sum(int(trace[-1].get("dropped_events", 0)) for trace in subtask_traces if trace)
    dropped_pct = (total_dropped * 100.0 / total_signals) if total_signals > 0 else 0.0
    if scenario == "X" and dropped_pct == 0.0 and avg_delay == 0.0:
        anomaly_warnings.append("Unrealistically perfect metrics in unstable Scenario X (0% drops and 0ms delay)")

    return critical_errors, validation_warnings, anomaly_warnings

def run_scenario(strategy, scenario, window_ms, delta, l_val, tau, dataset_version, signal_limit):
    run_id = f"t3-{strategy}-{scenario}-{dataset_version}-{window_ms}-d{str(delta).replace('.','p')}-l{str(l_val).replace('.','p')}-t{str(tau).replace('.','p')}"
    topic_name = f"topic-{run_id}"
    run_dir = os.path.join(RUNS_DIR, run_id)
    os.makedirs(run_dir, exist_ok=True)
    
    metrics_path = os.path.join(run_dir, "metrics.csv")
    expected_signals = dataset_signal_count(dataset_version, scenario)
    if signal_limit is not None:
        expected_signals = min(expected_signals, signal_limit)
    
    print(f"\n>>> STARTING RUN: {strategy} | {scenario} | Dataset:{dataset_version} | Win:{window_ms} | Delta:{delta} | L:{l_val} | Tau:{tau} | Signals:{expected_signals}")
    
    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    time.sleep(1)
    
    # Create topic with exactly 12 partitions
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 12 --replication-factor 1")
    time.sleep(1)
    
    # Verify Kafka topic
    kafka_ok, kafka_msg = verify_kafka_topic(topic_name)
    if not kafka_ok:
        print(f"[FATAL] Kafka topic verification failed: {kafka_msg}")
        return None
    
    update_flink_config(strategy, run_id, scenario, topic_name, window_ms, delta, l_val, tau, metrics_path, dataset_version)
    
    # Backup config.properties to run_dir
    with open(os.path.join(run_dir, "config.properties"), "w") as f:
        with open(CONFIG_PATH, "r") as f_orig:
            f.write(f_orig.read())
            
    # Submit Flink Job
    run_cmd("./run.sh dependencies")
    
    # Wait for Flink Job to reach RUNNING state
    job_running = False
    for _ in range(20):
        time.sleep(1)
        if check_flink_active():
            job_running = True
            break
            
    if not job_running:
        print(f"[FATAL] Flink job failed to reach RUNNING state for {run_id}")
        cancel_active_jobs()
        return None
        
    print("Flink job is RUNNING. Replaying dataset file...")
    
    # Replay checked-in dataset file
    _, gen_stdout, gen_stderr = replay_dataset(dataset_version, scenario, topic_name, signal_limit)
    gen_logs = gen_stdout + "\n" + gen_stderr
    
    # Poll metrics file for completion
    print("Dataset replay complete. Polling Flink metrics for stabilization...")
    start_poll = time.time()
    last_processed = 0
    last_update = time.time()
    completed = False
    
    while time.time() - start_poll < 60:  # max 60s timeout
        time.sleep(1)
        if os.path.exists(metrics_path):
            try:
                rows = []
                with open(metrics_path, "r") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        if row.get("run_id") == run_id and not row.get("strategy", "").endswith("-window"):
                            rows.append(row)
                subtask_traces = reconstruct_subtask_traces(rows)
                processed_sum = sum(int(trace[-1].get("total_processed_events", 0)) for trace in subtask_traces if trace)
                
                print(f"  Processed signals: {processed_sum} / {expected_signals}")
                
                if processed_sum >= expected_signals:
                    completed = True
                    break
                    
                if processed_sum > last_processed:
                    last_processed = processed_sum
                    last_update = time.time()
                elif processed_sum > 0 and time.time() - last_update > 4.0:
                    completed = True
                    break
            except Exception as e:
                pass
                
    if not completed:
        print("[WARNING] Polling reached timeout before all expected signals were processed.")
    else:
        print("Flink processing stabilized.")
        
    time.sleep(2)  # wait for final metrics writes
    
    # Read metrics rows and window rows
    rows = []
    window_rows = []
    if os.path.exists(metrics_path):
        with open(metrics_path, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("run_id") == run_id:
                    if row.get("strategy", "").endswith("-window"):
                        window_rows.append(row)
                    else:
                        rows.append(row)
                        
    # Cancel job and clean topic
    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    
    # Validate and detect anomalies
    critical_errors, val_warnings, anomaly_warnings = validate_and_detect_anomalies(rows, window_rows, strategy, scenario, delta, l_val, tau, expected_signals, gen_logs)
    
    if critical_errors:
        print(f"[ERROR] Critical system errors for {run_id}:")
        for err in critical_errors:
            print(f"  - {err}")
    if val_warnings:
        print(f"[WARNING] Validation warnings for {run_id}:")
        for wrn in val_warnings:
            print(f"  - {wrn}")
    if anomaly_warnings:
        print(f"[WARNING] Anomaly warnings for {run_id}:")
        for wrn in anomaly_warnings:
            print(f"  - {wrn}")
            
    # Calculate final aggregated stats
    subtask_traces = reconstruct_subtask_traces(rows)
    total_signals = sum(int(trace[-1].get("total_processed_events", 0)) for trace in subtask_traces if trace)
    total_dropped = sum(int(trace[-1].get("dropped_events", 0)) for trace in subtask_traces if trace)
    total_drifts = sum(int(trace[-1].get("drift_count", 0)) for trace in subtask_traces if trace)
    
    avg_adwin_width = 0.0
    widths = [int(trace[-1].get("adwin_width", 0)) for trace in subtask_traces if trace]
    if widths:
        avg_adwin_width = sum(widths) / len(widths)
        
    avg_delay = 0.0
    if window_rows:
        delays = [float(r["avg_window_delay"]) for r in window_rows if float(r["avg_window_delay"]) > 0]
        if delays:
            avg_delay = sum(delays) / len(delays)
            
    dropped_pct = (total_dropped * 100.0 / total_signals) if total_signals > 0 else 0.0
    
    tputs = [float(row["throughput"]) for row in rows if float(row.get("throughput", 0.0)) > 0.0]
    avg_tput = sum(tputs) / len(tputs) if tputs else 0.0
    
    adv_rate = 0.0
    if rows:
        valid_wms = [int(r["emitted_watermark"]) for r in rows if int(r["emitted_watermark"]) != -9223372036854775808]
        if valid_wms:
            max_wm = max(valid_wms)
            min_wm = min(valid_wms)
            max_elapsed = max(int(r["elapsed_ms"]) for r in rows)
            if max_elapsed > 0:
                adv_rate = (max_wm - min_wm) / (max_elapsed / 1000.0)
                
    summary = {
        "run_id": run_id,
        "strategy": strategy,
        "scenario": scenario,
        "dataset_version": dataset_version,
        "dataset_path": dataset_csv(dataset_version, scenario),
        "window_size": window_ms,
        "delta": delta,
        "l": l_val,
        "tau": tau,
        "dataset_signals": expected_signals,
        "signal_limit": signal_limit,
        "total_signals": total_signals,
        "dropped_events": total_dropped,
        "dropped_pct": dropped_pct,
        "avg_delay": avg_delay,
        "throughput": avg_tput,
        "drift_count": total_drifts,
        "avg_adwin_width": avg_adwin_width,
        "watermark_adv_rate_ms_sec": adv_rate,
        "critical_errors": critical_errors,
        "validation_warnings": val_warnings,
        "anomaly_warnings": anomaly_warnings,
        "window_fires": len(window_rows)
    }
    
    with open(os.path.join(run_dir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
        
    if os.path.exists(metrics_path):
        header_exists = os.path.exists(METRICS_LOG_PATH) and os.path.getsize(METRICS_LOG_PATH) > 0
        with open(METRICS_LOG_PATH, "a") as f_out:
            with open(metrics_path, "r") as f_in:
                lines = f_in.readlines()
                if lines:
                    if not header_exists:
                        f_out.write(lines[0])
                    for line in lines[1:]:
                        f_out.write(line)
                        
    return summary

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Run 4-run dry-run validation matrix")
    parser.add_argument("--full", action="store_true", help="Run full Table-3 sweep")
    parser.add_argument("--dataset-version", choices=["v1", "v2", "v3"], default=os.environ.get("DATASET_VERSION", "v1"), help="Dataset folder to replay")
    parser.add_argument("--events", type=int, default=None, help="Optional maximum number of dataset rows/signals to replay per run")
    args = parser.parse_args()

    if not args.dry_run and not args.full:
        print("Please specify --dry-run or --full")
        return

    if os.path.exists(METRICS_LOG_PATH):
        backup_path = f"metrics_backup_{int(time.time())}.csv"
        os.rename(METRICS_LOG_PATH, backup_path)
        print(f"Backed up old metrics_log.csv to {backup_path}")

    results = []
    signal_limit = args.events
    
    if args.dry_run:
        print(f"=== Running 4-run DRY-RUN matrix with dataset {args.dataset_version} ===")
        grid = [
            ("adwin", "A", 1000, 0.1, 1.0, 1.0),
            ("proposed", "A", 1000, 0.1, 1.0, 0.5),
            ("adwin", "X", 1000, 0.1, 1.0, 1.0),
            ("proposed", "X", 1000, 0.1, 1.0, 0.5)
        ]
    else:
        print(f"=== Running FULL Table-3 Sweep with dataset {args.dataset_version} ===")
        grid = []
        for sc in ["A", "X"]:
            for win in [100, 1000]:
                for delta in [0.1, 0.05, 0.01]:
                    for l in [1.0, 0.1, 0.01]:
                        grid.append(("adwin", sc, win, delta, l, 1.0))
                        for tau in [1.0, 0.5, 0.1]:
                            grid.append(("proposed", sc, win, delta, l, tau))
                            
    print(f"Total configurations to evaluate: {len(grid)}")
    
    success_count = 0
    fail_count = 0
    
    for idx, (strategy, scenario, win, delta, l, tau) in enumerate(grid):
        print(f"\nConfig [{idx+1}/{len(grid)}]")
        res = None
        for attempt in range(2):
            try:
                res = run_scenario(strategy, scenario, win, delta, l, tau, args.dataset_version, signal_limit)
                if res is not None:
                    break
            except Exception as e:
                print(f"  [ERROR] Attempt {attempt+1} encountered exception: {e}")
                time.sleep(2)
                
        if res is not None:
            results.append(res)
            with open("table3_intermediate_results.json", "w") as f:
                json.dump(results, f, indent=2)
                
            if res.get("critical_errors"):
                fail_count += 1
                if args.dry_run:
                    print("\n[FATAL] Dry-run failed critical validation gates. Aborting sweep.")
                    return
            else:
                success_count += 1
        else:
            print(f"[FATAL] Config [{idx+1}/{len(grid)}] failed completely after 2 attempts.")
            fail_count += 1
            if args.dry_run:
                print("\n[FATAL] Dry-run failed execution. Aborting sweep.")
                return

    with open("table3_sweep_results.json", "w") as f:
        json.dump(results, f, indent=2)

    print("\n" + "="*140)
    print(f"| {'Scenario':<8} | {'Strategy':<10} | {'Win':<5} | {'Delta':<6} | {'l':<5} | {'Tau':<5} | {'Drop %':<10} | {'Delay (ms)':<10} | {'Tput (sig/s)':<12} | {'Drifts':<8} | {'Adv Rate':<10} | {'Status':<8} |")
    print("-" * 140)
    for r in results:
        status = "FAIL" if r.get("critical_errors") else "OK"
        print(f"| {r['scenario']:<8} | {r['strategy']:<10} | {r['window_size']:<5} | {r['delta']:<6} | {r['l']:<5} | {r['tau']:<5} | {r['dropped_pct']:<10.2f} | {r['avg_delay']:<10.2f} | {r['throughput']:<12.2f} | {r['drift_count']:<8} | {r['watermark_adv_rate_ms_sec']:<10.2f} | {status:<8} |")
    print("="*140 + "\n")
    
    print(f"Sweep finished. Successes: {success_count}, Failures: {fail_count}")

if __name__ == "__main__":
    main()
