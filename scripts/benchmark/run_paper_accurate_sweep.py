#!/usr/bin/env python3
import os
import time
import yaml
import re
import subprocess
import csv
import json
import argparse
from datetime import datetime

# Path Configuration
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
DATAGEN_DIR = os.path.join(BASE_DIR, "DataGen")
DATAGEN_CONFIG = os.path.join(DATAGEN_DIR, "config.yaml")
METRICS_LOG_PATH = os.path.join(BASE_DIR, "metrics_paper_accurate.csv")
KAFKA_BIN = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/tools/kafka/bin"
FLINK_CONF_DIR = os.path.join(BASE_DIR, "flink_conf")
RUNS_DIR = os.path.join(BASE_DIR, "results", "runs_paper_accurate")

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

def update_flink_config(strategy, run_id, scenario_id, topic, window_ms, delta, delta_delta, l_val, tau, metrics_path):
    props = {
        "watermark.strategy": strategy,
        "run.id": run_id,
        "scenario.id": scenario_id,
        "topics.input": topic,
        "window.size.ms": str(window_ms),
        "adwin.delta": str(delta),
        "adwin.deltaDelta": str(delta_delta),
        "threshold.l_s": str(l_val),
        "threshold.l_c": str(l_val),
        "threshold.tau": str(tau),

        "warmup.limit": "30",
        "max_event_size.enabled": "true",
        "kafka.bootstrap.servers": "localhost:9092",

        "metrics.path": metrics_path,
        "flink.parallelism": "10"
    }
    with open(CONFIG_PATH, "w") as f:
        for k, v in props.items():
            f.write(f"{k}={v}\n")

def update_datagen_config(scenario, num_events, topic):
    with open(DATAGEN_CONFIG, "r") as f:
        config = yaml.safe_load(f)
    config["data"]["generator"]["scenario"] = scenario
    config["data"]["generator"]["num_events"] = num_events
    config["kafka"]["topic"] = topic
    with open(DATAGEN_CONFIG, "w") as f:
        yaml.safe_dump(config, f)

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
    ret, stdout, _ = run_cmd(f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic {topic_name}")
    if ret != 0:
        return False, "Topic describe command failed"
    match = re.search(r"PartitionCount:\s*10", stdout)
    if not match:
        return False, f"Partition count is not 10. Describe output:\n{stdout}"
    return True, "OK"

def reconstruct_subtask_traces(rows):
    sorted_rows = sorted(rows, key=lambda r: int(r.get("elapsed_ms", 0)))
    subtasks = [[] for _ in range(10)]
    
    for row in sorted_rows:
        try:
            ev = int(row.get("total_processed_events", 0))
        except ValueError:
            continue
            
        best_idx = -1
        min_diff = float('inf')
        for idx in range(10):
            last_ev = int(subtasks[idx][-1].get("total_processed_events", 0)) if subtasks[idx] else 0
            if ev > last_ev:
                diff = ev - last_ev
                if diff < min_diff:
                    min_diff = diff
                    best_idx = idx
                    
        if best_idx != -1:
            subtasks[best_idx].append(row)
        else:
            last_evs = [int(subtasks[idx][-1].get("total_processed_events", 0)) if subtasks[idx] else 0 for idx in range(10)]
            lowest_idx = last_evs.index(min(last_evs))
            subtasks[lowest_idx].append(row)
            
    return subtasks

def run_scenario(strategy, scenario, window_ms, delta, delta_delta, l_val, tau, num_events):
    run_id = f"paper-{strategy}-{scenario}-w{window_ms}-dd{str(delta_delta).replace('.','p')}-l{str(l_val).replace('.','p')}-t{str(tau).replace('.','p')}"
    topic_name = f"topic-{run_id}"
    run_dir = os.path.join(RUNS_DIR, run_id)
    os.makedirs(run_dir, exist_ok=True)
    
    metrics_path = os.path.join(run_dir, "metrics.csv")
    
    print(f"\n>>> STARTING RUN: {strategy} | {scenario} | Win:{window_ms} | DD:{delta_delta} | L:{l_val} | Tau:{tau}")
    
    cancel_active_jobs()
    run_cmd(f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    time.sleep(1)
    
    run_cmd(f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 10 --replication-factor 1")
    time.sleep(1)
    
    kafka_ok, kafka_msg = verify_kafka_topic(topic_name)
    if not kafka_ok:
        print(f"[FATAL] Kafka topic verification failed: {kafka_msg}")
        return None
    
    update_flink_config(strategy, run_id, scenario, topic_name, window_ms, delta, delta_delta, l_val, tau, metrics_path)
    update_datagen_config(scenario, num_events, topic_name)
    
    run_cmd("./run.sh dependencies")
    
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
        
    _, gen_stdout, gen_stderr = run_cmd("python3 KafkaGen.py", cwd=DATAGEN_DIR)
    gen_logs = gen_stdout + "\n" + gen_stderr
    
    print("Data generation complete. Polling Flink metrics...")
    start_poll = time.time()
    last_processed = 0
    last_update = time.time()
    completed = False
    expected_signals = num_events * 2
    
    while time.time() - start_poll < 120:  # increased timeout for 100k events
        time.sleep(2)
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
                elif processed_sum > 0 and time.time() - last_update > 5.0:
                    completed = True
                    break
            except Exception:
                pass
                
    time.sleep(2)
    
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
                        
    cancel_active_jobs()
    run_cmd(f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    
    subtask_traces = reconstruct_subtask_traces(rows)
    total_signals = sum(int(trace[-1].get("total_processed_events", 0)) for trace in subtask_traces if trace)
    total_dropped = sum(int(trace[-1].get("dropped_events", 0)) for trace in subtask_traces if trace)
    total_drifts = sum(int(trace[-1].get("drift_count", 0)) for trace in subtask_traces if trace)
    
    avg_delay = 0.0
    if window_rows:
        delays = [float(r["avg_window_delay"]) for r in window_rows if float(r["avg_window_delay"]) > 0]
        if delays:
            avg_delay = sum(delays) / len(delays)
            
    dropped_pct = (total_dropped * 100.0 / total_signals) if total_signals > 0 else 0.0
    
    tputs = [float(row["throughput"]) for row in rows if float(row.get("throughput", 0.0)) > 0.0]
    avg_tput = sum(tputs) / len(tputs) if tputs else 0.0
    
    summary = {
        "run_id": run_id,
        "strategy": strategy,
        "scenario": scenario,
        "window_size": window_ms,
        "delta": delta,
        "delta_delta": delta_delta,
        "l": l_val,
        "tau": tau,
        "dropped_pct": dropped_pct,
        "avg_delay": avg_delay,
        "throughput": avg_tput,
        "drift_count": total_drifts,
        "window_fires": len(window_rows)
    }
    
    with open(os.path.join(run_dir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
        
    return summary

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=100000)
    args = parser.parse_args()

    results = []
    grid = []
    for sc in ["A", "X"]:
        for win in [100, 1000]:
            for dd in [1.0, 0.1, 0.01]:
                # Naive
                for l in [1.0, 0.1, 0.01]:
                    grid.append(("adwin", sc, win, 1.0, dd, l, 1.0))
                # Proposed
                for ls in [1.0, 0.1, 0.01]:
                    for tau in [1.0, 0.5, 0.1]:
                        grid.append(("proposed", sc, win, 1.0, dd, ls, tau))
                            
    print(f"Starting Paper-Accurate Sweep: {len(grid)} configs")
    
    for idx, (strategy, scenario, win, delta, dd, l, tau) in enumerate(grid):
        print(f"\nConfig [{idx+1}/{len(grid)}]")
        res = run_scenario(strategy, scenario, win, delta, dd, l, tau, args.events)
        if res:
            results.append(res)
            with open("paper_intermediate_results.json", "w") as f:
                json.dump(results, f, indent=2)

    with open("paper_accurate_results.json", "w") as f:
        json.dump(results, f, indent=2)

if __name__ == "__main__":
    main()
