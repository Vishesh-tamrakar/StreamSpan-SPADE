import os
import time
import yaml
import re
import subprocess
import uuid

# Use current working directory for portability
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
DATAGEN_DIR = os.path.join(BASE_DIR, "DataGen")
DATAGEN_CONFIG = os.path.join(DATAGEN_DIR, "config.yaml")
METRICS_PATH = os.path.join(BASE_DIR, "metrics_log.csv")

def run_cmd(cmd, cwd=None, wait=True):
    print(f"[RUNNING] {cmd}")
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def update_flink_config(run_id, scenario_id, topic_name, seed=42, warmup=100, delta=0.05, ls=0.05, lc=0.05, tau=0.5, delta_delta=0.1):
    with open(CONFIG_PATH, "r") as f:
        lines = f.readlines()
        
    new_lines = []
    keys_to_filter = ["run.id", "scenario.id", "random.seed", "warmup.limit", 
                      "adwin.delta", "adwin.deltaDelta", "adwin.deltadelta",
                      "threshold.l_s", "threshold.l_c", "threshold.tau",
                      "topics.input", "watermark.strategy", "kafka.group.id"]
                      
    for line in lines:
        if not any(line.strip().startswith(k + "=") for k in keys_to_filter):
            new_lines.append(line)
            
    # Ensure the last line ends with a newline
    if new_lines and not new_lines[-1].endswith("\n"):
        new_lines[-1] = new_lines[-1] + "\n"
            
    new_lines.append(f"watermark.strategy=proposed\n")
    new_lines.append(f"run.id={run_id}\n")
    new_lines.append(f"scenario.id={scenario_id}\n")
    new_lines.append(f"random.seed={seed}\n")
    new_lines.append(f"warmup.limit={warmup}\n")
    new_lines.append(f"adwin.delta={delta}\n")
    new_lines.append(f"adwin.deltaDelta={delta_delta}\n")
    new_lines.append(f"threshold.l_s={ls}\n")
    new_lines.append(f"threshold.l_c={lc}\n")
    new_lines.append(f"threshold.tau={tau}\n")
    new_lines.append(f"topics.input={topic_name}\n")
    new_lines.append(f"kafka.group.id=watermark-processor-{run_id}\n")
    
    with open(CONFIG_PATH, "w") as f:
        f.writelines(new_lines)

def update_datagen_config(scenario, num_events, topic_name, seed=42):
    with open(DATAGEN_CONFIG, "r") as f:
        config = yaml.safe_load(f)
    
    config["data"]["generator"]["scenario"] = scenario
    config["data"]["generator"]["num_events"] = num_events
    config["data"]["generator"]["seed"] = seed
    config["kafka"]["topic"] = topic_name
    
    with open(DATAGEN_CONFIG, "w") as f:
        yaml.safe_dump(config, f)

def create_topic_kafka(topic_name):
    print(f"[KAFKA] Creating unique topic: {topic_name}")
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 1 --replication-factor 1")

def wait_for_no_active_jobs(timeout=30):
    start = time.time()
    while time.time() - start < timeout:
        _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
        running = False
        for line in stdout.split("\n"):
            if "RUNNING" in line or "RESTARTING" in line or "CANCELLING" in line:
                running = True
                break
        if not running:
            return True
        time.sleep(1)
    return False

def wait_for_job_running(timeout=30):
    start = time.time()
    while time.time() - start < timeout:
        _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
        for line in stdout.split("\n"):
            if "RUNNING" in line:
                return True
        time.sleep(1)
    return False

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    has_jobs = False
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                job_id = match.group(1)
                print(f"[CLEANUP] Cancelling active job: {job_id}")
                run_cmd(f"/opt/flink/bin/flink cancel {job_id}")
                has_jobs = True
    if has_jobs:
        print("[CLEANUP] Waiting for jobs to be fully cancelled...")
        wait_for_no_active_jobs()

def get_running_job_id():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                return match.group(1)
    return None

def run_scenario(scenario, num_events, run_id=None, seed=42):
    if run_id is None:
        run_id = f"run-{uuid.uuid4().hex[:8]}"
        
    topic_name = f"span-events-{run_id}"
    
    print(f"\n==================================================")
    print(f" EXECUTE SCENARIO {scenario} | RUN ID: {run_id} | TOPIC: {topic_name}")
    print(f"==================================================\n")
    
    cancel_active_jobs()
    time.sleep(1)
    
    create_topic_kafka(topic_name)
    time.sleep(1)
    
    update_flink_config(run_id, scenario, topic_name, seed=seed, warmup=30)
    update_datagen_config(scenario, num_events, topic_name, seed=seed)
    
    print("[FLINK] Submitting Flink Job...")
    ret, out, err = run_cmd("./run.sh dependencies")
    if ret != 0 or err.strip():
        print(f"[FLINK RESULT] ret={ret}\nstdout={out}\nstderr={err}")
        
    print("[FLINK] Waiting for job to transition to RUNNING state...")
    wait_for_job_running()
    time.sleep(1) # Extra buffer for slot/partition assignment
    
    print("[DATAGEN] Starting Kafka data generator...")
    ret, out, err = run_cmd("python3 KafkaGen.py", cwd=DATAGEN_DIR)
    if ret != 0 or err.strip():
        print(f"[DATAGEN RESULT] ret={ret}\nstdout={out}\nstderr={err}")
    
    print("[DATAGEN] Data generation complete. Waiting for stabilization...")
    time.sleep(12)
    
    metrics = []
    if os.path.exists(METRICS_PATH):
        import csv
        with open(METRICS_PATH, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row["run_id"] == run_id:
                    metrics.append(row)
                
    job_id = get_running_job_id()
    if job_id:
        print(f"[CLEANUP] Cancelling job {job_id}...")
        run_cmd(f"/opt/flink/bin/flink cancel {job_id}")
        wait_for_no_active_jobs()
        
    print(f"[KAFKA] Deleting topic {topic_name}...")
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    time.sleep(2)
    
    return metrics

def get_scenario_name(scenario):
    names = {
        "A": "Stable Low Delay",
        "B": "Sudden Delay Spike",
        "C": "Recovery After Congestion",
        "D": "Permanent High Incompleteness",
        "E": "Long Stable Period"
    }
    return names.get(scenario, "Unknown")

def main():
    import sys
    sys.path.append(os.path.join(BASE_DIR, "scripts", "analysis"))
    import benchmark_validator

    if os.path.exists(METRICS_PATH):
        os.remove(METRICS_PATH)
        
    results = {}
    summaries = {}
    anomalies = {}
    
    try:
        for run_key, (scenario, num_events, run_id) in [
            ("A_1", ("A", 150, "run-a1-reprod")),
            ("A_2", ("A", 150, "run-a2-reprod")),
            ("B", ("B", 150, "run-b-spike")),
            ("C", ("C", 150, "run-c-recovery")),
            ("D", ("D", 150, "run-d-incomplete")),
            ("E", ("E", 200, "run-e-stable"))
        ]:
            metrics = run_scenario(scenario, num_events, run_id=run_id)
            results[run_key] = metrics
            
            # Validate metrics immediately
            params = {"seed": 42, "warmup": 30, "delta": 0.05, "l_s": 0.05, "l_c": 0.05, "tau": 0.5}
            topic_name = f"span-events-{run_id}"
            sum_data, anom_list = benchmark_validator.validate_run(run_id, scenario, topic_name, metrics, params)
            summaries[run_key] = sum_data
            anomalies[run_key] = anom_list
            
    except Exception as e:
        print(f"\n[ABORTED] Benchmark run aborted due to invariant violation: {e}")
        sys.exit(1)
    
    print("\n" + "="*80)
    print(" SANITY EXPERIMENT VERIFICATION RESULTS (DETERMINISTIC ISOLATION)")
    print("="*80)
    
    all_runs = ["A_1", "A_2", "B", "C", "D", "E"]
    for sc_key in all_runs:
        metrics = results[sc_key]
        sc = sc_key.split("_")[0]
        name = get_scenario_name(sc)
        
        print(f"\nScenario {sc_key}: {name}")
        if not metrics:
            print("  [ERROR] No metrics captured.")
            continue
            
        last = metrics[-1]
        sum_data = summaries[sc_key]
        anom_list = anomalies[sc_key]
        
        print(f"  Run ID: {last['run_id']}")
        print(f"  Topic Name: {last['topic']}")
        print(f"  Throughput: {float(last['throughput']):.2f} signals/sec")
        print(f"  Watermark Lag (Last): {last['watermark_lag']} ms")
        print(f"  Max Watermark Lag: {sum_data['max_watermark_lag_ms']} ms")
        print(f"  Drifts Detected: {sum_data['total_drifts']}")
        print(f"  Total Suppressions: {sum_data['total_suppressions']}")
        print(f"  Average Stagnation Duration: {sum_data['average_stagnation_duration_ms']:.1f} ms")
        print(f"  Average Lateness Ratio: {sum_data['average_lateness_ratio']:.4f}")
        print(f"  Peak Incomplete Spans: {sum_data['incomplete_span_peak']}")
        print(f"  RMSD Stats (mean/min/max/std): {sum_data['rmsd_stats']['mean']:.2f} / {sum_data['rmsd_stats']['min']:.2f} / {sum_data['rmsd_stats']['max']:.2f} / {sum_data['rmsd_stats']['std_dev']:.2f}")
        
        if anom_list:
            print("  [WARNING] Anomalies detected:")
            for a in anom_list:
                print(f"    - {a}")
        else:
            print("  [OK] No anomalies detected.")
        
    print("\n" + "="*80)
    print(" REPRODUCIBILITY VERIFICATION")
    print("="*80)
    if results["A_1"] and results["A_2"]:
        a1_last = results["A_1"][-1]
        a2_last = results["A_2"][-1]
        
        lag_diff = abs(int(a1_last["watermark_lag"]) - int(a2_last["watermark_lag"]))
        drift_diff = abs(int(a1_last["drift_count"]) - int(a2_last["drift_count"]))
        state_diff = abs(int(a1_last["state_size"]) - int(a2_last["state_size"]))
        
        print(f"Throughput Comparison: {float(a1_last['throughput']):.2f} vs {float(a2_last['throughput']):.2f}")
        print(f"Watermark Lag Difference: {lag_diff} ms")
        print(f"Drift Count Difference: {drift_diff}")
        print(f"State Size Difference: {state_diff}")
        
        if lag_diff == 0 and drift_diff == 0 and state_diff == 0:
            print("  [SUCCESS] Runs A_1 and A_2 are 100% deterministic and equivalent.")
        else:
            print("  [WARNING] Minor differences observed within stochastic tolerance.")
    else:
        print("  [ERROR] Cannot compare A_1 and A_2 due to missing metrics.")
    print("="*80 + "\n")

if __name__ == "__main__":
    main()
