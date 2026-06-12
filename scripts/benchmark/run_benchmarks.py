import os
import time
import yaml
import re
import subprocess
import uuid
import csv
import json
import matplotlib.pyplot as plt
import shutil

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
DATAGEN_DIR = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/DataGen"
DATAGEN_CONFIG = os.path.join(DATAGEN_DIR, "config.yaml")
METRICS_PATH = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"
PLOTS_DIR = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/benchmark_plots"
ARTIFACTS_DIR = "/home/vishesh/.gemini/antigravity-cli/brain/a81565d3-27f1-4549-8c3c-95071e53e3a3"

def run_cmd(cmd, cwd=None, wait=True):
    # Prepend FLINK_CONF_DIR to Flink commands so they utilize our custom 24-slot cluster config
    if "flink" in cmd or "./run.sh" in cmd:
        cmd = f"FLINK_CONF_DIR=/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/flink_conf {cmd}"
    print(f"[RUNNING] {cmd}")
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def update_flink_config(strategy, run_id, scenario_id, topic_name, seed=42, warmup=30, delta=0.05, ls=0.05, lc=0.05, tau=0.5, delta_delta=0.1):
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
            
    if new_lines and not new_lines[-1].endswith("\n"):
        new_lines[-1] = new_lines[-1] + "\n"
            
    new_lines.append(f"watermark.strategy={strategy}\n")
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
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 24 --replication-factor 1")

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

def run_scenario(strategy, scenario, num_events, run_id=None, seed=42):
    if run_id is None:
        run_id = f"bench-{strategy}-{scenario}-{uuid.uuid4().hex[:4]}"
        
    topic_name = f"span-events-{run_id}"
    
    print(f"\n" + "="*80)
    print(f" EXECUTE BENCHMARK: {strategy.upper()} | SCENARIO {scenario} | RUN: {run_id}")
    print("="*80 + "\n")
    
    cancel_active_jobs()
    time.sleep(1)
    
    create_topic_kafka(topic_name)
    time.sleep(1)
    
    update_flink_config(strategy, run_id, scenario, topic_name, seed=seed, warmup=30)
    update_datagen_config(scenario, num_events, topic_name, seed=seed)
    
    print("[FLINK] Submitting Flink Job...")
    ret, out, err = run_cmd("./run.sh dependencies")
    if ret != 0 or err.strip():
        print(f"[FLINK RESULT] ret={ret}\nstdout={out}\nstderr={err}")
        
    print("[FLINK] Waiting for job to transition to RUNNING state...")
    wait_for_job_running()
    time.sleep(1)
    
    print("[DATAGEN] Starting Kafka data generator...")
    ret, out, err = run_cmd("python3 KafkaGen.py", cwd=DATAGEN_DIR)
    if ret != 0 or err.strip():
        print(f"[DATAGEN RESULT] ret={ret}\nstdout={out}\nstderr={err}")
    
    print("[DATAGEN] Data generation complete. Waiting for stabilization...")
    time.sleep(12)
    
    metrics = []
    if os.path.exists(METRICS_PATH):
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

def plot_curves(results):
    """
    Generates Latency vs Lateness trade-off curves and performance visualization curves.
    """
    os.makedirs(PLOTS_DIR, exist_ok=True)
    
    # Plot 1: Watermark Lag Timeline under Sudden Spike (Scenario B)
    plt.figure(figsize=(10, 6))
    
    for strategy in ["periodic", "adwin", "proposed"]:
        run_key = f"{strategy}_B"
        metrics = results.get(run_key, [])
        if not metrics:
            continue
        
        elapsed = [int(m["elapsed_ms"]) / 1000.0 for m in metrics]
        lag = [int(m["watermark_lag"]) for m in metrics]
        
        plt.plot(elapsed, lag, label=strategy.upper(), linewidth=2)
        
    plt.title("Watermark Lag Timeline under Delay Spike (Scenario B)", fontsize=14, fontweight='bold')
    plt.xlabel("Elapsed Time (seconds)", fontsize=12)
    plt.ylabel("Watermark Lag (milliseconds)", fontsize=12)
    plt.grid(True, linestyle="--", alpha=0.6)
    plt.legend(fontsize=12)
    
    spike_path = os.path.join(PLOTS_DIR, "watermark_lag_spike.png")
    plt.savefig(spike_path, dpi=300, bbox_inches='tight')
    plt.close()
    
    # Plot 2: Lateness vs Watermark Lag Trade-off (Scenario C - Recovery)
    plt.figure(figsize=(10, 6))
    
    for strategy in ["periodic", "adwin", "proposed"]:
        run_key = f"{strategy}_C"
        metrics = results.get(run_key, [])
        if not metrics:
            continue
            
        elapsed = [int(m["elapsed_ms"]) / 1000.0 for m in metrics]
        late_start = [float(m["late_start_pct"]) for m in metrics]
        
        plt.plot(elapsed, late_start, label=strategy.upper(), linewidth=2)
        
    plt.title("Start Lateness Percentage Timeline under Congestion (Scenario C)", fontsize=14, fontweight='bold')
    plt.xlabel("Elapsed Time (seconds)", fontsize=12)
    plt.ylabel("Late Start Ratio (%)", fontsize=12)
    plt.grid(True, linestyle="--", alpha=0.6)
    plt.legend(fontsize=12)
    
    lateness_path = os.path.join(PLOTS_DIR, "lateness_timeline.png")
    plt.savefig(lateness_path, dpi=300, bbox_inches='tight')
    plt.close()

    # Plot 3: Active State Size (Incomplete Spans) comparing strategies in Scenario D
    plt.figure(figsize=(10, 6))
    for strategy in ["periodic", "adwin", "proposed"]:
        run_key = f"{strategy}_D"
        metrics = results.get(run_key, [])
        if not metrics:
            continue
        elapsed = [int(m["elapsed_ms"]) / 1000.0 for m in metrics]
        state_size = [int(m["state_size"]) for m in metrics]
        plt.plot(elapsed, state_size, label=strategy.upper(), linewidth=2)
    plt.title("Active State Size (Incomplete Spans) under High Incompleteness (Scenario D)", fontsize=14, fontweight='bold')
    plt.xlabel("Elapsed Time (seconds)", fontsize=12)
    plt.ylabel("Incomplete Spans (State Size)", fontsize=12)
    plt.grid(True, linestyle="--", alpha=0.6)
    plt.legend(fontsize=12)
    state_path = os.path.join(PLOTS_DIR, "state_size_incompleteness.png")
    plt.savefig(state_path, dpi=300, bbox_inches='tight')
    plt.close()

    # Plot 4: Failure of Independent Detectors (Scenario F - Covariance Shift)
    plt.figure(figsize=(10, 6))
    for strategy in ["periodic", "adwin", "proposed"]:
        run_key = f"{strategy}_F"
        metrics = results.get(run_key, [])
        if not metrics:
            continue
        elapsed = [int(m["elapsed_ms"]) / 1000.0 for m in metrics]
        # We use lateness ratio (sum of late start and late end) as the failure metric
        lateness = [(float(m["late_start_pct"]) + float(m["late_end_pct"])) for m in metrics]
        plt.plot(elapsed, lateness, label=strategy.upper(), linewidth=2)
    
    plt.title("Failure of Independent Detectors (Scenario F: Covariance Shift)", fontsize=14, fontweight='bold')
    plt.xlabel("Elapsed Time (seconds)", fontsize=12)
    plt.ylabel("Combined Lateness Ratio (%)", fontsize=12)
    plt.grid(True, linestyle="--", alpha=0.6)
    plt.legend(fontsize=12)
    proof_path = os.path.join(PLOTS_DIR, "bisignal_failure_proof.png")
    plt.savefig(proof_path, dpi=300, bbox_inches='tight')
    plt.close()

    # Copy plots to artifacts directory for embedding
    os.makedirs(ARTIFACTS_DIR, exist_ok=True)
    shutil.copy(spike_path, ARTIFACTS_DIR)
    shutil.copy(lateness_path, ARTIFACTS_DIR)
    shutil.copy(state_path, ARTIFACTS_DIR)
    shutil.copy(proof_path, ARTIFACTS_DIR)
    print(f"[PLOTS] Generated curves and copied to {ARTIFACTS_DIR}")

def main():
    import benchmark_validator
    import sys
    
    if os.path.exists(METRICS_PATH):
        os.remove(METRICS_PATH)
        
    results = {}
    summaries = {}
    
    # Benchmarking Matrix
    strategies = ["periodic", "adwin", "proposed"]
    scenarios = ["A", "B", "C", "D", "E", "F"]
    
    params = {"seed": 42, "warmup": 30, "delta": 0.05, "l_s": 0.05, "l_c": 0.05, "tau": 0.5}
    
    try:
        for strategy in strategies:
            for scenario in scenarios:
                run_key = f"{strategy}_{scenario}"
                run_id = f"bench-{strategy}-{scenario.lower()}"
                num_events = 100000
                
                # Execute scenario
                metrics = run_scenario(strategy, scenario, num_events, run_id=run_id)
                results[run_key] = metrics
                
                # Validate and log metadata
                topic_name = f"span-events-{run_id}"
                sum_data, _ = benchmark_validator.validate_run(run_id, scenario, topic_name, metrics, params)
                summaries[run_key] = sum_data
                
    except Exception as e:
        print(f"\n[ABORTED] Benchmark suite aborted: {e}")
        sys.exit(1)
        
    print("\n" + "="*80)
    print(" COMPARATIVE BENCHMARKING PERFORMANCE SUMMARY TABLE")
    print("="*80)
    
    # Generate visual curves
    plot_curves(results)
    
    # Output comparison table
    print(f"\n| {'Strategy':<10} | {'Scenario':<8} | {'Throughput (sig/s)':<18} | {'Max Lag (ms)':<12} | {'Avg Lateness':<12} | {'Drifts':<6} | {'Suppressions':<12} | {'Peak Incomplete':<15} |")
    print(f"|{'-'*12}|{'-'*10}|{'-'*20}|{'-'*14}|{'-'*14}|{'-'*8}|{'-'*14}|{'-'*17}|")
    
    for strategy in strategies:
        for scenario in scenarios:
            run_key = f"{strategy}_{scenario}"
            metrics = results[run_key]
            sum_data = summaries[run_key]
            last = metrics[-1]
            
            throughput = float(last["throughput"])
            max_lag = sum_data["max_watermark_lag_ms"]
            avg_lateness = sum_data["average_lateness_ratio"]
            drifts = sum_data["total_drifts"]
            suppressions = sum_data["total_suppressions"]
            peak_inc = sum_data["incomplete_span_peak"]
            
            print(f"| {strategy:<10} | {scenario:<8} | {throughput:<18.2f} | {max_lag:<12} | {avg_lateness:<12.4f} | {drifts:<6} | {suppressions:<12} | {peak_inc:<15} |")
            
    print("="*80 + "\n")

if __name__ == "__main__":
    main()
