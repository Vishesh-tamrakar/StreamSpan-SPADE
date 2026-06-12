import os
import time
import subprocess
import re

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
JAR_PATH = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/span.jar"
DATAGEN_DIR = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/DataGen"
METRICS_PATH = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"

def run_cmd(cmd, cwd=None, wait=True):
    print(f"[RUNNING] {cmd}")
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def update_config_strategy(strategy):
    with open(CONFIG_PATH, "r") as f:
        content = f.read()
    
    # Replace watermark.strategy line
    content = re.sub(r"watermark\.strategy=.*", f"watermark.strategy={strategy}", content)
    
    with open(CONFIG_PATH, "w") as f:
        f.write(content)
    print(f"[CONFIG] Updated watermark.strategy to {strategy}")

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                job_id = match.group(1)
                print(f"[CLEANUP] Cancelling active job: {job_id}")
                run_cmd(f"/opt/flink/bin/flink cancel {job_id}")

def get_running_job_id():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                return match.group(1)
    return None

def run_experiment(strategy):
    print(f"\n==========================================")
    print(f" STARTING EXPERIMENT FOR STRATEGY: {strategy}")
    print(f"==========================================\n")
    
    # 1. Clean up active jobs
    cancel_active_jobs()
    time.sleep(2)
    
    # 2. Update config
    update_config_strategy(strategy)
    
    # 3. Submit Flink Job
    print("[FLINK] Submitting Flink Job...")
    rc, stdout, stderr = run_cmd("./run.sh dependencies")
    if rc != 0:
        print(f"[ERROR] Failed to submit Flink job:\n{stderr}")
        return
    
    time.sleep(5) # Wait for job initialization
    
    # 4. Stream data using Python generator
    print("[DATAGEN] Starting Kafka data generator...")
    rc, stdout, stderr = run_cmd("python3 KafkaGen.py", cwd=DATAGEN_DIR)
    if rc != 0:
        print(f"[ERROR] KafkaGen failed:\n{stderr}")
        return
        
    print("[DATAGEN] Sent events. Waiting for processing to settle...")
    time.sleep(15) # Wait for Flink to process final events and flush metrics
    
    # 5. Cancel the Flink job
    job_id = get_running_job_id()
    if job_id:
        print(f"[FLINK] Cancelling completed job: {job_id}")
        run_cmd(f"/opt/flink/bin/flink cancel {job_id}")
    time.sleep(3)

def print_summary():
    if not os.path.exists(METRICS_PATH):
        print("[SUMMARY] No metrics log file found.")
        return
        
    import csv
    summary = {}
    with open(METRICS_PATH, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            strat = row["strategy"]
            if strat not in summary:
                summary[strat] = []
            summary[strat].append(row)
            
    print("\n" + "="*80)
    print(" COMPARATIVE EXPERIMENTAL EVALUATION RESULTS")
    print("="*80)
    print(f"{'Strategy':<35} | {'Throughput':<12} | {'Lag (ms)':<10} | {'Late Start %':<12} | {'Late End %'}")
    print("-" * 80)
    for strat, rows in summary.items():
        if not rows:
            continue
        last_row = rows[-1] # Take the final settled state row of this strategy
        print(f"{strat:<35} | {float(last_row['throughput']):<12.2f} | {last_row['watermark_lag']:<10} | {float(last_row['late_start_pct']):<12.2f} | {float(last_row['late_end_pct']):.2f}%")
    print("="*80 + "\n")

def main():
    # Clear previous metrics if exists to make comparison clean
    if os.path.exists(METRICS_PATH):
        os.remove(METRICS_PATH)
        
    strategies = ["periodic", "adwin", "proposed"]
    for strat in strategies:
        run_experiment(strat)
        
    print_summary()

if __name__ == "__main__":
    main()
