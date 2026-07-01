import os
import time
import subprocess
import csv
import re
import shlex

BASE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE, "config.properties")
REPLAY_SCRIPT = os.path.join(BASE, "replay_dataset_to_kafka.py")
DATASET_VERSION = os.environ.get("DATASET_VERSION", "v1").lower()
DATASET_SCENARIO = os.environ.get("DATASET_SCENARIO", "A").upper()
METRICS_PATH = os.path.join(BASE, "metrics_log.csv")
CP = "/opt/flink/lib/*:/opt/flink/opt/*:/opt/kafka/libs/*:dependencies/*:classes"

def run_cmd(cmd, cwd=None):
    if "flink" in cmd or "./run.sh" in cmd:
        cmd = f"FLINK_CONF_DIR={shlex.quote(os.path.join(BASE, 'flink_conf'))} {cmd}"
    res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
    return res.returncode, res.stdout, res.stderr

def update_flink_config(strategy, parallelism, topic):
    with open(CONFIG_PATH, "r") as f:
        lines = f.readlines()
    keys_to_filter = ["flink.parallelism", "topics.input", "kafka.group.id", "watermark.strategy", "scenario.id", "dataset.version", "dataset.path"]
    new_lines = [l for l in lines if not any(l.strip().startswith(k + "=") for k in keys_to_filter)]
    new_lines.append(f"watermark.strategy={strategy}\n")
    new_lines.append(f"scenario.id={DATASET_SCENARIO}\n")
    new_lines.append(f"dataset.version={DATASET_VERSION}\n")
    new_lines.append(f"dataset.path={os.path.join(BASE, 'datasets', DATASET_VERSION, f'dataset_{DATASET_SCENARIO}.csv')}\n")
    new_lines.append(f"flink.parallelism={parallelism}\n")
    new_lines.append(f"topics.input={topic}\n")
    new_lines.append(f"kafka.group.id=bench-{topic}\n")
    with open(CONFIG_PATH, "w") as f:
        f.writelines(new_lines)

def replay_dataset(topic):
    cmd = (
        f"python3 {shlex.quote(REPLAY_SCRIPT)} "
        f"--dataset-version {shlex.quote(DATASET_VERSION)} "
        f"--scenario {shlex.quote(DATASET_SCENARIO)} "
        f"--topic {shlex.quote(topic)} "
        "--bootstrap-server 127.0.0.1:9092"
    )
    return run_cmd(cmd, cwd=BASE)

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            m = re.search(r"([0-9a-f]{32})", line)
            if m:
                run_cmd(f"/opt/flink/bin/flink cancel {m.group(1)}")
    time.sleep(3)

def wait_for_job_running(timeout=30):
    for _ in range(timeout):
        _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
        if "RUNNING" in stdout:
            return True
        time.sleep(1)
    return False

def run_standalone(strategy):
    print(f"  Running Standalone for {strategy}...")
    cmd = f'java -Xmx1g -cp "{CP}" core.simulator.NonFlinkFullBenchmark 200000 4 {strategy}'
    rc, stdout, stderr = run_cmd(cmd, cwd=BASE)
    for line in stdout.split("\n"):
        if line.startswith("RESULT:"):
            parts = dict(p.split("=") for p in line[len("RESULT:"):].split(","))
            return float(parts["throughput"])
    print(f"  [WARN] Standalone {strategy} output not found. stderr: {stderr}")
    return 0.0

def run_flink(strategy):
    print(f"  Running Flink for {strategy}...")
    cancel_active_jobs()
    topic = f"single-bench-{strategy}"
    # Create topic
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic} --partitions 4 --replication-factor 1")
    time.sleep(1)

    update_flink_config(strategy, 4, topic)

    # Submit job
    run_cmd("./run.sh dependencies", cwd=BASE)
    if not wait_for_job_running():
        print(f"  [WARN] Flink job did not start for {strategy}")
        cancel_active_jobs()
        run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic}")
        return 0.0

    time.sleep(2)
    # Replay selected dataset
    run_cmd_result = replay_dataset(topic)
    time.sleep(8)

    # Read throughput
    tp = 0.0
    if os.path.exists(METRICS_PATH):
        with open(METRICS_PATH, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("topic") == topic:
                    tp = max(tp, float(row.get("throughput", 0)))

    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic}")
    time.sleep(1)
    return tp

def main():
    if os.path.exists(METRICS_PATH):
        os.remove(METRICS_PATH)

    strategies = ["periodic", "adwin", "proposed"]
    standalone_tps = {}
    flink_tps = {}

    print("=== STARTING SINGLE-CONFIGURATION BENCHMARK (1G RAM, 4 CORES/SLOTS) ===")
    for s in strategies:
        standalone_tps[s] = run_standalone(s)

    for s in strategies:
        flink_tps[s] = run_flink(s)

    print("\n" + "="*80)
    print(" SINGLE-CONFIGURATION PERFORMANCE RESULTS (STANDALONE VS FLINK)")
    print("="*80)
    print(f"| {'Strategy':<10} | {'Standalone Throughput (sig/s)':<30} | {'Flink Throughput (sig/s)':<25} |")
    print(f"|{'-'*12}|{'-'*32}|{'-'*27}|")
    for s in strategies:
        print(f"| {s:<10} | {standalone_tps[s]:<30,.2f} | {flink_tps[s]:<25,.2f} |")
    print("="*80 + "\n")

if __name__ == "__main__":
    main()
