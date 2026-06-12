import os
import time
import yaml
import re
import subprocess
import uuid
import csv
import json

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
DATAGEN_DIR = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/DataGen"
DATAGEN_CONFIG = os.path.join(DATAGEN_DIR, "config.yaml")
METRICS_PATH = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"

def run_cmd(cmd, cwd=None, wait=True):
    if "flink" in cmd or "./run.sh" in cmd:
        cmd = f"FLINK_CONF_DIR=/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/flink_conf {cmd}"
    print(f"[RUNNING] {cmd}")
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def update_flink_config(strategy, run_id, scenario_id, topic_name, window_ms, delta=1.0, l_val=1.0, delta_delta=0.1):
    with open(CONFIG_PATH, "r") as f:
        lines = f.readlines()
        
    new_lines = []
    keys_to_filter = ["run.id", "scenario.id", "topics.input", "watermark.strategy", 
                      "window.size.ms", "adwin.delta", "adwin.deltaDelta", "adwin.deltadelta",
                      "threshold.l_s", "threshold.l_c"]
                      
    for line in lines:
        if not any(line.strip().startswith(k + "=") for k in keys_to_filter):
            new_lines.append(line)
            
    new_lines.append(f"watermark.strategy={strategy}\n")
    new_lines.append(f"run.id={run_id}\n")
    new_lines.append(f"scenario.id={scenario_id}\n")
    new_lines.append(f"topics.input={topic_name}\n")
    new_lines.append(f"window.size.ms={window_ms}\n")
    new_lines.append(f"adwin.delta={delta}\n")
    new_lines.append(f"adwin.deltaDelta={delta_delta}\n")
    new_lines.append(f"threshold.l_s={l_val}\n")
    new_lines.append(f"threshold.l_c={l_val}\n")
    
    with open(CONFIG_PATH, "w") as f:
        f.writelines(new_lines)

def update_datagen_config(scenario, num_events, topic_name, events_per_sec=10000):
    with open(DATAGEN_CONFIG, "r") as f:
        config = yaml.safe_load(f)
    
    config["data"]["generator"]["scenario"] = scenario
    config["data"]["generator"]["num_events"] = num_events
    config["data"]["generator"]["events_per_sec"] = events_per_sec
    config["kafka"]["topic"] = topic_name
    
    with open(DATAGEN_CONFIG, "w") as f:
        yaml.safe_dump(config, f)

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                run_cmd(f"/opt/flink/bin/flink cancel {match.group(1)}")

def run_scenario(strategy, scenario, window_ms, delta, l_val):
    run_id = f"table3-{strategy}-{scenario}-{window_ms}-{delta}-{l_val}".replace(".", "p")
    topic_name = f"topic-{run_id}"
    
    print(f"\n>>> BENCHMARK: {strategy} | {scenario} | Win:{window_ms} | Delta:{delta} | L:{l_val}")
    
    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 12 --replication-factor 1")
    
    update_flink_config(strategy, run_id, scenario, topic_name, window_ms, delta, l_val)
    update_datagen_config(scenario, 500000, topic_name) # Increased events
    
    run_cmd("./run.sh dependencies")
    time.sleep(5)
    run_cmd("python3 KafkaGen.py", cwd=DATAGEN_DIR)
    time.sleep(60) # wait for stabilization
    
    metrics = []
    win_metrics = []
    if os.path.exists(METRICS_PATH):
        with open(METRICS_PATH, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row["run_id"] == run_id:
                    if row["strategy"].endswith("-window"):
                        win_metrics.append(row)
                    else:
                        metrics.append(row)
    
    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    
    if not metrics:
        return None
        
    last = metrics[-1]
    
    dropped_count = int(last.get("dropped_events", 0))
    total_count = int(last.get("total_processed_events", 1))
    dropped_pct = (dropped_count * 100.0) / total_count
    
    avg_delay = 0.0
    if win_metrics:
        delays = [float(r["avg_window_delay"]) for r in win_metrics if float(r["avg_window_delay"]) > 0]
        if delays:
            avg_delay = sum(delays) / len(delays)
    
    return {
        "dataset": "Stable" if scenario == "A" else "Unstable",
        "strategy": strategy,
        "delta": delta,
        "l": l_val,
        "win_size": window_ms,
        "dropped_pct": dropped_pct,
        "avg_delay": avg_delay
    }

def main():
    import sys
    sanity = "--sanity-check" in sys.argv
    if os.path.exists(METRICS_PATH):
        os.remove(METRICS_PATH)
        
    results = []
    if sanity:
        strategies = ["adwin", "proposed"]
        scenarios = ["A", "X"]
        deltas = [1.0]
        ls = [1.0]
        windows = [1000]
    else:
        strategies = ["adwin", "proposed"]
        scenarios = ["A", "X"]
        deltas = [1.0, 0.1, 0.01]
        ls = [1.0, 0.1, 0.01]
        windows = [100, 1000] 
    
    for scenario in scenarios:
        for strategy in strategies:
            for delta in deltas:
                for l_val in ls:
                    for win in windows:
                        res = run_scenario(strategy, scenario, win, delta, l_val)
                        if res:
                            results.append(res)
                            
    print("\n" + "="*100)
    print(f"| {'Dataset':<10} | {'Strategy':<10} | {'Delta':<6} | {'l':<6} | {'Win Size':<8} | {'Dropped %':<10} | {'Avg Delay':<10} |")
    print(f"|{'-'*12}|{'-'*12}|{'-'*8}|{'-'*8}|{'-'*10}|{'-'*12}|{'-'*12}|")
    for r in results:
        print(f"| {r['dataset']:<10} | {r['strategy']:<10} | {r['delta']:<6} | {r['l']:<6} | {r['win_size']:<8} | {r['dropped_pct']:<10.2f} | {r['avg_delay']:<10.2f} |")
    print("="*100 + "\n")

if __name__ == "__main__":
    main()
