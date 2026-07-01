#!/usr/bin/env python3
import os
import time
import json
import csv
import subprocess
import re
import uuid
import shlex

BASE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE, "config.properties")
DATASET_VERSION = os.environ.get("DATASET_VERSION", "v1").lower()
REPLAY_SCRIPT = os.path.join(BASE, "replay_dataset_to_kafka.py")
METRICS_DIR = os.path.join(BASE, "scratch", "metrics")
RESULTS_PATH = os.path.join(BASE, "table3_sweep_results.json")

os.makedirs(METRICS_DIR, exist_ok=True)

def run_cmd(cmd, cwd=None, wait=True):
    if "flink" in cmd or "./run.sh" in cmd:
        cmd = f"FLINK_CONF_DIR={BASE}/flink_conf {cmd}"
    if wait:
        res = subprocess.run(cmd, shell=True, cwd=cwd, capture_output=True, text=True)
        return res.returncode, res.stdout, res.stderr
    else:
        p = subprocess.Popen(cmd, shell=True, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return p

def update_flink_config(strategy, run_id, scenario_id, topic_name, window_ms, delta, l_s, l_c, tau, metrics_path, delta_delta=0.1):
    with open(CONFIG_PATH, "r") as f:
        lines = f.readlines()
        
    new_lines = []
    keys_to_filter = [
        "run.id", "scenario.id", "topics.input", "watermark.strategy", 
        "window.size.ms", "adwin.delta", "adwin.deltaDelta", "adwin.deltadelta",
        "threshold.l_s", "threshold.l_c", "dataset.version", "dataset.path",
        "threshold.tau", "metrics.path", "kafka.group.id"
    ]
                      
    for line in lines:
        if not any(line.strip().startswith(k + "=") for k in keys_to_filter):
            new_lines.append(line)
            
    new_lines.append(f"watermark.strategy={strategy}\n")
    new_lines.append(f"run.id={run_id}\n")
    new_lines.append(f"scenario.id={scenario_id}\n")
    new_lines.append(f"dataset.version={DATASET_VERSION}\n")
    new_lines.append(f"dataset.path={os.path.join(BASE, 'datasets', DATASET_VERSION, f'dataset_{scenario_id}.csv')}\n")
    new_lines.append(f"topics.input={topic_name}\n")
    new_lines.append(f"window.size.ms={window_ms}\n")
    new_lines.append(f"adwin.delta={delta}\n")
    new_lines.append(f"adwin.deltaDelta={delta_delta}\n")
    new_lines.append(f"threshold.l_s={l_s}\n")
    new_lines.append(f"threshold.l_c={l_c}\n")
    new_lines.append(f"threshold.tau={tau}\n")
    new_lines.append(f"metrics.path={metrics_path}\n")
    new_lines.append(f"kafka.group.id=watermark-processor-{run_id}\n")
    
    with open(CONFIG_PATH, "w") as f:
        f.writelines(new_lines)

def replay_dataset(scenario, topic_name):
    cmd = (
        f"python3 {shlex.quote(REPLAY_SCRIPT)} "
        f"--dataset-version {shlex.quote(DATASET_VERSION)} "
        f"--scenario {shlex.quote(scenario)} "
        f"--topic {shlex.quote(topic_name)} "
        "--bootstrap-server 127.0.0.1:9092"
    )
    return run_cmd(cmd, cwd=BASE)

def cancel_active_jobs():
    _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
    for line in stdout.split("\n"):
        if "RUNNING" in line or "RESTARTING" in line:
            match = re.search(r"([0-9a-f]{32})", line)
            if match:
                run_cmd(f"/opt/flink/bin/flink cancel {match.group(1)}")
    time.sleep(2)

def wait_for_job_running(timeout=15):
    start = time.time()
    while time.time() - start < timeout:
        _, stdout, _ = run_cmd("/opt/flink/bin/flink list")
        if "RUNNING" in stdout:
            return True
        time.sleep(0.5)
    return False

def parse_run_metrics(metrics_path, run_id):
    if not os.path.exists(metrics_path):
        return None

    status_rows = []
    window_delays = []

    with open(metrics_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") == run_id:
                if row.get("strategy", "").endswith("-window"):
                    try:
                        window_delays.append(float(row.get("avg_window_delay", 0)))
                    except ValueError:
                        pass
                else:
                    status_rows.append(row)

    if not status_rows:
        return None

    # Reconstruct subtask states (approximate 12 slots)
    num_subtasks = 12
    subtasks = [0] * num_subtasks
    final_rows = [None] * num_subtasks

    for row in status_rows:
        try:
            ev = int(row.get("total_processed_events", 0))
        except ValueError:
            continue

        best_idx = -1
        min_diff = float('inf')
        for idx, last_count in enumerate(subtasks):
            if ev > last_count:
                diff = ev - last_count
                if diff < min_diff:
                    min_diff = diff
                    best_idx = idx

        if best_idx != -1:
            subtasks[best_idx] = ev
            final_rows[best_idx] = row
        else:
            lowest_idx = subtasks.index(min(subtasks))
            subtasks[lowest_idx] = ev
            final_rows[lowest_idx] = row

    valid_finals = [r for r in final_rows if r is not None]
    if not valid_finals:
        return None

    total_signals = sum(int(r.get("total_processed_events", 0)) for r in valid_finals)
    total_dropped = sum(int(r.get("dropped_events", 0)) for r in valid_finals)
    total_drifts = sum(int(r.get("drift_count", 0)) for r in valid_finals)
    avg_adwin_width = sum(int(r.get("adwin_width", 0)) for r in valid_finals) / len(valid_finals)
    
    # Calculate avg throughput
    tputs = []
    for r in status_rows:
        try:
            tp = float(r.get("throughput", 0))
            if tp > 0:
                tputs.append(tp)
        except ValueError:
            pass
    avg_tput = sum(tputs) / len(tputs) if tputs else 0.0

    # Emission count (unique watermarks emitted)
    unique_wms = set()
    for r in status_rows:
        wm = r.get("emitted_watermark")
        if wm and wm != "-9223372036854775808":
            unique_wms.add(wm)
    wm_emissions = len(unique_wms)

    avg_delay = sum(window_delays) / len(window_delays) if window_delays else 0.0

    dropped_pct = (total_dropped * 100.0) / max(total_signals, 1)

    # Average RMSD and m_R if proposed
    rmsds = []
    m_Rs = []
    for r in status_rows:
        try:
            rmsd = float(r.get("current_rmsd", 0))
            m_r = float(r.get("scale_m_r", 0))
            if rmsd > 0: rmsds.append(rmsd)
            if m_r > 0: m_Rs.append(m_r)
        except ValueError:
            pass
    avg_rmsd = sum(rmsds) / len(rmsds) if rmsds else 0.0
    avg_m_R = sum(m_Rs) / len(m_Rs) if m_Rs else 0.0

    return {
        "total_signals": total_signals,
        "dropped_pct": dropped_pct,
        "dropped_events": total_dropped,
        "avg_delay": avg_delay,
        "throughput": avg_tput,
        "drift_count": total_drifts,
        "wm_emissions": wm_emissions,
        "avg_adwin_width": avg_adwin_width,
        "avg_rmsd": avg_rmsd,
        "avg_m_R": avg_m_R,
        "window_fires": len(window_delays)
    }

def run_scenario(strategy, scenario, window_ms, delta, l_s, l_c, tau):
    run_id = f"sweep-{strategy}-{scenario}-{DATASET_VERSION}-{window_ms}-{delta}-{l_s}-{l_c}-{tau}".replace(".", "p")
    topic_name = f"topic-{run_id}"
    metrics_path = os.path.join(METRICS_DIR, f"metrics-{run_id}.csv")
    
    print(f"\n[RUNNING] Strategy:{strategy} | Scen:{scenario} | Win:{window_ms} | Delta:{delta} | l_s:{l_s} | l_c:{l_c} | tau:{tau}")
    
    cancel_active_jobs()
    
    # Create topic
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic {topic_name} --partitions 12 --replication-factor 1")
    time.sleep(0.5)
    
    update_flink_config(strategy, run_id, scenario, topic_name, window_ms, delta, l_s, l_c, tau, metrics_path)
    
    # Submit job
    run_cmd("./run.sh dependencies", cwd=BASE)
    if not wait_for_job_running():
        print("[WARN] Job did not reach RUNNING state. Retrying...")
        cancel_active_jobs()
        run_cmd("./run.sh dependencies", cwd=BASE)
        wait_for_job_running()
        
    time.sleep(0.3)
    
    # Replay producer input from the selected checked-in dataset.
    replay_dataset(scenario, topic_name)
    
    # Poll for completion
    start_time = time.time()
    completed = False
    last_max = 0
    last_update_time = time.time()
    
    while time.time() - start_time < 20: # 20s max timeout per run
        time.sleep(0.1)
        if os.path.exists(metrics_path):
            try:
                with open(metrics_path, "r") as f:
                    reader = csv.DictReader(f)
                    current_max = 0
                    for row in reader:
                        if row.get("run_id") == run_id and not row.get("strategy", "").endswith("-window"):
                            try:
                                val = int(row.get("total_processed_events", 0))
                                current_max = max(current_max, val)
                            except ValueError:
                                pass
                    
                    if current_max >= 700:
                        completed = True
                        break
                    
                    if current_max > last_max:
                        last_max = current_max
                        last_update_time = time.time()
                    elif current_max > 0 and time.time() - last_update_time > 2.5:
                        completed = True
                        break
            except Exception:
                pass
                
    print(f"[FINISHED] Processed max signals/slot: {last_max}. Elapsed: {time.time() - start_time:.1f}s")
    
    # Extract metrics
    metrics = parse_run_metrics(metrics_path, run_id)
    
    # Cleanup
    cancel_active_jobs()
    run_cmd(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --delete --topic {topic_name}")
    
    # Remove individual CSV to save space
    if os.path.exists(metrics_path):
        try:
            os.remove(metrics_path)
        except Exception:
            pass
            
    return metrics

def main():
    # Load completed results if they exist to support resume
    completed = {}
    if os.path.exists(RESULTS_PATH):
        try:
            with open(RESULTS_PATH, "r") as f:
                completed = json.load(f)
            print(f"[RESUME] Loaded {len(completed)} completed runs from JSON.")
        except Exception:
            print("[RESUME] Could not load JSON, starting fresh.")

    # Sweep Parameters
    deltas = [1.0, 0.1, 0.05, 0.01]
    windows = [100, 1000]
    scenarios = ["A", "X"]
    
    # ─── Generate Naive configs ───
    naive_ls = [1.0, 0.1, 0.01]
    naive_configs = []
    for sc in scenarios:
        for delta in deltas:
            for win in windows:
                for l in naive_ls:
                    naive_configs.append({
                        "strategy": "adwin",
                        "scenario": sc,
                        "window": win,
                        "delta": delta,
                        "l_s": l,
                        "l_c": l,
                        "tau": 0.5 # default/unused
                    })

    # ─── Generate Proposed configs ───
    proposed_ls = [1.0, 0.1, 0.01]
    proposed_lc = [1.0, 0.1, 0.01]
    proposed_tau = [1.0, 0.5, 0.1]
    proposed_configs = []
    for sc in scenarios:
        for delta in deltas:
            for win in windows:
                for ls in proposed_ls:
                    for lc in proposed_lc:
                        for tau in proposed_tau:
                            proposed_configs.append({
                                "strategy": "proposed",
                                "scenario": sc,
                                "window": win,
                                "delta": delta,
                                "l_s": ls,
                                "l_c": lc,
                                "tau": tau
                            })

    all_configs = naive_configs + proposed_configs
    total_runs = len(all_configs)
    print(f"Total Sweep runs: {total_runs} (Naive: {len(naive_configs)}, Proposed: {len(proposed_configs)})")

    # Run sweep loop
    run_idx = 0
    for cfg in all_configs:
        run_idx += 1
        
        # Build key
        key = f"{cfg['strategy']}_{cfg['scenario']}_{cfg['delta']}_{cfg['window']}_{cfg['l_s']}_{cfg['l_c']}_{cfg['tau']}"
        
        if key in completed:
            print(f"[{run_idx}/{total_runs}] SKIPPING (Already done): {key}")
            continue
            
        print(f"[{run_idx}/{total_runs}] PROCESSING: {key}")
        
        # Retry logic up to 2 times for transient Flink/Kafka errors
        res = None
        for attempt in range(2):
            try:
                res = run_scenario(
                    cfg["strategy"], cfg["scenario"], cfg["window"], 
                    cfg["delta"], cfg["l_s"], cfg["l_c"], cfg["tau"]
                )
                if res is not None:
                    break
            except Exception as e:
                print(f"  [ERROR] Attempt {attempt+1} failed: {e}")
                time.sleep(2)
                
        if res is None:
            print(f"  [FATAL] Failed run for config {key} after all attempts.")
            continue
            
        # Add to completed
        completed[key] = {
            "config": cfg,
            "metrics": res
        }
        
        # Save immediately to support resume
        with open(RESULTS_PATH, "w") as f:
            json.dump(completed, f, indent=2)

    print("\n==================================================")
    print(" SWEEP COMPLETED SUCCESSFULLY.")
    print("==================================================")

if __name__ == "__main__":
    main()
