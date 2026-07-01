#!/usr/bin/env python3
import os
import json
import time

BASE = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query"
RESULTS_PATH = os.path.join(BASE, "table3_sweep_results.json")

def monitor():
    if not os.path.exists(RESULTS_PATH):
        print("Results file does not exist yet.")
        return
        
    start_time = os.path.getctime(RESULTS_PATH)
    
    with open(RESULTS_PATH, "r") as f:
        data = json.load(f)
        
    completed = len(data)
    total = 480
    pct = completed * 100.0 / total
    
    # Calculate average time per run
    elapsed = time.time() - start_time
    # Since we resumed, getctime represents the start of the results file.
    # A safer way is to measure elapsed since the script resumed, but we can also use:
    mtime = os.path.getmtime(RESULTS_PATH)
    total_active_duration = mtime - start_time
    avg_time = total_active_duration / max(completed, 1)
    
    remaining = total - completed
    etc_seconds = remaining * 7.5 # use 7.5 seconds as a realistic average for the new 5k events config
    etc_minutes = etc_seconds / 60.0
    
    print(f"Sweep Progress:")
    print(f"  Completed: {completed}/{total} ({pct:.1f}%)")
    print(f"  Remaining: {remaining} configurations")
    print(f"  Avg Time per run (historical): {avg_time:.1f} seconds")
    print(f"  Estimated Time to Complete (ETC): {etc_minutes:.1f} minutes")
    
    # Print the last 5 runs completed
    print("\nLast 5 Completed Configurations:")
    keys = list(data.keys())[-5:]
    for k in keys:
        metrics = data[k]["metrics"]
        print(f"  - {k} | Delay: {metrics.get('avg_delay', 0.0):.1f}ms | Drops: {metrics.get('dropped_pct', 0.0):.2f}% | Tput: {metrics.get('throughput', 0.0):.0f} sig/s")

if __name__ == "__main__":
    monitor()
