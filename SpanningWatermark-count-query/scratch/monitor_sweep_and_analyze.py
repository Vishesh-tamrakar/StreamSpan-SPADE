#!/usr/bin/env python3
import time
import subprocess
import os

print("Starting sweep monitor background service...")

# We will monitor the process name "run_main_table3_eval.py"
running = True
while running:
    # Check if run_main_table3_eval.py is running
    try:
        output = subprocess.check_output(["pgrep", "-f", "run_main_table3_eval.py"])
        pids = output.decode().strip().split('\n')
        # Filter out this script's PID or pgrep's own PID
        my_pid = str(os.getpid())
        active_pids = [p for p in pids if p != my_pid]
        if not active_pids:
            running = False
        else:
            # Still running, wait
            time.sleep(30)
    except subprocess.CalledProcessError:
        # pgrep returns non-zero code if no matches are found
        running = False

print("Detected that run_main_table3_eval.py has finished.")
print("Launching analysis script: analyze_table3_results.py...")

try:
    analysis_output = subprocess.check_output(["python3", "analyze_table3_results.py"], stderr=subprocess.STDOUT)
    with open("scratch/analysis/monitor_log.txt", "w") as f:
        f.write("Analysis completed successfully.\n")
        f.write(analysis_output.decode())
    print("Analysis finished successfully. Results are in scratch/analysis/.")
except subprocess.CalledProcessError as e:
    with open("scratch/analysis/monitor_log.txt", "w") as f:
        f.write("Analysis failed with error:\n")
        f.write(e.output.decode())
    print(f"Analysis failed with exit code {e.returncode}")
