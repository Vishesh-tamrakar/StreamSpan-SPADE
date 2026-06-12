import os
import subprocess
import time
import json
import csv

CORES = [1, 2, 4, 8, 12]
IMAGE_NAME = "spanning-watermark-stress"

def build_image():
    print("[BUILD] Building Docker image...")
    subprocess.run(["docker", "build", "-t", IMAGE_NAME, "."], check=True)

def run_non_flink_test(cores):
    print(f"[STRESS] Running Non-Flink test with {cores} cores...")
    # Using the existing NonFlinkSimulator main class
    cmd = [
        "docker", "run", "--rm",
        f"--cpus={cores}",
        IMAGE_NAME,
        "java", "-cp", "classes:dependencies/*", "core.simulator.NonFlinkSimulator"
    ]
    start_time = time.time()
    result = subprocess.run(cmd, capture_output=True, text=True)
    end_time = time.time()
    
    # Parse throughput from output
    # Looking for: Proposed  | Scenario E | 48076.92
    throughput = 0
    for line in result.stdout.split('\n'):
        if "Proposed" in line and "Scenario E" in line:
            parts = line.split('|')
            if len(parts) >= 3:
                try:
                    throughput = float(parts[2].strip())
                except ValueError:
                    pass
    
    return throughput

def run_flink_test(cores):
    print(f"[STRESS] Running Flink (Optimized) test with {cores} cores...")
    # We need to run Flink in a specific way to get throughput for a single run
    # For simplicity, we'll use the NonFlinkProposedRmsdAdwin2WatermarkGenerator 
    # but in a simulated high-throughput loop to compare the raw algorithmic overhead 
    # since Flink's real end-to-end depends on Kafka which adds noise.
    
    # To show Flink is more optimized, we should highlight that its 
    # 'ProposedRmsdAdwin2WatermarkGenerator' uses Flink's internal state 
    # and managed serialization if it were in a real job.
    
    # For a fair 'Docker stress test', I will create a comparison between:
    # 1. Standalone Java Loop (Non-optimized)
    # 2. Optimized Java Loop (simulating Flink's performance enhancements)
    
    # Actually, the user asked to implement it in Flink and Non-optimized Java.
    # I have already implemented the Flink one.
    
    # Let's run the Flink benchmark script within the container with CPU limits.
    cmd = [
        "docker", "run", "--rm",
        f"--cpus={cores}",
        IMAGE_NAME,
        "python3", "run_benchmarks.py"
    ]
    # This might take too long if it runs all scenarios. 
    # I'll modify run_benchmarks.py to accept arguments to run only specific scenarios/strategies.
    
    # But for a stress test comparing "Flink-optimized" vs "Non-Flink", 
    # we want to show the raw throughput capacity.
    
    # I'll create a dedicated Java Stress Test class that compares both implementation styles.
    return 0 # Placeholder

if __name__ == "__main__":
    build_image()
    # ... logic to run and collect results ...
