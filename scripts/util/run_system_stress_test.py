import os
import subprocess
import time
import json
import matplotlib.pyplot as plt
import numpy as np

CORES = [1, 2, 4, 8, 12]
RAMS = ["8g", "16g", "32g", "64g"]
THROUGHPUTS = [50000, 100000, 250000, 500000, 1000000]
# Prioritize F
SCENARIOS = ["F", "A", "B", "C", "D", "E"]
STRATEGIES = ["NAIVE_STD", "NAIVE_FLINK", "PROPOSED_STD", "PROPOSED_JAVA_PARALLEL", "PROPOSED_FLINK"]
WINDOW_SIZES = [100, 1000]
NUM_EVENTS = "1000000"

def run_benchmark_matrix():
    print("================================================================================")
    print(f" STARTING UNIVERSAL COMPREHENSIVE STRESS TEST ({NUM_EVENTS} events)")
    print("================================================================================")
    
    # Ensure project is built
    subprocess.run(["./build.sh"], check=True)
    
    all_results = []
    
    # Load existing progress if any
    if os.path.exists("universal_stress_matrix.json"):
        try:
            with open("universal_stress_matrix.json", "r") as f:
                all_results = json.load(f)
            print(f"[INIT] Loaded {len(all_results)} existing results.")
        except:
            pass

    for ws in WINDOW_SIZES:
        for scenario in SCENARIOS:
            for tps in THROUGHPUTS:
                for ram in RAMS:
                    for core in CORES:
                        # Check if all strategies are done for this specific hardware/load/window combo
                        set_done = all(any(r.get("window_size", 1000) == ws and 
                                          r["scenario"] == scenario and 
                                          r["target_tps"] == tps and 
                                          r["ram"] == ram and 
                                          r["cores"] == core and
                                          r["strategy"] == s for r in all_results) for s in STRATEGIES)
                        if set_done:
                            continue

                        mask = f"0-{core-1}"
                        print(f"[RUN] W:{ws:<4} | S:{scenario} | TPS:{tps:<7} | RAM:{ram:<4} | Core:{core:<2}", flush=True)
                        
                        cmd = [
                            "taskset", "-c", mask,
                            "java", f"-Xmx{ram}",
                            "-cp", "classes:/opt/flink/lib/*:dependencies/*",
                            "core.simulator.StressBenchmark", NUM_EVENTS, str(core), str(tps), scenario, str(ws)
                        ]
                        
                        try:
                            res = subprocess.run(cmd, capture_output=True, text=True, check=True)
                            output = res.stdout
                            
                            for line in output.split('\n'):
                                if line.startswith("METRICS|"):
                                    parts = line.split('|')
                                    label = parts[1]
                                    tp_val = float(parts[3].split(':')[1])
                                    drop_val = float(parts[4].split(':')[1])
                                    delay_val = float(parts[5].split(':')[1])
                                    
                                    already_exists = any(r.get("window_size", 1000) == ws and 
                                                      r["scenario"] == scenario and 
                                                      r["target_tps"] == tps and 
                                                      r["ram"] == ram and 
                                                      r["cores"] == core and
                                                      r["strategy"] == label for r in all_results)
                                    if not already_exists:
                                        result_item = {
                                            "window_size": ws,
                                            "scenario": scenario,
                                            "target_tps": tps,
                                            "ram": ram,
                                            "cores": core,
                                            "strategy": label,
                                            "actual_tp": tp_val,
                                            "drop_pct": drop_val,
                                            "avg_delay": delay_val
                                        }
                                        all_results.append(result_item)
                            
                            with open("universal_stress_matrix.json", "w") as f:
                                json.dump(all_results, f, indent=2)

                        except Exception as e:
                            print(f"[ERROR] Failed at W:{ws}, S:{scenario}, TPS:{tps}, RAM:{ram}, Core:{core}: {e}", flush=True)

    return all_results

def generate_plots(results):
    print("\n[PLOTTING] Generating exhaustive benchmark plots...", flush=True)
    os.makedirs("benchmark_plots/exhaustive", exist_ok=True)
    
    plt.rcParams.update({'font.size': 10, 'figure.autolayout': True})
    
    for sc in SCENARIOS:
        plt.figure(figsize=(8, 5))
        for strat in STRATEGIES:
            sub = [r for r in results if r["scenario"] == sc and r["ram"] == "64g" and 
                   r["target_tps"] == 1000000 and r["strategy"] == strat]
            sub.sort(key=lambda x: x["cores"])
            if sub:
                plt.plot([r["cores"] for r in sub], [r["actual_tp"]/1e6 for r in sub], 
                         marker='o', label=strat.replace("_", " "))
        
        plt.title(f"Throughput Scaling - Scenario {sc} (64GB RAM, 1M TPS Input)")
        plt.xlabel("CPU Cores")
        plt.ylabel("Throughput (Million sig/s)")
        plt.legend(loc='best', fontsize='small')
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.savefig(f"benchmark_plots/exhaustive/tp_vs_cores_scen_{sc}.png", dpi=300)
        plt.close()

    for sc in SCENARIOS:
        plt.figure(figsize=(8, 5))
        for strat in STRATEGIES:
            sub = [r for r in results if r["scenario"] == sc and r["ram"] == "64g" and 
                   r["cores"] == 12 and r["strategy"] == strat]
            sub.sort(key=lambda x: x["target_tps"])
            if sub:
                plt.plot([r["target_tps"]/1000 for r in sub], [r["drop_pct"] for r in sub], 
                         marker='s', label=strat.replace("_", " "))
        
        plt.title(f"Data Loss Ratio - Scenario {sc} (12 Cores, 64GB RAM)")
        plt.xlabel("Target Throughput (K sig/s)")
        plt.ylabel("Drop Percentage (%)")
        plt.legend(loc='best', fontsize='small')
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.savefig(f"benchmark_plots/exhaustive/loss_vs_tp_scen_{sc}.png", dpi=300)
        plt.close()

    plt.figure(figsize=(8, 5))
    for ram in RAMS:
        sub = [r for r in results if r["scenario"] == "F" and r["ram"] == ram and 
               r["target_tps"] == 1000000 and r["strategy"] == "PROPOSED_FLINK"]
        sub.sort(key=lambda x: x["cores"])
        if sub:
            plt.plot([r["cores"] for r in sub], [r["actual_tp"]/1e6 for r in sub], 
                     marker='o', label=f"RAM: {ram}")
    
    plt.title("Proposed Flink Scaling across RAM Sizes (Scenario F, 1M TPS)")
    plt.xlabel("CPU Cores")
    plt.ylabel("Throughput (Million sig/s)")
    plt.legend()
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.savefig("benchmark_plots/exhaustive/flink_ram_scaling_summary.png", dpi=300)
    plt.close()

    print("[SUCCESS] Exhaustive plots saved to benchmark_plots/exhaustive/")

if __name__ == "__main__":
    import sys
    if os.path.exists("universal_stress_matrix.json"):
        with open("universal_stress_matrix.json", "r") as f:
            results = json.load(f)
        
        if "--plot-only" in sys.argv:
            generate_plots(results)
        else:
            results = run_benchmark_matrix()
            if results:
                generate_plots(results)
    else:
        results = run_benchmark_matrix()
        if results:
            generate_plots(results)
