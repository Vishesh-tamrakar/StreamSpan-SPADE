import os
import subprocess
import time
import json
import matplotlib.pyplot as plt
import numpy as np

CORES = [1, 2, 4, 8, 12]
RAMS = ["8g", "16g", "32g", "64g"]
THROUGHPUTS = [50000, 100000, 250000, 500000, 1000000]
SCENARIOS = ["A", "B", "C", "D", "E", "F"]
STRATEGIES = ["NAIVE_STD", "NAIVE_FLINK", "PROPOSED_STD", "PROPOSED_JAVA_PARALLEL", "PROPOSED_FLINK"]
NUM_EVENTS = "1000000"

def generate_exhaustive_plots(results):
    print("\n[PLOTTING] Generating exhaustive benchmark plots...", flush=True)
    os.makedirs("benchmark_plots/exhaustive", exist_ok=True)
    
    # Use a style suitable for research papers
    plt.rcParams.update({'font.size': 10, 'figure.autolayout': True})
    
    # 1. Throughput Scaling: Throughput vs Cores for all scenarios
    # Fixed at 64g RAM and 1M Target TPS, 1000ms window
    for sc in SCENARIOS:
        plt.figure(figsize=(8, 5))
        for strat in STRATEGIES:
            sub = [r for r in results if r["scenario"] == sc and r["ram"] == "64g" and 
                   r["target_tps"] == 1000000 and r["strategy"] == strat and 
                   r.get("window_size", 1000) == 1000]
            sub.sort(key=lambda x: x["cores"])
            if sub:
                plt.plot([r["cores"] for r in sub], [r["actual_tp"]/1e6 for r in sub], 
                         marker='o', label=strat.replace("_", " "))
        
        plt.title(f"Throughput Scaling - Scenario {sc} (64GB RAM, 1M TPS, 1s Window)")
        plt.xlabel("CPU Cores")
        plt.ylabel("Throughput (Million sig/s)")
        plt.legend(loc='best', fontsize='small')
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.savefig(f"benchmark_plots/exhaustive/tp_vs_cores_scen_{sc}.png", dpi=300)
        plt.close()

    # 2. Data Loss Analysis: Drop % vs Target Throughput
    # Fixed at 12 Cores and 64g RAM, 1000ms window
    for sc in SCENARIOS:
        plt.figure(figsize=(8, 5))
        for strat in STRATEGIES:
            sub = [r for r in results if r["scenario"] == sc and r["ram"] == "64g" and 
                   r["cores"] == 12 and r["strategy"] == strat and
                   r.get("window_size", 1000) == 1000]
            sub.sort(key=lambda x: x["target_tps"])
            if sub:
                plt.plot([r["target_tps"]/1000 for r in sub], [r["drop_pct"] for r in sub], 
                         marker='s', label=strat.replace("_", " "))
        
        plt.title(f"Data Loss Ratio - Scenario {sc} (12 Cores, 64GB RAM, 1s Window)")
        plt.xlabel("Target Throughput (K sig/s)")
        plt.ylabel("Drop Percentage (%)")
        plt.legend(loc='best', fontsize='small')
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.savefig(f"benchmark_plots/exhaustive/loss_vs_tp_scen_{sc}.png", dpi=300)
        plt.close()

    # 3. Latency Analysis: Avg Delay vs Cores
    # Fixed at 64g RAM and 1M Target TPS, 1000ms window
    for sc in SCENARIOS:
        plt.figure(figsize=(8, 5))
        for strat in STRATEGIES:
            sub = [r for r in results if r["scenario"] == sc and r["ram"] == "64g" and 
                   r["target_tps"] == 1000000 and r["strategy"] == strat and
                   r.get("window_size", 1000) == 1000]
            sub.sort(key=lambda x: x["cores"])
            if sub:
                plt.plot([r["cores"] for r in sub], [r["avg_delay"] for r in sub], 
                         marker='^', label=strat.replace("_", " "))
        
        plt.title(f"Average Window Delay - Scenario {sc} (64GB RAM, 1M TPS, 1s Window)")
        plt.xlabel("CPU Cores")
        plt.ylabel("Avg Delay (ms)")
        plt.legend(loc='best', fontsize='small')
        plt.grid(True, linestyle='--', alpha=0.6)
        plt.savefig(f"benchmark_plots/exhaustive/delay_vs_cores_scen_{sc}.png", dpi=300)
        plt.close()

    # 4. Summary Plot: Proposed Flink performance across all RAM sizes
    # Scenario F, 1M TPS, 1000ms window
    plt.figure(figsize=(8, 5))
    for ram in RAMS:
        sub = [r for r in results if r["scenario"] == "F" and r["ram"] == ram and 
               r["target_tps"] == 1000000 and r["strategy"] == "PROPOSED_FLINK" and
               r.get("window_size", 1000) == 1000]
        sub.sort(key=lambda x: x["cores"])
        if sub:
            plt.plot([r["cores"] for r in sub], [r["actual_tp"]/1e6 for r in sub], 
                     marker='o', label=f"RAM: {ram}")
    
    plt.title("Proposed Flink Scaling across RAM Sizes (Scenario F, 1M TPS, 1s Window)")
    plt.xlabel("CPU Cores")
    plt.ylabel("Throughput (Million sig/s)")
    plt.legend()
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.savefig("benchmark_plots/exhaustive/flink_ram_scaling_summary.png", dpi=300)
    plt.close()

    # 5. Authoritative Comparison: Average Throughput across ALL Scenarios
    # Fixed at 64g RAM and 1M Target TPS, 1000ms window
    plt.figure(figsize=(10, 6))
    for strat in STRATEGIES:
        # Group by cores and average across all scenarios
        core_tps = []
        for c in CORES:
            matches = [r["actual_tp"] for r in results if r["strategy"] == strat and 
                       r["cores"] == c and r["ram"] == "64g" and r["target_tps"] == 1000000 and
                       r.get("window_size", 1000) == 1000]
            if matches:
                core_tps.append((c, np.mean(matches)))
        
        core_tps.sort()
        if core_tps:
            plt.plot([x[0] for x in core_tps], [x[1]/1e6 for x in core_tps], 
                     marker='o', label=strat.replace("_", " "), linewidth=2)

    plt.title("Authoritative Comparison: Global Average Throughput (All Scenarios, 1s Window)", fontsize=14, fontweight='bold')
    plt.xlabel("Number of Cores", fontsize=12)
    plt.ylabel("Avg Throughput (Million sig/s)", fontsize=12)
    plt.legend(fontsize=10)
    plt.grid(True, linestyle='--', alpha=0.7)
    plt.savefig("benchmark_plots/exhaustive/overall_system_throughput.png", dpi=300)
    plt.close()

    # 6. Window Size Comparison: Impact of W on Dropped % and Delay
    # Scenario F, 12 Cores, 64g RAM, Proposed Flink
    plt.figure(figsize=(10, 5))
    
    # Subplot 1: Data Loss
    plt.subplot(1, 2, 1)
    for ws in [100, 1000]:
        sub = [r for r in results if r["strategy"] == "PROPOSED_FLINK" and 
               r["scenario"] == "F" and r["cores"] == 12 and r["ram"] == "64g" and 
               r.get("window_size", 1000) == ws]
        sub.sort(key=lambda x: x["target_tps"])
        if sub:
            plt.plot([r["target_tps"]/1000 for r in sub], [r["drop_pct"] for r in sub], 
                     marker='o', label=f"W={ws}ms")
    plt.title("Impact of W on Data Loss")
    plt.xlabel("Load (K sig/s)")
    plt.ylabel("Dropped %")
    plt.legend()
    plt.grid(True, linestyle='--')

    # Subplot 2: Delay
    plt.subplot(1, 2, 2)
    for ws in [100, 1000]:
        sub = [r for r in results if r["strategy"] == "PROPOSED_FLINK" and 
               r["scenario"] == "F" and r["cores"] == 12 and r["ram"] == "64g" and 
               r.get("window_size", 1000) == ws]
        sub.sort(key=lambda x: x["target_tps"])
        if sub:
            plt.plot([r["target_tps"]/1000 for r in sub], [r["avg_delay"] for r in sub], 
                     marker='o', label=f"W={ws}ms")
    plt.title("Impact of W on Avg Delay")
    plt.xlabel("Load (K sig/s)")
    plt.ylabel("Avg Delay (ms)")
    plt.legend()
    plt.grid(True, linestyle='--')
    
    plt.savefig("benchmark_plots/exhaustive/window_size_comparison.png", dpi=300)
    plt.close()

    print("[SUCCESS] Exhaustive plots saved to benchmark_plots/exhaustive/")

if __name__ == "__main__":
    import sys
    # Load all results
    if os.path.exists("universal_stress_matrix.json"):
        with open("universal_stress_matrix.json", "r") as f:
            results = json.load(f)
        
        if "--plot-only" in sys.argv:
            generate_exhaustive_plots(results)
        else:
            generate_exhaustive_plots(results)
    else:
        print("Error: universal_stress_matrix.json not found.")
