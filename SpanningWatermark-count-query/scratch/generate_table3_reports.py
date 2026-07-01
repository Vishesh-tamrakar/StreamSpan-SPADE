#!/usr/bin/env python3
import os
import json
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

BASE = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query"
RESULTS_PATH = os.path.join(BASE, "table3_sweep_results.json")
PLOTS_DIR = os.path.join(BASE, "benchmark_plots")
os.makedirs(PLOTS_DIR, exist_ok=True)

def classify_status(item):
    num_events = item.get("num_events", 20000)
    expected_signals = num_events * 2
    if item.get("total_signals", 0) < expected_signals * 0.85:
        return "INVALID"
        
    drift = item.get("drift_count", 0)
    fires = item.get("window_fires", 0)
    scen = item.get("scenario", "A")
    
    if drift == 0:
        if scen == "A":
            return "STABLE"
        else:
            return "STALLED"
            
    if fires == 0:
        return "STALLED"
        
    if drift > 500:
        return "Q-PER"
        
    return "VALID"

def load_data():
    if not os.path.exists(RESULTS_PATH):
        print(f"Results file {RESULTS_PATH} does not exist yet.")
        return None
    
    with open(RESULTS_PATH, "r") as f:
        data = json.load(f)
        
    rows = []
    for item in data:
        row = {
            "key": item.get("run_id"),
            "strategy": item.get("strategy"),
            "scenario": item.get("scenario"),
            "window": item.get("window_size"),
            "delta": item.get("delta"),
            "l_s": item.get("l"),
            "l_c": item.get("l"),
            "tau": item.get("tau"),
            "total_signals": item.get("total_signals", 0),
            "dropped_pct": item.get("dropped_pct", 0.0),
            "dropped_events": item.get("dropped_events", 0),
            "avg_delay": item.get("avg_delay", 0.0),
            "throughput": item.get("throughput", 0.0),
            "drift_count": item.get("drift_count", 0),
            "wm_emissions": item.get("window_fires", 0),
            "avg_adwin_width": item.get("avg_adwin_width", 0.0),
            "avg_rmsd": 0.0,
            "avg_m_R": 0.0,
            "window_fires": item.get("window_fires", 0),
            "status": classify_status(item)
        }
        rows.append(row)
    return pd.DataFrame(rows)

def is_pareto_efficient(costs):
    """
    Find the pareto-efficient points
    :param costs: An (n_points, n_costs) array
    :return: A boolean array of size n_points indicating whether each point is Pareto efficient
    """
    is_efficient = np.ones(costs.shape[0], dtype=bool)
    for i, c in enumerate(costs):
        if is_efficient[i]:
            # Keep any point with a lower cost in at least one dimension OR equal cost in all dimensions
            is_efficient[is_efficient] = np.any(costs[is_efficient] < c, axis=1) | np.all(costs[is_efficient] == c, axis=1)
            is_efficient[i] = True  # And keep self
    return is_efficient

def generate_plots(df):
    if df is None or df.empty:
        return
    
    # We generate plots for Scenario A and Scenario X separately
    for scen in ["A", "X"]:
        scen_df = df[df["scenario"] == scen]
        if scen_df.empty:
            continue
            
        # 1. Delay vs Drop Rate Tradeoff Plot
        plt.figure(figsize=(10, 6))
        
        # Plot Naive ADWIN
        naive = scen_df[scen_df["strategy"] == "adwin"]
        if not naive.empty:
            plt.scatter(naive["avg_delay"], naive["dropped_pct"], color="red", label="Naive ADWIN", alpha=0.6, edgecolors="none")
            
        # Plot Proposed RMSD
        proposed = scen_df[scen_df["strategy"] == "proposed"]
        if not proposed.empty:
            plt.scatter(proposed["avg_delay"], proposed["dropped_pct"], color="blue", label="Proposed RMSD", alpha=0.6, edgecolors="none")
            
            # Identify and plot Pareto frontier for Proposed
            costs = proposed[["avg_delay", "dropped_pct"]].to_numpy()
            eff = is_pareto_efficient(costs)
            pareto_points = proposed[eff].sort_values(by="avg_delay")
            plt.plot(pareto_points["avg_delay"], pareto_points["dropped_pct"], color="darkblue", linestyle="--", marker="o", label="Proposed Pareto Frontier")
            
        plt.title(f"Delay vs. Drop Rate Tradeoff (Scenario {scen})")
        plt.xlabel("Average Window Delay (ms)")
        plt.ylabel("Dropped Completed Events (%)")
        plt.grid(True, linestyle=":", alpha=0.6)
        plt.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(PLOTS_DIR, f"delay_vs_drop_scenario_{scen}.png"), dpi=200)
        plt.close()
        
        # 2. Throughput vs Drift Plot
        plt.figure(figsize=(10, 6))
        
        if not naive.empty:
            plt.scatter(naive["drift_count"], naive["throughput"], color="red", label="Naive ADWIN", alpha=0.6)
        if not proposed.empty:
            plt.scatter(proposed["drift_count"], proposed["throughput"], color="blue", label="Proposed RMSD", alpha=0.6)
            
        plt.title(f"Throughput vs. Drift Count (Scenario {scen})")
        plt.xlabel("Drift Detection Count (sum across slots)")
        plt.ylabel("Flink Throughput (signals/sec)")
        plt.grid(True, linestyle=":", alpha=0.6)
        plt.legend()
        plt.tight_layout()
        plt.savefig(os.path.join(PLOTS_DIR, f"tput_vs_drift_scenario_{scen}.png"), dpi=200)
        plt.close()

def generate_latex_tables(df):
    if df is None or df.empty:
        return ""
        
    out = []
    out.append("% LaTeX Tables for Table-3-style evaluation\n")
    
    # Generate Table-3 style comparison for key configurations
    # We will do this for both Window = 1000ms and Window = 100ms
    for win in [1000, 100]:
        for scen in ["A", "X"]:
            out.append(f"\n% --- SCENARIO {scen} COMPARISON (Window={win}ms, Delta=0.05) ---\n")
            out.append("\\begin{table*}[t]\n\\centering\n")
            out.append("\\caption{Comparison of Naive ADWIN and Proposed RMSD under Scenario " + scen + f" (Window={win}ms, $\\delta=0.05$)}}\n")
            out.append("\\label{tab:eval_scenario_" + scen.lower() + f"_{win}" + "}\n")
            out.append("\\begin{tabular}{lccccccr}\n\\hline\n")
            out.append("Strategy & $l_s$ & $l_c$ & $\\tau$ & Dropped \\% & Avg Delay (ms) & Throughput (sig/s) & Status \\\\ \\hline\n")
            
            scen_df = df[(df["scenario"] == scen) & (df["window"] == win) & (df["delta"] == 0.05)]
            
            for l in [0.01, 0.10, 1.00]:
                # Get Naive row for this l
                naive_rows = scen_df[(scen_df["strategy"] == "adwin") & (np.isclose(scen_df["l_s"], l))]
                
                for tau in [0.1, 0.5, 1.0]:
                    # Print Naive row
                    if not naive_rows.empty:
                        r_n = naive_rows.iloc[0]
                        out.append(f"Naive ADWIN & {r_n['l_s']:.2f} & -- & -- & {r_n['dropped_pct']:.2f}\\% & {r_n['avg_delay']:.1f} & {r_n['throughput']:.0f} & {r_n['status']} \\\\\n")
                    else:
                        out.append(f"Naive ADWIN & {l:.2f} & -- & -- & N/A & N/A & N/A & N/A \\\\\n")
                    
                    # Print Proposed row
                    prop_rows = scen_df[(scen_df["strategy"] == "proposed") & (np.isclose(scen_df["l_s"], l)) & (np.isclose(scen_df["l_c"], l)) & (np.isclose(scen_df["tau"], tau))]
                    if not prop_rows.empty:
                        r_p = prop_rows.iloc[0]
                        out.append(f"Proposed RMSD & {r_p['l_s']:.2f} & {r_p['l_c']:.2f} & {r_p['tau']:.1f} & {r_p['dropped_pct']:.2f}\\% & {r_p['avg_delay']:.1f} & {r_p['throughput']:.0f} & {r_p['status']} \\\\\n")
                    else:
                        out.append(f"Proposed RMSD & {l:.2f} & {l:.2f} & {tau:.1f} & N/A & N/A & N/A & N/A \\\\\n")
                    
                    out.append("\\hline\n")
                    
            out.append("\\end{tabular}\n\\end{table*}\n")
            
    return "".join(out)

def analyze_pareto_fronts(df):
    if df is None or df.empty:
        return ""
        
    out = []
    out.append("# Pareto Frontier & Parameter Recommendations\n\n")
    
    for scen in ["A", "X"]:
        out.append(f"## Scenario {scen}\n\n")
        scen_df = df[df["scenario"] == scen]
        
        proposed = scen_df[scen_df["strategy"] == "proposed"]
        if proposed.empty:
            continue
            
        costs = proposed[["avg_delay", "dropped_pct"]].to_numpy()
        eff = is_pareto_efficient(costs)
        pareto_df = proposed[eff].sort_values(by="avg_delay")
        
        out.append("### Pareto-Optimal Configurations for Proposed RMSD:\n\n")
        out.append("| Delta | Window (ms) | l_s | l_c | tau | Avg Delay (ms) | Dropped (%) | Throughput (sig/s) |\n")
        out.append("| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n")
        for _, r in pareto_df.iterrows():
            out.append(f"| {r['delta']} | {r['window']} | {r['l_s']} | {r['l_c']} | {r['tau']} | {r['avg_delay']:.1f} | {r['dropped_pct']:.2f}% | {r['throughput']:.0f} |\n")
        out.append("\n")
        
    return "".join(out)

def main():
    df = load_data()
    if df is None or df.empty:
        print("No data found to process.")
        return
        
    print(f"Loaded {len(df)} configurations.")
    
    # Generate plots
    generate_plots(df)
    print("Generated plots successfully.")
    
    # Generate LaTeX
    latex_str = generate_latex_tables(df)
    with open(os.path.join(BASE, "exhaustive_tables.tex"), "w") as f:
        f.write(latex_str)
    print("Generated LaTeX tables.")
    
    # Generate Pareto report
    pareto_str = analyze_pareto_fronts(df)
    with open(os.path.join(BASE, "parameter_sweep_report.md"), "w") as f:
        f.write(pareto_str)
    print("Generated Pareto frontier report.")

if __name__ == "__main__":
    main()
