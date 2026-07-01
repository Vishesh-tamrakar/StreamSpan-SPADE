import json

def generate():
    try:
        with open("universal_stress_matrix.json", "r") as f:
            results = json.load(f)
    except FileNotFoundError:
        print("Result JSON not found yet.")
        return

    throughputs = sorted(list(set(r["target_tps"] for r in results)))
    scenarios = ["A", "B", "C", "D", "E", "F"]
    rams = ["8g", "16g", "32g", "64g"]
    cores = [1, 2, 4, 8, 12]
    strategies = ["NAIVE_STD", "NAIVE_FLINK", "PROPOSED_STD", "PROPOSED_JAVA_PARALLEL", "PROPOSED_FLINK"]
    window_sizes = sorted(list(set(r.get("window_size", 1000) for r in results)))

    latex_output = ""

    # 1. Paper-Aligned Summary Table (Mirroring Table 3 of 2019 Paper)
    latex_output += "\\section{Paper-Aligned Comparison: Detailed Metrics}\n"
    latex_output += "\\begin{table}[htbp]\n\\centering\n"
    latex_output += "\\caption{Metrics Comparison across Data Profiles and Window Sizes (Proposed Flink)}\n"
    latex_output += "\\begin{tabular}{l l l r r r r}\n\\toprule\n"
    latex_output += "\\textbf{Profile} & $\\Delta\\delta$ & $l$ & \\textbf{Win. Size} & \\textbf{Dropped \\%} & \\textbf{Avg. Delay} \\\\\n\\midrule\n"
    
    # Define profiles to show in the "Table 3" style
    profiles = [
        ("DEBS 2012", "1.0", "0.05", [100, 1000]),
        ("DEBS 2015", "1.0", "0.05", [100, 1000]),
        ("Scenario A (Stable)", "0.1", "0.05", [100, 1000]),
        ("Scenario B (Spike)", "0.1", "0.05", [100, 1000]),
        ("Scenario F (Covariance)", "0.1", "0.05", [100, 1000])
    ]

    for ds, dd, l_val, w_sizes in profiles:
        for ws in w_sizes:
            # For synthetic scenarios, we use a reference run (12 cores, 64g, 1M load)
            match = next((r for r in results if r["scenario"].startswith(ds.split(" ")[0]) and 
                         r.get("window_size", 1000) == ws and 
                         r["strategy"] == "PROPOSED_FLINK" and
                         (r["cores"] == 12 or r["scenario"].startswith("DEBS"))), None)
            if match:
                latex_output += f"{ds} & {dd} & {l_val} & {ws}ms & {match['drop_pct']:.2f}\\% & {match['avg_delay']:.1f} ms \\\\\n"
        latex_output += "\\hline\n"
    
    latex_output += "\\bottomrule\n\\end{tabular}\n\\end{table}\n\\FloatBarrier\n\n"

    # 2. Exhaustive Stress Matrices (grouped by Window Size)
    for ws in window_sizes:
        latex_output += f"\\section{{Exhaustive Stress Matrix: Window Size {ws}ms}}\n"
        for tps in throughputs:
            latex_output += f"\\subsection{{Load: {tps:,} sig/s Target Throughput}}\n"
            latex_output += "\\begin{table*}[htbp]\n\\centering\n"
            latex_output += f"\\caption{{Performance at {tps:,} sig/s Load, {ws}ms Window}}\n"
            latex_output += "\\resizebox{\\textwidth}{!}{\n"
            latex_output += "\\begin{tabular}{l l l | r r r r r r}\n\\toprule\n"
            latex_output += "\\textbf{Core} & \\textbf{RAM} & \\textbf{Pipeline} & \\textbf{Scen A} & \\textbf{Scen B} & \\textbf{Scen C} & \\textbf{Scen D} & \\textbf{Scen E} & \\textbf{Scen F} \\\\\n\\midrule\n"

            for c in cores:
                for r in rams:
                    for s_name in strategies:
                        row = f"{c} & {r} & {s_name.replace('_', '-')}"
                        for sc in scenarios:
                            match = next((r_item for r_item in results if 
                                         r_item.get("window_size", 1000) == ws and
                                         r_item["target_tps"] == tps and 
                                         r_item["cores"] == c and 
                                         r_item["ram"] == r and 
                                         r_item["strategy"] == s_name and 
                                         r_item["scenario"] == sc), None)
                            if match:
                                row += f" & {int(match['actual_tp']/1000)}k | {match['drop_pct']:.1f}\\%"
                            else:
                                row += " & N/A"
                        latex_output += row + " \\\\\n"
                    latex_output += "\\hline\n"
            
            latex_output += "\\bottomrule\n\\end{tabular}}\n\\end{table*}\n\\FloatBarrier\n\n"

    with open("exhaustive_tables.tex", "w") as f:
        f.write(latex_output)
    print("Generated exhaustive_tables.tex")

if __name__ == "__main__":
    generate()
