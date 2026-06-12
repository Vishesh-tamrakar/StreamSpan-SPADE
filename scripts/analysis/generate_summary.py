import json
import statistics

with open("paper_accurate_results.json", "r") as f:
    data = json.load(f)

summary_stats = []
for scenario in ["A", "X"]:
    for strategy in ["adwin", "proposed"]:
        runs = [r for r in data if r["scenario"] == scenario and r["strategy"] == strategy]
        if not runs:
            continue
            
        drops = [r["dropped_pct"] for r in runs]
        
        # Correctly gather delays only for runs where windows actually fired
        delays = [r["avg_delay"] for r in runs if r["window_fires"] > 0]
        
        min_drop = min(drops)
        avg_drop = statistics.mean(drops)
        
        min_delay = min(delays) if delays else 0.0
        avg_delay = statistics.mean(delays) if delays else 0.0
        
        runs_with_windows = len(delays)
        
        summary_stats.append({
            "Scenario": scenario,
            "Strategy": "RMSD" if strategy == "proposed" else "ADWIN",
            "Min Drop %": f"{min_drop:.2f}",
            "Avg Drop %": f"{avg_drop:.2f}",
            "Min Delay (ms)": f"{min_delay:.1f}",
            "Avg Delay (ms)": f"{avg_delay:.1f}",
            "Runs with Windows": runs_with_windows
        })

print("### Corrected Summary Table")
print("| Scenario | Strategy | Min Drop % | Avg Drop % | Min Delay (ms) | Avg Delay (ms) | Runs w/ Win |")
print("| :--- | :--- | :--- | :--- | :--- | :--- | :--- |")
for s in summary_stats:
    print(f"| {s['Scenario']} | {s['Strategy']} | {s['Min Drop %']} | {s['Avg Drop %']} | {s['Min Delay (ms)']} | {s['Avg Delay (ms)']} | {s['Runs with Windows']} |")
