import json

with open("paper_accurate_results.json", "r") as f:
    data = json.load(f)

print("### Full 144-Run Table (100,000 Events Sample)")
print("| Scenario | Strategy | Win | Delta | DD | L/Ls | Tau | Drop % | Delay (ms) | Tput (sig/s) | Drifts |")
print("| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |")
for r in data:
    strat = r['strategy']
    print(f"| {r['scenario']} | {strat} | {r['window_size']} | {r['delta']} | {r['delta_delta']} | {r['l']} | {r['tau']} | {r['dropped_pct']:.2f} | {r['avg_delay']:.2f} | {r['throughput']:.2f} | {r['drift_count']} |")
