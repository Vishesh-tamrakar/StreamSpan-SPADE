import os
import csv

def analyze():
    csv_path = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"
    if not os.path.exists(csv_path):
        print(f"Metrics CSV not found at {csv_path}")
        return

    runs = {}

    with open(csv_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            run_id = row.get("run_id")
            strategy = row.get("strategy")
            scenario = row.get("scenario_id")
            
            # Skip rows without valid run_id or strategy, or header duplicates
            if not run_id or not strategy or not scenario or run_id == "run_id" or strategy == "strategy":
                continue

            # Check if this is a window-fire row or a regular status row
            is_window = strategy.endswith("-window")
            base_strategy = strategy.replace("-window", "")

            # Group by run_id
            if run_id not in runs:
                runs[run_id] = {
                    "strategy": base_strategy,
                    "scenario": scenario,
                    "max_elapsed_ms": 0,
                    "max_events": 0,
                    "max_dropped": 0,
                    "max_drifts": 0,
                    "window_delays": [],
                    "throughput_samples": [],
                    "state_sizes": [],
                    "rhos": [],
                    "rmsds": [],
                    "m_Rs": [],
                    "normalized_delays": [],
                    "adwin_widths": [],
                    "adwin_buckets": [],
                    "emitted_wm_count": 0,
                    "last_wm": None
                }

            if is_window:
                delay = float(row.get("avg_window_delay", 0))
                runs[run_id]["window_delays"].append(delay)
            else:
                try:
                    elapsed = int(row.get("elapsed_ms", 0))
                    events = int(row.get("total_processed_events", 0))
                    dropped = int(row.get("dropped_events", 0))
                    drifts = int(row.get("drift_count", 0))
                    tput = float(row.get("throughput", 0))
                    state_size = int(row.get("state_size", 0))
                    rho = float(row.get("rho", 0))
                    rmsd = float(row.get("current_rmsd", 0))
                    m_R = float(row.get("scale_m_r", 0))
                    norm_delay = float(row.get("normalized_delay", 0))
                    adwin_w = int(row.get("adwin_width", 0))
                    adwin_b = int(row.get("adwin_buckets", 0))
                    wm = int(row.get("emitted_watermark", -9223372036854775808))

                    runs[run_id]["max_elapsed_ms"] = max(runs[run_id]["max_elapsed_ms"], elapsed)
                    runs[run_id]["max_events"] = max(runs[run_id]["max_events"], events)
                    runs[run_id]["max_dropped"] = max(runs[run_id]["max_dropped"], dropped)
                    runs[run_id]["max_drifts"] = max(runs[run_id]["max_drifts"], drifts)
                    if tput > 0:
                        runs[run_id]["throughput_samples"].append(tput)
                    runs[run_id]["state_sizes"].append(state_size)
                    runs[run_id]["rhos"].append(rho)
                    runs[run_id]["rmsds"].append(rmsd)
                    runs[run_id]["m_Rs"].append(m_R)
                    runs[run_id]["normalized_delays"].append(norm_delay)
                    runs[run_id]["adwin_widths"].append(adwin_w)
                    runs[run_id]["adwin_buckets"].append(adwin_b)
                    if wm != -9223372036854775808:
                        if runs[run_id]["last_wm"] is None or wm > runs[run_id]["last_wm"]:
                            runs[run_id]["last_wm"] = wm
                            runs[run_id]["emitted_wm_count"] += 1
                except ValueError as e:
                    # Ignore rows with bad formatting or intermediate headers
                    continue

    # Filter only target table3 runs
    table3_runs = {k: v for k, v in runs.items() if k.startswith("table3-")}

    print("================================================================================")
    print(" FLINK COMPARATIVE EVALUATION RESULTS (SANITY MATRIX)")
    print("================================================================================")
    print(f"{'Run ID':<35} | {'Strat':<10} | {'Scen':<5} | {'Events':<6} | {'Dropped':<7} | {'AvgDelay':<10} | {'Tput':<10} | {'Drifts':<6}")
    print("-" * 105)

    for run_id, data in sorted(table3_runs.items()):
        delays = data["window_delays"]
        avg_delay = sum(delays) / len(delays) if delays else 0.0
        
        tputs = data["throughput_samples"]
        avg_tput = sum(tputs) / len(tputs) if tputs else 0.0
        
        pct_dropped = (data["max_dropped"] / (data["max_events"] / 2.0)) * 100.0 if data["max_events"] > 0 else 0.0

        print(f"{run_id:<35} | {data['strategy'][:10]:<10} | {data['scenario']:<5} | {data['max_events']:<6} | {pct_dropped:6.2f}% | {avg_delay:8.2f}ms | {avg_tput:8.2f}/s | {data['max_drifts']:<6}")

    print("\nDetailed Scientific Statistics:")
    print("=" * 80)
    for run_id, data in sorted(table3_runs.items()):
        delays = data["window_delays"]
        avg_delay = sum(delays) / len(delays) if delays else 0.0
        tputs = data["throughput_samples"]
        avg_tput = sum(tputs) / len(tputs) if tputs else 0.0
        pct_dropped = (data["max_dropped"] / (data["max_events"] / 2.0)) * 100.0 if data["max_events"] > 0 else 0.0

        print(f"\nRUN: {run_id}")
        print(f"  - Strategy: {data['strategy']}")
        print(f"  - Scenario: {data['scenario']}")
        print(f"  - Total processed signals: {data['max_events']} (START/END signals)")
        print(f"  - Dropped completed events: {data['max_dropped']} ({pct_dropped:.2f}%)")
        print(f"  - Average window delay: {avg_delay:.2f} ms")
        print(f"  - Number of window fires: {len(delays)}")
        print(f"  - Throughput (avg): {avg_tput:.2f} signals/sec")
        print(f"  - Drift detections: {data['max_drifts']}")
        print(f"  - Emitted watermark updates: {data['emitted_wm_count']}")
        
        if data['strategy'] == "ProposedRmsdAdwin2WatermarkGenerator":
            rmsds = [x for x in data["rmsds"] if x > 0]
            avg_rmsd = sum(rmsds) / len(rmsds) if rmsds else 0.0
            m_Rs = [x for x in data["m_Rs"] if x > 0]
            avg_m_R = sum(m_Rs) / len(m_Rs) if m_Rs else 0.0
            print(f"  - Average RMSD value: {avg_rmsd:.4f}")
            print(f"  - Average Scale m_R: {avg_m_R:.4f}")
        
        adwin_w = [x for x in data["adwin_widths"] if x > 0]
        avg_adwin_w = sum(adwin_w) / len(adwin_w) if adwin_w else 0.0
        print(f"  - Average ADWIN2 window width: {avg_adwin_w:.1f}")

if __name__ == "__main__":
    analyze()
