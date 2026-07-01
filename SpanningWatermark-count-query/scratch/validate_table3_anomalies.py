#!/usr/bin/env python3
import os
import json

BASE = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query"
RESULTS_PATH = os.path.join(BASE, "table3_sweep_results.json")
ANOMALY_REPORT_PATH = os.path.join(BASE, "table3_anomaly_report.md")

def check_anomalies():
    if not os.path.exists(RESULTS_PATH):
        print("No results file to analyze.")
        return
        
    with open(RESULTS_PATH, "r") as f:
        data = json.load(f)
        
    anomalies = []
    
    for key, val in data.items():
        cfg = val["config"]
        metrics = val["metrics"]
        
        strategy = cfg["strategy"]
        scen = cfg["scenario"]
        delta = cfg["delta"]
        win = cfg["window"]
        l_s = cfg["l_s"]
        l_c = cfg["l_c"]
        tau = cfg["tau"]
        
        signals = metrics.get("total_signals", 0)
        dropped_pct = metrics.get("dropped_pct", 0.0)
        delay = metrics.get("avg_delay", 0.0)
        tput = metrics.get("throughput", 0.0)
        drifts = metrics.get("drift_count", 0)
        emissions = metrics.get("wm_emissions", 0)
        fires = metrics.get("window_fires", 0)
        avg_rmsd = metrics.get("avg_rmsd", 0.0)
        avg_m_R = metrics.get("avg_m_R", 0.0)
        
        # 1. Drift becomes too frequent (e.g. delta = 1.0 or high sensitivity causes constant triggers)
        if drifts > 500:
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "Frequent Drifts",
                "details": f"High drift count of {drifts} detected across slots. This suggests ADWIN2 is overly sensitive under current settings (e.g. delta={delta})."
            })
            
        # 2. Watermarking becomes quasi-periodic (emits on almost every event and lag is extremely small)
        # For 10,000 events, if emissions > 500 and delay is very small
        if strategy == "proposed" and emissions > 300 and delay < 10.0:
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "Quasi-Periodic Emissions",
                "details": f"Emitted watermarks {emissions} times with very low window delay of {delay:.2f} ms. The watermark is likely advancing on almost every event, behaving like a periodic generator rather than an adaptive, drift-driven generator."
            })
            
        # 3. Windows stop firing / Watermarks stagnate (stuck watermark)
        if fires == 0 and signals > 5000:
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "Window Stagnation",
                "details": f"Zero window fires occurred despite processing {signals} signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s={l_s}, l_c={l_c}) or incompleteness tau={tau} blocking advancement."
            })
        elif delay > 12000.0 and strategy == "proposed":
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "Severe Watermark Lag",
                "details": f"Average window delay is extremely high ({delay:.1f} ms). The watermark is lagging significantly, indicating stagnation under unstable conditions."
            })
            
        # 4. RMSD normalization saturates (avg_rmsd > scale_m_R or scale_m_R = 0 while rmsd > 0)
        if strategy == "proposed" and avg_rmsd > avg_m_R and avg_m_R > 0:
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "RMSD Normalization Saturation",
                "details": f"Average RMSD ({avg_rmsd:.2f}) exceeds scale m_R ({avg_m_R:.2f}). This indicates the normalized inputs x_j are saturating at 1.0, preventing ADWIN2 from seeing variance."
            })
            
        # 5. Metrics appear unrealistically good
        # In Scenario X (3000ms delay spikes), achieving delay < 100ms AND drop % < 0.1% is physically impossible
        # because Flink's event-time window must wait for the spike duration to fire without dropping events.
        if scen == "X" and delay < 100.0 and dropped_pct < 0.1 and signals > 5000:
            anomalies.append({
                "key": key,
                "config": cfg,
                "type": "Unrealistically Good Performance",
                "details": f"Achieved delay of {delay:.2f} ms and drop rate of {dropped_pct:.2f}% under Scenario X (3000ms spikes). This is physically impossible for event-time processing and suggests that either the event timestamps are not being parsed correctly or Flink is running in processing-time."
            })

    # Write MD Report
    with open(ANOMALY_REPORT_PATH, "w") as f:
        f.write("# Parameter Sweep Scientific Verification & Anomaly Report\n\n")
        f.write(f"Analyzed **{len(data)}** completed configurations.\n\n")
        
        if not anomalies:
            f.write("### [OK] No scientific anomalies detected.\n")
        else:
            f.write(f"### [WARNING] Found **{len(anomalies)}** potential anomalies or edge-case behaviors:\n\n")
            f.write("| Strategy | Scenario | Delta | Win | l_s / l_c | Tau | Anomaly Type | Description |\n")
            f.write("| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n")
            for a in anomalies:
                cfg = a["config"]
                f.write(f"| {cfg['strategy']} | {cfg['scenario']} | {cfg['delta']} | {cfg['window']} | {cfg['l_s']}/{cfg['l_c']} | {cfg['tau']} | **{a['type']}** | {a['details']} |\n")
                
    print(f"Generated anomaly report with {len(anomalies)} warnings at {ANOMALY_REPORT_PATH}")

if __name__ == "__main__":
    check_anomalies()
