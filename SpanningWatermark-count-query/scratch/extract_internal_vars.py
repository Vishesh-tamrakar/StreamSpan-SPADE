import csv

def extract():
    csv_path = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"
    
    runs = [
        "table3-adwin-A-1000-1p0-1p0",
        "table3-proposed-A-1000-1p0-1p0",
        "table3-adwin-X-1000-1p0-1p0",
        "table3-proposed-X-1000-1p0-1p0"
    ]
    
    for r in runs:
        print(f"\n==========================================")
        print(f" Sample States for Run: {r}")
        print(f"==========================================")
        
        samples = []
        with open(csv_path, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row.get("run_id") == r and not row.get("strategy", "").endswith("-window"):
                    samples.append(row)
                    
        if not samples:
            print("No samples found.")
            continue
            
        # Print a few samples from the middle/end of the run
        step = max(1, len(samples) // 5)
        indices = [min(len(samples)-1, i * step) for i in range(5)]
        
        # Columns to display:
        # total_processed_events, emitted_watermark, ideal_watermark, watermark_lag, rho, current_rmsd, scale_m_r, normalized_delay, adwin_width, drift_count
        print(f"{'Events':<6} | {'Emitted WM':<13} | {'Ideal WM':<13} | {'Lag':<5} | {'rho':<5} | {'RMSD':<7} | {'m_R':<7} | {'norm_d':<6} | {'ad_w':<5} | {'drifts':<6}")
        print("-" * 90)
        for idx in indices:
            row = samples[idx]
            print(f"{row.get('total_processed_events'):<6} | "
                  f"{row.get('emitted_watermark')[:13]:<13} | "
                  f"{row.get('ideal_watermark')[:13]:<13} | "
                  f"{row.get('watermark_lag'):<5} | "
                  f"{row.get('rho')[:5]:<5} | "
                  f"{row.get('current_rmsd')[:7]:<7} | "
                  f"{row.get('scale_m_r')[:7]:<7} | "
                  f"{row.get('normalized_delay')[:6]:<6} | "
                  f"{row.get('adwin_width'):<5} | "
                  f"{row.get('drift_count'):<6}")

if __name__ == "__main__":
    extract()
