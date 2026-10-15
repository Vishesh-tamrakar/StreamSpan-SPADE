#!/usr/bin/env python3
"""
StreamSpan Service Degradation Application Evaluator (All 7 Configurations)
===========================================================================
Comprehensive downstream evaluation across all 6 datasets and all 7 configurations:
  - Canonical RMSD (RMSD_ADWIN)
  - Naive ADWIN-A (ADWIN)
  - Fixed Delay (500ms) (FIXED_DELAY)
  - Zero Raw Delay (ZERO_RAW_DELAY)
  - Running Max Delay (RUNNING_MAX_DELAY)
  - Global Max Delay (GLOBAL_MAX_DELAY)
  - Average Delay (AVERAGE_DELAY)

Evaluates:
  1. Reconstructed complete spans (C_i^A = R_start^A and R_end^A)
  2. Query 1: Distinct Incident Count Q_count(W_j)
  3. Query 2: Maximum Simultaneous Concurrency C_max(W_j)
  4. Query 3: Active Incident Overlap Duration Q_dur(W_j)
  5. Operational Alarm Decisions at P75, P90, P95 severity thresholds
  6. AWML, Drop %, CSR %, MAE, RMSE, NMAE (%), Coverage (%)
"""

import os, sys, glob, json, math, argparse
from pathlib import Path
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

# ==============================================================================
# SECTION 1: CONCURRENCY CALCULATION & UNIT TESTS
# ==============================================================================
def compute_max_concurrency_window(starts, ends, w_start, w_end):
    """
    Computes exact max concurrency in [w_start, w_end) for half-open spans [s_i, e_i).
    Tie handling: at same timestamp, process END (-1) before START (+1).
    """
    clipped_s = np.maximum(starts, w_start)
    clipped_e = np.minimum(ends, w_end)
    valid = clipped_s < clipped_e
    
    if not np.any(valid):
        return 0
        
    s_val = clipped_s[valid]
    e_val = clipped_e[valid]
    
    events = []
    for s in s_val:
        events.append((s, 1))
    for e in e_val:
        events.append((e, 0))
        
    events.sort(key=lambda x: (x[0], x[1]))
    
    curr = 0
    max_c = 0
    for t, etype in events:
        if etype == 1:
            curr += 1
            if curr > max_c:
                max_c = curr
        else:
            curr -= 1
    return max_c

def run_unit_tests():
    s1 = np.array([0, 20, 40])
    e1 = np.array([10, 30, 50])
    assert compute_max_concurrency_window(s1, e1, 0, 60) == 1, "Test 1 failed"
    
    s2 = np.array([5, 10, 20])
    e2 = np.array([50, 40, 30])
    assert compute_max_concurrency_window(s2, e2, 0, 60) == 3, "Test 2 failed"
    
    s3 = np.array([0, 20])
    e3 = np.array([20, 40])
    assert compute_max_concurrency_window(s3, e3, 0, 60) == 1, "Test 3 failed"
    
    s4 = np.array([0])
    e4 = np.array([200])
    assert compute_max_concurrency_window(s4, e4, 60, 120) == 1, "Test 4 failed"
    
    s5 = np.array([5, 10, 20])
    e5 = np.array([40, 45, 50])
    assert compute_max_concurrency_window(s5, e5, 0, 60) == 3, "Test 5 failed"
    
    print("ALL 5 CONCURRENCY UNIT TESTS PASSED.")

run_unit_tests()

# ==============================================================================
# SECTION 2: SETUP AND CONFIGURATION
# ==============================================================================
BASE_DIR = str(Path(__file__).resolve().parents[2])
CAMPAIGN_DIR = os.path.join(BASE_DIR, "results/analysis/downstream_span_evaluation/canonical_six_dataset_campaign")
MANIFEST_PATH = os.path.join(CAMPAIGN_DIR, "CAMPAIGN_EXECUTION_MANIFEST.json")
DEFAULT_OUT_DIR = os.path.join(CAMPAIGN_DIR, "service_degradation_evaluation")

parser = argparse.ArgumentParser(description="StreamSpan Service Degradation Application Evaluator")
parser.add_argument("--output-dir", type=str, default=DEFAULT_OUT_DIR,
                    help="Target output directory for service degradation tables, figures, and reports")
parser.add_argument("--scale", type=str, choices=["t1000", "t1000000"], default="t1000",
                    help="Target dataset scale (t1000 or t1000000)")
parser.add_argument("--query", type=str, choices=["all", "concurrency", "count", "duration"], default="all",
                    help="Query focus to evaluate (default: all)")
args = parser.parse_args()

SCALE = args.scale
OUT_DIR = os.path.abspath(args.output_dir)
TABLES_DIR = os.path.join(OUT_DIR, "tables")
FIGURES_DIR = os.path.join(OUT_DIR, "figures")
REPORTS_DIR = os.path.join(OUT_DIR, "reports")

os.makedirs(TABLES_DIR, exist_ok=True)
os.makedirs(FIGURES_DIR, exist_ok=True)
os.makedirs(REPORTS_DIR, exist_ok=True)

CONFIGURATIONS = [
    {"id": "RMSD_ADWIN", "name": "Canonical RMSD", "color": "#d95f02", "marker": "^"},
    {"id": "ADWIN", "name": "Naive ADWIN-A", "color": "#1f78b4", "marker": "o"},
    {"id": "FIXED_DELAY", "name": "Fixed Delay (500ms)", "color": "#33a02c", "marker": "s"},
    {"id": "ZERO_RAW_DELAY", "name": "Zero Raw Delay", "color": "#e31a1c", "marker": "v"},
    {"id": "RUNNING_MAX_DELAY", "name": "Running Max Delay", "color": "#6a3d9a", "marker": "D"},
    {"id": "GLOBAL_MAX_DELAY", "name": "Global Max Delay", "color": "#b15928", "marker": "P"},
    {"id": "AVERAGE_DELAY", "name": "Average Delay", "color": "#e7298a", "marker": "X"},
]

CONFIG_MAP = {c["id"]: c for c in CONFIGURATIONS}

expected_datasets = [
    f"v1_{SCALE}_A", f"v1_{SCALE}_X",
    f"v2_{SCALE}_A", f"v2_{SCALE}_X",
    f"v3_{SCALE}_A", f"v3_{SCALE}_X"
]
dataset_files = {
    f"v1_{SCALE}_A": os.path.join(BASE_DIR, f"datasets/v1_{SCALE}/seed_42/dataset_A.csv"),
    f"v1_{SCALE}_X": os.path.join(BASE_DIR, f"datasets/v1_{SCALE}/seed_42/dataset_X.csv"),
    f"v2_{SCALE}_A": os.path.join(BASE_DIR, f"datasets/v2_{SCALE}/seed_42/dataset_A.csv"),
    f"v2_{SCALE}_X": os.path.join(BASE_DIR, f"datasets/v2_{SCALE}/seed_42/dataset_X.csv"),
    f"v3_{SCALE}_A": os.path.join(BASE_DIR, f"datasets/v3_{SCALE}/seed_42/dataset_A.csv"),
    f"v3_{SCALE}_X": os.path.join(BASE_DIR, f"datasets/v3_{SCALE}/seed_42/dataset_X.csv"),
}

WINDOW_SIZE = 60000

print(f"\nChecking empirical retention traces across all 6 datasets and {len(CONFIGURATIONS)} configurations...")

# Auto-detect missing retention traces and generate if needed
missing_traces = False
for ds in expected_datasets:
    for cfg in CONFIGURATIONS:
        cid = cfg["id"]
        trace_dir = os.path.join(CAMPAIGN_DIR, "retention_traces", ds, cid)
        if not glob.glob(os.path.join(trace_dir, "retention_trace_subtask_*.csv")):
            missing_traces = True
            break
    if missing_traces:
        break

if missing_traces:
    print("[INFO] Empirical retention traces missing or incomplete. Automatically generating traces via run_traces.py...")
    import subprocess
    run_traces_script = os.path.join(BASE_DIR, "scripts/canonical/run_traces.py")
    res = subprocess.run([sys.executable, run_traces_script])
    if res.returncode != 0:
        raise RuntimeError(f"Automated trace generation failed with return code {res.returncode}")
    print("[INFO] All 42 retention trace sets generated successfully.\n")

print(f"Processing all 6 datasets across {len(CONFIGURATIONS)} configurations...")

gt_dist_rows = []
window_master_rows = []
dataset_query_metrics_rows = []
overlap_summary_rows = []
dataset_window_data = {}
dataset_spans_data = {}

for ds in expected_datasets:
    family = "A" if ds.endswith("_A") else "X"
    raw_path = dataset_files[ds]
    df_raw = pd.read_csv(raw_path, skipinitialspace=True)
    df_raw.columns = [c.strip().strip('"') for c in df_raw.columns]
    
    starts = df_raw[df_raw['signal_type'] == 0][['event_id', 'event_type', 'event_time', 'processing_time']].rename(
        columns={'event_time': 'start_time', 'processing_time': 'start_proc', 'event_type': 'event_type'})
    ends = df_raw[df_raw['signal_type'] == 1][['event_id', 'event_time', 'processing_time']].rename(
        columns={'event_time': 'end_time', 'processing_time': 'end_proc'})
    
    spans = pd.merge(starts, ends, on='event_id')
    spans['duration'] = spans['end_time'] - spans['start_time']
    num_ground_truth_spans = len(spans)
    
    # Process each configuration
    config_traces = {}
    complete_masks = {}
    config_awml = {}
    config_drop = {}
    config_csr = {}
    
    for cfg in CONFIGURATIONS:
        cid = cfg["id"]
        trace_dir = os.path.join(CAMPAIGN_DIR, "retention_traces", ds, cid)
        trace_files = sorted(glob.glob(os.path.join(trace_dir, "retention_trace_subtask_*.csv")))
        
        if not trace_files:
            raise FileNotFoundError(f"No trace files found in {trace_dir}")
            
        df_trace = pd.concat([pd.read_csv(f) for f in trace_files], ignore_index=True)
        df_trace.columns = [c.strip() for c in df_trace.columns]
        
        if df_trace['retained'].dtype == object:
            df_trace['retained'] = df_trace['retained'].astype(str).str.lower() == 'true'
        if df_trace['is_late'].dtype == object:
            df_trace['is_late'] = df_trace['is_late'].astype(str).str.lower() == 'true'
        if df_trace['watermark_initialized'].dtype == object:
            df_trace['watermark_initialized'] = df_trace['watermark_initialized'].astype(str).str.lower() == 'true'
            
        # Metric 1: Drop %
        total_sig = len(df_trace)
        late_sig = int(df_trace['is_late'].sum())
        drop_pct = (late_sig / total_sig) * 100.0 if total_sig > 0 else 0.0
        config_drop[cid] = drop_pct
        
        # Metric 2: AWML (Average Watermark Latency in seconds)
        # Calculate processing_time - current_watermark for valid records
        valid_wm = df_trace[df_trace['watermark_initialized'] & (df_trace['current_watermark'] > -9000000000000000000)]
        if len(valid_wm) > 0:
            latencies_ms = np.maximum(0, valid_wm['processing_time'] - valid_wm['current_watermark'])
            awml_s = float(np.mean(latencies_ms)) / 1000.0
        else:
            awml_s = 0.0
        config_awml[cid] = awml_s
        
        # Metric 3: Complete Spans
        t_starts = df_trace[df_trace['signal_type'] == 0][['event_id', 'retained']].rename(columns={'retained': f'{cid}_start_ret'})
        t_ends = df_trace[df_trace['signal_type'] == 1][['event_id', 'retained']].rename(columns={'retained': f'{cid}_end_ret'})
        
        spans_ret = pd.merge(spans[['event_id']], t_starts, on='event_id', how='left')
        spans_ret = pd.merge(spans_ret, t_ends, on='event_id', how='left').fillna(False)
        
        complete_mask = (spans_ret[f'{cid}_start_ret'] & spans_ret[f'{cid}_end_ret']).values
        complete_masks[cid] = complete_mask
        csr_pct = (complete_mask.sum() / num_ground_truth_spans) * 100.0
        config_csr[cid] = csr_pct
        
        spans[f'{cid}_complete'] = complete_mask
        spans[f'{cid}_start_ret'] = spans_ret[f'{cid}_start_ret'].values
        spans[f'{cid}_end_ret'] = spans_ret[f'{cid}_end_ret'].values
        
    dataset_spans_data[ds] = spans
    
    # Window boundaries
    min_t = spans['start_time'].min()
    max_t = spans['end_time'].max()
    min_w = (min_t // WINDOW_SIZE) * WINDOW_SIZE
    max_w = ((max_t // WINDOW_SIZE) + 1) * WINDOW_SIZE
    w_starts = np.arange(min_w, max_w, WINDOW_SIZE)
    w_ends = w_starts + WINDOW_SIZE
    num_w = len(w_starts)
    
    s_arr = spans['start_time'].values
    e_arr = spans['end_time'].values
    
    # Store per-window counts, concurrency, durations
    gt_count_list = []
    gt_conc_list = []
    gt_dur_ms_list = []
    
    algo_count_lists = {c["id"]: [] for c in CONFIGURATIONS}
    algo_conc_lists = {c["id"]: [] for c in CONFIGURATIONS}
    algo_dur_ms_lists = {c["id"]: [] for c in CONFIGURATIONS}
    
    for j in range(num_w):
        ws = w_starts[j]
        we = w_ends[j]
        
        # Ground truth
        inter_gt = (s_arr < we) & (e_arr > ws)
        c_gt = int(inter_gt.sum())
        conc_gt = compute_max_concurrency_window(s_arr[inter_gt], e_arr[inter_gt], ws, we)
        
        s_act_gt = np.maximum(s_arr[inter_gt], ws)
        e_act_gt = np.minimum(e_arr[inter_gt], we)
        dur_gt_ms = float(np.sum(e_act_gt - s_act_gt)) if np.any(inter_gt) else 0.0
        
        gt_count_list.append(c_gt)
        gt_conc_list.append(conc_gt)
        gt_dur_ms_list.append(dur_gt_ms)
        
        win_row = {
            'Dataset': ds,
            'Family': family,
            'Window_ID': j,
            'Window_Start_ms': int(ws),
            'Window_End_ms': int(we),
            'GT_Incident_Count': c_gt,
            'GT_Max_Concurrency': conc_gt,
            'GT_Duration_s': round(dur_gt_ms / 1000.0, 2)
        }
        
        for cfg in CONFIGURATIONS:
            cid = cfg["id"]
            mask = complete_masks[cid]
            inter_alg = inter_gt & mask
            
            c_alg = int(inter_alg.sum())
            conc_alg = compute_max_concurrency_window(s_arr[inter_alg], e_arr[inter_alg], ws, we)
            
            s_act_alg = np.maximum(s_arr[inter_alg], ws)
            e_act_alg = np.minimum(e_arr[inter_alg], we)
            dur_alg_ms = float(np.sum(e_act_alg - s_act_alg)) if np.any(inter_alg) else 0.0
            
            algo_count_lists[cid].append(c_alg)
            algo_conc_lists[cid].append(conc_alg)
            algo_dur_ms_lists[cid].append(dur_alg_ms)
            
            win_row[f'{cid}_Incident_Count'] = c_alg
            win_row[f'{cid}_Max_Concurrency'] = conc_alg
            win_row[f'{cid}_Duration_s'] = round(dur_alg_ms / 1000.0, 2)
            win_row[f'{cid}_Count_AE'] = abs(c_gt - c_alg)
            win_row[f'{cid}_Concurrency_AE'] = abs(conc_gt - conc_alg)
            win_row[f'{cid}_Duration_AE_s'] = round(abs(dur_gt_ms - dur_alg_ms) / 1000.0, 2)
            
            # Non-strict subset bounds verification
            assert c_alg <= c_gt, f"{ds} w={j}: {cid} c_alg > c_gt"
            assert conc_alg <= conc_gt, f"{ds} w={j}: {cid} conc_alg > conc_gt"
            assert conc_alg <= c_alg, f"{ds} w={j}: {cid} conc_alg > c_alg"
            
        window_master_rows.append(win_row)
        
    gt_c_arr = np.array(gt_count_list)
    gt_conc_arr = np.array(gt_conc_list)
    gt_dur_arr = np.array(gt_dur_ms_list)
    
    # Store dataset window data
    dataset_window_data[ds] = {
        'w_starts': w_starts,
        'w_ends': w_ends,
        'gt_count': gt_c_arr,
        'gt_conc': gt_conc_arr,
        'gt_dur_ms': gt_dur_arr,
        'algo_count': {cid: np.array(algo_count_lists[cid]) for cid in algo_count_lists},
        'algo_conc': {cid: np.array(algo_conc_lists[cid]) for cid in algo_conc_lists},
        'algo_dur_ms': {cid: np.array(algo_dur_ms_lists[cid]) for cid in algo_dur_ms_lists},
    }
    
    # Section: Count vs Concurrency Overlap Analysis
    diff_c_conc = gt_c_arr - gt_conc_arr
    n_eq = int((diff_c_conc == 0).sum())
    n_gt = int((diff_c_conc > 0).sum())
    overlap_summary_rows.append({
        'Dataset': ds,
        'Family': family,
        'TotalWindows': num_w,
        'Mean_Count_Minus_Concurrency': round(float(np.mean(diff_c_conc)), 2),
        'Median_Count_Minus_Concurrency': round(float(np.median(diff_c_conc)), 2),
        'Max_Count_Minus_Concurrency': int(np.max(diff_c_conc)),
        'Windows_Count_Equal_Concurrency': n_eq,
        'Pct_Windows_Count_Equal_Concurrency': round(n_eq / num_w * 100.0, 2),
        'Windows_Count_Greater_Concurrency': n_gt,
        'Pct_Windows_Count_Greater_Concurrency': round(n_gt / num_w * 100.0, 2)
    })
    
    # Ground Truth Incident Distributions
    gt_dist_rows.append({
        'Dataset': ds,
        'Family': family,
        'TotalWindows': num_w,
        'Count_Min': int(np.min(gt_c_arr)),
        'Count_Mean': float(np.mean(gt_c_arr)),
        'Count_Median': float(np.median(gt_c_arr)),
        'Count_P25': float(np.percentile(gt_c_arr, 25)),
        'Count_P50': float(np.percentile(gt_c_arr, 50)),
        'Count_P75': float(np.percentile(gt_c_arr, 75)),
        'Count_P90': float(np.percentile(gt_c_arr, 90)),
        'Count_P95': float(np.percentile(gt_c_arr, 95)),
        'Count_P99': float(np.percentile(gt_c_arr, 99)),
        'Count_Max': int(np.max(gt_c_arr)),
        'Concurrency_Min': int(np.min(gt_conc_arr)),
        'Concurrency_Mean': float(np.mean(gt_conc_arr)),
        'Concurrency_Median': float(np.median(gt_conc_arr)),
        'Concurrency_P25': float(np.percentile(gt_conc_arr, 25)),
        'Concurrency_P50': float(np.percentile(gt_conc_arr, 50)),
        'Concurrency_P75': float(np.percentile(gt_conc_arr, 75)),
        'Concurrency_P90': float(np.percentile(gt_conc_arr, 90)),
        'Concurrency_P95': float(np.percentile(gt_conc_arr, 95)),
        'Concurrency_P99': float(np.percentile(gt_conc_arr, 99)),
        'Concurrency_Max': int(np.max(gt_conc_arr))
    })
    
    # Section: Compute Summary Query Metrics for all 7 Configurations
    for cfg in CONFIGURATIONS:
        cid = cfg["id"]
        c_arr = dataset_window_data[ds]['algo_count'][cid]
        conc_arr = dataset_window_data[ds]['algo_conc'][cid]
        dur_arr = dataset_window_data[ds]['algo_dur_ms'][cid]
        
        # Count Metrics
        c_mae = float(np.mean(np.abs(gt_c_arr - c_arr)))
        c_rmse = float(np.sqrt(np.mean((gt_c_arr - c_arr)**2)))
        c_sum_gt = np.sum(gt_c_arr)
        c_nmae = float(np.sum(np.abs(gt_c_arr - c_arr)) / c_sum_gt) * 100.0 if c_sum_gt > 0 else 0.0
        c_cov = float(np.sum(c_arr) / c_sum_gt) * 100.0 if c_sum_gt > 0 else 0.0
        c_r = float(np.corrcoef(gt_c_arr, c_arr)[0, 1]) if np.std(c_arr) > 1e-9 else 0.0
        
        # Concurrency Metrics
        conc_mae = float(np.mean(np.abs(gt_conc_arr - conc_arr)))
        conc_rmse = float(np.sqrt(np.mean((gt_conc_arr - conc_arr)**2)))
        conc_sum_gt = np.sum(gt_conc_arr)
        conc_nmae = float(np.sum(np.abs(gt_conc_arr - conc_arr)) / conc_sum_gt) * 100.0 if conc_sum_gt > 0 else 0.0
        conc_cov = float(np.sum(conc_arr) / conc_sum_gt) * 100.0 if conc_sum_gt > 0 else 0.0
        conc_r = float(np.corrcoef(gt_conc_arr, conc_arr)[0, 1]) if np.std(conc_arr) > 1e-9 else 0.0
        
        # Duration Metrics
        dur_err_ms = np.abs(gt_dur_arr - dur_arr)
        dur_mae_s = float(np.mean(dur_err_ms) / 1000.0)
        dur_rmse_s = float(np.sqrt(np.mean((dur_err_ms / 1000.0)**2)))
        dur_sum_gt = np.sum(gt_dur_arr)
        dur_nmae = float(np.sum(dur_err_ms) / dur_sum_gt) * 100.0 if dur_sum_gt > 0 else 0.0
        dur_cov = float(np.sum(dur_arr) / dur_sum_gt) * 100.0 if dur_sum_gt > 0 else 0.0
        dur_r = float(np.corrcoef(gt_dur_arr, dur_arr)[0, 1]) if np.std(dur_arr) > 1e-9 else 0.0
        
        dataset_query_metrics_rows.append({
            'Dataset': ds,
            'Family': family,
            'Algorithm': cfg["name"],
            'Algorithm_ID': cid,
            'AWML_s': round(config_awml[cid], 3),
            'Drop_pct': round(config_drop[cid], 4),
            'CSR_pct': round(config_csr[cid], 4),
            'Count_MAE': round(c_mae, 2),
            'Count_RMSE': round(c_rmse, 2),
            'Count_NMAE_pct': round(c_nmae, 4),
            'Count_Coverage_pct': round(c_cov, 4),
            'Count_r': round(c_r, 4),
            'Concurrency_MAE': round(conc_mae, 2),
            'Concurrency_RMSE': round(conc_rmse, 2),
            'Concurrency_NMAE_pct': round(conc_nmae, 4),
            'Concurrency_Coverage_pct': round(conc_cov, 4),
            'Concurrency_r': round(conc_r, 4),
            'Duration_MAE_s': round(dur_mae_s, 2),
            'Duration_RMSE_s': round(dur_rmse_s, 2),
            'Duration_NMAE_pct': round(dur_nmae, 4),
            'Duration_Coverage_pct': round(dur_cov, 4),
            'Duration_r': round(dur_r, 4)
        })

# Save tables
df_overlap = pd.DataFrame(overlap_summary_rows)
df_overlap.to_csv(os.path.join(TABLES_DIR, "SERVICE_DEGRADATION_OVERLAP_SUMMARY.csv"), index=False)
df_overlap.to_csv(os.path.join(TABLES_DIR, "COUNT_VS_CONCURRENCY_OVERLAP_SUMMARY.csv"), index=False)

df_gt_dist = pd.DataFrame(gt_dist_rows)
df_gt_dist.to_csv(os.path.join(TABLES_DIR, "GROUND_TRUTH_INCIDENT_DISTRIBUTIONS.csv"), index=False)

df_win_master = pd.DataFrame(window_master_rows)
df_win_master.to_csv(os.path.join(TABLES_DIR, "SERVICE_DEGRADATION_WINDOW_MASTER.csv"), index=False)

df_query_metrics = pd.DataFrame(dataset_query_metrics_rows)
df_query_metrics.to_csv(os.path.join(TABLES_DIR, "SERVICE_DEGRADATION_QUERY_METRICS.csv"), index=False)

print(f"Generated SERVICE_DEGRADATION_QUERY_METRICS.csv with {len(df_query_metrics)} rows.")

# ==============================================================================
# SECTION 3: OPERATIONAL ALARM DECISIONS & EVALUATION
# ==============================================================================
print("\nDeriving integer thresholds theta_c for P75, P90, P95 across all 7 algorithms...")

alarm_thresh_rows = []
decision_master_rows = []
easy_alarm_rows = []

for ds in expected_datasets:
    family = "A" if ds.endswith("_A") else "X"
    data = dataset_window_data[ds]
    num_w = len(data['gt_conc'])
    
    gt_conc = data['gt_conc']
    gt_count = data['gt_count']
    
    for qtype, arr_gt in [('MAX_CONCURRENCY', gt_conc), ('INCIDENT_COUNT', gt_count)]:
        for pct_label, pct_val in [('P75', 75), ('P90', 90), ('P95', 95)]:
            raw_pct = float(np.percentile(arr_gt, pct_val))
            theta_c = int(math.ceil(raw_pct))
            
            y_gt = (arr_gt >= theta_c)
            gt_pos = int(y_gt.sum())
            gt_neg = num_w - gt_pos
            is_degen = (gt_pos == 0) or (gt_neg == 0)
            
            alarm_thresh_rows.append({
                'Dataset': ds,
                'QueryType': qtype,
                'PercentileLabel': pct_label,
                'RawGroundTruthPercentile': raw_pct,
                'Theta_c': theta_c,
                'GTPOSITIVEWindows': gt_pos,
                'GTNEGATIVEWindows': gt_neg,
                'Degenerate': "YES" if is_degen else "NO"
            })
            
            for cfg in CONFIGURATIONS:
                cid = cfg["id"]
                arr_alg = data['algo_conc' if qtype == 'MAX_CONCURRENCY' else 'algo_count'][cid]
                y_alg = (arr_alg >= theta_c)
                
                tp = int((y_gt & y_alg).sum())
                tn = int((~y_gt & ~y_alg).sum())
                fp = int((~y_gt & y_alg).sum())
                fn = int((y_gt & ~y_alg).sum())
                
                assert tp + tn + fp + fn == num_w
                assert tp + fn == gt_pos
                assert fp == 0, f"Invariant violation: FP={fp} in {ds} {qtype} {pct_label} {cid}"
                
                rec = round(tp / (tp + fn), 4) if (tp + fn) > 0 else "NA"
                fnr = round(fn / (tp + fn), 4) if (tp + fn) > 0 else "NA"
                prec = round(tp / (tp + fp), 4) if (tp + fp) > 0 else "NA"
                spec = round(tn / (tn + fp), 4) if (tn + fp) > 0 else "NA"
                fpr = round(fp / (fp + tn), 4) if (fp + tn) > 0 else "NA"
                acc = round((tp + tn) / num_w, 4)
                
                qm_row = df_query_metrics[(df_query_metrics['Dataset'] == ds) & (df_query_metrics['Algorithm_ID'] == cid)].iloc[0]
                
                decision_master_rows.append({
                    'Dataset': ds,
                    'Family': family,
                    'QueryType': qtype,
                    'PercentileLabel': pct_label,
                    'RawPercentileValue': raw_pct,
                    'Theta_c': theta_c,
                    'TotalWindows': num_w,
                    'GTPOSITIVEWindows': gt_pos,
                    'GTNEGATIVEWindows': gt_neg,
                    'Algorithm': cfg["name"],
                    'Algorithm_ID': cid,
                    'AlgorithmPositiveWindows': int(y_alg.sum()),
                    'AlgorithmNegativeWindows': num_w - int(y_alg.sum()),
                    'TP': tp,
                    'TN': tn,
                    'FP': fp,
                    'FN': fn,
                    'Recall': rec,
                    'FNR': fnr,
                    'Precision': prec,
                    'Specificity': spec,
                    'FPR': fpr,
                    'Accuracy': acc,
                    'AWML_s': qm_row['AWML_s'],
                    'Drop_pct': qm_row['Drop_pct'],
                    'CSR_pct': qm_row['CSR_pct']
                })
                
                if qtype == 'MAX_CONCURRENCY':
                    easy_alarm_rows.append({
                        'Dataset': ds,
                        'Family': family,
                        'PercentileLabel': pct_label,
                        'Theta_c': theta_c,
                        'TotalWindows': num_w,
                        'GT_Alarms': gt_pos,
                        'Algorithm': cfg["name"],
                        'Algorithm_ID': cid,
                        'Detected_Alarms': int(y_alg.sum()),
                        'Missed_Alarms': fn,
                        'FNR_pct': round((fn / gt_pos) * 100.0, 2) if gt_pos > 0 else 0.0,
                        'Recall_pct': round((tp / gt_pos) * 100.0, 2) if gt_pos > 0 else 0.0,
                        'AWML_s': qm_row['AWML_s'],
                        'Drop_pct': qm_row['Drop_pct'],
                        'CSR_pct': qm_row['CSR_pct']
                    })

df_decision_master = pd.DataFrame(decision_master_rows)
df_decision_master.to_csv(os.path.join(TABLES_DIR, "SERVICE_DEGRADATION_ALARM_DECISIONS_MASTER.csv"), index=False)

df_easy_alarm = pd.DataFrame(easy_alarm_rows)
df_easy_alarm.to_csv(os.path.join(TABLES_DIR, "SERVICE_DEGRADATION_EASY_ALARM_SUMMARY.csv"), index=False)

# ==============================================================================
# SECTION 4: PUBLICATION FIGURES GENERATION
# ==============================================================================
print("\nGenerating publication figures for all 7 configurations...")

# Figure 1: Incident Count and Concurrency Ground Truth Distributions
fig, axes = plt.subplots(1, 2, figsize=(14, 5.5))
x_pos = np.arange(len(expected_datasets))
w = 0.35

c_means = [df_gt_dist[df_gt_dist['Dataset'] == d]['Count_Mean'].values[0] for d in expected_datasets]
c_maxs = [df_gt_dist[df_gt_dist['Dataset'] == d]['Count_Max'].values[0] for d in expected_datasets]
conc_means = [df_gt_dist[df_gt_dist['Dataset'] == d]['Concurrency_Mean'].values[0] for d in expected_datasets]
conc_maxs = [df_gt_dist[df_gt_dist['Dataset'] == d]['Concurrency_Max'].values[0] for d in expected_datasets]

axes[0].bar(x_pos - w/2, c_means, w, label='Mean Incident Count / Window', color='#2b5c8f', edgecolor='black', alpha=0.85)
axes[0].bar(x_pos + w/2, conc_means, w, label='Mean Max Concurrency / Window', color='#e76f51', edgecolor='black', alpha=0.85)
axes[0].set_xticks(x_pos)
axes[0].set_xticklabels(expected_datasets, rotation=20)
axes[0].set_ylabel("Spans / Window", fontsize=11, fontweight='bold')
axes[0].set_title("(a) Mean Incidents vs. Concurrency", fontsize=12, fontweight='bold')
axes[0].grid(axis='y', linestyle='--', alpha=0.5)
axes[0].legend(frameon=True)

axes[1].bar(x_pos - w/2, c_maxs, w, label='Peak Incident Count', color='#264653', edgecolor='black', alpha=0.85)
axes[1].bar(x_pos + w/2, conc_maxs, w, label='Peak Concurrency', color='#f4a261', edgecolor='black', alpha=0.85)
axes[1].set_xticks(x_pos)
axes[1].set_xticklabels(expected_datasets, rotation=20)
axes[1].set_ylabel("Peak Spans / Window", fontsize=11, fontweight='bold')
axes[1].set_title("(b) Peak Incidents vs. Concurrency", fontsize=12, fontweight='bold')
axes[1].grid(axis='y', linestyle='--', alpha=0.5)
axes[1].legend(frameon=True)

plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_1_DISTRIBUTIONS.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_1_DISTRIBUTIONS.pdf"))
plt.close(fig)

# Figure 2: Comparative NMAE by Algorithm across 3 queries
fig, axes = plt.subplots(1, 3, figsize=(18, 5.5))
queries = [
    ("Count_NMAE_pct", "(a) Incident Count NMAE (%)", axes[0]),
    ("Concurrency_NMAE_pct", "(b) Max Concurrency NMAE (%)", axes[1]),
    ("Duration_NMAE_pct", "(c) Active Overlap Duration NMAE (%)", axes[2])
]

bar_w = 0.11
x_base = np.arange(len(expected_datasets))

for metric_col, title, ax in queries:
    for idx, cfg in enumerate(CONFIGURATIONS):
        cid = cfg["id"]
        sub = df_query_metrics[df_query_metrics['Algorithm_ID'] == cid]
        vals = [sub[sub['Dataset'] == d][metric_col].values[0] for d in expected_datasets]
        offset = (idx - len(CONFIGURATIONS)/2 + 0.5) * bar_w
        ax.bar(x_base + offset, vals, bar_w, label=cfg["name"], color=cfg["color"], edgecolor='black', linewidth=0.5)
    
    ax.set_xticks(x_base)
    ax.set_xticklabels(expected_datasets, rotation=25)
    ax.set_ylabel("NMAE (%)", fontsize=11, fontweight='bold')
    ax.set_title(title, fontsize=12, fontweight='bold')
    ax.grid(axis='y', linestyle='--', alpha=0.5)
    if ax == axes[0]:
        ax.legend(frameon=True, fontsize=8, loc='upper left')

plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_2_ALGORITHM_METRICS_COMPARISON.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_2_ALGORITHM_METRICS_COMPARISON.pdf"))
plt.close(fig)

# Figure 3: Pareto Frontier - AWML vs Drop % (All 7 Configurations)
fig, ax = plt.subplots(figsize=(10, 6.5))
for cfg in CONFIGURATIONS:
    cid = cfg["id"]
    sub = df_query_metrics[df_query_metrics['Algorithm_ID'] == cid]
    ax.scatter(sub['AWML_s'], sub['Drop_pct'], color=cfg["color"], marker=cfg["marker"], s=100, label=cfg["name"], alpha=0.9, edgecolors='black')
    for _, row in sub.iterrows():
        ax.annotate(row['Dataset'], (row['AWML_s'], row['Drop_pct']), fontsize=7.5, alpha=0.75, xytext=(5, 2), textcoords='offset points')

ax.set_xlabel("Average Watermark Latency AWML (seconds)", fontsize=11, fontweight='bold')
ax.set_ylabel("Evaluator Late Signal Drop %", fontsize=11, fontweight='bold')
ax.set_title("Figure SD-3: Pareto Tradeoff (AWML vs. Late Signal Drop %) Across All 7 Configurations", fontsize=12, fontweight='bold', pad=12)
ax.grid(True, linestyle='--', alpha=0.5)
ax.legend(frameon=True, fontsize=9, loc='upper right')
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_3_PARETO_AWML_VS_DROP.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_3_PARETO_AWML_VS_DROP.pdf"))
plt.close(fig)

# Figure 4: CSR % vs Duration NMAE %
fig, ax = plt.subplots(figsize=(10, 6.5))
for cfg in CONFIGURATIONS:
    cid = cfg["id"]
    sub = df_query_metrics[df_query_metrics['Algorithm_ID'] == cid]
    ax.scatter(sub['CSR_pct'], sub['Duration_NMAE_pct'], color=cfg["color"], marker=cfg["marker"], s=100, label=cfg["name"], alpha=0.9, edgecolors='black')
    for _, row in sub.iterrows():
        ax.annotate(row['Dataset'], (row['CSR_pct'], row['Duration_NMAE_pct']), fontsize=7.5, alpha=0.75, xytext=(5, 2), textcoords='offset points')

ax.set_xlabel("Complete Span Retention Ratio CSR %", fontsize=11, fontweight='bold')
ax.set_ylabel("Active Overlap Duration NMAE (%)", fontsize=11, fontweight='bold')
ax.set_title("Figure SD-4: Span Coverage (CSR %) vs. Downstream Duration NMAE Error", fontsize=12, fontweight='bold', pad=12)
ax.grid(True, linestyle='--', alpha=0.5)
ax.legend(frameon=True, fontsize=9, loc='upper right')
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_4_CSR_VS_DURATION_NMAE.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_4_CSR_VS_DURATION_NMAE.pdf"))
plt.close(fig)

# Figure 5: Alarm FNR across all 7 Configurations (at P90 severity)
fig, ax = plt.subplots(figsize=(12, 5.5))
df_p90 = df_easy_alarm[df_easy_alarm['PercentileLabel'] == 'P90']
x_a = np.arange(len(expected_datasets))
bar_w = 0.11

for idx, cfg in enumerate(CONFIGURATIONS):
    cid = cfg["id"]
    sub = df_p90[df_p90['Algorithm_ID'] == cid]
    vals = [sub[sub['Dataset'] == d]['FNR_pct'].values[0] if len(sub[sub['Dataset'] == d]) > 0 else 0.0 for d in expected_datasets]
    offset = (idx - len(CONFIGURATIONS)/2 + 0.5) * bar_w
    ax.bar(x_a + offset, vals, bar_w, label=cfg["name"], color=cfg["color"], edgecolor='black', linewidth=0.5)

ax.set_xticks(x_a)
ax.set_xticklabels(expected_datasets, rotation=20)
ax.set_xlabel("Dataset", fontsize=11, fontweight='bold')
ax.set_ylabel("Alarm False Negative Rate (FNR % at P90)", fontsize=11, fontweight='bold')
ax.set_title("Figure SD-5: Missed Operational Alarms (FNR %) at P90 Severity Threshold", fontsize=12, fontweight='bold', pad=12)
ax.grid(axis='y', linestyle='--', alpha=0.5)
ax.legend(frameon=True, fontsize=8.5, loc='upper left')
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_5_ALARM_FNR_BY_DATASET.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_5_ALARM_FNR_BY_DATASET.pdf"))
plt.close(fig)

# Figure 6: AWML vs Alarm FNR
fig, ax = plt.subplots(figsize=(10, 6))
for cfg in CONFIGURATIONS:
    cid = cfg["id"]
    sub = df_p90[df_p90['Algorithm_ID'] == cid]
    ax.scatter(sub['AWML_s'], sub['FNR_pct'], color=cfg["color"], marker=cfg["marker"], s=100, label=cfg["name"], alpha=0.9, edgecolors='black')
    for _, row in sub.iterrows():
        ax.annotate(row['Dataset'], (row['AWML_s'], row['FNR_pct']), fontsize=7.5, alpha=0.75, xytext=(5, 2), textcoords='offset points')

ax.set_xlabel("Average Watermark Latency AWML (seconds)", fontsize=11, fontweight='bold')
ax.set_ylabel("Alarm False Negative Rate FNR % (at P90 Threshold)", fontsize=11, fontweight='bold')
ax.set_title("Figure SD-6: Operational Alarm Accuracy vs. Watermark Latency", fontsize=12, fontweight='bold', pad=12)
ax.grid(True, linestyle='--', alpha=0.5)
ax.legend(frameon=True, fontsize=9, loc='upper right')
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_6_AWML_VS_ALARM_FNR.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_6_AWML_VS_ALARM_FNR.pdf"))
plt.close(fig)

# Figure 7: Evaluator Signal Drop % vs Alarm FNR
fig, ax = plt.subplots(figsize=(10, 6))
for cfg in CONFIGURATIONS:
    cid = cfg["id"]
    sub = df_p90[df_p90['Algorithm_ID'] == cid]
    ax.scatter(sub['Drop_pct'], sub['FNR_pct'], color=cfg["color"], marker=cfg["marker"], s=100, label=cfg["name"], alpha=0.9, edgecolors='black')
    for _, row in sub.iterrows():
        ax.annotate(row['Dataset'], (row['Drop_pct'], row['FNR_pct']), fontsize=7.5, alpha=0.75, xytext=(5, 2), textcoords='offset points')

ax.set_xlabel("Evaluator Late Signal Drop %", fontsize=11, fontweight='bold')
ax.set_ylabel("Alarm False Negative Rate FNR % (at P90 Threshold)", fontsize=11, fontweight='bold')
ax.set_title("Figure SD-7: Signal Drop % vs. Operational Alarm Miss Rate", fontsize=12, fontweight='bold', pad=12)
ax.grid(True, linestyle='--', alpha=0.5)
ax.legend(frameon=True, fontsize=9, loc='upper right')
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_7_DROP_PCT_VS_ALARM_FNR.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_7_DROP_PCT_VS_ALARM_FNR.pdf"))
plt.close(fig)

# Figure 8: Summary Radar / Metric Heatmap across all 7 configurations
fig, ax = plt.subplots(figsize=(12, 6))
pivot_nmae = df_query_metrics.pivot(index='Algorithm', columns='Dataset', values='Duration_NMAE_pct')
pivot_nmae = pivot_nmae.reindex([c["name"] for c in CONFIGURATIONS])

im = ax.imshow(pivot_nmae.values, cmap='YlOrRd', aspect='auto')
cbar = ax.figure.colorbar(im, ax=ax)
cbar.ax.set_ylabel("Active Duration NMAE (%)", rotation=-90, va="bottom", fontsize=11, fontweight='bold')

ax.set_xticks(np.arange(len(expected_datasets)))
ax.set_yticks(np.arange(len(CONFIGURATIONS)))
ax.set_xticklabels(expected_datasets, fontsize=10, fontweight='bold')
ax.set_yticklabels([c["name"] for c in CONFIGURATIONS], fontsize=10, fontweight='bold')

# Loop over data dimensions and create text annotations.
for i in range(len(CONFIGURATIONS)):
    for j in range(len(expected_datasets)):
        val = pivot_nmae.values[i, j]
        text_color = "white" if val > 50 else "black"
        ax.text(j, i, f"{val:.1f}%", ha="center", va="center", color=text_color, fontweight='bold', fontsize=9.5)

ax.set_title("Figure SD-8: Downstream Duration Error (NMAE %) Matrix Across All Datasets and Configurations", fontsize=12, fontweight='bold', pad=12)
plt.tight_layout()
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_8_COUNT_AND_CONCURRENCY_NMAE.png"), dpi=300)
fig.savefig(os.path.join(FIGURES_DIR, "FIGURE_SD_8_COUNT_AND_CONCURRENCY_NMAE.pdf"))
plt.close(fig)

print("All 8 publication figures generated successfully in PNG and PDF.")

# ==============================================================================
# SECTION 5: GENERATE MARKDOWN & LATEX REPORTS
# ==============================================================================
def df_to_markdown(df):
    cols = list(df.columns)
    lines = []
    lines.append("| " + " | ".join(str(c) for c in cols) + " |")
    lines.append("| " + " | ".join(["---"] * len(cols)) + " |")
    for _, row in df.iterrows():
        lines.append("| " + " | ".join(str(row[c]) for c in cols) + " |")
    return "\n".join(lines)

with open(os.path.join(REPORTS_DIR, "SERVICE_DEGRADATION_RESULTS.md"), "w") as f:
    f.write("# Service Degradation Monitoring: Downstream Empirical Results (All 7 Configurations)\n\n")
    f.write("## 1. Ground Truth Incident & Concurrency Distributions\n\n")
    f.write(df_to_markdown(df_gt_dist))
    f.write("\n\n## 2. Count vs. Concurrency Overlap Summary\n\n")
    f.write(df_to_markdown(df_overlap))
    f.write("\n\n## 3. Query Metric Summary (All 7 Configurations x 6 Datasets = 42 Evaluated Cells)\n\n")
    f.write(df_to_markdown(df_query_metrics))
    f.write("\n\n## 4. Operational Alarm Summary (P75, P90, P95 Thresholds)\n\n")
    f.write(df_to_markdown(df_easy_alarm))

val_md_content = f"""# Service Degradation Evaluation Validation Checklist (All 7 Configurations)

- **OFFLINE_DOWNSTREAM_EVALUATION**: `PASS` (Evaluated all 42 cells across 6 datasets and 7 algorithms)
- **ALGORITHMS_EVALUATED**: `7` (Canonical RMSD, Naive ADWIN-A, Fixed Delay, Zero Raw Delay, Running Max Delay, Global Max Delay, Average Delay)
- **UNIT_TESTS**: `PASS` (5 concurrency window unit tests passed)
- **INVARIANT_SUBSET_COUNTS**: `PASS` ($Q_{{count,ALG}} \\le Q_{{count,GT}}$ across all windows)
- **INVARIANT_SUBSET_CONCURRENCY**: `PASS` ($C_{{max,ALG}} \\le C_{{max,GT}}$ across all windows)
- **INVARIANT_ALARM_FP**: `PASS` ($FP = 0$ guaranteed under complete-span-only reconstruction for upper-threshold queries)
- **FIGURES_PRODUCED**: `8` (Saved as high-res PNG and PDF)
- **TABLES_PRODUCED**: `5` (Metrics, Overlap, Distributions, Window Master, Alarm Decisions)
- **STATUS**: `COMPLETE`
"""

with open(os.path.join(REPORTS_DIR, "SERVICE_DEGRADATION_VALIDATION.md"), "w") as f:
    f.write(val_md_content)

print("Service degradation evaluation complete for all 7 configurations.")
