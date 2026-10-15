#!/usr/bin/env python3
"""
Comparison script between baseline parameter sweep and new experiment with:
- isLate = (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark)
- Paper Algorithm 2 ratcheting of mR on any gate failure (!gatesPass)
"""

import sys
import pandas as pd
import numpy as np
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

BASELINE_CSV = ROOT / "results-final" / "01_PARAMETER_SWEEP_RESULTS.csv"
NEW_CSV = ROOT / "results/parameter_sweep_t1000" / "experiment_paper_algorithm_p16.csv"

def compare(baseline_path=BASELINE_CSV, new_path=NEW_CSV):
    if not Path(new_path).exists():
        print(f"File {new_path} does not exist yet.")
        return
        
    df_base = pd.read_csv(baseline_path)
    df_new = pd.read_csv(new_path)
    
    # Ensure numeric types
    for col in ["AWML_s", "Drop_pct", "K"]:
        df_base[col] = pd.to_numeric(df_base[col], errors="coerce")
        df_new[col] = pd.to_numeric(df_new[col], errors="coerce")
        
    key_cols = ["dataset", "algorithm", "description"]
    merged = pd.merge(df_base, df_new, on=key_cols, suffixes=("_base", "_new"))
    
    print("=" * 80)
    print(f"PARAMETER SWEEP COMPARISON ({len(merged)} matched configs out of {len(df_new)} completed)")
    print("=" * 80)
    
    merged["AWML_diff"] = merged["AWML_s_new"] - merged["AWML_s_base"]
    merged["AWML_pct_diff"] = (merged["AWML_diff"] / merged["AWML_s_base"]) * 100.0
    merged["Drop_diff"] = merged["Drop_pct_new"] - merged["Drop_pct_base"]
    merged["K_diff"] = merged["K_new"] - merged["K_base"]
    
    # Overall summary by Algorithm
    for algo in merged["algorithm"].unique():
        sub = merged[merged["algorithm"] == algo]
        print(f"\n>>> ALGORITHM: {algo} ({len(sub)} configs) <<<")
        
        awml_better = (sub["AWML_diff"] < -1e-4).sum()
        awml_worse = (sub["AWML_diff"] > 1e-4).sum()
        awml_same = len(sub) - awml_better - awml_worse
        
        drop_better = (sub["Drop_diff"] < -1e-5).sum()
        drop_worse = (sub["Drop_diff"] > 1e-5).sum()
        drop_same = len(sub) - drop_better - drop_worse
        
        k_higher = (sub["K_diff"] > 0).sum()
        k_lower = (sub["K_diff"] < 0).sum()
        k_same = len(sub) - k_higher - k_lower
        
        print(f"  AWML (Latency):  {awml_better} improved (lower), {awml_worse} degraded (higher), {awml_same} identical")
        print(f"  Drop% (Loss):     {drop_better} improved (lower), {drop_worse} degraded (higher), {drop_same} identical")
        print(f"  K (Emissions):    {k_higher} increased, {k_lower} decreased, {k_same} identical")
        
        print("\n  Per-Dataset Summary:")
        print(f"  {'Dataset':<14} | {'Base AWML(s)':<12} {'New AWML(s)':<12} {'AWML Δ':<10} | {'Base Drop%':<11} {'New Drop%':<11} {'Drop Δ':<10} | {'Base K':<7} {'New K':<7}")
        print("  " + "-" * 95)
        for ds in sorted(sub["dataset"].unique()):
            ds_sub = sub[sub["dataset"] == ds]
            b_awml = ds_sub["AWML_s_base"].mean()
            n_awml = ds_sub["AWML_s_new"].mean()
            awml_d = n_awml - b_awml
            
            b_drop = ds_sub["Drop_pct_base"].mean()
            n_drop = ds_sub["Drop_pct_new"].mean()
            drop_d = n_drop - b_drop
            
            b_k = ds_sub["K_base"].mean()
            n_k = ds_sub["K_new"].mean()
            
            print(f"  {ds:<14} | {b_awml:<12.2f} {n_awml:<12.2f} {awml_d:<+10.2f} | {b_drop:<11.4f} {n_drop:<11.4f} {drop_d:<+10.4f} | {b_k:<7.1f} {n_k:<7.1f}")

    print("\n" + "=" * 80)
    print("DETAILED HEAD-TO-HEAD CONFIG COMPARISON FOR RMSD:")
    print("=" * 80)
    rmsd_sub = merged[merged["algorithm"] == "Canonical RMSD"]
    for ds in sorted(rmsd_sub["dataset"].unique()):
        print(f"\n--- Dataset: {ds} ---")
        ds_sub = rmsd_sub[rmsd_sub["dataset"] == ds]
        print(f"  {'Description':<18} | {'Base AWML':<10} {'New AWML':<10} {'AWML Δ':<9} | {'Base Drop%':<11} {'New Drop%':<11} {'Drop Δ':<9} | {'Base K':<7} {'New K':<7}")
        print("  " + "-" * 90)
        for _, row in ds_sub.iterrows():
            print(f"  {row['description']:<18} | {row['AWML_s_base']:<10.2f} {row['AWML_s_new']:<10.2f} {row['AWML_diff']:<+9.2f} | {row['Drop_pct_base']:<11.4f} {row['Drop_pct_new']:<11.4f} {row['Drop_diff']:<+9.4f} | {int(row['K_base']):<7} {int(row['K_new']):<7}")

if __name__ == "__main__":
    b_path = sys.argv[1] if len(sys.argv) > 1 else BASELINE_CSV
    n_path = sys.argv[2] if len(sys.argv) > 2 else NEW_CSV
    compare(b_path, n_path)
