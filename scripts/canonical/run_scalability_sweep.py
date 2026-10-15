#!/usr/bin/env python3
"""
StreamSpan Parallelism Scalability Runner (P = 1, 4, 8, 12, 16)
Evaluates SPADE vs ADWIN Adaptive across all 6 canonical t1000 datasets
under varying parallelism levels with verified optimal parameters.
Produces SCALABILITY_RESULTS_15OCT.csv, SCALABILITY_RESULTS.csv, and publication plots.
"""

import os
import sys
import shutil
import subprocess
from pathlib import Path
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "results/scalability_p"
PLOTS_DIR = OUT_DIR / "plots"
FIGURES_DIR = ROOT / "figures"
CSV_PATH = OUT_DIR / "SCALABILITY_RESULTS_15OCT.csv"
LEGACY_CSV_PATH = OUT_DIR / "SCALABILITY_RESULTS.csv"

OUT_DIR.mkdir(parents=True, exist_ok=True)
PLOTS_DIR.mkdir(parents=True, exist_ok=True)
FIGURES_DIR.mkdir(parents=True, exist_ok=True)

PARALLELISMS = [1, 4, 8, 12, 16]
STRATEGIES = ["SPADE", "ADWIN"]
SCENARIOS = ["v1", "v2", "v3"]
DISTRIBUTIONS = ["A", "X"]

def run_scalability_matrix(resume=True):
    total_configs = len(PARALLELISMS) * len(SCENARIOS) * len(DISTRIBUTIONS) * len(STRATEGIES)
    current = 0
    print("=" * 80)
    print(f"STARTING SCALABILITY SWEEP (15 OCT 2026): {total_configs} RUNS TOTAL")
    print(f"Parallelisms: {PARALLELISMS}")
    print(f"Strategies:   {STRATEGIES}")
    print(f"Output CSV:   {CSV_PATH}")
    print("=" * 80)

    completed_keys = set()
    if resume and CSV_PATH.is_file():
        try:
            df_existing = pd.read_csv(CSV_PATH)
            for _, r in df_existing.iterrows():
                if str(r.get("status", "")).startswith("VALID"):
                    completed_keys.add((str(r["dataset"]), str(r["strategy"]), int(r["parallelism"])))
            print(f"Found {len(completed_keys)} previously completed valid runs in CSV.")
        except Exception as e:
            print(f"[WARN] Could not parse existing CSV: {e}")

    for p in PARALLELISMS:
        for sc in SCENARIOS:
            for dist in DISTRIBUTIONS:
                for strat in STRATEGIES:
                    current += 1
                    ds_id = f"{sc}_t1000_{dist}"
                    if (ds_id, strat, p) in completed_keys:
                        print(f"\n>>> [{current}/{total_configs}] Skipping already valid: {strat} on {ds_id} (P={p})")
                        continue

                    print(f"\n>>> [{current}/{total_configs}] Running {strat} on {ds_id} (Parallelism={p})...")
                    cmd = [
                        sys.executable,
                        str(ROOT / "scripts/canonical/run_research_experiment.py"),
                        "--execute",
                        "--scale", "t1000",
                        "--parallelism", str(p),
                        "--strategy", strat,
                        "--scenario", sc,
                        "--distribution", dist,
                        "--output-csv", str(CSV_PATH)
                    ]
                    rc = subprocess.run(cmd, cwd=str(ROOT))
                    if rc.returncode != 0:
                        print(f"[WARN] Run {strat} on {ds_id} (p={p}) returned non-zero exit code: {rc.returncode}")

    # Copy to legacy path for compatibility
    if CSV_PATH.is_file():
        shutil.copy(CSV_PATH, LEGACY_CSV_PATH)

    print("\n" + "=" * 80)
    print("SCALABILITY RUNS COMPLETE! GENERATING PLOTS...")
    print("=" * 80)

def generate_plots():
    if not CSV_PATH.is_file():
        print(f"[ERROR] {CSV_PATH} not found!")
        return

    df = pd.read_csv(CSV_PATH)
    # Deduplicate keeping last
    df = df.drop_duplicates(subset=["dataset", "strategy", "parallelism"], keep="last")
    
    # Filter valid runs
    df = df[df["status"].astype(str).str.startswith("VALID")].copy()

    # Clean strategy labels
    label_map = {
        "SPADE": "SPADE",
        "RMSD_ADWIN": "SPADE",
        "ADWIN": "ADWIN Adaptive"
    }
    df["Algorithm"] = df["strategy"].map(label_map).fillna(df["strategy"])
    df["AWML_s"] = df["AWML_ms"] / 1000.0
    df["Drop_pct"] = df["Late_pct"]
    df["Parallelism"] = df["parallelism"].astype(int)

    # Clean dataset display name: v1_t1000_A -> v1-A
    df["Dataset_Clean"] = df["dataset"].astype(str).str.replace("_t1000_", "-").str.replace("_", "-")

    datasets_clean = ["v1-A", "v1-X", "v2-A", "v2-X", "v3-A", "v3-X"]
    palette = {"SPADE": "#006EB8", "ADWIN Adaptive": "#D9534F"}
    markers = {"SPADE": "o", "ADWIN Adaptive": "s"}

    plt.rcParams["font.family"] = "DejaVu Sans"
    sns.set_theme(style="whitegrid", font_scale=1.1)

    # =========================================================================
    # PLOT 1A: Signal Drop % vs Subtask Parallelism (Mean Across All 6 Datasets)
    # =========================================================================
    fig, ax = plt.subplots(figsize=(7, 5))
    df_mean = df.groupby(["Parallelism", "Algorithm"]).agg({
        "Drop_pct": ["mean", "std"],
        "AWML_s": ["mean", "std"]
    }).reset_index()
    df_mean.columns = ["Parallelism", "Algorithm", "Drop_pct_mean", "Drop_pct_std", "AWML_s_mean", "AWML_s_std"]

    for algo in ["SPADE", "ADWIN Adaptive"]:
        sub = df_mean[df_mean["Algorithm"] == algo].sort_values("Parallelism")
        if not sub.empty:
            ax.plot(
                sub["Parallelism"], sub["Drop_pct_mean"],
                marker=markers[algo], markersize=8, linewidth=2.4,
                color=palette[algo], label=algo
            )
            # Add subtle error fill
            ax.fill_between(
                sub["Parallelism"],
                np.maximum(0, sub["Drop_pct_mean"] - sub["Drop_pct_std"] * 0.5),
                sub["Drop_pct_mean"] + sub["Drop_pct_std"] * 0.5,
                color=palette[algo], alpha=0.12
            )

    ax.set_title("Signal Drop Rate (%) vs. Subtask Parallelism", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Subtask Parallelism (P)", fontsize=11, fontweight="bold")
    ax.set_ylabel("Signal Drop %", fontsize=11, fontweight="bold")
    ax.set_xticks(PARALLELISMS)
    ax.set_ylim(bottom=0)
    ax.legend(frameon=True, fontsize=10, loc="upper right")
    plt.tight_layout()

    p1a_png = PLOTS_DIR / "drop_vs_parallelism_mean.png"
    p1a_pdf = PLOTS_DIR / "drop_vs_parallelism_mean.pdf"
    plt.savefig(p1a_png, dpi=300)
    plt.savefig(p1a_pdf)
    plt.savefig(FIGURES_DIR / "parallelism_drop.png", dpi=300)
    plt.savefig(FIGURES_DIR / "parallelism_drop.pdf")
    plt.close()
    print(f"  ✓ Saved: {p1a_png}")

    # =========================================================================
    # PLOT 1B: Signal Drop % vs Subtask Parallelism (Per Dataset 2x3 Grid)
    # =========================================================================
    fig, axes = plt.subplots(2, 3, figsize=(15, 8.5), sharex=True)
    fig.suptitle("Signal Drop Rate (%) vs. Subtask Parallelism across Canonical Datasets", fontsize=15, fontweight="bold", y=0.98)

    for ax, ds in zip(axes.flatten(), datasets_clean):
        sub_ds = df[df["Dataset_Clean"] == ds]
        for algo in ["SPADE", "ADWIN Adaptive"]:
            algo_sub = sub_ds[sub_ds["Algorithm"] == algo].sort_values("Parallelism")
            if not algo_sub.empty:
                ax.plot(
                    algo_sub["Parallelism"], algo_sub["Drop_pct"],
                    marker=markers[algo], markersize=7, linewidth=2.2,
                    color=palette[algo], label=algo
                )
        ax.set_title(f"Dataset: {ds}", fontweight="bold", fontsize=12)
        ax.set_ylabel("Signal Drop %", fontsize=10)
        ax.set_xlabel("Subtask Parallelism (P)", fontsize=10)
        ax.set_xticks(PARALLELISMS)
        ax.set_ylim(bottom=0)
        if ax != axes.flatten()[0]:
            if ax.get_legend(): ax.get_legend().remove()
        else:
            ax.legend(title="Algorithm", frameon=True, loc="upper left", fontsize=9)

    plt.tight_layout(rect=[0, 0.03, 1, 0.95])
    p1b_png = PLOTS_DIR / "drop_vs_parallelism_per_dataset.png"
    p1b_pdf = PLOTS_DIR / "drop_vs_parallelism_per_dataset.pdf"
    plt.savefig(p1b_png, dpi=300)
    plt.savefig(p1b_pdf)
    plt.savefig(FIGURES_DIR / "scalability_drop_vs_parallelism.png", dpi=300)
    plt.savefig(FIGURES_DIR / "scalability_drop_vs_parallelism.pdf")
    plt.close()
    print(f"  ✓ Saved: {p1b_png}")

    # =========================================================================
    # PLOT 2A: AWM Latency (s) vs Subtask Parallelism (Mean Across All 6 Datasets)
    # =========================================================================
    fig, ax = plt.subplots(figsize=(7, 5))
    for algo in ["SPADE", "ADWIN Adaptive"]:
        sub = df_mean[df_mean["Algorithm"] == algo].sort_values("Parallelism")
        if not sub.empty:
            ax.plot(
                sub["Parallelism"], sub["AWML_s_mean"],
                marker=markers[algo], markersize=8, linewidth=2.4,
                color=palette[algo], label=algo
            )
            ax.fill_between(
                sub["Parallelism"],
                np.maximum(0, sub["AWML_s_mean"] - sub["AWML_s_std"] * 0.5),
                sub["AWML_s_mean"] + sub["AWML_s_std"] * 0.5,
                color=palette[algo], alpha=0.12
            )

    ax.set_title("Average Watermark Latency (AWML) vs. Subtask Parallelism", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Subtask Parallelism (P)", fontsize=11, fontweight="bold")
    ax.set_ylabel("AWML (seconds)", fontsize=11, fontweight="bold")
    ax.set_xticks(PARALLELISMS)
    ax.set_ylim(bottom=0)
    ax.legend(frameon=True, fontsize=10, loc="upper right")
    plt.tight_layout()

    p2a_png = PLOTS_DIR / "awml_vs_parallelism_mean.png"
    p2a_pdf = PLOTS_DIR / "awml_vs_parallelism_mean.pdf"
    plt.savefig(p2a_png, dpi=300)
    plt.savefig(p2a_pdf)
    plt.savefig(FIGURES_DIR / "parallelism_awml.png", dpi=300)
    plt.savefig(FIGURES_DIR / "parallelism_awml.pdf")
    plt.close()
    print(f"  ✓ Saved: {p2a_png}")

    # =========================================================================
    # PLOT 2B: AWM Latency (s) vs Subtask Parallelism (Per Dataset 2x3 Grid)
    # =========================================================================
    fig, axes = plt.subplots(2, 3, figsize=(15, 8.5), sharex=True)
    fig.suptitle("Average Watermark Latency (AWML) vs. Subtask Parallelism across Canonical Datasets", fontsize=15, fontweight="bold", y=0.98)

    for ax, ds in zip(axes.flatten(), datasets_clean):
        sub_ds = df[df["Dataset_Clean"] == ds]
        for algo in ["SPADE", "ADWIN Adaptive"]:
            algo_sub = sub_ds[sub_ds["Algorithm"] == algo].sort_values("Parallelism")
            if not algo_sub.empty:
                ax.plot(
                    algo_sub["Parallelism"], algo_sub["AWML_s"],
                    marker=markers[algo], markersize=7, linewidth=2.2,
                    color=palette[algo], label=algo
                )
        ax.set_title(f"Dataset: {ds}", fontweight="bold", fontsize=12)
        ax.set_ylabel("AWML (seconds)", fontsize=10)
        ax.set_xlabel("Subtask Parallelism (P)", fontsize=10)
        ax.set_xticks(PARALLELISMS)
        ax.set_ylim(bottom=0)
        if ax != axes.flatten()[0]:
            if ax.get_legend(): ax.get_legend().remove()
        else:
            ax.legend(title="Algorithm", frameon=True, loc="upper left", fontsize=9)

    plt.tight_layout(rect=[0, 0.03, 1, 0.95])
    p2b_png = PLOTS_DIR / "awml_vs_parallelism_per_dataset.png"
    p2b_pdf = PLOTS_DIR / "awml_vs_parallelism_per_dataset.pdf"
    plt.savefig(p2b_png, dpi=300)
    plt.savefig(p2b_pdf)
    plt.savefig(FIGURES_DIR / "scalability_awml_vs_parallelism.png", dpi=300)
    plt.savefig(FIGURES_DIR / "scalability_awml_vs_parallelism.pdf")
    plt.close()
    print(f"  ✓ Saved: {p2b_png}")

    # =========================================================================
    # PLOT 3: Consolidated 1x2 Sensitivity Dashboard (Side-by-Side)
    # =========================================================================
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2))
    fig.suptitle("Parallelism Sensitivity Analysis: SPADE vs. ADWIN Adaptive (Benchmark Average)", fontsize=14, fontweight="bold", y=0.98)

    # 1. Drop %
    for algo in ["SPADE", "ADWIN Adaptive"]:
        sub = df_mean[df_mean["Algorithm"] == algo].sort_values("Parallelism")
        if not sub.empty:
            ax1.plot(sub["Parallelism"], sub["Drop_pct_mean"], marker=markers[algo], markersize=8, linewidth=2.4, color=palette[algo], label=algo)
    ax1.set_title("(a) Signal Drop % vs. Parallelism", fontweight="bold", fontsize=12)
    ax1.set_xlabel("Subtask Parallelism (P)", fontsize=11)
    ax1.set_ylabel("Mean Signal Drop %", fontsize=11)
    ax1.set_xticks(PARALLELISMS)
    ax1.set_ylim(bottom=0)
    ax1.grid(True, linestyle="--", alpha=0.6)
    ax1.legend(frameon=True, fontsize=10)

    # 2. AWML (s)
    for algo in ["SPADE", "ADWIN Adaptive"]:
        sub = df_mean[df_mean["Algorithm"] == algo].sort_values("Parallelism")
        if not sub.empty:
            ax2.plot(sub["Parallelism"], sub["AWML_s_mean"], marker=markers[algo], markersize=8, linewidth=2.4, color=palette[algo], label=algo)
    ax2.set_title("(b) Average Watermark Latency (AWML) vs. Parallelism", fontweight="bold", fontsize=12)
    ax2.set_xlabel("Subtask Parallelism (P)", fontsize=11)
    ax2.set_ylabel("Mean AWML (seconds)", fontsize=11)
    ax2.set_xticks(PARALLELISMS)
    ax2.set_ylim(bottom=0)
    ax2.grid(True, linestyle="--", alpha=0.6)
    ax2.legend(frameon=True, fontsize=10)

    plt.tight_layout(rect=[0, 0.03, 1, 0.95])
    p3_png = PLOTS_DIR / "parallelism_sensitivity_dashboard.png"
    p3_pdf = PLOTS_DIR / "parallelism_sensitivity_dashboard.pdf"
    plt.savefig(p3_png, dpi=300)
    plt.savefig(p3_pdf)
    plt.savefig(FIGURES_DIR / "parallelism_sensitivity_dashboard.png", dpi=300)
    plt.savefig(FIGURES_DIR / "parallelism_sensitivity_dashboard.pdf")
    plt.close()
    print(f"  ✓ Saved: {p3_png}")

    print("\n" + "=" * 80)
    print("ALL SCALABILITY PLOTS SUCCESSFULLY GENERATED AND EXPORTED!")
    print("=" * 80)

if __name__ == "__main__":
    resume_flag = "--no-resume" not in sys.argv
    run_scalability_matrix(resume=resume_flag)
    generate_plots()
