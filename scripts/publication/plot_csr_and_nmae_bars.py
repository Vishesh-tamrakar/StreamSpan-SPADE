#!/usr/bin/env python3
"""
Regenerate publication bar charts for:
1. Mean Downstream Temporal Query NMAE (%) across all 6 datasets + Mean
2. Complete Span Ratio (CSR %) across all 6 datasets + Mean (Exact, unrounded values to 2 decimal places)

Comparing SPADE and ADWIN Adaptive based on the verified 14th Oct 2026 runs.
"""

from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

# Styling configuration
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['mathtext.fontset'] = 'cm'

# Output paths
ROOT = Path(__file__).resolve().parent.parent.parent
CSV_PATH = ROOT / "results/analysis/downstream_span_evaluation/canonical_six_dataset_campaign/service_degradation_evaluation/tables/SERVICE_DEGRADATION_QUERY_METRICS.csv"

OUT_DIRS = [
    ROOT / "figures"
]

for d in OUT_DIRS:
    d.mkdir(parents=True, exist_ok=True)

# Load data
df = pd.read_csv(CSV_PATH)

dataset_keys = ['v1_t1000_A', 'v1_t1000_X', 'v2_t1000_A', 'v2_t1000_X', 'v3_t1000_A', 'v3_t1000_X']
dataset_labels = ['v1-A', 'v1-X', 'v2-A', 'v2-X', 'v3-A', 'v3-X', 'Mean']

spade_nmae = []
spade_csr = []
adwin_nmae = []
adwin_csr = []

df_spade = df[df['Algorithm_ID'] == 'RMSD_ADWIN']
df_adwin = df[df['Algorithm_ID'] == 'ADWIN']

for k in dataset_keys:
    r_row = df_spade[df_spade['Dataset'] == k].iloc[0]
    a_row = df_adwin[df_adwin['Dataset'] == k].iloc[0]
    
    r_m_nmae = (r_row['Count_NMAE_pct'] + r_row['Concurrency_NMAE_pct'] + r_row['Duration_NMAE_pct']) / 3.0
    a_m_nmae = (a_row['Count_NMAE_pct'] + a_row['Concurrency_NMAE_pct'] + a_row['Duration_NMAE_pct']) / 3.0
    
    spade_nmae.append(r_m_nmae)
    spade_csr.append(r_row['CSR_pct'])
    adwin_nmae.append(a_m_nmae)
    adwin_csr.append(a_row['CSR_pct'])

# Append Means
spade_nmae.append(np.mean(spade_nmae))
spade_csr.append(np.mean(spade_csr))
adwin_nmae.append(np.mean(adwin_nmae))
adwin_csr.append(np.mean(adwin_csr))

print("=== NMAE (%) ===")
print("SPADE:         ", [f"{v:.2f}" for v in spade_nmae])
print("ADWIN Adaptive:", [f"{v:.2f}" for v in adwin_nmae])

print("\n=== Exact CSR (%) ===")
print("SPADE:         ", [f"{v:.2f}" for v in spade_csr])
print("ADWIN Adaptive:", [f"{v:.2f}" for v in adwin_csr])

# Plotting parameters: SPADE is Deep Blue with '//' hatch, ADWIN Adaptive is solid Charcoal Gray
color_spade = '#006EB8'
color_adwin = '#585858'
hatch_spade = '//'
bar_width = 0.32
x = np.arange(len(dataset_labels))

# ==============================================================================
# FIGURE 1: Mean query NMAE (%)
# ==============================================================================
fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.86, bottom=0.14)

bars_spade = ax.bar(x - bar_width/2, spade_nmae, width=bar_width, 
                    color=color_spade, hatch=hatch_spade, edgecolor='black', linewidth=1.2, label='SPADE')
bars_adwin = ax.bar(x + bar_width/2, adwin_nmae, width=bar_width, 
                    color=color_adwin, edgecolor='black', linewidth=1.2, label='ADWIN Adaptive')

for bar in bars_spade:
    h = bar.get_height()
    ax.annotate(f"{h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(-1, 4), textcoords="offset points",
                ha='center', va='bottom', fontsize=13.5, fontfamily='Times New Roman', fontweight='bold')

for bar in bars_adwin:
    h = bar.get_height()
    ax.annotate(f"{h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(1, 4), textcoords="offset points",
                ha='center', va='bottom', fontsize=13.5, fontfamily='Times New Roman', fontweight='bold')

ax.set_ylabel("Mean query NMAE (%)", fontsize=18, fontweight='bold', fontfamily='Times New Roman', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(dataset_labels, fontsize=15, fontfamily='Times New Roman')
ax.set_ylim(0, 15.5)
ax.set_yticks(np.arange(0, 16, 2))
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='-', color='#EFEFEF', linewidth=0.9, alpha=1.0)
ax.set_axisbelow(True)

ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.17),
          ncol=2, frameon=False, fontsize=15.5, handletextpad=0.6, columnspacing=2.5)

ARTIFACT_DIR = Path("/Users/vishesh/.gemini/antigravity-ide/brain/c28af88a-915e-475b-b151-be9b760dfeca")

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "mean_query_nmae_comparison.png", dpi=300)
    fig.savefig(d / "mean_query_nmae_comparison.pdf")
    if d == OUT_DIRS[-1]:
        fig.savefig(d / "new_mean_query_nmae.png", dpi=100)

plt.close(fig)

# ==============================================================================
# FIGURE 2: Exact CSR (%) (Unrounded, 2 Decimal Places)
# ==============================================================================
fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.86, bottom=0.14)

bars_spade = ax.bar(x - bar_width/2, spade_csr, width=bar_width, 
                    color=color_spade, hatch=hatch_spade, edgecolor='black', linewidth=1.2, label='SPADE')
bars_adwin = ax.bar(x + bar_width/2, adwin_csr, width=bar_width, 
                    color=color_adwin, edgecolor='black', linewidth=1.2, label='ADWIN Adaptive')

for bar in bars_spade:
    h = bar.get_height()
    ax.annotate(f"{h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(-3, 4), textcoords="offset points",
                ha='center', va='bottom', fontsize=12.5, fontfamily='Times New Roman', fontweight='bold')

for bar in bars_adwin:
    h = bar.get_height()
    ax.annotate(f"{h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(3, 4), textcoords="offset points",
                ha='center', va='bottom', fontsize=12.5, fontfamily='Times New Roman', fontweight='bold')

ax.set_ylabel("CSR (%)", fontsize=18, fontweight='bold', fontfamily='Times New Roman', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(dataset_labels, fontsize=15, fontfamily='Times New Roman')
ax.set_ylim(0, 112)
ax.set_yticks(np.arange(0, 101, 20))
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='-', color='#EFEFEF', linewidth=0.9, alpha=1.0)
ax.set_axisbelow(True)

ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.17),
          ncol=2, frameon=False, fontsize=15.5, handletextpad=0.6, columnspacing=2.5)

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "csr_comparison.png", dpi=300)
    fig.savefig(d / "csr_comparison.pdf")
    if d == OUT_DIRS[-1]:
        fig.savefig(d / "new_csr.png", dpi=100)

plt.close(fig)

print("Generated NMAE and exact CSR plots successfully in PNG and PDF.")
