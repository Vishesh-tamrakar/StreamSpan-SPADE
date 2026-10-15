#!/usr/bin/env python3
"""
Generate publication figures across all 7 watermarking strategies:
1. FIGURE 1: NMAE (%) across Distinct Count, Concurrency, and Duration queries
2. FIGURE 2: Evaluator Signal Drop (%) and Incomplete Spans (100 - CSR %)
3. FIGURE 3: Average Watermark Latency AWML (s, log scale)
4. FIGURE 4: False Negatives and Alarm Recall (%)

Naming conventions updated:
- 'RMSD' -> 'SPADE'
- 'ADWIN' -> 'ADWIN Adaptive'
Using verified numbers from the 14th Oct 2026 canonical runs.
"""

from pathlib import Path
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

# Styling configuration
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['mathtext.fontset'] = 'cm'

# Directories
ROOT = Path(__file__).resolve().parent.parent.parent
OUT_DIRS = [
    ROOT / "figures"
]
for d in OUT_DIRS:
    d.mkdir(parents=True, exist_ok=True)

ARTIFACT_DIR = Path("/Users/vishesh/.gemini/antigravity-ide/brain/c28af88a-915e-475b-b151-be9b760dfeca")

# Common settings
strategies = ['SPADE', 'ADWIN Adaptive', 'RunMax', 'GlobalMax', 'Average', 'Fixed', 'Zero']
x = np.arange(len(strategies))

color_gray = '#4C4C4C'
color_blue = '#0E77BA'
color_cross = '#B0B0B0'
edge_color = 'black'
line_w = 1.0

# ==============================================================================
# FIGURE 1: NMAE (%) across 3 queries
# ==============================================================================
count_nmae = [0.81, 6.20, 7.30, 0.0, 59.64, 70.13, 70.33]
conc_nmae  = [0.80, 6.13, 7.22, 0.0, 59.48, 69.99, 70.19]
dur_nmae   = [0.81, 6.36, 7.60, 0.0, 59.49, 70.04, 70.23]

fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.90, bottom=0.14)

bar_w = 0.22
ax.bar(x - bar_w, count_nmae, width=bar_w, color=color_gray, edgecolor=edge_color, linewidth=line_w, label='Count')
ax.bar(x, conc_nmae, width=bar_w, color=color_blue, edgecolor=edge_color, linewidth=line_w, hatch='//', label='Concurrency')
ax.bar(x + bar_w, dur_nmae, width=bar_w, color=color_cross, edgecolor=edge_color, linewidth=line_w, hatch='xx', label='Duration')

ax.set_ylabel('NMAE (%)', fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(strategies, fontsize=14.5)
ax.set_ylim(0, 75)
ax.set_yticks(np.arange(0, 71, 10))
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='--', color='#D0D0D0', linewidth=0.8, alpha=0.8)
ax.set_axisbelow(True)

ax.legend(loc='upper left', ncol=3, frameon=True, edgecolor='#A0A0A0', facecolor='white', framealpha=1.0, fontsize=15)

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "FIGURE_1_NMAE_ALL_STRATEGIES.png", dpi=300)
    fig.savefig(d / "FIGURE_1_NMAE_ALL_STRATEGIES.pdf")

plt.close(fig)

# ==============================================================================
# FIGURE 2: Percentage (%) - Signal Drop vs Incomplete Spans (100 - CSR)
# ==============================================================================
drop_pct   = [0.43, 3.17, 3.80, 0.0, 31.11, 37.24, 37.36]
incomp_pct = [0.86, 6.34, 7.61, 0.0, 60.11, 71.03, 71.23]

fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.90, bottom=0.14)

bar_w = 0.28
b1 = ax.bar(x - bar_w/2, drop_pct, width=bar_w, color=color_gray, edgecolor=edge_color, linewidth=line_w, label='Signal Drop')
b2 = ax.bar(x + bar_w/2, incomp_pct, width=bar_w, color=color_blue, edgecolor=edge_color, linewidth=line_w, hatch='//', label='Incomplete spans (100-CSR)')

for bar in b1:
    h = bar.get_height()
    ax.annotate(f'{h:.2f}' if h < 10 else f'{h:.1f}', 
                xy=(bar.get_x() + bar.get_width()/2, h), 
                xytext=(0, 4), textcoords='offset points', ha='center', va='bottom', fontsize=13, fontweight='bold')

for bar in b2:
    h = bar.get_height()
    ax.annotate(f'{h:.2f}' if h < 10 else f'{h:.1f}', 
                xy=(bar.get_x() + bar.get_width()/2, h), 
                xytext=(0, 4), textcoords='offset points', ha='center', va='bottom', fontsize=13, fontweight='bold')

ax.set_ylabel('Percentage (%)', fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(strategies, fontsize=14.5)
ax.set_ylim(0, 80)
ax.set_yticks(np.arange(0, 71, 10))
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='-', color='#EFEFEF', linewidth=0.9, alpha=1.0)
ax.set_axisbelow(True)

ax.legend(loc='upper left', ncol=2, frameon=True, edgecolor='#A0A0A0', facecolor='white', framealpha=1.0, fontsize=15)

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "FIGURE_2_DROP_AND_INCOMPLETE_ALL_STRATEGIES.png", dpi=300)
    fig.savefig(d / "FIGURE_2_DROP_AND_INCOMPLETE_ALL_STRATEGIES.pdf")

plt.close(fig)

# ==============================================================================
# FIGURE 3: AWML (s, log scale)
# ==============================================================================
awml_vals = [770.74, 82.883, 12.216, 2995.6, 9.918, 0.679, 0.179]
awml_labels = ['770.74', '82.883', '12.216', '2995.6', '9.918', '0.679', '0.179']

fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.90, bottom=0.14)

bar_w = 0.55
bars = ax.bar(x, awml_vals, width=bar_w, color=color_blue, edgecolor=edge_color, linewidth=line_w)

for bar, txt in zip(bars, awml_labels):
    h = bar.get_height()
    ax.annotate(txt, xy=(bar.get_x() + bar.get_width()/2, h), xytext=(0, 4), textcoords='offset points', ha='center', va='bottom', fontsize=13.5, fontweight='bold')

ax.set_yscale('log')
ax.set_ylabel('AWML (s, log scale)', fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(strategies, fontsize=14.5)
ax.set_ylim(0.1, 8000)
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black', which='both')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='-', color='#EFEFEF', linewidth=0.7, alpha=1.0, which='both')
ax.set_axisbelow(True)

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "FIGURE_3_AWML_LOG_ALL_STRATEGIES.png", dpi=300)
    fig.savefig(d / "FIGURE_3_AWML_LOG_ALL_STRATEGIES.pdf")

plt.close(fig)

# ==============================================================================
# FIGURE 4: False Negatives and Recall (%)
# ==============================================================================
fn_vals = [4, 14, 14, 0, 116, 140, 142]
recall_vals = [98.6, 94.9, 94.9, 100.0, 58.1, 49.5, 48.7]

fig, ax = plt.subplots(figsize=(10.8, 5.0))
fig.subplots_adjust(left=0.10, right=0.98, top=0.90, bottom=0.14)

bar_w = 0.55
bars = ax.bar(x, fn_vals, width=bar_w, color=color_blue, edgecolor=edge_color, linewidth=line_w)

for bar, fn, rec in zip(bars, fn_vals, recall_vals):
    h = bar.get_height()
    txt = f"{fn}\n({rec:.1f}%)"
    ax.annotate(txt, xy=(bar.get_x() + bar.get_width()/2, h), xytext=(0, 4), textcoords='offset points', ha='center', va='bottom', fontsize=13, fontweight='bold')

ax.set_ylabel('False negatives', fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks(x)
ax.set_xticklabels(strategies, fontsize=14.5)
ax.set_ylim(0, 168)
ax.set_yticks(np.arange(0, 161, 20))
ax.tick_params(axis='y', labelsize=14)
ax.tick_params(direction='out', length=6, width=1.2, colors='black')

ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)

ax.yaxis.grid(True, linestyle='-', color='#EFEFEF', linewidth=0.9, alpha=1.0)
ax.set_axisbelow(True)

for d in OUT_DIRS + [ARTIFACT_DIR]:
    fig.savefig(d / "FIGURE_4_FALSE_NEGATIVES_ALL_STRATEGIES.png", dpi=300)
    fig.savefig(d / "FIGURE_4_FALSE_NEGATIVES_ALL_STRATEGIES.pdf")

plt.close(fig)

print("Successfully generated all 4 publication figures across all 7 strategies with updated labels!")
