import pandas as pd
import matplotlib.pyplot as plt
from pathlib import Path

# Set publication style
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['mathtext.fontset'] = 'cm'

ROOT = Path(__file__).resolve().parent.parent.parent
CSV_PATH = ROOT / "results/scalability_p/SCALABILITY_RESULTS_15OCT.csv"
OUT_DIRS = [
    ROOT / "figures"
]
for d in OUT_DIRS:
    d.mkdir(parents=True, exist_ok=True)

df = pd.read_csv(CSV_PATH)
df['AWML_s'] = df['AWML_ms'] / 1000.0
df['Drop_pct'] = df['Late_pct']

# Group by strategy and parallelism for macro-averages
avg_df = df.groupby(['strategy', 'parallelism'])[['Drop_pct', 'AWML_s']].mean().reset_index()

spade = avg_df[avg_df['strategy'] == 'SPADE'].sort_values('parallelism')
adwin = avg_df[avg_df['strategy'] == 'ADWIN'].sort_values('parallelism')

# Color palette matching manuscript
c_spade = "#0056B3"   # Deep Navy Blue
c_adwin = "#4C4C4C"   # Charcoal Grey

ARTIFACT_DIR = Path("/Users/vishesh/.gemini/antigravity-ide/brain/c28af88a-915e-475b-b151-be9b760dfeca")

# -------------------------------------------------------------
# FIGURE 1: Signal Drop % vs Subtask Parallelism
# -------------------------------------------------------------
fig, ax = plt.subplots(figsize=(7.5, 5.0), dpi=300)
ax.plot(spade['parallelism'], spade['Drop_pct'], marker='o', markersize=9, linewidth=2.8, color=c_spade, label='SPADE')
ax.plot(adwin['parallelism'], adwin['Drop_pct'], marker='s', markersize=9, linewidth=2.8, color=c_adwin, linestyle='--', label='ADWIN Adaptive')

ax.set_xlabel("Subtask Parallelism ($P$)", fontsize=18, fontweight='bold', labelpad=10)
ax.set_ylabel("Signal Drop Rate (%)", fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks([1, 4, 8, 12, 16])
ax.tick_params(axis='both', labelsize=15)
ax.grid(True, linestyle=':', alpha=0.6)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)
ax.legend(frameon=True, facecolor='white', framealpha=0.9, fontsize=15, loc='best')
plt.tight_layout()

for d in OUT_DIRS + [ARTIFACT_DIR]:
    plt.savefig(d / "figure1_drop_vs_parallelism_avg.png", dpi=300)
    plt.savefig(d / "figure1_drop_vs_parallelism_avg.pdf")
plt.close()

# -------------------------------------------------------------
# FIGURE 2: Average Watermark Latency (AWML) vs Subtask Parallelism
# -------------------------------------------------------------
fig, ax = plt.subplots(figsize=(7.5, 5.0), dpi=300)
ax.plot(spade['parallelism'], spade['AWML_s'], marker='o', markersize=9, linewidth=2.8, color=c_spade, label='SPADE')
ax.plot(adwin['parallelism'], adwin['AWML_s'], marker='s', markersize=9, linewidth=2.8, color=c_adwin, linestyle='--', label='ADWIN Adaptive')

ax.set_xlabel("Subtask Parallelism ($P$)", fontsize=18, fontweight='bold', labelpad=10)
ax.set_ylabel("Average Watermark Latency (s)", fontsize=18, fontweight='bold', labelpad=10)
ax.set_xticks([1, 4, 8, 12, 16])
ax.tick_params(axis='both', labelsize=15)
ax.grid(True, linestyle=':', alpha=0.6)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_linewidth(1.2)
ax.spines['bottom'].set_linewidth(1.2)
ax.legend(frameon=True, facecolor='white', framealpha=0.9, fontsize=15, loc='best')
plt.tight_layout()

for d in OUT_DIRS + [ARTIFACT_DIR]:
    plt.savefig(d / "figure2_awml_vs_parallelism_avg.png", dpi=300)
    plt.savefig(d / "figure2_awml_vs_parallelism_avg.pdf")
plt.close()

print("Regenerated Figure 1 and Figure 2 scalability plots successfully in PNG and PDF.")
