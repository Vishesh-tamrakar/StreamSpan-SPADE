import pandas as pd

df = pd.read_csv("results/parameter_sweep_t1000/results_10_PARAMETER_SWEEP.csv")

print("=== RMSD STATIC CONFIG: tau_B=1.0 ===")
rmsd_static = df[(df['algorithm'] == 'Canonical RMSD') & (df['description'] == 'tau_B=1.0')]
for _, row in rmsd_static.iterrows():
    print(f"{row['dataset']}: Drop%: {row['Drop_pct']:.4f}% | AWML: {row['AWML_s']:.2f}s | K: {row['K']}")

print("\n=== ADWIN STATIC CONFIG: dd=0.25,l=0.001 ===")
adwin_static1 = df[(df['algorithm'] == 'Canonical ADWIN') & (df['description'] == 'dd=0.25,l=0.001')]
for _, row in adwin_static1.iterrows():
    print(f"{row['dataset']}: Drop%: {row['Drop_pct']:.4f}% | AWML: {row['AWML_s']:.2f}s | K: {row['K']}")

print("\n=== ADWIN STATIC CONFIG: dd=0.25,l=0.01 ===")
adwin_static2 = df[(df['algorithm'] == 'Canonical ADWIN') & (df['description'] == 'dd=0.25,l=0.01')]
for _, row in adwin_static2.iterrows():
    print(f"{row['dataset']}: Drop%: {row['Drop_pct']:.4f}% | AWML: {row['AWML_s']:.2f}s | K: {row['K']}")
