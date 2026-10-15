import pandas as pd

df = pd.read_csv("results/parameter_sweep_t1000/results_09_PARAMETER_SWEEP.csv")

best_configs = []
for ds in df['dataset'].unique():
    for algo in df['algorithm'].unique():
        subset = df[(df['dataset'] == ds) & (df['algorithm'] == algo) & (df['Drop_pct'] > 0)]
        if subset.empty:
            continue
            
        # We want the lowest AWML among the configs that have an acceptable drop_pct (< 0.05%)
        acceptable = subset[subset['Drop_pct'] <= 0.05]
        if acceptable.empty:
            # If none are < 0.05%, take the one with the lowest drop pct
            best_row = subset.loc[subset['Drop_pct'].idxmin()]
        else:
            # Among acceptable drop rates, pick the one with lowest AWML
            best_row = acceptable.loc[acceptable['AWML_s'].idxmin()]
            
        best_configs.append(best_row)

best_df = pd.DataFrame(best_configs)
print("=== BEST TRADEOFF CONFIGURATIONS (Drop% > 0 and <= 0.05% with min AWML) ===")
for _, row in best_df.iterrows():
    print(f"Dataset: {row['dataset']} | Algo: {row['algorithm']} | Config: {row['description']}")
    print(f"   -> Drop%: {row['Drop_pct']:.4f}% | AWML: {row['AWML_s']:.2f}s | K: {row['K']}")
    print("-" * 60)

