import pandas as pd
import sys

# Load both
try:
    df1 = pd.read_csv("results-final/01_PARAMETER_SWEEP_RESULTS.csv")
    df2 = pd.read_csv("results/parameter_sweep_t1000/results_09_PARAMETER_SWEEP.csv")
    
    # Sort them similarly just in case
    cols = ['dataset', 'algorithm', 'description']
    df1 = df1.sort_values(by=cols).reset_index(drop=True)
    df2 = df2.sort_values(by=cols).reset_index(drop=True)
    
    diff_count = 0
    for idx in range(len(df1)):
        row1 = df1.iloc[idx]
        row2 = df2.iloc[idx]
        
        # Check if basic metrics are very close
        if abs(row1['Drop_pct'] - row2['Drop_pct']) > 0.0001:
            diff_count += 1
            print(f"Diff Drop_pct: {row1['dataset']} {row1['algorithm']} {row1['description']}: {row1['Drop_pct']} vs {row2['Drop_pct']}")
            
        if abs(row1['AWML_s'] - row2['AWML_s']) > 0.1:
            diff_count += 1
            print(f"Diff AWML_s: {row1['dataset']} {row1['algorithm']} {row1['description']}: {row1['AWML_s']} vs {row2['AWML_s']}")
            
    print(f"Comparison complete. Found {diff_count} metric differences out of {len(df1)} rows.")
    
except Exception as e:
    print(f"Failed to compare: {e}")

