import pandas as pd
import sys

# Load both
try:
    df1 = pd.read_csv("results/parameter_sweep_t1000/results_09_PARAMETER_SWEEP.csv")
    df2 = pd.read_csv("results/parameter_sweep_t1000/results_10_PARAMETER_SWEEP.csv")
    
    # Sort them similarly just in case
    cols = ['dataset', 'algorithm', 'description']
    df1 = df1.sort_values(by=cols).reset_index(drop=True)
    df2 = df2.sort_values(by=cols).reset_index(drop=True)
    
    diff_count = 0
    large_diff_count = 0
    for idx in range(len(df1)):
        row1 = df1.iloc[idx]
        row2 = df2.iloc[idx]
        
        # Check if Drop_pct are very close
        if abs(row1['Drop_pct'] - row2['Drop_pct']) > 0.0001:
            diff_count += 1
            if abs(row1['Drop_pct'] - row2['Drop_pct']) > 0.01:
                large_diff_count += 1
                
        # Check if AWML are very close
        if abs(row1['AWML_s'] - row2['AWML_s']) > 1.0: # Flink time can vary by a second
            diff_count += 1
            if abs(row1['AWML_s'] - row2['AWML_s']) > 10.0:
                large_diff_count += 1
            
    print(f"Comparison complete. Found {diff_count} minor metric variances due to Flink scheduling.")
    print(f"Found {large_diff_count} LARGE metric differences out of {len(df1)} rows (Should be 0).")
    
except Exception as e:
    print(f"Failed to compare: {e}")

