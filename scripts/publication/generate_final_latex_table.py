import pandas as pd
import numpy as np

def generate_table(csv_path, k_min=0, target_parallelism=None):
    df = pd.read_csv(csv_path)
    
    # Filter by parallelism if present and specified
    if target_parallelism is not None and 'parallelism' in df.columns:
        df = df[df['parallelism'] == target_parallelism]
    
    # Normalize column names if needed
    col_map = {c.lower(): c for c in df.columns}
    if 'dataset' not in df.columns and 'dataset' in col_map:
        df['Dataset'] = df[col_map['dataset']]
    elif 'dataset' in df.columns and 'Dataset' not in df.columns:
        df['Dataset'] = df['dataset']
    if 'algorithm' in df.columns and 'Algorithm' not in df.columns:
        df['Algorithm'] = df['algorithm']

    df['Dataset'] = df['Dataset'].astype(str).str.replace('_t1000_', '-').str.replace('_t1000000_', '-').str.replace('_', '-')

    # Filter valid rows (exclude Drop=0 or AWML=0)
    df['Drop_pct'] = pd.to_numeric(df['Drop_pct'], errors='coerce')
    df['AWML_s'] = pd.to_numeric(df['AWML_s'], errors='coerce')
    df = df[(df['Drop_pct'].notna()) & (df['AWML_s'].notna()) & (df['AWML_s'] > 0) & (df['Drop_pct'] > 0)]
    if k_min > 0 and 'K' in df.columns:
        df = df[df['K'] >= k_min]
        
    datasets = ['v1-A', 'v1-X', 'v2-A', 'v2-X', 'v3-A', 'v3-X']
    
    def format_float(val, decimals=3):
        if pd.isna(val):
            return "-"
        v_str = f"{val:.{decimals}f}"
        return v_str.rstrip('0').rstrip('.') if '.' in v_str else v_str

    def format_num(val):
        if pd.isna(val):
            return "-"
        if val == 1e-5:
            return "10^{-5}"
        if val == int(val):
            return str(int(val))
        return str(val)

    def format_gain(val):
        if pd.isna(val):
            return "-"
        if val > 0:
            return f"+{val:.4f}"
        elif val < 0:
            return f"{val:.4f}"
        else:
            return "0.0000"

    rows = []
    for ds in datasets:
        ds_rmsd = df[(df['Dataset'] == ds) & (df['Algorithm'].isin(['Canonical RMSD', 'Canonical SPADE', 'SPADE']))]
        ds_adwin = df[(df['Dataset'] == ds) & (df['Algorithm'].isin(['Canonical ADWIN', 'ADWIN']))]
        
        if ds_rmsd.empty or ds_adwin.empty:
            continue
            
        adwin_min_awml = ds_adwin.loc[ds_adwin['AWML_s'].idxmin()]
        adwin_min_drop = ds_adwin.loc[ds_adwin['Drop_pct'].idxmin()]
        a_drop = adwin_min_drop['Drop_pct']
        
        # Constrain RMSD Min AWML to those configurations where Drop_pct <= ADWIN's min Drop_pct
        rmsd_candidates = ds_rmsd[ds_rmsd['Drop_pct'] <= a_drop]
        if rmsd_candidates.empty:
            rmsd_candidates = ds_rmsd
            
        rmsd_min_awml = rmsd_candidates.loc[rmsd_candidates['AWML_s'].idxmin()]
        rmsd_min_drop = ds_rmsd.loc[ds_rmsd['Drop_pct'].idxmin()]
        
        # Row 1: RMSD Min AWML vs ADWIN Min AWML
        r_a_ls = rmsd_min_awml['RMSD_ls']
        r_a_lc = rmsd_min_awml['RMSD_lc']
        r_a_tau = rmsd_min_awml['RMSD_tau_B']
        r_a_awml = rmsd_min_awml['AWML_s']
        r_a_drop = rmsd_min_awml['Drop_pct']
        
        a_w_dd = adwin_min_awml['ADWIN_deltaDelta']
        a_w_l = adwin_min_awml['ADWIN_l']
        a_w_awml = adwin_min_awml['AWML_s']
        a_w_drop = adwin_min_awml['Drop_pct']
        
        g_a = a_w_drop - r_a_drop
        rel_a = (g_a / a_w_drop * 100) if a_w_drop > 0 else 0
        
        row1 = (f"\\multirow{{2}}{{*}}{{{ds}}} & Min.\\ AWML & 1 & {format_num(r_a_ls)} & {format_num(r_a_lc)} & {format_num(r_a_tau)} "
                f"& {r_a_awml:.3f} & {r_a_drop:.4f} & {format_num(a_w_dd)} & {format_num(a_w_l)} & {a_w_awml:.3f} & {a_w_drop:.4f} "
                f"& {format_gain(g_a)} & {rel_a:.2f} \\\\")
        
        # Row 2: RMSD Min Drop vs ADWIN Min Drop
        r_d_ls = rmsd_min_drop['RMSD_ls']
        r_d_lc = rmsd_min_drop['RMSD_lc']
        r_d_tau = rmsd_min_drop['RMSD_tau_B']
        r_d_awml = rmsd_min_drop['AWML_s']
        r_d_drop = rmsd_min_drop['Drop_pct']
        
        a_d_dd = adwin_min_drop['ADWIN_deltaDelta']
        a_d_l = adwin_min_drop['ADWIN_l']
        a_d_awml = adwin_min_drop['AWML_s']
        a_d_drop = adwin_min_drop['Drop_pct']
        
        g_d = a_d_drop - r_d_drop
        rel_d = (g_d / a_d_drop * 100) if a_d_drop > 0 else 0
        
        row2 = (f" & Min.\\ Drop & 1 & {format_num(r_d_ls)} & {format_num(r_d_lc)} & {format_num(r_d_tau)} "
                f"& {r_d_awml:.3f} & {r_d_drop:.4f} & {format_num(a_d_dd)} & {format_num(a_d_l)} & {a_d_awml:.3f} & {a_d_drop:.4f} "
                f"& {format_gain(g_d)} & {rel_d:.2f} \\\\")
        
        rows.append(f"{row1}\n{row2}")
        
    return "\n\\hline\n".join(rows)

if __name__ == "__main__":
    import sys
    target = sys.argv[1] if len(sys.argv) > 1 else "results/parameter_sweep_t1000/results_10_PARAMETER_SWEEP.csv"
    print("=== CONSTRAINED TABLE ===")
    print(generate_table(target, k_min=0))

