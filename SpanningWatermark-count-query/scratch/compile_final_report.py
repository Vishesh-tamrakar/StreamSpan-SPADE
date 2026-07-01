#!/usr/bin/env python3
import os
import shutil
import json
import pandas as pd

BASE = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query"
RESULTS_PATH = os.path.join(BASE, "table3_sweep_results.json")
PLOTS_DIR = os.path.join(BASE, "benchmark_plots")
ARTIFACTS_DIR = "/home/vishesh/.gemini/antigravity/brain/44dbf474-2806-490f-bc03-ee278266ae3c/artifacts"

# Outputs
MD_ARTIFACT_PATH = os.path.join(ARTIFACTS_DIR, "flink_table3_evaluation_report.md")
MD_WORKSPACE_PATH = os.path.join(BASE, "flink_table3_evaluation_report.md")
HTML_PATH = os.path.join(BASE, "flink_table3_evaluation_report.html")
PDF_PATH = os.path.join(BASE, "flink_table3_evaluation_report.pdf")

def format_formatting(text):
    count = 0
    while '**' in text:
        if count % 2 == 0:
            text = text.replace('**', '<b>', 1)
        else:
            text = text.replace('**', '</b>', 1)
        count += 1
    return text

def md_to_html(md_text):
    html_lines = []
    in_table = False
    table_rows = []
    
    for line in md_text.splitlines():
        line_str = line.strip()
        
        # Bold formatting replacement
        line_str = format_formatting(line_str)
        
        # Table handling
        if line_str.startswith('|'):
            if not in_table:
                in_table = True
                table_rows = []
            cols = [c.strip() for c in line.split('|')[1:-1]]
            if all(c.replace(':', '').replace('-', '') == '' for c in cols):
                continue
            table_rows.append(cols)
            continue
        else:
            if in_table:
                in_table = False
                num_cols = len(table_rows[0])
                table_class = "exhaustive-table" if num_cols >= 10 else "standard-table"
                html_lines.append(f'<table class="{table_class}">')
                html_lines.append("<thead><tr>" + "".join(f"<th>{c}</th>" for c in table_rows[0]) + "</tr></thead>")
                html_lines.append("<tbody>")
                for r in table_rows[1:]:
                    html_lines.append("<tr><td>" + "</td><td>".join(r) + "</td></tr>")
                html_lines.append("</tbody></table>")
                table_rows = []
        
        # Headers
        if line_str.startswith('### '):
            html_lines.append(f"<h3>{line_str[4:]}</h3>")
        elif line_str.startswith('## '):
            html_lines.append(f"<h2>{line_str[3:]}</h2>")
        elif line_str.startswith('# '):
            html_lines.append(f"<h1>{line_str[2:]}</h1>")
        # Image
        elif line_str.startswith('![') and ']' in line_str and '(' in line_str:
            alt = line_str.split('![')[1].split(']')[0]
            src = line_str.split('(')[1].split(')')[0]
            filename = os.path.basename(src)
            rel_src = f"benchmark_plots/{filename}"
            html_lines.append(f'<div style="text-align: center;"><img src="{rel_src}" alt="{alt}" class="report-image" /><div class="image-caption">{alt}</div></div>')
        # Empty line
        elif not line_str:
            continue
        # Normal paragraph
        else:
            html_lines.append(f"<p>{line_str}</p>")
            
    if in_table:
        num_cols = len(table_rows[0])
        table_class = "exhaustive-table" if num_cols >= 10 else "standard-table"
        html_lines.append(f'<table class="{table_class}">')
        html_lines.append("<thead><tr>" + "".join(f"<th>{c}</th>" for c in table_rows[0]) + "</tr></thead>")
        html_lines.append("<tbody>")
        for r in table_rows[1:]:
            html_lines.append("<tr><td>" + "</td><td>".join(r) + "</td></tr>")
        html_lines.append("</tbody></table>")

    return "\n".join(html_lines)

def compile_report():
    if not os.path.exists(RESULTS_PATH):
        print("No results file found.")
        return
        
    # 1. Run generators
    print("[COMPILE] Running report and anomaly generators...")
    os.system("python3 scratch/generate_table3_reports.py")
    os.system("python3 scratch/validate_table3_anomalies.py")
    
    # 2. Copy plots to artifacts dir
    print("[COMPILE] Copying plot assets to artifacts directory...")
    os.makedirs(ARTIFACTS_DIR, exist_ok=True)
    plots = [
        "delay_vs_drop_scenario_A.png",
        "delay_vs_drop_scenario_X.png",
        "tput_vs_drift_scenario_A.png",
        "tput_vs_drift_scenario_X.png"
    ]
    for p in plots:
        src = os.path.join(PLOTS_DIR, p)
        dst = os.path.join(ARTIFACTS_DIR, p)
        if os.path.exists(src):
            shutil.copy2(src, dst)
            print(f"  Copied {p} to artifacts.")
        else:
            print(f"  [WARN] Source plot {src} not found.")

    # 3. Read data
    with open(RESULTS_PATH, "r") as f:
        data = json.load(f)
        
    # Build markdown table for all runs
    df_rows = []
    for k, v in data.items():
        c = v["config"]
        m = v["metrics"]
        df_rows.append({
            "Strategy": c["strategy"].upper(),
            "Scenario": c["scenario"],
            "Delta": c["delta"],
            "Window": c["window"],
            "l_s": c["l_s"],
            "l_c": c["l_c"],
            "tau": c["tau"],
            "Delay (ms)": f"{m.get('avg_delay', 0.0):.1f}",
            "Dropped %": f"{m.get('dropped_pct', 0.0):.2f}%",
            "Tput (sig/s)": f"{m.get('throughput', 0.0):.0f}",
            "Drifts": m.get("drift_count", 0),
            "Fires": m.get("window_fires", 0)
        })
    df = pd.DataFrame(df_rows)
    
    # Read anomaly report content
    anomaly_content = ""
    anomaly_path = os.path.join(BASE, "table3_anomaly_report.md")
    if os.path.exists(anomaly_path):
        with open(anomaly_path, "r") as f:
            anomaly_content = f.read()
            anomaly_content = anomaly_content.replace("# Parameter Sweep Scientific Verification & Anomaly Report\n\n", "")

    # Read pareto content
    pareto_content = ""
    pareto_path = os.path.join(BASE, "parameter_sweep_report.md")
    if os.path.exists(pareto_path):
        with open(pareto_path, "r") as f:
            pareto_content = f.read()
            pareto_content = pareto_content.replace("# Pareto Frontier & Parameter Recommendations\n\n", "")

    # Build the full Markdown content
    md_content = []
    md_content.append("# Flink Table-3 Parameter Sweep & Quality Evaluation Report\n")
    md_content.append("This report presents the findings from the comprehensive multi-dimensional parameter sweep evaluating the **Naive ADWIN Flink baseline** against the **Proposed RMSD Flink strategy** under identical Kafka/Flink configurations.\n")
    
    md_content.append("## 1. Delay vs. Drop Rate Tradeoffs\n")
    md_content.append("The following figures visualize the tradeoff curves and Pareto frontiers for both strategies across stable (Scenario A) and unstable (Scenario X) delay conditions.\n")
    md_content.append("### Scenario A: Stable Delay\n")
    md_content.append(f"![Delay vs Drop Scenario A]({os.path.join(ARTIFACTS_DIR, 'delay_vs_drop_scenario_A.png')})\n")
    md_content.append("### Scenario X: Unstable Delay Spikes\n")
    md_content.append(f"![Delay vs Drop Scenario X]({os.path.join(ARTIFACTS_DIR, 'delay_vs_drop_scenario_X.png')})\n")
    
    md_content.append("## 2. Flink Throughput vs. Drift Detection Frequency\n")
    md_content.append("The following figures demonstrate the computational overhead of ADWIN2 drift detection on Flink's real-time throughput. Larger ADWIN2 windows lead to search bottlenecks during drift checks.\n")
    md_content.append("### Scenario A\n")
    md_content.append(f"![Throughput vs Drift Scenario A]({os.path.join(ARTIFACTS_DIR, 'tput_vs_drift_scenario_A.png')})\n")
    md_content.append("### Scenario X\n")
    md_content.append(f"![Throughput vs Drift Scenario X]({os.path.join(ARTIFACTS_DIR, 'tput_vs_drift_scenario_X.png')})\n")
    
    md_content.append("## 3. Scientific Verification & Anomaly Audit\n")
    md_content.append(anomaly_content)
    md_content.append("\n")
    
    md_content.append("## 4. Pareto Frontier Analysis & Recommendations\n")
    md_content.append(pareto_content)
    md_content.append("\n")
    
    md_content.append("## 5. Exhaustive Sweep Table (Flink Execution)\n")
    # Write custom markdown table
    headers = list(df.columns)
    md_content.append("| " + " | ".join(headers) + " |")
    md_content.append("| " + " | ".join(["---"] * len(headers)) + " |")
    for idx, row in df.iterrows():
        md_content.append("| " + " | ".join(str(row[h]) for h in headers) + " |")
    md_content.append("\n")
    
    full_md = "\n".join(md_content)
    
    # 4. Write Markdown Reports (System & Workspace)
    with open(MD_ARTIFACT_PATH, "w") as f:
        f.write(full_md)
    with open(MD_WORKSPACE_PATH, "w") as f:
        # For workspace, map image links to relative paths so they open cleanly in markdown preview
        ws_md = full_md.replace(ARTIFACTS_DIR, "benchmark_plots")
        f.write(ws_md)
        
    print(f"[COMPILE] Compiled Markdown reports.")

    # 5. Generate beautiful HTML
    html_body = md_to_html(full_md)
    
    html_content = f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>Flink Table-3 Evaluation Report</title>
    <style>
        @page {{
            size: A4;
            margin: 1.2cm;
        }}
        body {{
            font-family: 'Helvetica Neue', Helvetica, Arial, sans-serif;
            color: #2d3748;
            line-height: 1.4;
            margin: 0;
            padding: 0;
            background-color: #ffffff;
            font-size: 11px;
        }}
        .container {{
            background-color: #ffffff;
            padding: 0;
        }}
        h1 {{
            color: #1a365d;
            border-bottom: 2px solid #2b6cb0;
            padding-bottom: 6px;
            font-size: 20px;
            margin-top: 0;
            margin-bottom: 12px;
        }}
        h2 {{
            color: #2c5282;
            border-bottom: 1px solid #e2e8f0;
            padding-bottom: 4px;
            margin-top: 24px;
            margin-bottom: 10px;
            font-size: 15px;
            page-break-after: avoid;
        }}
        h3 {{
            color: #2b6cb0;
            font-size: 12px;
            margin-top: 15px;
            margin-bottom: 6px;
            page-break-after: avoid;
        }}
        p {{
            margin-bottom: 10px;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin: 15px 0;
            font-size: 9.5px;
            table-layout: auto;
        }}
        th {{
            background-color: #2b6cb0;
            color: #ffffff;
            font-weight: 600;
            padding: 6px 8px;
            text-align: left;
            border: 1px solid #cbd5e0;
        }}
        td {{
            padding: 6px 8px;
            border: 1px solid #e2e8f0;
            word-wrap: break-word;
        }}
        tr:nth-child(even) {{
            background-color: #f7fafc;
        }}
        table.exhaustive-table {{
            font-size: 7.2px;
            width: 100%;
        }}
        table.exhaustive-table th, table.exhaustive-table td {{
            padding: 3px 2px;
            word-break: break-all;
        }}
        .report-image {{
            max-width: 65%;
            height: auto;
            display: block;
            margin: 10px auto 4px auto;
            border: 1px solid #e2e8f0;
            border-radius: 4px;
        }}
        .image-caption {{
            text-align: center;
            font-size: 9px;
            color: #718096;
            margin-bottom: 15px;
            font-style: italic;
        }}
        b {{
            color: #2d3748;
        }}
    </style>
</head>
<body>
    <div class="container">
        {html_body}
    </div>
</body>
</html>
"""
    with open(HTML_PATH, "w") as f:
        f.write(html_content)
    print(f"[COMPILE] Compiled HTML report.")

    # 6. Convert HTML to PDF using headless LibreOffice
    print("[COMPILE] Converting HTML report to PDF via headless LibreOffice...")
    cmd = f"libreoffice --headless --convert-to pdf {HTML_PATH} --outdir {BASE}"
    os.system(cmd)
    
    if os.path.exists(PDF_PATH):
        print(f"[COMPILE] SUCCESS: Generated PDF report at {PDF_PATH}")
    else:
        print("[COMPILE] ERROR: PDF generation failed.")

if __name__ == "__main__":
    compile_report()
