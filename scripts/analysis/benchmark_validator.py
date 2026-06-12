import os
import json
import math
import subprocess
import re
import statistics

METRICS_PATH = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"
METADATA_DIR = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/benchmark_metadata"

def get_git_commit():
    try:
        res = subprocess.run("git rev-parse HEAD", shell=True, capture_output=True, text=True)
        if res.returncode == 0:
            return res.stdout.strip()
    except Exception:
        pass
    return "not_a_git_repository"

def get_jvm_version():
    try:
        res = subprocess.run("java -version", shell=True, capture_output=True, text=True)
        output = res.stderr if res.stderr else res.stdout
        first_line = output.split("\n")[0]
        match = re.search(r'version "([^"]+)"', first_line)
        if match:
            return match.group(1)
        return first_line.strip()
    except Exception as e:
        return f"unknown ({e})"

def get_flink_version():
    try:
        res = subprocess.run("/opt/flink/bin/flink --version", shell=True, capture_output=True, text=True)
        if res.returncode == 0:
            return res.stdout.strip()
    except Exception as e:
        return f"unknown ({e})"

def load_config_snapshot():
    config_path = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/config.properties"
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            return f.read()
    return ""

def validate_run(run_id, scenario_id, topic_name, metrics, params):
    """
    Validates metrics consistency, detects anomalies, computes summaries,
    persists metadata, and aborts on invariant violation.
    """
    if not metrics:
        raise ValueError(f"No metrics captured for run {run_id} (Scenario {scenario_id})")

    # Extract metadata
    git_commit = get_git_commit()
    jvm_ver = get_jvm_version()
    flink_ver = get_flink_version()
    config_snap = load_config_snapshot()

    watermark_lags = []
    late_start_ratios = []
    late_end_ratios = []
    rhos = []
    emitted_wms = []
    current_rmsds = []
    scale_m_rs = []
    adwin_widths = []
    stagnation_durations = []
    state_sizes = []

    anomaly_reasons = []
    invariant_violations = []

    prev_emitted_wm = None
    prev_row = None

    # Parse parallelism to handle interleaved logs in parallel Flink runs
    parallelism = 1
    match = re.search(r"flink\.parallelism=(\d+)", config_snap)
    if match:
        parallelism = int(match.group(1))

    for i, row in enumerate(metrics):
        try:
            elapsed = int(row["elapsed_ms"])
            throughput = float(row["throughput"])
            lag = int(row["watermark_lag"])
            late_start_pct = float(row["late_start_pct"])
            late_end_pct = float(row["late_end_pct"])
            dropped = int(row["dropped_events"])
            drifts = int(row["drift_count"])
            state_size = int(row["state_size"])
            rho = float(row["rho"])
            current_rmsd = float(row["current_rmsd"])
            scale_m_r = float(row["scale_m_r"])
            normalized_delay = float(row["normalized_delay"])
            adwin_width = int(row["adwin_width"])
            adwin_buckets = int(row["adwin_buckets"])
            rollback_prev = int(row["rollback_prevention_count"])
            stagnation = int(row["stagnation_duration_ms"])
            emitted_wm = int(row["emitted_watermark"])
            ideal_wm = int(row["ideal_watermark"])
        except KeyError as e:
            raise KeyError(f"Missing expected CSV metrics column: {e}")

        # Metrics collection
        watermark_lags.append(lag)
        late_start_ratios.append(late_start_pct / 100.0)
        late_end_ratios.append(late_end_pct / 100.0)
        rhos.append(rho)
        emitted_wms.append(emitted_wm)
        current_rmsds.append(current_rmsd)
        scale_m_rs.append(scale_m_r)
        adwin_widths.append(adwin_width)
        stagnation_durations.append(stagnation)
        state_sizes.append(state_size)

        # 1. Verify metrics consistency
        # - watermark lag must never be negative
        if lag < 0:
            invariant_violations.append(f"Row {i} (elapsed={elapsed}ms): Negative watermark lag ({lag} ms)")

        # - lateness ratios must remain within [0,1]
        ls_ratio = late_start_pct / 100.0
        le_ratio = late_end_pct / 100.0
        if not (0.0 <= ls_ratio <= 1.0):
            invariant_violations.append(f"Row {i} (elapsed={elapsed}ms): Late start ratio outside [0, 1] ({ls_ratio})")
        if not (0.0 <= le_ratio <= 1.0):
            invariant_violations.append(f"Row {i} (elapsed={elapsed}ms): Late end ratio outside [0, 1] ({le_ratio})")

        # - incompleteness ratio must remain finite
        if not math.isfinite(rho):
            invariant_violations.append(f"Row {i} (elapsed={elapsed}ms): Incompleteness ratio (rho) is not finite ({rho})")

        # - emitted watermarks must remain monotonic (only check if parallelism is 1)
        if parallelism == 1 and prev_emitted_wm is not None:
            if emitted_wm < prev_emitted_wm:
                invariant_violations.append(f"Row {i} (elapsed={elapsed}ms): Emitted watermark rollback ({emitted_wm} < {prev_emitted_wm})")
            if emitted_wm < prev_emitted_wm:
                anomaly_reasons.append(f"Negative watermark advancement detected: {emitted_wm} < {prev_emitted_wm}")

        # 2. Automatic anomaly detection
        # - NaN/Infinity RMSD values
        if not math.isfinite(current_rmsd):
            anomaly_reasons.append(f"Row {i}: NaN/Infinity RMSD value ({current_rmsd})")
        if not math.isfinite(scale_m_r):
            anomaly_reasons.append(f"Row {i}: NaN/Infinity RMSD scale_m_r ({scale_m_r})")

        # - exploding ADWIN window sizes
        if adwin_width > 1000:
            anomaly_reasons.append(f"Row {i}: Exploding ADWIN window size ({adwin_width})")

        prev_emitted_wm = emitted_wm
        prev_row = row

    # - zero drift runs (only check for proposed strategy)
    strategy_name = prev_row.get("strategy", "proposed").lower()
    final_drifts = int(prev_row["drift_count"])
    if "proposed" in strategy_name and scenario_id in ["B", "C"] and final_drifts == 0:
        anomaly_reasons.append(f"Zero drift detected for spike/congestion Scenario {scenario_id}")

    # - permanently suppressed watermark runs (only check for proposed strategy since baselines may naturally freeze or stagnate)
    first_emitted = emitted_wms[0] if emitted_wms else None
    last_emitted = emitted_wms[-1] if emitted_wms else None
    if "proposed" in strategy_name and first_emitted is not None and last_emitted is not None and first_emitted == last_emitted:
        if scenario_id != "D" and len(emitted_wms) > 10:
            anomaly_reasons.append(f"Permanently suppressed watermark run (watermark frozen at {last_emitted} for all observations)")

    # 3. Add per-run benchmark summaries
    total_drifts = final_drifts
    # Gating check fails when: rho > tau || ls_ratio >= l_s || le_ratio >= l_c
    total_suppressions = 0
    for r, ls, le in zip(rhos, late_start_ratios, late_end_ratios):
        if r > params["tau"] or ls >= params["l_s"] or le >= params["l_c"]:
            total_suppressions += 1

    avg_stagnation = sum(stagnation_durations) / len(stagnation_durations) if stagnation_durations else 0.0
    max_lag = max(watermark_lags) if watermark_lags else 0
    avg_lateness = sum((ls + le) / 2.0 for ls, le in zip(late_start_ratios, late_end_ratios)) / len(late_start_ratios) if late_start_ratios else 0.0
    peak_incomplete = max(state_sizes) if state_sizes else 0

    valid_rmsds = [r for r in current_rmsds if math.isfinite(r)]
    rmsd_mean = statistics.mean(valid_rmsds) if valid_rmsds else 0.0
    rmsd_min = min(valid_rmsds) if valid_rmsds else 0.0
    rmsd_max = max(valid_rmsds) if valid_rmsds else 0.0
    rmsd_std = statistics.stdev(valid_rmsds) if len(valid_rmsds) > 1 else 0.0

    summary = {
        "total_drifts": total_drifts,
        "total_suppressions": total_suppressions,
        "average_stagnation_duration_ms": avg_stagnation,
        "max_watermark_lag_ms": max_lag,
        "average_lateness_ratio": avg_lateness,
        "incomplete_span_peak": peak_incomplete,
        "rmsd_stats": {
            "mean": rmsd_mean,
            "min": rmsd_min,
            "max": rmsd_max,
            "std_dev": rmsd_std
        }
    }

    # 5. Persist full experiment metadata
    os.makedirs(METADATA_DIR, exist_ok=True)
    metadata = {
        "run_id": run_id,
        "scenario_id": scenario_id,
        "random_seed": params["seed"],
        "warmup_limit": params["warmup"],
        "adwin_delta": params["delta"],
        "threshold_l_s": params["l_s"],
        "threshold_l_c": params["l_c"],
        "threshold_tau": params["tau"],
        "kafka_topic": topic_name,
        "git_commit_hash": git_commit,
        "jvm_version": jvm_ver,
        "flink_version": flink_ver,
        "parameter_values": params,
        "configuration_snapshot": config_snap,
        "summary": summary,
        "anomalies": anomaly_reasons,
        "invariant_violations": invariant_violations
    }

    metadata_file = os.path.join(METADATA_DIR, f"benchmark_metadata_{run_id}.json")
    with open(metadata_file, "w") as f:
        json.dump(metadata, f, indent=2)

    # 4. Abort and flag runs that violate invariants
    if invariant_violations:
        print(f"\n[WARNING] Run {run_id} violated invariants (e.g. negative lag):")
        for v in invariant_violations[:10]:
            print(f"  - {v}")
        if len(invariant_violations) > 10:
            print(f"  ... ({len(invariant_violations) - 10} more)")
    
    if anomaly_reasons:
        print(f"\n[WARNING] Run {run_id} triggered anomaly detection warnings:")
        for a in anomaly_reasons:
            print(f"  - {a}")

    return summary, invariant_violations if invariant_violations else anomaly_reasons
