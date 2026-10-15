import os, sys, time, subprocess, re
from pathlib import Path
import pandas as pd
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
JAVA_HOME = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
JAVA_BIN = f"{JAVA_HOME}/bin/java"
FLINK_LIB = str(Path.home() / ".flink" / "lib" / "*")
KAFKA_DEPS = str(ROOT / "dependencies" / "*")
STREAMSPAN_JAR = str(ROOT / "streamspan.jar")
CP = f"{STREAMSPAN_JAR}:{FLINK_LIB}:{KAFKA_DEPS}"

DATASETS = [
    {"id": "v1-A", "flink_id": "v1_t1000_A", "path": ROOT / "datasets/v1_t1000/seed_42/dataset_A.csv"},
    {"id": "v1-X", "flink_id": "v1_t1000_X", "path": ROOT / "datasets/v1_t1000/seed_42/dataset_X.csv"},
    {"id": "v2-A", "flink_id": "v2_t1000_A", "path": ROOT / "datasets/v2_t1000/seed_42/dataset_A.csv"},
    {"id": "v2-X", "flink_id": "v2_t1000_X", "path": ROOT / "datasets/v2_t1000/seed_42/dataset_X.csv"},
    {"id": "v3-A", "flink_id": "v3_t1000_A", "path": ROOT / "datasets/v3_t1000/seed_42/dataset_A.csv"},
    {"id": "v3-X", "flink_id": "v3_t1000_X", "path": ROOT / "datasets/v3_t1000/seed_42/dataset_X.csv"},
]

P = 16

def recreate_kafka_topic(p):
    env = os.environ.copy()
    env["JAVA_HOME"] = JAVA_HOME
    env["PATH"] = f"{JAVA_HOME}/bin:" + env.get("PATH", "")
    cmd = f'bash "{ROOT}/scripts/kafka/start_kafka.sh" "signals-topic" {p}'
    subprocess.run(cmd, shell=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def publish_dataset(dataset_path, p):
    cmd = [
        JAVA_BIN, "-Xms4g", "-Xmx8g", "-cp", CP,
        "streamspan.common.KafkaSignalProducer",
        str(dataset_path), "signals-topic", "localhost:9092",
        "1", "65536", "5", "none", str(p), "protobuf"
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def parse_run_output(stdout_text):
    wm_releases = 0
    total_wm_latency = 0
    late_signals = 0
    for line in stdout_text.splitlines():
        m_rel = re.search(r"WATERMARK_RELEASE_COUNT:(\d+):LATENCY:(-?\d+)", line)
        if m_rel:
            wm_releases += int(m_rel.group(1))
            total_wm_latency += int(m_rel.group(2))
        if "FINAL_METRICS" in line:
            m = re.search(r"lateSignals=(\d+)", line)
            if m: late_signals = int(m.group(1))
    awml_s = (total_wm_latency / wm_releases / 1000.0) if wm_releases > 0 else np.nan
    drop_pct = (late_signals / 300000.0) * 100.0
    return {"Drop_pct": drop_pct, "AWML_s": awml_s, "K": wm_releases}

def run_experiment(delta_delta="1.0", ls="0.75", lc="0.05", tau_b="0.50"):
    print(f"\n========================================================")
    print(f"Running Verification Sweep with Params: delta_delta={delta_delta}, ls={ls}, lc={lc}, tau_B={tau_b}")
    print(f"========================================================")
    results = []
    for ds in DATASETS:
        ds_id = ds["id"]
        flink_id = ds["flink_id"]
        print(f"Testing {ds_id} (P={P})...", end="", flush=True)
        recreate_kafka_topic(P)
        publish_dataset(ds["path"], P)
        
        cmd = [
            JAVA_BIN, "-Xms4g", "-Xmx8g", "-XX:+UseG1GC", "-cp", CP,
            "streamspan.StreamSpanFlinkJob", "--dataset", flink_id, "--dataset-path", str(ds["path"]),
            "--window-size", "1000", "--parallelism", str(P), "--bootstrap-servers", "localhost:9092",
            "--topic", "signals-topic", "--group-id", f"grp-v-{time.time()}", "--serialization", "protobuf",
            "--enable-object-reuse", "true", "--evaluator", "watermark_only", "--pipeline", "rmsd_adwin",
            "--mode", "RMSD_ADWIN", "--rmsd-delta", "1.0", "--rmsd-delta-delta", str(delta_delta),
            "--rmsd-ls", str(ls), "--rmsd-lc", str(lc), "--rmsd-tau-b", str(tau_b),
            "--warmup-completions", "2000"
        ]
        t0 = time.time()
        proc = subprocess.run(cmd, capture_output=True, text=True)
        elapsed = time.time() - t0
        if proc.returncode == 0:
            m = parse_run_output(proc.stdout)
            print(f" Done ({elapsed:.1f}s) -> AWML: {m['AWML_s']:.2f}s, Drop: {m['Drop_pct']:.4f}%, K={m['K']}")
            results.append({
                "Dataset": ds_id,
                "AWML_s": m["AWML_s"],
                "Drop_pct": m["Drop_pct"],
                "K": m["K"]
            })
        else:
            print(f" FAILED!")
            print(proc.stderr[:500])
            
    res_df = pd.DataFrame(results)
    print("\n--- Summary Table ---")
    print(res_df.to_string(index=False))
    print(f"Mean AWML: {res_df['AWML_s'].mean():.2f}s | Mean Drop: {res_df['Drop_pct'].mean():.4f}%")
    return res_df

if __name__ == "__main__":
    df = run_experiment(delta_delta="1.0", ls="0.75", lc="0.05", tau_b="0.50")
    df.to_csv(ROOT / "results/verification_tradeoff_results.csv", index=False)
