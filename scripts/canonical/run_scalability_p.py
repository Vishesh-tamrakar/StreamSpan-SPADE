import sys, os, time, subprocess
from pathlib import Path
import pandas as pd
import numpy as np
import re

ROOT = Path(__file__).resolve().parents[2]
JAVA_HOME = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
JAVA_BIN = f"{JAVA_HOME}/bin/java"
FLINK_LIB = str(Path.home() / ".flink" / "lib" / "*")
KAFKA_DEPS = str(ROOT / "dependencies" / "*")
STREAMSPAN_JAR = str(ROOT / "streamspan.jar")
CP = f"{STREAMSPAN_JAR}:{FLINK_LIB}:{KAFKA_DEPS}"

OUT_DIR = ROOT / "results/scalability_p"
OUT_DIR.mkdir(parents=True, exist_ok=True)
CSV_PATH = OUT_DIR / "SCALABILITY_RESULTS.csv"

DATASETS = [
    {"id": "v1-A", "flink_id": "v1_t1000_A", "path": ROOT / "datasets/v1_t1000/seed_42/dataset_A.csv"},
    {"id": "v1-X", "flink_id": "v1_t1000_X", "path": ROOT / "datasets/v1_t1000/seed_42/dataset_X.csv"},
    {"id": "v2-A", "flink_id": "v2_t1000_A", "path": ROOT / "datasets/v2_t1000/seed_42/dataset_A.csv"},
    {"id": "v2-X", "flink_id": "v2_t1000_X", "path": ROOT / "datasets/v2_t1000/seed_42/dataset_X.csv"},
    {"id": "v3-A", "flink_id": "v3_t1000_A", "path": ROOT / "datasets/v3_t1000/seed_42/dataset_A.csv"},
    {"id": "v3-X", "flink_id": "v3_t1000_X", "path": ROOT / "datasets/v3_t1000/seed_42/dataset_X.csv"},
]

PARALLELISMS = [1, 4, 8, 12, 16]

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

results = []
total = len(DATASETS) * len(PARALLELISMS) * 2
count = 0

for p in PARALLELISMS:
    for ds in DATASETS:
        ds_id = ds["id"]
        flink_id = ds["flink_id"]
        
        # Determine specific optimal tradeoff params
        if "X" in ds_id:
            adwin_l = "0.001"
            rmsd_lc = "0.01"
            rmsd_ls = "0.75"
        else:
            adwin_l = "0.01"
            if ds_id == "v3-A":
                rmsd_lc = "0.05"
                rmsd_ls = "0.05"
            else:
                rmsd_lc = "0.01"
                rmsd_ls = "0.75"

        # 1. ADWIN-A
        count += 1
        print(f"[{count}/{total}] Running ADWIN-A on {ds_id} (P={p})")
        recreate_kafka_topic(p)
        publish_dataset(ds["path"], p)
        cmd = [
            JAVA_BIN, "-Xms4g", "-Xmx8g", "-XX:+UseG1GC", "-cp", CP,
            "streamspan.StreamSpanFlinkJob", "--dataset", flink_id, "--dataset-path", str(ds["path"]),
            "--window-size", "1000", "--parallelism", str(p), "--bootstrap-servers", "localhost:9092",
            "--topic", "signals-topic", "--group-id", f"grp-a-{time.time()}", "--serialization", "protobuf",
            "--enable-object-reuse", "true", "--evaluator", "watermark_only", "--pipeline", "adwin",
            "--mode", "ADWIN", "--adwin-delta-delta", "0.75", "--adwin-late-threshold", "0.1",
            "--warmup-completions", "2000"
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode == 0:
            m = parse_run_output(proc.stdout)
            results.append({
                "Dataset": ds_id, "Parallelism": p, "Algorithm": "Canonical ADWIN",
                "AWML_s": m["AWML_s"], "Drop_pct": m["Drop_pct"]
            })
            print(f"  -> AWML: {m['AWML_s']:.2f}s, Drop: {m['Drop_pct']:.2f}%")

        # 2. RMSD
        count += 1
        print(f"[{count}/{total}] Running RMSD on {ds_id} (P={p})")
        recreate_kafka_topic(p)
        publish_dataset(ds["path"], p)
        cmd = [
            JAVA_BIN, "-Xms4g", "-Xmx8g", "-XX:+UseG1GC", "-cp", CP,
            "streamspan.StreamSpanFlinkJob", "--dataset", flink_id, "--dataset-path", str(ds["path"]),
            "--window-size", "1000", "--parallelism", str(p), "--bootstrap-servers", "localhost:9092",
            "--topic", "signals-topic", "--group-id", f"grp-r-{time.time()}", "--serialization", "protobuf",
            "--enable-object-reuse", "true", "--evaluator", "watermark_only", "--pipeline", "rmsd_adwin",
            "--mode", "RMSD_ADWIN", "--rmsd-delta", "1.0", "--rmsd-delta-delta", "1.0",
            "--rmsd-ls", "0.01", "--rmsd-lc", "0.01", "--rmsd-tau-b", "0.98", 
            "--rmsd-warmup-completions", "2000", "--rmsd-span-percentile", "0.95"
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode == 0:
            m = parse_run_output(proc.stdout)
            results.append({
                "Dataset": ds_id, "Parallelism": p, "Algorithm": "Canonical RMSD",
                "AWML_s": m["AWML_s"], "Drop_pct": m["Drop_pct"]
            })
            print(f"  -> AWML: {m['AWML_s']:.2f}s, Drop: {m['Drop_pct']:.2f}%")

df = pd.DataFrame(results)
df.to_csv(CSV_PATH, index=False)
print("Finished scalability runs!")
