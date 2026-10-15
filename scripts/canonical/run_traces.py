import subprocess
import os
import sys
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

def _detect_java_bin() -> str:
    env_jh = os.environ.get("JAVA_HOME")
    if env_jh and (Path(env_jh) / "bin" / "java").exists():
        return str(Path(env_jh) / "bin" / "java")
    candidates = [
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home/bin/java",
        "/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home/bin/java",
        "/usr/lib/jvm/java-17-openjdk/bin/java",
        "/usr/lib/jvm/java-17-openjdk-amd64/bin/java",
        "/usr/lib/jvm/java-17-openjdk-arm64/bin/java",
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    sys_java = subprocess.run(["which", "java"], capture_output=True, text=True).stdout.strip()
    if sys_java and os.path.exists(sys_java):
        return sys_java
    return "java"

def _detect_flink_lib() -> str:
    env_fh = os.environ.get("FLINK_HOME")
    if env_fh and (Path(env_fh) / "lib").is_dir():
        return str(Path(env_fh) / "lib" / "*")
    candidates = [
        Path.home() / ".flink" / "lib",
        Path("/opt/flink/lib"),
        Path("/opt/homebrew/opt/apache-flink/libexec/lib"),
        Path("/usr/local/opt/apache-flink/libexec/lib")
    ]
    for c in candidates:
        if c.is_dir():
            return str(c / "*")
    return str(Path.home() / ".flink" / "lib" / "*")

JAVA_BIN = _detect_java_bin()
JAVA_HOME = str(Path(JAVA_BIN).parent.parent)
os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["PATH"] = f"{JAVA_HOME}/bin:{os.environ.get('PATH', '')}"

FLINK_LIB = _detect_flink_lib()

# Ensure streamspan.jar exists
if not (ROOT / "streamspan.jar").is_file():
    print("[INFO] streamspan.jar not found. Triggering automated build...")
    build_script = ROOT / "build.sh"
    if build_script.is_file():
        subprocess.run(["bash", str(build_script)], cwd=str(ROOT), check=True)
    else:
        raise FileNotFoundError(f"Build script not found at {build_script}")

CP = f"{ROOT}/streamspan.jar:{FLINK_LIB}:{ROOT}/dependencies/*"

import argparse

parser = argparse.ArgumentParser(description="Generate empirical retention traces")
parser.add_argument("--scale", type=str, choices=["t1000", "t1000000"], default="t1000", help="Dataset scale")
args = parser.parse_args()

SCALE = args.scale

DATASETS = [
    f"v1_{SCALE}/seed_42/dataset_A.csv",
    f"v1_{SCALE}/seed_42/dataset_X.csv",
    f"v2_{SCALE}/seed_42/dataset_A.csv",
    f"v2_{SCALE}/seed_42/dataset_X.csv",
    f"v3_{SCALE}/seed_42/dataset_A.csv",
    f"v3_{SCALE}/seed_42/dataset_X.csv",
]

CONFIGURATIONS = [
    {
        "id": "RMSD_ADWIN",
        "pipeline": "rmsd_adwin",
        "mode": "RMSD_ADWIN",
        "name": "Canonical RMSD",
        "extra": ["--spade-tau-b", "0.50", "--spade-ls", "0.01", "--spade-lc", "0.05", "--spade-delta-delta", "1.0", "--warmup-completions", "2000"]
    },
    {
        "id": "ADWIN",
        "pipeline": "adwin",
        "mode": "ADWIN",
        "name": "Naive ADWIN-A",
        "extra": ["--adwin-delta", "1.0", "--adwin-delta-delta", "0.50", "--adwin-late-threshold", "0.01", "--warmup-completions", "2000"]
    },
    {
        "id": "FIXED_DELAY",
        "pipeline": "baseline",
        "mode": "FIXED_DELAY",
        "name": "Fixed Delay (500ms)",
        "extra": ["--constant-delay", "500", "--warmup-completions", "2000"]
    },
    {
        "id": "ZERO_RAW_DELAY",
        "pipeline": "baseline",
        "mode": "ZERO_RAW_DELAY",
        "name": "Zero Raw Delay",
        "extra": ["--warmup-completions", "2000"]
    },
    {
        "id": "RUNNING_MAX_DELAY",
        "pipeline": "baseline",
        "mode": "RUNNING_MAX_DELAY",
        "name": "Running Max Delay",
        "extra": ["--warmup-completions", "2000"]
    },
    {
        "id": "GLOBAL_MAX_DELAY",
        "pipeline": "baseline",
        "mode": "GLOBAL_MAX_DELAY",
        "name": "Global Max Delay",
        "extra": ["--warmup-completions", "2000"]
    },
    {
        "id": "AVERAGE_DELAY",
        "pipeline": "baseline",
        "mode": "AVERAGE_DELAY",
        "name": "Average Delay",
        "extra": ["--warmup-completions", "2000"]
    }
]

def recreate_kafka_topic(topic="signals-topic", partitions=16):
    env = os.environ.copy()
    env["JAVA_HOME"] = JAVA_HOME
    cmd = f'bash "{ROOT}/scripts/kafka/start_kafka.sh" "{topic}" {partitions}'
    rc = subprocess.run(cmd, shell=True, cwd=str(ROOT), env=env, capture_output=True, text=True)
    if rc.returncode != 0:
        print(f"[FATAL] Failed to recreate topic '{topic}': {rc.stderr.strip()}")
        sys.exit(1)

def publish_dataset_to_kafka(dataset_path, topic="signals-topic", partitions=16):
    cmd = [
        JAVA_BIN,
        "-Xms2g", "-Xmx4g",
        "-cp", CP,
        "streamspan.common.KafkaSignalProducer",
        str(dataset_path),
        topic,
        "localhost:9092",
        "1",              # acks
        "65536",          # batchSize 64KB
        "5",              # lingerMs
        "none",           # compression
        str(partitions),  # threads
        "protobuf"        # serialization
    ]
    p = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True)
    if p.returncode != 0:
        print(f"[FATAL] Kafka producer failed with code {p.returncode}: {p.stderr[:500]}")
        sys.exit(1)

import uuid

manifest_entries = []

for ds in DATASETS:
    ds_name = ds.split('/')[0] + "_" + ds.split('_')[-1].split('.')[0]
    ds_path = str(ROOT / "datasets" / ds)
    
    print(f"\n=======================================================")
    print(f"Publishing dataset {ds_name} to Kafka 'signals-topic'...")
    print(f"=======================================================")
    recreate_kafka_topic("signals-topic", 16)
    publish_dataset_to_kafka(ds_path, "signals-topic", 16)
    
    for cfg in CONFIGURATIONS:
        algo_id = cfg["id"]
        mode = cfg["mode"]
        pipeline = cfg["pipeline"]
        name = cfg["name"]
        extra = cfg["extra"]
        
        trace_rel_dir = f"retention_traces/{ds_name}/{algo_id}"
        trace_dir = str(ROOT / f"results/analysis/downstream_span_evaluation/canonical_six_dataset_campaign/{trace_rel_dir}")
        os.makedirs(trace_dir, exist_ok=True)
        
        manifest_entries.append({
            "dataset": ds_name,
            "algorithm": name,
            "algorithm_id": algo_id,
            "trace_dir": trace_rel_dir
        })
        
        group_id = f"trace-{ds_name}-{algo_id.lower()}-{uuid.uuid4().hex[:8]}"
        cmd = [
            JAVA_BIN, "-cp", CP, "streamspan.StreamSpanFlinkJob",
            "--pipeline", pipeline,
            "--mode", mode,
            "--dataset", ds_name,
            "--dataset-path", ds_path,
            "--window-size", "1000",
            "--parallelism", "16",
            "--bootstrap-servers", "localhost:9092",
            "--topic", "signals-topic",
            "--group-id", group_id,
            "--serialization", "protobuf",
            "--enable-object-reuse", "true",
            "--evaluator", "watermark_only",
            "--retention-trace", "true",
            "--retention-trace-dir", trace_dir,
        ] + extra
        
        print(f"Running {algo_id} on {ds_name}...")
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0:
            print(f"Error running {algo_id} on {ds_name}:")
            print(res.stderr)
            sys.exit(1)

manifest_path = ROOT / "results/analysis/downstream_span_evaluation/canonical_six_dataset_campaign/CAMPAIGN_EXECUTION_MANIFEST.json"
manifest_path.parent.mkdir(parents=True, exist_ok=True)
with open(manifest_path, "w") as f:
    json.dump(manifest_entries, f, indent=2)

print("\nAll 42 traces and CAMPAIGN_EXECUTION_MANIFEST.json successfully generated!")
