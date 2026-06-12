import os
import subprocess
import time
import yaml

BASE_DIR = os.getcwd()
CONFIG_PATH = os.path.join(BASE_DIR, "config.properties")
METRICS_PATH = os.path.join(BASE_DIR, "results", "verification_metrics.csv")

def update_config():
    props = {
        "watermark.strategy": "proposed",
        "run.id": "verification-run",
        "scenario.id": "A",
        "topics.input": "verification-topic",
        "window.size.ms": "1000",
        "adwin.delta": "0.1",
        "adwin.deltaDelta": "0.1",
        "threshold.l_s": "1.0",
        "threshold.l_c": "1.0",
        "threshold.tau": "0.5",
        "warmup.limit": "30",
        "max_event_size.enabled": "true",
        "kafka.bootstrap.servers": "localhost:9092",
        "metrics.path": METRICS_PATH,
        "flink.parallelism": "1"
    }
    with open(CONFIG_PATH, "w") as f:
        for k, v in props.items():
            f.write(f"{k}={v}\n")

print("Updating config...")
update_config()

print("Setting up topic...")
subprocess.run("/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/tools/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic verification-topic", shell=True, capture_output=True)
subprocess.run("/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/tools/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic verification-topic --partitions 1", shell=True)

print("Starting Flink Job...")
env = os.environ.copy()
env["FLINK_CONF_DIR"] = "/opt/flink/conf"
subprocess.run("./run.sh dependencies", shell=True, env=env)

print("Running DataGen for 1000 events...")
with open("DataGen/config.yaml", "r") as f:
    dg_config = yaml.safe_load(f)
dg_config["data"]["generator"]["num_events"] = 1000
dg_config["data"]["generator"]["scenario"] = "A"
dg_config["kafka"]["topic"] = "verification-topic"
with open("DataGen/config.yaml", "w") as f:
    yaml.dump(dg_config, f)

subprocess.run("python3 DataGen/KafkaGen.py", shell=True)

print("Waiting for processing to complete...")
time.sleep(15)

print("Cancelling Flink job...")
out = subprocess.run("/opt/flink/bin/flink list", shell=True, capture_output=True, text=True)
for line in out.stdout.split("\n"):
    if "RUNNING" in line:
        job_id = line.split()[3]
        subprocess.run(f"/opt/flink/bin/flink cancel {job_id}", shell=True)

print("Verifying metrics output...")
if os.path.exists(METRICS_PATH):
    print(f"PASS: Metrics file found at {METRICS_PATH}")
    with open(METRICS_PATH, "r") as f:
        lines = f.readlines()
        print(f"Metrics row count: {len(lines)}")
else:
    print(f"FAIL: Metrics file not found at {METRICS_PATH}")
