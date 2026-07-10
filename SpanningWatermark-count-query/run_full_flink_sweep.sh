#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

KAFKA_HOME="${KAFKA_HOME:-/tmp/kafka_2.13-3.9.1}"
KAFKA_CONFIG="${KAFKA_CONFIG:-$KAFKA_HOME/config/kraft/server.properties}"
FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export FLINK_CONF_DIR="${FLINK_CONF_DIR:-$ROOT_DIR/flink_conf}"
export FLINK_LOG_DIR="${FLINK_LOG_DIR:-/tmp/flink-log}"

DATASET_VERSIONS="${DATASET_VERSIONS:-v1,v2,v3}"
TABLE3_SCENARIOS="${TABLE3_SCENARIOS:-A,X}"
TABLE3_STRATEGIES="${TABLE3_STRATEGIES:-adwin,proposed}"

RUN_STAMP="$(date +%Y%m%d_%H%M%S)"
TABLE3_SWEEP_LABEL="${TABLE3_SWEEP_LABEL:-flink_manual_all_versions_ax_table3_sweep_$RUN_STAMP}"
TABLE3_PDF_BASENAME="${TABLE3_PDF_BASENAME:-${TABLE3_SWEEP_LABEL}_results.pdf}"
export DATASET_VERSIONS TABLE3_SCENARIOS TABLE3_STRATEGIES TABLE3_SWEEP_LABEL TABLE3_PDF_BASENAME

OUT_DIR="$ROOT_DIR/scratch/$TABLE3_SWEEP_LABEL"
RUN_LOG="$OUT_DIR/run.log"
STARTED_KAFKA=0
STARTED_FLINK=0

require_file() {
  local path="$1"
  local message="$2"
  if [[ ! -e "$path" ]]; then
    echo "ERROR: $message" >&2
    echo "Missing: $path" >&2
    exit 1
  fi
}

require_cmd() {
  local cmd="$1"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: command not found: $cmd" >&2
    exit 1
  fi
}

kafka_running() {
  pgrep -af 'kafka.Kafka' >/dev/null 2>&1
}

flink_running() {
  "$FLINK_HOME/bin/flink" list >/dev/null 2>&1
}

wait_for_kafka() {
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
      echo "Kafka is ready."
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Kafka did not become ready within 90 seconds." >&2
  echo "Check: /tmp/kafka-server.log" >&2
  exit 1
}

wait_for_flink() {
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if flink_running; then
      echo "Flink is ready."
      return 0
    fi
    sleep 2
  done
  echo "ERROR: Flink did not become ready within 90 seconds." >&2
  echo "Check logs under: $FLINK_LOG_DIR" >&2
  exit 1
}

cleanup() {
  local status=$?
  set +e
  if [[ "$STARTED_FLINK" == "1" ]]; then
    echo "Stopping Flink..."
    "$FLINK_HOME/bin/stop-cluster.sh"
  fi
  if [[ "$STARTED_KAFKA" == "1" ]]; then
    echo "Stopping Kafka..."
    "$KAFKA_HOME/bin/kafka-server-stop.sh"
  fi
  exit "$status"
}
trap cleanup EXIT

require_cmd javac
require_cmd jar
require_cmd python3
require_file "$KAFKA_HOME/bin/kafka-server-start.sh" "Kafka is not installed at KAFKA_HOME."
require_file "$KAFKA_HOME/bin/kafka-topics.sh" "Kafka tools are missing."
require_file "$KAFKA_HOME/bin/kafka-server-stop.sh" "Kafka stop script is missing."
require_file "$KAFKA_CONFIG" "Kafka KRaft config is missing."
require_file "$FLINK_HOME/bin/flink" "Flink is not installed at FLINK_HOME."
require_file "$FLINK_HOME/bin/start-cluster.sh" "Flink start script is missing."
require_file "$FLINK_HOME/bin/stop-cluster.sh" "Flink stop script is missing."
require_file "$ROOT_DIR/build.sh" "Project build script is missing."
require_file "$ROOT_DIR/scratch/run_flink_full_table3_sweep.py" "Flink sweep runner is missing."
require_file "$ROOT_DIR/replay_dataset_to_kafka.py" "Dataset replay script is missing."

mkdir -p "$FLINK_LOG_DIR" "$OUT_DIR"

echo "Working folder: $ROOT_DIR"
echo "Output folder:  $OUT_DIR"
echo "Datasets:       $DATASET_VERSIONS"
echo "Scenarios:      $TABLE3_SCENARIOS"
echo "Strategies:     $TABLE3_STRATEGIES"
echo

echo "Building span.jar..."
./build.sh

if kafka_running; then
  echo "Kafka is already running; this script will not stop it at the end."
else
  echo "Starting Kafka..."
  nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_CONFIG" > /tmp/kafka-server.log 2>&1 &
  STARTED_KAFKA=1
fi
wait_for_kafka

if flink_running; then
  echo "Flink is already running; this script will not stop it at the end."
else
  echo "Starting Flink..."
  "$FLINK_HOME/bin/start-cluster.sh"
  STARTED_FLINK=1
fi
wait_for_flink

echo
echo "Starting full Flink sweep. This may take several hours."
echo "Live log: $RUN_LOG"
echo

python3 "$ROOT_DIR/scratch/run_flink_full_table3_sweep.py" 2>&1 | tee "$RUN_LOG"

echo
echo "Run complete."
echo "PDF:     $OUT_DIR/$TABLE3_PDF_BASENAME"
echo "Summary: $OUT_DIR/results_summary.md"
echo "Rows:    $OUT_DIR/results_table.md"
echo "JSON:    $OUT_DIR/results.json"
echo "Log:     $RUN_LOG"
