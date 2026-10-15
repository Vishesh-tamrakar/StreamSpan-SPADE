#!/bin/bash
# ==============================================================================
# StreamSpan Interactive Experiment & Pipeline Benchmark Menu
# ==============================================================================
# Dynamic dataset discovery, strategy selection, parallelism tuning, and
# structured CSV results generation.
# ==============================================================================

set -e

CDIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$CDIR"

# ------------------------------------------------------------------------------
# 1. Dynamic Java & Flink Environment Discovery
# ------------------------------------------------------------------------------
if [ -z "$JAVA_HOME" ]; then
    if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then
        export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
    elif command -v brew >/dev/null 2>&1 && [ -d "$(brew --prefix openjdk@17 2>/dev/null)/libexec/openjdk.jdk/Contents/Home" ]; then
        export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
    elif [ -d "/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home" ]; then
        export JAVA_HOME="/Library/Java/JavaVirtualMachines/openjdk-17.jdk/Contents/Home"
    elif [ -d "/usr/lib/jvm/java-17-openjdk" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk"
    elif [ -d "/usr/lib/jvm/java-17-openjdk-amd64" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"
    elif [ -d "/usr/lib/jvm/java-17-openjdk-arm64" ]; then
        export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-arm64"
    elif command -v java >/dev/null 2>&1; then
        JAVA_EXEC="$(which java)"
        JAVA_REAL="$(readlink -f "$JAVA_EXEC" 2>/dev/null || realpath "$JAVA_EXEC" 2>/dev/null || echo "$JAVA_EXEC")"
        export JAVA_HOME="$(dirname "$(dirname "$JAVA_REAL")")"
    fi
fi

if [ -n "$JAVA_HOME" ] && [ -d "$JAVA_HOME/bin" ]; then
    export PATH="$JAVA_HOME/bin:$PATH"
fi

# ------------------------------------------------------------------------------
# 2. Terminal UI Colors & Styling
# ------------------------------------------------------------------------------
BOLD="\033[1m"
GREEN="\033[0;32m"
BLUE="\033[0;34m"
CYAN="\033[0;36m"
YELLOW="\033[1;33m"
RED="\033[0;31m"
MAGENTA="\033[0;35m"
RESET="\033[0m"

clear 2>/dev/null || true
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo -e "${BOLD}${CYAN}      StreamSpan: Stream Benchmark & Watermark Evaluation Suite       ${RESET}"
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo -e " Root Directory: ${BLUE}${CDIR}${RESET}"
echo -e " Java Home:      ${BLUE}${JAVA_HOME:-System Default}${RESET}"
echo ""

# ------------------------------------------------------------------------------
# 3. Prerequisites Check & Auto-Setup
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[1/7] Checking Build & Kafka Broker Status...${RESET}"

if [ ! -f "$CDIR/streamspan.jar" ]; then
    echo -e "${YELLOW}streamspan.jar not found. Triggering automated build...${RESET}"
    ./build.sh
else
    echo -e " ${GREEN}✓ streamspan.jar is built and ready.${RESET}"
fi

# Check Kafka Broker
if nc -z localhost 9092 2>/dev/null; then
    echo -e " ${GREEN}✓ Kafka broker is active on port 9092.${RESET}"
else
    echo -e " ${YELLOW}! Kafka broker is not running.${RESET}"
    read -r -p " Would you like to start the Kafka KRaft broker now? [Y/n]: " START_KAFKA_INPUT
    START_KAFKA_INPUT="${START_KAFKA_INPUT:-Y}"
    if [[ "$START_KAFKA_INPUT" =~ ^[Yy]$ ]]; then
        echo -e "${BLUE}Starting Kafka broker...${RESET}"
        ./scripts/kafka/start_kafka.sh signals-topic 16
    else
        echo -e "${RED}Warning: Kafka is required for live pipeline execution.${RESET}"
    fi
fi
echo ""

# ------------------------------------------------------------------------------
# 4. Dynamic Dataset Discovery
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[2/7] Scanning Available Datasets in datasets/...${RESET}"
DATASETS_DIR="$CDIR/datasets"
if [ ! -d "$DATASETS_DIR" ]; then
    echo -e "${RED}ERROR: datasets directory not found at $DATASETS_DIR${RESET}"
    exit 1
fi

DISCOVERED_DATASETS=()
for d in "$DATASETS_DIR"/v*_t*; do
    if [ -d "$d" ]; then
        BASE_NAME="$(basename "$d")"
        DISCOVERED_DATASETS+=("$BASE_NAME")
    fi
done

if [ ${#DISCOVERED_DATASETS[@]} -eq 0 ]; then
    echo -e "${RED}ERROR: No benchmark datasets (e.g. v1_t1000) found in $DATASETS_DIR${RESET}"
    exit 1
fi

echo -e " ${GREEN}✓ Discovered ${#DISCOVERED_DATASETS[@]} dataset bundles:${RESET}"
for dname in "${DISCOVERED_DATASETS[@]}"; do
    echo -e "   • ${CYAN}${dname}${RESET}"
done
echo ""

# ------------------------------------------------------------------------------
# 5. Pipeline / Strategy Selection
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[3/7] Select Watermarking Strategy / Pipeline:${RESET}"
echo -e "  ${BOLD}1)${RESET} ${MAGENTA}SPADE${RESET}              (Proposed Algorithm - Span-Aware, Drop-Sensitive Adaptive Watermarking)"
echo -e "  ${BOLD}2)${RESET} ${BLUE}ADWIN Adaptive${RESET}     (Point-Event ADWIN Baseline)"
echo -e "  ${BOLD}3)${RESET} ${CYAN}GLOBAL_MAX_DELAY${RESET}   (Conservative Global Max Delay)"
echo -e "  ${BOLD}4)${RESET} ${CYAN}RUNNING_MAX_DELAY${RESET}  (Sliding Horizon Peak Delay)"
echo -e "  ${BOLD}5)${RESET} ${CYAN}FIXED_DELAY${RESET}        (500ms Constant Delay)"
echo -e "  ${BOLD}6)${RESET} ${CYAN}AVERAGE_DELAY${RESET}      (Running Mean Delay)"
echo -e "  ${BOLD}7)${RESET} ${GREEN}ZERO_RAW_DELAY${RESET}     (Instant 0-Delay Baseline)"
echo -e "  ${BOLD}8)${RESET} ${BOLD}${YELLOW}ALL Strategies${RESET}     (Execute all 7 active strategies in matrix)"
echo -e "  ${BOLD}9)${RESET} ${BOLD}${GREEN}Final Comparison${RESET}   (Execute SPADE vs ADWIN vs Baseline Benchmark)"
echo -e "  ${BOLD}10)${RESET} ${BOLD}${CYAN}Parameter Sweep${RESET}    (Execute SPADE & ADWIN Parameter Sweep Matrix)"
read -r -p " Enter choice [1-10] (Default: 8 - ALL): " STRATEGY_CHOICE
STRATEGY_CHOICE="${STRATEGY_CHOICE:-8}"

SELECTED_STRATEGY=""
case "$STRATEGY_CHOICE" in
    1) SELECTED_STRATEGY="SPADE" ;;
    2) SELECTED_STRATEGY="ADWIN" ;;
    3) SELECTED_STRATEGY="GLOBAL_MAX_DELAY" ;;
    4) SELECTED_STRATEGY="RUNNING_MAX_DELAY" ;;
    5) SELECTED_STRATEGY="FIXED_DELAY" ;;
    6) SELECTED_STRATEGY="AVERAGE_DELAY" ;;
    7) SELECTED_STRATEGY="ZERO_RAW_DELAY" ;;
    8) SELECTED_STRATEGY="ALL" ;;
    9)
        echo -e "\n${BOLD}${GREEN}Launching Final Comparison Benchmark (P=16, Partitions=16)...${RESET}\n"
        exec python3 scripts/canonical/run_final_comparison.py --execute
        ;;
    10)
        echo -e "\n${BOLD}${CYAN}Launching Parameter Sweep Matrix (P=16, Grid=canonical)...${RESET}\n"
        exec python3 scripts/canonical/run_t1000_sweep.py --grid canonical --parallelism 16
        ;;
    *) SELECTED_STRATEGY="ALL" ;;
esac
echo -e " Selected Strategy: ${BOLD}${CYAN}${SELECTED_STRATEGY}${RESET}\n"

# ------------------------------------------------------------------------------
# 6. Workload Scale Selection
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[4/7] Select Workload Scale:${RESET}"
echo -e "  ${BOLD}1)${RESET} ${CYAN}t1000${RESET}     (300,000 records / quick evaluation)"
echo -e "  ${BOLD}2)${RESET} ${CYAN}t1000000${RESET}  (300,000,000 records / production scale)"
echo -e "  ${BOLD}3)${RESET} ${BOLD}BOTH${RESET}      (Execute both t1000 and t1000000 scales)"
read -r -p " Enter choice [1-3] (Default: 1 - t1000): " SCALE_CHOICE
SCALE_CHOICE="${SCALE_CHOICE:-1}"

SELECTED_SCALE=""
case "$SCALE_CHOICE" in
    1) SELECTED_SCALE="t1000" ;;
    2) SELECTED_SCALE="t1000000" ;;
    3|*) SELECTED_SCALE="BOTH" ;;
esac
echo -e " Selected Scale: ${BOLD}${CYAN}${SELECTED_SCALE}${RESET}\n"

# ------------------------------------------------------------------------------
# 7. Scenario & Traffic Distribution Selection
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[5/7] Select Scenario & Traffic Distribution:${RESET}"
echo -e " Scenario:"
echo -e "  ${BOLD}1)${RESET} v1 (Uniform / Steady trace distribution)"
echo -e "  ${BOLD}2)${RESET} v2 (Shifted / Step delay distribution)"
echo -e "  ${BOLD}3)${RESET} v3 (High-variance / Dynamic drift distribution)"
echo -e "  ${BOLD}4)${RESET} ALL (v1, v2, v3)"
read -r -p " Enter scenario choice [1-4] (Default: 4 - ALL): " SCENARIO_CHOICE
SCENARIO_CHOICE="${SCENARIO_CHOICE:-4}"

SELECTED_SCENARIO=""
case "$SCENARIO_CHOICE" in
    1) SELECTED_SCENARIO="v1" ;;
    2) SELECTED_SCENARIO="v2" ;;
    3) SELECTED_SCENARIO="v3" ;;
    4|*) SELECTED_SCENARIO="ALL" ;;
esac

echo ""
echo -e " Traffic Distribution:"
echo -e "  ${BOLD}1)${RESET} A (Stationary traffic distribution)"
echo -e "  ${BOLD}2)${RESET} X (Bursty / heavy-tail traffic distribution)"
echo -e "  ${BOLD}3)${RESET} BOTH (A and X)"
read -r -p " Enter distribution choice [1-3] (Default: 3 - BOTH): " DIST_CHOICE
DIST_CHOICE="${DIST_CHOICE:-3}"

SELECTED_DIST=""
case "$DIST_CHOICE" in
    1) SELECTED_DIST="A" ;;
    2) SELECTED_DIST="X" ;;
    3|*) SELECTED_DIST="BOTH" ;;
esac
echo -e " Selected Scope: ${BOLD}${CYAN}Scenario=${SELECTED_SCENARIO}, Dist=${SELECTED_DIST}${RESET}\n"

# ------------------------------------------------------------------------------
# 8. Parallelism & Core Selection
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[6/7] Select Parallelism / Core Count:${RESET}"
echo -e "  ${BOLD}1)${RESET} 1  Core / Partition"
echo -e "  ${BOLD}2)${RESET} 4  Cores / Partitions"
echo -e "  ${BOLD}3)${RESET} 8  Cores / Partitions"
echo -e "  ${BOLD}4)${RESET} 12 Cores / Partitions"
echo -e "  ${BOLD}5)${RESET} 16 Cores / Partitions (Default full throughput)"
echo -e "  ${BOLD}6)${RESET} ALL (Scalability Sweep: 1, 4, 8, 12, and 16 cores)"
read -r -p " Enter choice [1-6] (Default: 5 - 16 cores): " PAR_CHOICE
PAR_CHOICE="${PAR_CHOICE:-5}"

SELECTED_PARALLELISM=16
RUN_ALL_PARALLELISM=false
case "$PAR_CHOICE" in
    1) SELECTED_PARALLELISM=1 ;;
    2) SELECTED_PARALLELISM=4 ;;
    3) SELECTED_PARALLELISM=8 ;;
    4) SELECTED_PARALLELISM=12 ;;
    5) SELECTED_PARALLELISM=16 ;;
    6) RUN_ALL_PARALLELISM=true ;;
    *) SELECTED_PARALLELISM=16 ;;
esac
if [ "$RUN_ALL_PARALLELISM" = true ]; then
    echo -e " Selected Parallelism: ${BOLD}${CYAN}Scalability Sweep (1, 4, 8, 12, 16 cores)${RESET}\n"
else
    echo -e " Selected Parallelism: ${BOLD}${CYAN}${SELECTED_PARALLELISM} cores / partitions${RESET}\n"
fi

# ------------------------------------------------------------------------------
# 9. Output Destination & Execution Mode
# ------------------------------------------------------------------------------
echo -e "${BOLD}${YELLOW}[7/7] Output Results CSV & Execution Mode:${RESET}"
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
DEFAULT_CSV="results/research/evaluation_results_${TIMESTAMP}.csv"
read -r -p " Enter Output CSV Path [Default: ${DEFAULT_CSV}]: " USER_CSV
OUTPUT_CSV="${USER_CSV:-$DEFAULT_CSV}"
mkdir -p "$(dirname "$OUTPUT_CSV")"

echo ""
echo -e " Execution Mode:"
echo -e "  ${BOLD}1)${RESET} ${GREEN}Live Execution${RESET} (Execute pipeline and save verified results)"
echo -e "  ${BOLD}2)${RESET} ${YELLOW}Dry Run${RESET}        (Audit matrix and dataset availability without executing)"
read -r -p " Enter choice [1-2] (Default: 1 - Live Execution): " EXEC_CHOICE
EXEC_CHOICE="${EXEC_CHOICE:-1}"

DRY_RUN_FLAG="--execute"
if [ "$EXEC_CHOICE" = "2" ]; then
    DRY_RUN_FLAG="--dry-run"
fi

# ------------------------------------------------------------------------------
# 10. Execution Summary & Launch
# ------------------------------------------------------------------------------
echo ""
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo -e "${BOLD}${CYAN}                       EXPERIMENT RUN SUMMARY                         ${RESET}"
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo -e " Strategy:        ${GREEN}${SELECTED_STRATEGY}${RESET}"
echo -e " Scale:           ${GREEN}${SELECTED_SCALE}${RESET}"
echo -e " Scenario:        ${GREEN}${SELECTED_SCENARIO}${RESET}"
echo -e " Distribution:    ${GREEN}${SELECTED_DIST}${RESET}"
echo -e " Parallelism:     ${GREEN}${SELECTED_PARALLELISM}${RESET}"
echo -e " Output CSV:      ${GREEN}${OUTPUT_CSV}${RESET}"
echo -e " Mode:            ${GREEN}${DRY_RUN_FLAG}${RESET}"
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo ""

read -r -p " Proceed with this run configuration? [Y/n]: " CONFIRM_RUN
CONFIRM_RUN="${CONFIRM_RUN:-Y}"
if [[ ! "$CONFIRM_RUN" =~ ^[Yy]$ ]]; then
    echo -e "${YELLOW}Execution cancelled by user.${RESET}"
    exit 0
fi

# Build CLI arguments array
SCALES_TO_RUN=()
if [ "$SELECTED_SCALE" = "BOTH" ]; then
    SCALES_TO_RUN=("t1000" "t1000000")
else
    SCALES_TO_RUN=("$SELECTED_SCALE")
fi

PAR_LIST=()
if [ "$RUN_ALL_PARALLELISM" = true ]; then
    PAR_LIST=(1 4 8 12 16)
else
    PAR_LIST=("$SELECTED_PARALLELISM")
fi

PYTHON_EXEC="python3"
if command -v python3 >/dev/null 2>&1; then
    PYTHON_EXEC="python3"
elif command -v python >/dev/null 2>&1; then
    PYTHON_EXEC="python"
fi

for scale in "${SCALES_TO_RUN[@]}"; do
    for par in "${PAR_LIST[@]}"; do
        echo -e "\n${BOLD}${BLUE}>>> Launching Matrix Run [Scale=${scale}, Parallelism=${par}]...${RESET}"
        
        CMD=("$PYTHON_EXEC" "scripts/canonical/run_research_experiment.py" "$DRY_RUN_FLAG" "--scale" "$scale" "--parallelism" "$par" "--output-csv" "$OUTPUT_CSV")
        
        if [ "$SELECTED_STRATEGY" != "ALL" ]; then
            CMD+=("--strategy" "$SELECTED_STRATEGY")
        fi
        if [ "$SELECTED_SCENARIO" != "ALL" ]; then
            CMD+=("--scenario" "$SELECTED_SCENARIO")
        fi
        if [ "$SELECTED_DIST" != "BOTH" ]; then
            CMD+=("--distribution" "$SELECTED_DIST")
        fi

        "${CMD[@]}"
    done
done

echo ""
echo -e "${BOLD}${GREEN}======================================================================${RESET}"
echo -e "${BOLD}${GREEN}                     RUN COMPLETED SUCCESSFULLY!                      ${RESET}"
echo -e "${BOLD}${GREEN}======================================================================${RESET}"
if [ -f "$OUTPUT_CSV" ]; then
    echo -e " Results saved to: ${BOLD}${CYAN}${OUTPUT_CSV}${RESET}"
    echo -e "\n${BOLD}Quick Summary of Generated Results:${RESET}"
    head -n 20 "$OUTPUT_CSV" | column -t -s, 2>/dev/null || head -n 20 "$OUTPUT_CSV"
fi
echo ""
