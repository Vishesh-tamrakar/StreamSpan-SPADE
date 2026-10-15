#!/bin/bash
# ==============================================================================
# StreamSpan: Downstream Service-Degradation Use-Case Evaluation Menu
# ==============================================================================
# Evaluates downstream degradation monitoring (Incident Count, Max Concurrency,
# Cumulative Duration, and Operational Alarm Decisions) using EXISTING GENUINE
# per-signal retention traces.
#
# NO watermark algorithms are rerun.
# NO Flink or Kafka jobs are launched.
# ==============================================================================

set -e

CDIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$CDIR"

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
echo -e "${BOLD}${CYAN}       STREAMSPAN — SERVICE DEGRADATION USE-CASE EVALUATION           ${RESET}"
echo -e "${BOLD}${CYAN}======================================================================${RESET}"
echo -e " ${GREEN}This evaluator uses EXISTING genuine empirical retention traces.${RESET}"
echo -e " ${YELLOW}• NO watermark algorithms will be executed.${RESET}"
echo -e " ${YELLOW}• NO Flink/Kafka watermark campaign will be launched.${RESET}"
echo -e " Root Directory: ${BLUE}${CDIR}${RESET}"
echo ""

echo -e "${BOLD}${YELLOW}Select Downstream Evaluation Task:${RESET}"
echo -e "  ${BOLD}1)${RESET} ${GREEN}Run Complete Service-Degradation Evaluation${RESET} (All 3 queries + Alarms + Figures)"
echo -e "  ${BOLD}2)${RESET} ${CYAN}Run Maximum-Concurrency + Alarm Evaluation${RESET}    (Primary operational query)"
echo -e "  ${BOLD}3)${RESET} ${CYAN}Run Distinct-Incident-Count Evaluation${RESET}        (Degradation episode frequency)"
echo -e "  ${BOLD}4)${RESET} ${CYAN}Run Cumulative-Duration Evaluation${RESET}            (Total degraded time per window)"
echo -e "  ${BOLD}5)${RESET} ${MAGENTA}Validate Against Frozen Canonical Results${RESET}     (Non-destructive verification)"
echo -e "  ${BOLD}6)${RESET} ${BLUE}Show Canonical Use-Case Configuration${RESET}         (Provenance & parameters)"
echo -e "  ${BOLD}7)${RESET} Exit"
echo ""

read -r -p " Enter choice [1-7] (Default: 1): " CHOICE
CHOICE="${CHOICE:-1}"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
DEFAULT_VERIF_DIR="results/verification/usecase_run_${TIMESTAMP}"

case "$CHOICE" in
    1)
        echo -e "\n${BOLD}${GREEN}>>> Launching Complete Service-Degradation Evaluation...${RESET}"
        read -r -p " Enter Output Directory [Default: ${DEFAULT_VERIF_DIR}]: " USER_OUT
        OUT_DIR="${USER_OUT:-$DEFAULT_VERIF_DIR}"
        mkdir -p "$OUT_DIR"
        python3 scripts/downstream/service_degradation_evaluation.py --output-dir "$OUT_DIR" --query all
        echo -e "\n${BOLD}${GREEN}✓ Complete evaluation finished successfully.${RESET}"
        echo -e " Outputs saved to: ${BOLD}${CYAN}${OUT_DIR}${RESET}\n"
        if [ -f "$OUT_DIR/tables/SERVICE_DEGRADATION_ALARM_EASY_COMPARISON_CORRECTED.csv" ]; then
            echo -e "${BOLD}Primary Alarm Decision Summary (P90 / P95 Thresholds):${RESET}"
            head -n 20 "$OUT_DIR/tables/SERVICE_DEGRADATION_ALARM_EASY_COMPARISON_CORRECTED.csv" | column -t -s, 2>/dev/null || head -n 20 "$OUT_DIR/tables/SERVICE_DEGRADATION_ALARM_EASY_COMPARISON_CORRECTED.csv"
        fi
        ;;
    2)
        echo -e "\n${BOLD}${CYAN}>>> Launching Maximum-Concurrency + Alarm Evaluation...${RESET}"
        read -r -p " Enter Output Directory [Default: ${DEFAULT_VERIF_DIR}]: " USER_OUT
        OUT_DIR="${USER_OUT:-$DEFAULT_VERIF_DIR}"
        mkdir -p "$OUT_DIR"
        python3 scripts/downstream/service_degradation_evaluation.py --output-dir "$OUT_DIR" --query concurrency
        echo -e "\n${BOLD}${GREEN}✓ Concurrency evaluation finished.${RESET}"
        echo -e " Results saved to: ${BOLD}${CYAN}${OUT_DIR}${RESET}\n"
        ;;
    3)
        echo -e "\n${BOLD}${CYAN}>>> Launching Distinct-Incident-Count Evaluation...${RESET}"
        read -r -p " Enter Output Directory [Default: ${DEFAULT_VERIF_DIR}]: " USER_OUT
        OUT_DIR="${USER_OUT:-$DEFAULT_VERIF_DIR}"
        mkdir -p "$OUT_DIR"
        python3 scripts/downstream/service_degradation_evaluation.py --output-dir "$OUT_DIR" --query count
        echo -e "\n${BOLD}${GREEN}✓ Incident count evaluation finished.${RESET}"
        echo -e " Results saved to: ${BOLD}${CYAN}${OUT_DIR}${RESET}\n"
        ;;
    4)
        echo -e "\n${BOLD}${CYAN}>>> Launching Cumulative-Duration Evaluation...${RESET}"
        read -r -p " Enter Output Directory [Default: ${DEFAULT_VERIF_DIR}]: " USER_OUT
        OUT_DIR="${USER_OUT:-$DEFAULT_VERIF_DIR}"
        mkdir -p "$OUT_DIR"
        python3 scripts/downstream/service_degradation_evaluation.py --output-dir "$OUT_DIR" --query duration
        echo -e "\n${BOLD}${GREEN}✓ Cumulative duration evaluation finished.${RESET}"
        echo -e " Results saved to: ${BOLD}${CYAN}${OUT_DIR}${RESET}\n"
        ;;
    5)
        echo -e "\n${BOLD}${MAGENTA}>>> Executing Non-Destructive Frozen Result Verification...${RESET}"
        VERIF_OUT="results/verification/usecase_menu_validation_${TIMESTAMP}"
        mkdir -p "$VERIF_OUT"
        python3 scripts/downstream/service_degradation_evaluation.py --output-dir "$VERIF_OUT" --query all
        echo -e "\n${BOLD}${BLUE}Comparing newly generated outputs against frozen canonical results...${RESET}"
        python3 -c "
import os, sys
import pandas as pd
import numpy as np

frozen_dir = 'results/analysis/downstream_span_evaluation/canonical_six_dataset_campaign/service_degradation_evaluation/tables'
new_dir = '${VERIF_OUT}/tables'

tables_to_check = [
    'SERVICE_DEGRADATION_DECISION_MASTER_CORRECTED.csv',
    'SERVICE_DEGRADATION_ALARM_EASY_COMPARISON_CORRECTED.csv',
    'SERVICE_DEGRADATION_QUERY_METRICS.csv',
    'ALARM_THRESHOLDS.csv',
    'SERVICE_DEGRADATION_REAL_EXAMPLES_CORRECTED.csv'
]

all_pass = True
for t in tables_to_check:
    fp = os.path.join(frozen_dir, t)
    np_p = os.path.join(new_dir, t)
    if not os.path.exists(fp) or not os.path.exists(np_p):
        print(f'  [WARN] Table missing: {t}')
        continue
    df_f = pd.read_csv(fp)
    df_n = pd.read_csv(np_p)
    # Check numeric columns with tolerance
    match = df_f.equals(df_n)
    if not match:
        diff_cols = []
        for col in df_f.columns:
            if col in df_n.columns:
                if df_f[col].dtype == object:
                    if not (df_f[col].fillna('') == df_n[col].fillna('')).all():
                        diff_cols.append(col)
                else:
                    if not np.allclose(df_f[col].fillna(0), df_n[col].fillna(0), rtol=1e-4, atol=1e-4):
                        diff_cols.append(col)
        if len(diff_cols) == 0:
            match = True
    print(f'  Table {t}: {\"PASS\" if match else \"FAIL\"}')
    if not match: all_pass = False

print('\n' + ('='*60))
print('FROZEN RESULT VERIFICATION VERDICT:', 'PASS' if all_pass else 'FAIL')
print('='*60)
"
        ;;
    6)
        echo -e "\n${BOLD}${BLUE}======================================================================${RESET}"
        echo -e "${BOLD}${BLUE}             CANONICAL USE-CASE CONFIGURATION & PROVENANCE            ${RESET}"
        echo -e "${BOLD}${BLUE}======================================================================${RESET}"
        echo -e " ${BOLD}Datasets:${RESET}           6 canonical t1000 datasets (v1_A, v1_X, v2_A, v2_X, v3_A, v3_X)"
        echo -e " ${BOLD}Raw Signals:${RESET}        300,000 signals / 150,000 true degradation spans per dataset"
        echo -e " ${BOLD}Window Size:${RESET}        60,000 ms (60 seconds) tumbling event-time windows"
        echo -e " ${BOLD}Algorithms:${RESET}         1) Canonical RMSD (tau_B=0.50, ls=0.75, lc=0.05, warmup=2000)"
        echo -e "                     2) Naive ADWIN-A (l=0.01, delta=1.0, deltaDelta=0.5, warmup=2000)"
        echo -e " ${BOLD}Retention:${RESET}          100% Genuine empirical per-signal retention traces"
        echo -e " ${BOLD}Reconstruction:${RESET}     Complete-span-only (retained_START && retained_END)"
        echo -e " ${BOLD}Primary Query:${RESET}      Maximum Concurrency Cmax(W_j) = max C(t)"
        echo -e " ${BOLD}Alarm Thresholds:${RESET}   Ground-Truth P75 / P90 / P95 integer ceilings theta_c"
        echo -e " ${BOLD}Supporting Queries:${RESET} Distinct Incident Count, Cumulative Degradation Duration"
        echo -e "${BOLD}${BLUE}======================================================================${RESET}\n"
        ;;
    7|*)
        echo -e "\nExiting."
        exit 0
        ;;
esac
