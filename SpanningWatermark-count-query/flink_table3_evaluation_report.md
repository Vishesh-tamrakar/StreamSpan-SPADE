# Flink Table-3 Parameter Sweep & Quality Evaluation Report

This report presents the findings from the comprehensive multi-dimensional parameter sweep evaluating the **Naive ADWIN Flink baseline** against the **Proposed RMSD Flink strategy** under identical Kafka/Flink configurations.

## 1. Delay vs. Drop Rate Tradeoffs

The following figures visualize the tradeoff curves and Pareto frontiers for both strategies across stable (Scenario A) and unstable (Scenario X) delay conditions.

### Scenario A: Stable Delay

![Delay vs Drop Scenario A](benchmark_plots/delay_vs_drop_scenario_A.png)

### Scenario X: Unstable Delay Spikes

![Delay vs Drop Scenario X](benchmark_plots/delay_vs_drop_scenario_X.png)

## 2. Flink Throughput vs. Drift Detection Frequency

The following figures demonstrate the computational overhead of ADWIN2 drift detection on Flink's real-time throughput. Larger ADWIN2 windows lead to search bottlenecks during drift checks.

### Scenario A

![Throughput vs Drift Scenario A](benchmark_plots/tput_vs_drift_scenario_A.png)

### Scenario X

![Throughput vs Drift Scenario X](benchmark_plots/tput_vs_drift_scenario_X.png)

## 3. Scientific Verification & Anomaly Audit

Analyzed **93** completed configurations.

### [WARNING] Found **46** potential anomalies or edge-case behaviors:

| Strategy | Scenario | Delta | Win | l_s / l_c | Tau | Anomaly Type | Description |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| adwin | A | 0.1 | 100 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 19700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.1 | 100 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 19700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.1 | 100 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 19700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.1 | 1000 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 19700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.1 | 1000 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 19700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.1 | 1000 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 100 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 100 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 100 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 1000 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 1000 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.05 | 1000 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 100 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 100 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 100 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 1000 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 1000 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | A | 0.01 | 1000 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| adwin | X | 1.0 | 100 | 1.0/1.0 | 0.5 | **Frequent Drifts** | High drift count of 519 detected across slots. This suggests ADWIN2 is overly sensitive under current settings (e.g. delta=1.0). |
| adwin | X | 1.0 | 1000 | 1.0/1.0 | 0.5 | **Frequent Drifts** | High drift count of 513 detected across slots. This suggests ADWIN2 is overly sensitive under current settings (e.g. delta=1.0). |
| adwin | X | 1.0 | 1000 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| adwin | X | 1.0 | 1000 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| adwin | X | 0.1 | 100 | 1.0/1.0 | 0.5 | **Frequent Drifts** | High drift count of 1079 detected across slots. This suggests ADWIN2 is overly sensitive under current settings (e.g. delta=0.1). |
| adwin | X | 0.01 | 1000 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9300 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 1.0/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9350 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 1.0/1.0 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 7150 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 100 | 1.0/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 6250 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 1.0/0.1 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 6700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.1) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 100 | 1.0/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 7650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.1/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 6700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.1/0.1 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 8900 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.1) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.1/0.01 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 7350 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.01) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.01/1.0 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 7850 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=1.0) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.01/0.1 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 6900 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.1) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.01/0.1 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 6150 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.1) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 100 | 0.01/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 6300 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.01, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 1000 | 1.0/1.0 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 6450 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=1.0) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 1000 | 1.0/0.1 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 8750 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.1) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 1000 | 1.0/0.01 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 7650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.01) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 1000 | 1.0/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=1.0, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/1.0 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=1.0) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/1.0 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=1.0) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/1.0 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 5600 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=1.0) or incompleteness tau=0.1 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/0.01 | 1.0 | **Window Stagnation** | Zero window fires occurred despite processing 7700 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.01) or incompleteness tau=1.0 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/0.01 | 0.5 | **Window Stagnation** | Zero window fires occurred despite processing 9650 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.01) or incompleteness tau=0.5 blocking advancement. |
| proposed | A | 1.0 | 1000 | 0.1/0.01 | 0.1 | **Window Stagnation** | Zero window fires occurred despite processing 9000 signals. The watermark was completely held back, likely due to overly restrictive lateness gates (l_s=0.1, l_c=0.01) or incompleteness tau=0.1 blocking advancement. |



## 4. Pareto Frontier Analysis & Recommendations

## Scenario A

### Pareto-Optimal Configurations for Proposed RMSD:

| Delta | Window (ms) | l_s | l_c | tau | Avg Delay (ms) | Dropped (%) | Throughput (sig/s) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1.0 | 100 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 20606 |
| 1.0 | 100 | 1.0 | 1.0 | 0.1 | 0.0 | 0.00% | 23260 |
| 1.0 | 100 | 1.0 | 0.1 | 0.5 | 0.0 | 0.00% | 18899 |
| 1.0 | 100 | 1.0 | 0.1 | 0.1 | 0.0 | 0.00% | 17863 |
| 1.0 | 100 | 1.0 | 0.01 | 0.5 | 0.0 | 0.00% | 20720 |
| 1.0 | 100 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 20278 |
| 1.0 | 100 | 0.1 | 0.1 | 0.1 | 0.0 | 0.00% | 22117 |
| 1.0 | 100 | 0.1 | 0.01 | 1.0 | 0.0 | 0.00% | 21633 |
| 1.0 | 100 | 0.01 | 1.0 | 1.0 | 0.0 | 0.00% | 19472 |
| 1.0 | 100 | 0.01 | 0.1 | 1.0 | 0.0 | 0.00% | 20073 |
| 1.0 | 100 | 0.01 | 0.1 | 0.5 | 0.0 | 0.00% | 19537 |
| 1.0 | 100 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 21765 |
| 1.0 | 1000 | 1.0 | 1.0 | 0.1 | 0.0 | 0.00% | 19083 |
| 1.0 | 1000 | 1.0 | 0.1 | 0.1 | 0.0 | 0.00% | 21329 |
| 1.0 | 1000 | 1.0 | 0.01 | 1.0 | 0.0 | 0.00% | 23952 |
| 1.0 | 1000 | 1.0 | 0.01 | 0.5 | 0.0 | 0.00% | 20038 |
| 1.0 | 1000 | 0.1 | 1.0 | 1.0 | 0.0 | 0.00% | 15488 |
| 1.0 | 1000 | 0.1 | 1.0 | 0.5 | 0.0 | 0.00% | 16161 |
| 1.0 | 1000 | 0.1 | 1.0 | 0.1 | 0.0 | 0.00% | 17304 |
| 1.0 | 1000 | 0.1 | 0.01 | 1.0 | 0.0 | 0.00% | 21724 |
| 1.0 | 1000 | 0.1 | 0.01 | 0.5 | 0.0 | 0.00% | 17110 |
| 1.0 | 1000 | 0.1 | 0.01 | 0.1 | 0.0 | 0.00% | 19367 |

## Scenario X




## 5. Exhaustive Sweep Table (Flink Execution)

| Strategy | Scenario | Delta | Window | l_s | l_c | tau | Delay (ms) | Dropped % | Tput (sig/s) | Drifts | Fires |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ADWIN | A | 1.0 | 100 | 1.0 | 1.0 | 0.5 | 372.7 | 0.00% | 467 | 229 | 97 |
| ADWIN | A | 1.0 | 100 | 0.1 | 0.1 | 0.5 | 398.6 | 0.00% | 468 | 163 | 89 |
| ADWIN | A | 1.0 | 100 | 0.01 | 0.01 | 0.5 | 397.2 | 0.00% | 451 | 108 | 92 |
| ADWIN | A | 1.0 | 1000 | 1.0 | 1.0 | 0.5 | 101.1 | 0.00% | 464 | 166 | 9 |
| ADWIN | A | 1.0 | 1000 | 0.1 | 0.1 | 0.5 | 236.4 | 0.00% | 448 | 146 | 9 |
| ADWIN | A | 1.0 | 1000 | 0.01 | 0.01 | 0.5 | 250.4 | 0.00% | 468 | 196 | 9 |
| ADWIN | A | 0.1 | 100 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 477 | 0 | 0 |
| ADWIN | A | 0.1 | 100 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 449 | 0 | 0 |
| ADWIN | A | 0.1 | 100 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 464 | 0 | 0 |
| ADWIN | A | 0.1 | 1000 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 460 | 0 | 0 |
| ADWIN | A | 0.1 | 1000 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 468 | 0 | 0 |
| ADWIN | A | 0.1 | 1000 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 210 | 0 | 0 |
| ADWIN | A | 0.05 | 100 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 235 | 0 | 0 |
| ADWIN | A | 0.05 | 100 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 236 | 0 | 0 |
| ADWIN | A | 0.05 | 100 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 231 | 0 | 0 |
| ADWIN | A | 0.05 | 1000 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 235 | 0 | 0 |
| ADWIN | A | 0.05 | 1000 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 228 | 0 | 0 |
| ADWIN | A | 0.05 | 1000 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 235 | 0 | 0 |
| ADWIN | A | 0.01 | 100 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 233 | 0 | 0 |
| ADWIN | A | 0.01 | 100 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 233 | 0 | 0 |
| ADWIN | A | 0.01 | 100 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 234 | 0 | 0 |
| ADWIN | A | 0.01 | 1000 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 234 | 0 | 0 |
| ADWIN | A | 0.01 | 1000 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 231 | 0 | 0 |
| ADWIN | A | 0.01 | 1000 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 237 | 0 | 0 |
| ADWIN | X | 1.0 | 100 | 1.0 | 1.0 | 0.5 | 60.6 | 21.05% | 242 | 519 | 52 |
| ADWIN | X | 1.0 | 100 | 0.1 | 0.1 | 0.5 | 27.5 | 17.42% | 236 | 434 | 42 |
| ADWIN | X | 1.0 | 100 | 0.01 | 0.01 | 0.5 | 37.0 | 18.41% | 245 | 461 | 40 |
| ADWIN | X | 1.0 | 1000 | 1.0 | 1.0 | 0.5 | 0.0 | 21.01% | 233 | 513 | 0 |
| ADWIN | X | 1.0 | 1000 | 0.1 | 0.1 | 0.5 | 0.0 | 18.55% | 238 | 441 | 0 |
| ADWIN | X | 1.0 | 1000 | 0.01 | 0.01 | 0.5 | 37.8 | 18.48% | 240 | 407 | 11 |
| ADWIN | X | 0.1 | 100 | 1.0 | 1.0 | 0.5 | 7755.5 | 9.85% | 10879 | 1079 | 2173 |
| ADWIN | X | 0.1 | 100 | 0.1 | 0.1 | 0.5 | 200.3 | 20.41% | 421 | 191 | 48 |
| ADWIN | X | 0.1 | 100 | 0.01 | 0.01 | 0.5 | 187.2 | 20.15% | 402 | 195 | 48 |
| ADWIN | X | 0.1 | 1000 | 1.0 | 1.0 | 0.5 | 13.5 | 19.98% | 361 | 253 | 12 |
| ADWIN | X | 0.1 | 1000 | 0.1 | 0.1 | 0.5 | 153.9 | 17.59% | 339 | 146 | 12 |
| ADWIN | X | 0.1 | 1000 | 0.01 | 0.01 | 0.5 | 306.2 | 20.41% | 370 | 177 | 12 |
| ADWIN | X | 0.05 | 100 | 1.0 | 1.0 | 0.5 | 225.8 | 19.54% | 368 | 222 | 52 |
| ADWIN | X | 0.05 | 100 | 0.1 | 0.1 | 0.5 | 184.8 | 13.63% | 256 | 110 | 48 |
| ADWIN | X | 0.05 | 100 | 0.01 | 0.01 | 0.5 | 199.6 | 19.41% | 353 | 176 | 48 |
| ADWIN | X | 0.05 | 1000 | 1.0 | 1.0 | 0.5 | 199.5 | 19.53% | 389 | 219 | 12 |
| ADWIN | X | 0.05 | 1000 | 0.1 | 0.1 | 0.5 | 400.0 | 19.43% | 398 | 174 | 2 |
| ADWIN | X | 0.05 | 1000 | 0.01 | 0.01 | 0.5 | 324.9 | 17.73% | 241 | 107 | 12 |
| ADWIN | X | 0.01 | 100 | 1.0 | 1.0 | 0.5 | 181.8 | 18.39% | 414 | 182 | 48 |
| ADWIN | X | 0.01 | 100 | 0.1 | 0.1 | 0.5 | 159.9 | 18.26% | 409 | 147 | 48 |
| ADWIN | X | 0.01 | 100 | 0.01 | 0.01 | 0.5 | 183.5 | 16.42% | 354 | 114 | 48 |
| ADWIN | X | 0.01 | 1000 | 1.0 | 1.0 | 0.5 | 262.9 | 18.83% | 421 | 180 | 12 |
| ADWIN | X | 0.01 | 1000 | 0.1 | 0.1 | 0.5 | 165.9 | 19.12% | 412 | 135 | 12 |
| ADWIN | X | 0.01 | 1000 | 0.01 | 0.01 | 0.5 | 0.0 | 19.25% | 415 | 136 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 1.0 | 1.0 | 139.0 | 0.00% | 10469 | 43 | 3 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 1.0 | 0.5 | 0.0 | 0.00% | 20606 | 51 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 1.0 | 0.1 | 0.0 | 0.00% | 23260 | 69 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.1 | 1.0 | 102.0 | 0.00% | 24517 | 30 | 3 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.1 | 0.5 | 0.0 | 0.00% | 18899 | 7 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.1 | 0.1 | 0.0 | 0.00% | 17863 | 78 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.01 | 1.0 | 117.0 | 0.00% | 13352 | 74 | 3 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.01 | 0.5 | 0.0 | 0.00% | 20720 | 50 | 0 |
| PROPOSED | A | 1.0 | 100 | 1.0 | 0.01 | 0.1 | 117.0 | 0.00% | 14066 | 65 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 1.0 | 1.0 | 136.0 | 0.00% | 16319 | 40 | 2 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 1.0 | 0.5 | 122.0 | 0.00% | 15888 | 9 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 1.0 | 0.1 | 147.0 | 0.00% | 13739 | 69 | 2 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.1 | 1.0 | 136.0 | 0.00% | 15477 | 52 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.1 | 0.5 | 0.0 | 0.00% | 20278 | 45 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.1 | 0.1 | 0.0 | 0.00% | 22117 | 36 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.01 | 1.0 | 0.0 | 0.00% | 21633 | 67 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.01 | 0.5 | 130.0 | 0.00% | 16961 | 69 | 2 |
| PROPOSED | A | 1.0 | 100 | 0.1 | 0.01 | 0.1 | 134.0 | 0.00% | 20004 | 61 | 2 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 1.0 | 1.0 | 0.0 | 0.00% | 19472 | 75 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 1.0 | 0.5 | 158.0 | 0.00% | 13750 | 50 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 1.0 | 0.1 | 152.0 | 0.00% | 16584 | 61 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.1 | 1.0 | 0.0 | 0.00% | 20073 | 45 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.1 | 0.5 | 0.0 | 0.00% | 19537 | 24 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.1 | 0.1 | 141.0 | 0.00% | 19207 | 66 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.01 | 1.0 | 150.0 | 0.00% | 12505 | 63 | 3 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.01 | 0.5 | 0.0 | 0.00% | 21765 | 75 | 0 |
| PROPOSED | A | 1.0 | 100 | 0.01 | 0.01 | 0.1 | 138.0 | 0.00% | 19049 | 54 | 2 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 1.0 | 1.0 | 49.0 | 0.00% | 16458 | 37 | 1 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 1.0 | 0.5 | 97.0 | 0.00% | 14938 | 74 | 1 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 1.0 | 0.1 | 0.0 | 0.00% | 19083 | 52 | 0 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.1 | 1.0 | 61.0 | 0.00% | 13071 | 73 | 1 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.1 | 0.5 | 55.0 | 0.00% | 14865 | 77 | 1 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.1 | 0.1 | 0.0 | 0.00% | 21329 | 46 | 0 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.01 | 1.0 | 0.0 | 0.00% | 23952 | 42 | 0 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.01 | 0.5 | 0.0 | 0.00% | 20038 | 63 | 0 |
| PROPOSED | A | 1.0 | 1000 | 1.0 | 0.01 | 0.1 | 1064.0 | 0.00% | 23434 | 230 | 14 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 1.0 | 1.0 | 0.0 | 0.00% | 15488 | 74 | 0 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 1.0 | 0.5 | 0.0 | 0.00% | 16161 | 73 | 0 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 1.0 | 0.1 | 0.0 | 0.00% | 17304 | 40 | 0 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.1 | 1.0 | 52.0 | 0.00% | 13493 | 52 | 1 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.1 | 0.5 | 74.0 | 0.00% | 16368 | 77 | 1 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.1 | 0.1 | 76.0 | 0.00% | 13315 | 69 | 1 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.01 | 1.0 | 0.0 | 0.00% | 21724 | 57 | 0 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.01 | 0.5 | 0.0 | 0.00% | 17110 | 58 | 0 |
| PROPOSED | A | 1.0 | 1000 | 0.1 | 0.01 | 0.1 | 0.0 | 0.00% | 19367 | 61 | 0 |

