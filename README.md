# Dynamic Watermarking Framework for Out-of-Order Spanning Event Streams

This repository provides a research-grade streaming pipeline and watermark evaluation framework built on **Apache Flink** and **Apache Kafka (KRaft)**. It is designed to evaluate, compare, and optimize adaptive span watermarking algorithms against conventional heuristics across diverse out-of-order event distributions, burst patterns, and structural drift scenarios.

For more details regarding the generation of spanning events datasets and their methodology, please refer to: [https://anonymous.4open.science/r/Span-Data-Generator/](https://anonymous.4open.science/r/Span-Data-Generator/)

---

## 1. Prerequisites & Installation

The framework is portable across **Linux** (Ubuntu, Debian, RHEL/CentOS) and **macOS** (Apple Silicon / Intel). All script execution paths dynamically resolve relative to the repository root without machine-specific hardcoded locations.

### System Requirements

1. **Java Development Kit (JDK 17)**:
   * **Ubuntu / Debian**: `sudo apt install openjdk-17-jdk`
   * **macOS**: `brew install openjdk@17`
   * Verify via: `java -version` (should report Java 17).
2. **Apache Flink (1.17.x or 1.18.x)**:
   * Download and unpack the binary tarball from [Apache Flink Downloads](https://flink.apache.org/downloads/).
   * Either set `export FLINK_HOME=/path/to/flink` or place the Flink libraries in `~/.flink/lib` or `/opt/flink/lib`.
   * On macOS via Homebrew: `brew install apache-flink`.
3. **Python (3.9+) & Required Libraries**:
   * Install the benchmark evaluation dependencies:
     ```bash
     pip install -r requirements.txt
     ```
4. **Apache Kafka (KRaft mode)**:
   * Kafka 3.4+ running on `localhost:9092`.
   * The benchmark runner automatically detects and initializes the broker, or you can run an existing Kafka broker.

---

## 2. Quickstart & Execution Workflow

> **Execution Order Notice**: It is recommended to run **`./run_menu.sh`** first, followed by **`./run_usecase_menu.sh`**.
> - **`./run_menu.sh`** executes the live Kafka-Flink streaming benchmark matrix to establish baseline throughput, watermark latency (AWML), and signal retention.
> - **`./run_usecase_menu.sh`** evaluates downstream application impacts (span reconstruction, Complete Span Retention CSR %, query errors, and SLA alarms). While it is self-healing (it will automatically call `scripts/canonical/run_traces.py` to regenerate retention traces if needed), running `run_menu.sh` first ensures you have the complete live streaming benchmark metrics.

### Step 1: Build the Pipeline JAR (Optional — Auto-Built if Missing)
```bash
./build.sh
```
*Compiles all Java sources under `src/` using OpenJDK 17 and packages the application binary (`streamspan.jar`). If this file is missing, the execution scripts will automatically invoke `./build.sh` on demand.*

### Step 2: Run Live Watermark Streaming Benchmarks
```bash
./run_menu.sh
```
*Launches an interactive menu to configure and execute watermark algorithms, benchmark dataset scopes ($v_1, v_2, v_3$), traffic distributions (Stationary $A$ vs. Bursty $X$), and subtask parallelisms ($P \in \{1, 4, 8, 12, 16\}$). Automatically verifies and manages the local Kafka KRaft broker.*

### Step 3: Run Downstream Use-Case Evaluations (Queries & Alarms)
```bash
./run_usecase_menu.sh
```
*Evaluates downstream temporal queries (Distinct-Incident Counts, Maximum Concurrency, Cumulative Durations) and threshold-based operational incident alarms ($P75, P90, P95$) using genuine empirical retention traces. Self-heals by regenerating traces automatically if needed.*

### Step 4: Regenerate Publication Figures
```bash
python3 scripts/publication/plot_four_cross_strategy_figures.py
python3 scripts/publication/plot_csr_and_nmae_bars.py
python3 scripts/publication/plot_scalability_publication.py
```
*Generates publication-quality 300 DPI PNG and vector PDF charts saved directly into [`figures/`](figures/).*

---

## 3. Evaluated Algorithms

The pipeline evaluates 7 distinct watermark generation strategies:

1. **Proposed SPADE**: Multi-gate adaptive span delay tracker with structural completion safety margins, horizon gating, and linear progress interpolation.
2. **ADWIN ADAPTIVE**: Dual point-event adaptive window drift detector tracking arrival delays dynamically.
3. **RUNNING_MAX_DELAY**: Sliding-horizon peak delay tracker.
4. **AVERAGE_DELAY**: Cumulative running average delay offset.
5. **FIXED_DELAY**: Standard fixed bounded out-of-orderness watermark ($500\text{ ms}$).
6. **ZERO_DELAY**: Raw zero-delay progress watermark ($0\text{ ms}$).
7. **GLOBAL_MAX_DELAY**: Offline theoretical reference using dataset-wide peak delay ($0\%$ drop lower bound).

---

## 4. Repository Directory Structure

```
streaming-pipeline/
├── build.sh                                    # Automated Java/Flink packaging script
├── streamspan.jar                              # Pre-built canonical Flink application binary
├── README.md                                   # Documentation & quickstart guide
├── run_menu.sh                                 # Interactive runner for watermark benchmarks
├── run_usecase_menu.sh                         # Interactive runner for downstream query & alarm evaluations
├── src/                                        # Core Java source code (streamspan.watermark.*)
├── dependencies/                               # Bundled Flink & Kafka runtime JAR libraries
├── datasets/                                   # Benchmark stream datasets (v1_t1000, v2_t1000, v3_t1000)
├── figures/                                    # Publication vector PDFs and 300 DPI PNG figures
├── experimental/                               # Research unit tests, harnesses, and SUQ experiments
├── scripts/                                    # Active Python execution, downstream & publication scripts
│   ├── canonical/                              # Benchmark runners (run_research_experiment.py, sweeps, etc.)
│   ├── downstream/                             # Service-degradation offline evaluator
│   ├── kafka/                                  # Kafka startup & topic provisioning
│   └── publication/                            # Publication figure and table generation scripts
├── results/                                    # Canonical experimental datasets and tables
│   ├── parameter_sweep_t1000/                  # Hyperparameter grid sweep raw results (1,626 runs)
│   ├── scalability_p/                          # Parallelism scaling sweep data (P=1 to 16)
│   ├── analysis/                               # Raw partition traces and query metrics tables
│   ├── research/                               # Live experiment execution logs
│   └── tables/                                 # Overleaf publication LaTeX tables
├── proto/                                      # Protocol Buffers signal event schemas
└── kafka_server/                               # Embedded Kafka KRaft broker binaries & configs
```

---

## 5. Key Benchmark Results

### Watermark Latency vs. Signal Retention

| Watermark Method | Mean Drop (%) | Mean AWML (s) | Mean CSR (%) | Alarm Recall (%) | Missed Alarms (FN / 277) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Proposed SPADE** | **0.526%** | **485.4 s** | **99.15%** | **99.28%** | **2** |
| *(SPADE Optimal Balanced)* | *0.476%* | *241.3 s* | *>99.0%* | *>99.0%* | *~2* |
| **ADWIN ADAPTIVE** | **3.428%** | **82.9 s** | **93.66%** | **94.95%** | **14** |
| **RUNNING_MAX_DELAY** | 3.681% | 1.1 s | 92.83% | 94.95% | 14 |
| **AVERAGE_DELAY** | 31.065% | 13.9 s | 39.77% | 58.12% | 116 |
| **FIXED_DELAY** (500ms) | 36.911% | 0.7 s | 29.51% | 49.46% | 140 |
| **ZERO_RAW_DELAY** | 37.042% | 0.2 s | 29.31% | 48.74% | 142 |
| **GLOBAL_MAX_DELAY** | 0.000% | 2995.6 s | 100.00% | 100.00% | 0 |

### Downstream Temporal Queries (NMAE %)

| Watermark Method | Complete Span Ratio (CSR) | Incident Count Error | Max Concurrency Error | Cumulative Duration Error |
| :--- | :---: | :---: | :---: | :---: |
| **Proposed SPADE** | **99.15%** | **0.80%** | **0.80%** | **0.80%** |
| **ADWIN ADAPTIVE** | 93.66% | 6.20% | 6.13% | 6.36% |
| **RUNNING_MAX_DELAY** | 92.83% | 7.15% | 7.08% | 7.33% |
| **AVERAGE_DELAY** | 39.77% | 60.23% | 59.88% | 60.54% |
| **FIXED_DELAY** | 29.51% | 70.49% | 70.12% | 70.82% |
| **ZERO_RAW_DELAY** | 29.31% | 70.69% | 70.32% | 71.02% |
| **GLOBAL_MAX_DELAY** | 100.00% | 0.00% | 0.00% | 0.00% |

### Operational Incident Alarms
Under upper-threshold concurrency alarms ($P75, P90, P95$ evaluated against 277 ground-truth positive windows):
* **SPADE** detects **$275$ of $277$** alarms ($99.28\%$ Recall), missing only 2.
* **ADWIN ADAPTIVE** misses **$14$** alarms ($94.95\%$ Recall).
* **Fixed & Zero Delay** miss over **$140$** alarms ($< 50\%$ Recall).
* **False Positive Invariant**: False positives are strictly **$0$** across all methods due to monotone subset properties in complete-span-only reconstruction.

---

## 6. Detailed Documentation & Reference
* **Publication Figures**: All 8 high-resolution vector PDF and 300 DPI PNG figures are generated and stored in [`figures/`](figures/):
  * Cross-Strategy: `FIGURE_1_NMAE_ALL_STRATEGIES`, `FIGURE_2_DROP_AND_INCOMPLETE_ALL_STRATEGIES`, `FIGURE_3_AWML_LOG_ALL_STRATEGIES`, `FIGURE_4_FALSE_NEGATIVES_ALL_STRATEGIES`.
  * Detailed Comparisons: `csr_comparison.pdf`, `mean_query_nmae_comparison.pdf`.
  * Scalability Sweeps: `figure1_drop_vs_parallelism_avg.pdf`, `figure2_awml_vs_parallelism_avg.pdf`.
* Complete publication-ready LaTeX tables are available in [`results/tables/canonical_publication_tables.tex`](results/tables/canonical_publication_tables.tex) and [`results/tables/adaptive_operating_points_standalone.tex`](results/tables/adaptive_operating_points_standalone.tex).
* Full hyperparameter grid search outputs are available in [`results/parameter_sweep_t1000/results_10_PARAMETER_SWEEP.csv`](results/parameter_sweep_t1000/results_10_PARAMETER_SWEEP.csv).
* Scalability sweep outputs across subtask parallelisms are available in [`results/scalability_p/SCALABILITY_RESULTS_15OCT.csv`](results/scalability_p/SCALABILITY_RESULTS_15OCT.csv).
