# Spanning Watermark Count-Query Project

## Project Overview
This project is a Flink-based streaming system designed for evaluating and benchmarking various watermark generation strategies for **spanning event streams**. Spanning events are intervals $[s_i, e_i)$ observed through two endpoint signals (START and END). The project focuses on handling **concept drift** in event arrival delays using adaptive techniques like ADWIN and RMSD-based trajectory analysis.

### Key Technologies
- **Apache Flink**: Core stream processing engine.
- **Apache Kafka**: Data ingestion and egress.
- **MOA (Massive Online Analysis)**: Used for the ADWIN drift detection algorithm.
- **Java 17**: Primary programming language.
- **Python**: Used for synthetic data generation (`DataGen/`).

### Architecture
- `StreamingJob`: Orchestrates the Flink pipeline.
- `KafkaIngestor` & `KafkaSinkBuilder`: Manage connectivity with Kafka.
- `AbstractSpanningWatermarkGenerator`: Base class tracking the state of incomplete spanning events and calculating structural metrics like $W^*(t_p) = \min(E^C_{\max}, S^U_{\min})$.
- `core.watermark.strategy`: Contains specific implementations:
    - `PeriodicWatermarkGenerator`: Baseline fixed-delay approach.
    - `AdwinWatermarkGenerator`: Adaptive approach using MOA's ADWIN on endpoint delays.
    - `ProposedRmsdAdwin2WatermarkGenerator`: Advanced strategy using trajectory-level RMSD and ADWIN2.
- `MetricsCollector`: Logs throughput, lag, lateness, and drift statistics to `metrics_log.csv`.

---

## Building and Running

### Prerequisites
- JDK 17
- Apache Flink installed at `/opt/flink`
- Apache Kafka installed at `/opt/kafka`
- MOA JAR in `dependencies/` (see `README.md` for download command)

### Building
```bash
./build.sh
```
This compiles the Java source code into `classes/` and packages it into `span.jar`.

### Running the Flink Job
```bash
./run.sh dependencies
```
This submits the job to the local Flink cluster using parameters defined in `config.properties`.

### Data Generation
1. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Start the Kafka generator:
   ```bash
   cd DataGen
   python KafkaGen.py
   ```
   Configuration for data generation (scenario, rates, etc.) is in `DataGen/config.yaml`.

---

## Development Conventions

### Coding Style
- Follow standard Java 17 conventions.
- New watermark strategies should extend `AbstractSpanningWatermarkGenerator`.
- Ensure new strategies are registered in `StreamingJob.java`.

### Metrics & Evaluation
- All performance and quality metrics must be logged via `MetricsCollector`.
- The `metrics_log.csv` is the source of truth for benchmarking.
- Benchmarks are often automated via `run_benchmarks.py`.

### Configuration
- Use `config.properties` for Flink/Kafka settings and watermarking parameters (thresholds, delta, warmup, etc.).
- `DataGen/config.yaml` controls the input stream characteristics for different evaluation scenarios.
