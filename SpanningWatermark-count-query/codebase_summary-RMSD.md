# Codebase Summary: Capped Drift-Aware Watermarks for Bi-signal Spanning Events

This project implements a custom **Apache Flink Watermark Generator** based on continuous **Root Mean Square Deviation (RMSD)** and an **Exponential Moving Average (EMA)**. It is designed to handle **spanning events**—events that have distinct `START` and `END` signals that arrive out-of-order due to network delays.

---

## 🎯 Problem Statement & Architectural Solution

In streaming applications, "spanning events" consist of multiple signals separated by time. Due to network congestion, these signals suffer from variable latencies, causing them to arrive at the processing engine out-of-order and with unpredictable delays. 

Instead of using a static, worst-case watermark delay (which increases latency) or a tight watermark (which causes late data loss), this codebase dynamically adapts the watermark using:
1. **Continuous RMSD**: Measures the variance and magnitude of delays between the `START` and `END` signals of each event.
2. **Exponential Moving Average (EMA)**: Smooths the calculated delay budget so the watermark advances steadily without abrupt jumps.

---

## 📐 Algorithmic Details

### 1. Delay Variance Calculation (Continuous RMSD)
When an `END` signal arrives, the generator retrieves the simulated delay of its corresponding `START` signal. It calculates the continuous RMSD of the event span's delays:

$$\text{Current RMSD} = \sqrt{\frac{\Delta_s^2 + \Delta_s\Delta_e + \Delta_e^2}{3}}$$

*Where:*
* $\Delta_s$ is the network delay of the `START` signal.
* $\Delta_e$ is the network delay of the `END` signal.

### 2. EMA Smoothing
To smooth out transient network spikes, the calculated RMSD updates an Exponential Moving Average (EMA) with a smoothing factor $\alpha$:

$$\text{emaRMSD}_{new} = (\alpha \times \text{Current RMSD}) + ((1 - \alpha) \times \text{emaRMSD}_{old})$$

### 3. Adaptive Watermark Progression (Equation 11)
At periodic intervals (`onPeriodicEmit`), the watermark is updated:
1. Let $W^*$ (Ideal Watermark) be the minimum of:
   * The maximum timestamp of fully completed events (`END` signal received).
   * The minimum timestamp of currently incomplete events (only `START` signal received).
2. Calculate the normalized delay weight $d \in [0, 1]$:
   $$d = \min\left(\frac{\text{emaRMSD}}{\text{MAX\_EXPECTED\_DELAY}}, 1.0\right)$$
3. Advance the watermark ($W_{new}$) relative to the previous watermark ($W_{prev}$):
   $$W_{new} = W_{prev} + (1 - d) \times (W^* - W_{prev})$$

---

## 📁 Codebase Structure & Components

The workspace contains the following core components:

```mermaid
graph TD
    subgraph Python_Data_Generator ["Python Data Generator (Data_gen)"]
        DG[DataGen.py] -->|Simulates spanning events & delays| M[main.py]
        CFG[config.yaml] -->|Configures generator & Kafka| M
        M -->|Produces JSON signals| K[("Kafka: spanning-events")]
    end

    subgraph Flink_Stream_Processing ["Flink Stream Processing (Java)"]
        K -->|Consumes stream| MJ[MainJob.java]
        SE[SpanningEvent.java] -->|Deserialization class| MJ
        MJ -->|Applies custom strategy| WG[RMSDWatermarkGenerator.java]
        WG -->|Emits dynamic watermarks| P["Stdout / print()"]
    end
```

### 1. Java Flink Pipeline (`src/main/java/org/spanning/`)
*   **[MainJob.java](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/src/main/java/org/spanning/MainJob.java)**:
    Sets up the execution environment, configures the Kafka consumer for the `spanning-events` topic, parses the JSON payload into `SpanningEvent` objects, applies the watermark generator strategy, and prints processed events to standard output.
*   **[RMSDWatermarkGenerator.java](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/src/main/java/org/spanning/RMSDWatermarkGenerator.java)**:
    Implements the `WatermarkGenerator<SpanningEvent>` interface. Tracks incomplete events, maintains the `emaRMSD` metric, and calculates the watermark at periodic intervals (default: `500ms`).
*   **[SpanningEvent.java](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/src/main/java/org/spanning/SpanningEvent.java)**:
    POJO class defining the schema for spanning signals, containing `event_id`, `signal_type` (`START` or `END`), `timestamp` (ISO 8601 string converted to milliseconds epoch), and `simulated_delay`.

### 2. Python Simulation Stream (`Data_gen/`)
*   **[DataGen.py](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/Data_gen/DataGen.py)**:
    Constructs the sequence of spanning events, adds randomized network delays to individual signals, sorts them by their actual arrival times (out-of-order simulation), and displays a ground-truth table.
*   **[main.py](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/Data_gen/main.py)**:
    Configures and instantiates the `SpanDataGen` generator, creates the `confluent-kafka` producer, and streams serialized JSON events to Kafka.
*   **[config.yaml](file:///home/vishesh/Desktop/StreamSpan/SpanningWatermark-rmsd-exponential-moving-average/Data_gen/config.yaml)**:
    Defines the parameters (number of events, delay ranges, events per second, Kafka broker settings, seed) for the simulator.
