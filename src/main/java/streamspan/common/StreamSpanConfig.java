package streamspan.common;

import java.io.Serializable;
import java.util.Properties;

/**
 * StreamSpanConfig manages common streaming settings and strategy-specific hyperparameters.
 *
 * Design Architecture:
 * - Single Source of Truth: Configuration values are defined and initialized directly in this class.
 * - Serializable: Transmitted across Flink job managers and task managers.
 * - Handles both the research-grade Watermark-Only benchmark mode and the synthetic windowing mode.
 */
public class StreamSpanConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    // =========================================================================
    // 1. Common Pipeline & Runtime Execution Settings
    // =========================================================================

    /**
     * Pipeline execution target:
     * - "spade" / "spade_adwin": Proposed SPADE (Span-Aware, Drop-Sensitive Adaptive Watermarking).
     * - "rmsd_adwin" / "rmsd": Backward-compatible aliases for SPADE pipeline.
     * - "adwin" / "adwin_a": Concept-drift ADWIN2 baseline.
     * - "baseline": Standard static and sliding delay algorithms (ZERO, FIXED, RUNNING_MAX, etc.).
     */
    public String pipeline = "spade";

    /**
     * Watermarking mode within the selected pipeline (e.g. SPADE, RMSD_ADWIN, ZERO_RAW_DELAY, FIXED_DELAY).
     */
    public String mode = "SPADE";

    /**
     * Symbolic identifier of the active dataset (e.g. "v1_t1000_A", "v1_t1000000_X").
     */
    public String dataset = "v1_t1000_A";

    /**
     * Filesystem path to the source CSV file, used for pre-scanning reference timestamps (ET0, PT0).
     */
    public String datasetPath = "datasets/v1_t1000/seed_42/dataset_A.csv";

    /**
     * Logical event-time tumbling window duration in milliseconds (default: 1000 ms = 1 second).
     */
    public long windowSizeMs = 1000;

    /**
     * Flink execution parallelism and Kafka topic partition count (e.g. 4, 8, 12, 16).
     */
    public int parallelism = 4;

    /**
     * Kafka bootstrap broker endpoint (e.g. "localhost:9092").
     */
    public String bootstrapServers = "localhost:9092";

    /**
     * Target Kafka topic containing ingested trace events.
     */
    public String topic = "signals-topic";

    /**
     * Unique Kafka consumer group ID for offset tracking and reproducible consumer isolation.
     */
    public String consumerGroup = "streamspan-group";

    /**
     * Destination directory for evaluation metrics and result CSVs.
     */
    public String outputDir = "results";

    /**
     * Benchmark evaluator mode:
     * - "watermark_only": Direct research-grade evaluation measuring exact event-time watermark latency
     *                     and point-level late signal counts without downstream window state.
     * - "window": Traditional synthetic tumbling window aggregation.
     */
    public String evaluator = "watermark_only";
    /**
     * Diagnostic-only per-signal retention trace flag.
     * When true, WatermarkDirectEvaluatorOperator writes per-subtask CSV traces.
     */
    public boolean retentionTrace = false;

    /**
     * Target directory for per-subtask retention trace files.
     */
    public String retentionTraceDir = "";


    /**
     * Helper check to verify if the research-grade Watermark-Only evaluator is active.
     *
     * @return true if evaluator equals "watermark_only"; false otherwise.
     */
    public boolean isWatermarkOnly() {
        return "watermark_only".equalsIgnoreCase(evaluator);
    }

    // =========================================================================
    // 2. Baseline Strategy Parameters
    // =========================================================================

    /**
     * Maximum observed delay across the entire dataset, used by GLOBAL_MAX_DELAY strategy.
     */
    public long globalMaxDelay = 0;

    /**
     * Maximum event timestamp seen across the dataset, used for global offset computations.
     */
    public long globalMaxEventTime = 0;

    /**
     * Fixed delay offset (ms) subtracted from maxEventTime in FIXED_DELAY strategy (default: 500 ms).
     */
    public long constantDelay = 500;

    // =========================================================================
    // 3. Baseline ADWIN Strategy Parameters
    // =========================================================================

    /**
     * Base false-alarm probability bound (delta) for ADWIN2 change detector (default: 1.0).
     */
    public double adwinDelta = 1.0;

    /**
     * Multiplicative decay multiplier (delta_delta) applied to ADWIN2 delta upon late arrivals.
     */
    public double adwinDeltaDelta = 0.5;

    /**
     * Threshold for allowable late signal fraction before sensitivity cooling triggers.
     */
    public double adwinLateThreshold = 0.01;

    // =========================================================================
    // 4. RMSD + ADWIN Proposed Strategy Parameters (Algorithm 2)
    // =========================================================================

    /**
     * Confidence parameter for the RMSD ADWIN2 drift detector (delta).
     */
    public double rmsdAdwinDelta = 1.0;

    /**
     * Multiplicative sensitivity damping factor (delta_delta) applied when gating constraints fail.
     * Damping value < 1.0 cools sensitivity on gate failure and recovers on pass.
     */
    public double rmsdAdwinDeltaDelta = 1.0;

    /**
     * Gate 2 threshold: Maximum permissible late start signal fraction (Ls <= ls).
     */
    public double rmsdThresholdLs = 0.75;

    /**
     * Gate 3 threshold: Maximum permissible late completed span fraction (Lc <= lc).
     */
    public double rmsdThresholdLc = 0.05;

    /**
     * Canonical Gate 1 bounded threshold tau_B in [0, 1]. The default 0.5 is
     * decision-equivalent to the historical unbounded default tau_R = 1.0.
     */
    public double rmsdThresholdTauB = 0.5;

    /**
     * Legacy unbounded Gate 1 threshold tau_R in [0, +infinity). Retained for
     * historical/experimental generators that still implement rho_R = U/max(C,1).
     * Canonical RMSD does not consume this field.
     */
    public double rmsdThresholdTau = 1.0;

    /** Describes which external parameterization last set the canonical tau_B value. */
    public String rmsdTauParameterization = "bounded-default";

    /**
     * Wall-clock processing time safety ceiling (ms) for lingering open starts in SUmin calculation.
     * Set to 0 (disabled), relying 100% on adaptive maxEventSize in Event Time.
     */
    public long rmsdSuminTimeoutMs = 0;

    /**
     * Target percentile [0.0, 1.0] of span durations used to establish the maxEventSize horizon (default: 0.95).
     */
    public double rmsdSpanPercentile = 0.95;

    /**
     * Minimum floor for the adaptively learned maxEventSize horizon in milliseconds (default: 1000 ms).
     */
    public long rmsdMaxEventSizeMinMs = 1000;

    /**
     * Number of initial RMSD/delay observations used to learn the m_R normalization scale.
     */
    public int rmsdWarmupObservations = 100;

    /**
     * Number of initial completed spans observed to learn the percentile span duration (maxEventSize).
     */
    public int maxEventSizeWarmupCompletions = 100;

    /**
     * Legacy combined warmup completions parameter (maintained for backward compatibility).
     */
    public int rmsdWarmupCompletions = 100;

    /**
     * Number of initial span samples used to construct the baseline span distribution.
     */
    public int rmsdSpanBaselineSize = 100;

    /**
     * Sliding window size for tracking recent completed span durations.
     */
    public int rmsdRecentSpanSize = 100;

    /**
     * Tolerable drift margin between recent spans and baseline distribution (default: 0.10 = 10%).
     */
    public double rmsdSpanDriftMargin = 0.10;

    /**
     * Experimental Ablation Switch: Controls whether m_R is ratcheted up when safety gates fail.
     * Default MUST be true to preserve canonical baseline behavior.
     */
    public boolean rmsdEnableFailedGateMrRatcheting = true;

    /**
     * Experimental Ablation Upper Cap on m_R:
     * When configured (> 0L), constrains the maximum value m_R can be ratcheted to
     * upon failed safety gates: mR = Math.min(chunkRmsdMax, (double) rmsdMaxMR).
     * Default is null (disabled / unrestricted canonical ratcheting).
     */
    public Long rmsdMaxMR = null;

    /** Optional path to append per-emission trajectory records */
    public String rmsdTrajectoryFile = null;

    /** Experimental-only active-START timestamp quantile for rmsd_suq_experimental. */
    public double rmsdSuq = 0.0;

    // Legacy aliases maintained for backward compatibility with older config files
    public double thresholdLs = 0.75;
    public double thresholdLc = 0.05;
    public double thresholdTau = 1.0;
    public long maxEventSizeMinMs = 1000;
    public int warmupCompletions = 100;
    public int spanBaselineSize = 100;
    public int recentSpanSize = 100;
    public double spanDriftMargin = 0.10;

    // =========================================================================
    // 5. Reference Time Origins & System Optimization
    // =========================================================================

    /**
     * Reference initial Event Time (ET0) resolved from the dataset's first non-sentinel record.
     */
    public long et0 = Long.MIN_VALUE;

    /**
     * Reference initial Processing Time (PT0) resolved from the dataset's first non-sentinel record.
     */
    public long pt0 = Long.MIN_VALUE;

    /**
     * Kafka record serialization format ("protobuf", "json", "string").
     */
    public String serialization = "protobuf";

    /**
     * Enables Flink memory buffer reuse to eliminate per-record GC allocation overhead.
     */
    public boolean enableObjectReuse = true;

    /**
     * Default constructor initializing defaults.
     */
    public StreamSpanConfig() {}

    /** Exact legacy tau_R to bounded tau_B conversion, including the relaxed endpoint. */
    public static double legacyTauRToBoundedTauB(double tauR) {
        if (Double.isNaN(tauR) || tauR < 0.0) {
            throw new IllegalArgumentException("Legacy RMSD tau_R must be >= 0");
        }
        if (Double.isInfinite(tauR)) {
            return 1.0;
        }
        return tauR / (1.0 + tauR);
    }

    /** Validates and returns a canonical bounded tau_B value. */
    public static double requireBoundedTauB(double tauB) {
        if (!Double.isFinite(tauB) || tauB < 0.0 || tauB > 1.0) {
            throw new IllegalArgumentException("Canonical RMSD tau_B must be finite and in [0, 1]");
        }
        return tauB;
    }

    /**
     * Pre-scans the dataset CSV to discover the baseline reference timestamps ET0 and PT0.
     *
     * Why pre-scanning is needed:
     * In watermark latency evaluation (AWML), latency is defined mathematically as the gap
     * between physical processing time and the ideal processing time corresponding to the watermark:
     *   idealPT = PT0 + (watermark - ET0)
     *   latency = currentProcessingTime - idealPT
     * Pre-scanning discovers ET0 and PT0 before records stream through parallel workers.
     *
     * @param csvPath Path to the input dataset CSV.
     * @param config  Target configuration object where et0 and pt0 will be populated.
     */
    public static void resolveDatasetOrigins(String csvPath, StreamSpanConfig config) {
        if (csvPath == null || csvPath.trim().isEmpty()) return;
        try (java.io.BufferedReader reader = new java.io.BufferedReader(new java.io.FileReader(csvPath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                // Skip CSV header line
                if (line.isEmpty() || line.startsWith("event_id") || line.startsWith("\"event_id\"")) continue;
                String[] parts = line.split(",");
                if (parts.length >= 5) {
                    String eid = parts[0].trim().replace("\"", "");
                    if ("EOS_SENTINEL".equals(eid)) continue;
                    long eTime = (long) Double.parseDouble(parts[3].trim());
                    long pTime = (long) Double.parseDouble(parts[4].trim());
                    if (eTime >= Long.MAX_VALUE - 2000000L) continue;
                    config.et0 = eTime;
                    config.pt0 = pTime;
                    System.out.println("[DATASET_ORIGIN] Resolved ET0=" + config.et0 + ", PT0=" + config.pt0 + " from " + csvPath);
                    break;
                }
            }
        } catch (Exception e) {
            System.err.println("[DATASET_ORIGIN] Could not pre-scan origin: " + e.getMessage());
        }
    }

    /**
     * Factory method to construct a StreamSpanConfig by loading base properties from a file
     * and overlaying command-line arguments.
     *
     * Precedence order: CLI Arguments > Properties File > Hardcoded Defaults.
     *
     * @param args  Raw command-line arguments passed to the Flink job.
     * @param props Optional pre-loaded Properties instance (or null to load via --config).
     * @return Fully initialized and validated StreamSpanConfig.
     */
    public static StreamSpanConfig fromArgsAndProps(String[] args, Properties props) {
        StreamSpanConfig config = new StreamSpanConfig();

        // 1. Populate from props if provided in memory (no disk file reading)

        // 2. Populate config from loaded properties
        if (props != null) {
            config.pipeline = props.getProperty("pipeline", config.pipeline);
            config.mode = props.getProperty("mode", props.getProperty("baseline.mode", config.mode));
            config.dataset = props.getProperty("dataset", config.dataset);
            config.datasetPath = props.getProperty("dataset.path", props.getProperty("datasetPath", config.datasetPath));
            config.windowSizeMs = Long.parseLong(props.getProperty("window.size.ms", String.valueOf(config.windowSizeMs)));
            config.parallelism = Integer.parseInt(props.getProperty("flink.parallelism", String.valueOf(config.parallelism)));
            config.bootstrapServers = props.getProperty("kafka.bootstrap.servers", config.bootstrapServers);
            config.topic = props.getProperty("kafka.topic", config.topic);
            config.consumerGroup = props.getProperty("kafka.group.id", config.consumerGroup);
            config.outputDir = props.getProperty("output.dir", config.outputDir);
            config.evaluator = props.getProperty("evaluator", config.evaluator);
            config.serialization = props.getProperty("serialization", config.serialization);
            config.enableObjectReuse = Boolean.parseBoolean(props.getProperty("enable.object.reuse", String.valueOf(config.enableObjectReuse)));
        config.retentionTrace = Boolean.parseBoolean(props.getProperty("retention.trace", String.valueOf(config.retentionTrace)));
        config.retentionTraceDir = props.getProperty("retention.trace.dir", config.retentionTraceDir);


            config.constantDelay = Long.parseLong(props.getProperty("baseline.constant.delay", String.valueOf(config.constantDelay)));
            
            // Baseline ADWIN properties
            config.adwinDelta = Double.parseDouble(props.getProperty("adwin.delta", String.valueOf(config.adwinDelta)));
            config.adwinDeltaDelta = Double.parseDouble(props.getProperty("adwin.deltaDelta", String.valueOf(config.adwinDeltaDelta)));
            config.adwinLateThreshold = Double.parseDouble(props.getProperty("adwin.threshold.late", String.valueOf(config.adwinLateThreshold)));

            // SPADE / RMSD + ADWIN properties (SPADE is primary, RMSD is legacy alias)
            config.rmsdAdwinDelta = Double.parseDouble(props.getProperty("spade.delta", props.getProperty("spade.adwin.delta", props.getProperty("rmsd.adwin.delta", props.getProperty("adwin.delta", String.valueOf(config.rmsdAdwinDelta))))));
            config.rmsdAdwinDeltaDelta = Double.parseDouble(props.getProperty("spade.deltaDelta", props.getProperty("spade.adwin.deltaDelta", props.getProperty("rmsd.adwin.deltaDelta", String.valueOf(config.rmsdAdwinDeltaDelta)))));
            config.rmsdThresholdLs = Double.parseDouble(props.getProperty("spade.threshold.l_s", props.getProperty("rmsd.threshold.l_s", props.getProperty("threshold.l_s", String.valueOf(config.rmsdThresholdLs)))));
            config.rmsdThresholdLc = Double.parseDouble(props.getProperty("spade.threshold.l_c", props.getProperty("rmsd.threshold.l_c", props.getProperty("threshold.l_c", String.valueOf(config.rmsdThresholdLc)))));
            String boundedTauProperty = props.getProperty("spade.threshold.tau_b", props.getProperty("rmsd.threshold.tau_b"));
            String legacyTauProperty = props.getProperty("spade.threshold.tau", props.getProperty("rmsd.threshold.tau", props.getProperty("threshold.tau")));
            if (boundedTauProperty != null) {
                config.rmsdThresholdTauB = requireBoundedTauB(Double.parseDouble(boundedTauProperty));
                config.rmsdTauParameterization = "bounded-property:threshold.tau_b";
            } else if (legacyTauProperty != null) {
                config.rmsdThresholdTau = Double.parseDouble(legacyTauProperty);
                config.rmsdThresholdTauB = legacyTauRToBoundedTauB(config.rmsdThresholdTau);
                config.rmsdTauParameterization = "legacy-property-converted";
            }
            config.rmsdSuminTimeoutMs = Long.parseLong(props.getProperty("spade.sumin.timeout.ms", props.getProperty("rmsd.sumin.timeout.ms", String.valueOf(config.rmsdSuminTimeoutMs))));
            config.rmsdSpanPercentile = Double.parseDouble(props.getProperty("spade.span.percentile", props.getProperty("rmsd.span.percentile", String.valueOf(config.rmsdSpanPercentile))));
            config.rmsdWarmupObservations = Integer.parseInt(props.getProperty("spade.warmup.observations", props.getProperty("rmsd.warmup.observations", props.getProperty("rmsd.warmup.completions", String.valueOf(config.rmsdWarmupObservations)))));
            config.maxEventSizeWarmupCompletions = Integer.parseInt(props.getProperty("spade.max_event_size.warmup.completions", props.getProperty("max_event_size.warmup.completions", props.getProperty("rmsd.warmup.completions", String.valueOf(config.maxEventSizeWarmupCompletions)))));
            config.rmsdWarmupCompletions = config.rmsdWarmupObservations;

            config.rmsdEnableFailedGateMrRatcheting = Boolean.parseBoolean(props.getProperty("spade.failed_gate_mr_ratcheting", props.getProperty("rmsd.failed_gate_mr_ratcheting", String.valueOf(config.rmsdEnableFailedGateMrRatcheting))));
            String maxMrVal = props.getProperty("spade.max_mr", props.getProperty("rmsd.max_mr"));
            if (maxMrVal != null) {
                String val = maxMrVal.trim();
                if (val.equalsIgnoreCase("none") || val.equalsIgnoreCase("null") || val.equalsIgnoreCase("disabled") || val.isEmpty()) {
                    config.rmsdMaxMR = null;
                } else {
                    long cap = Long.parseLong(val);
                    config.rmsdMaxMR = (cap > 0) ? cap : null;
                }
            }
            config.rmsdTrajectoryFile = props.getProperty("spade.trajectory.file", props.getProperty("rmsd.trajectory.file", config.rmsdTrajectoryFile));
            config.rmsdSuq = requireUnitInterval("rmsd.suq",
                    Double.parseDouble(props.getProperty("rmsd.suq", String.valueOf(config.rmsdSuq))));

            // Keep legacy aliases synchronized
            config.thresholdLs = config.rmsdThresholdLs;
            config.thresholdLc = config.rmsdThresholdLc;
            config.thresholdTau = config.rmsdThresholdTau;
        }

        // 3. Override properties with explicit CLI arguments
        if (args != null) {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--pipeline":
                        if (i + 1 < args.length) config.pipeline = args[++i];
                        break;
                    case "--evaluator":
                        if (i + 1 < args.length) config.evaluator = args[++i];
                        break;
                    case "--watermark-only":
                        config.evaluator = "watermark_only";
                        break;
                    case "--mode":
                        if (i + 1 < args.length) config.mode = args[++i];
                        break;
                    case "--dataset":
                        if (i + 1 < args.length) config.dataset = args[++i];
                        break;
                    case "--dataset-path":
                        if (i + 1 < args.length) config.datasetPath = args[++i];
                        break;
                    case "--window-size":
                        if (i + 1 < args.length) config.windowSizeMs = Long.parseLong(args[++i]);
                        break;
                    case "--parallelism":
                        if (i + 1 < args.length) config.parallelism = Integer.parseInt(args[++i]);
                        break;
                    case "--bootstrap-servers":
                        if (i + 1 < args.length) config.bootstrapServers = args[++i];
                        break;
                    case "--topic":
                        if (i + 1 < args.length) config.topic = args[++i];
                        break;
                    case "--group-id":
                        if (i + 1 < args.length) config.consumerGroup = args[++i];
                        break;
                    case "--output-dir":
                        if (i + 1 < args.length) config.outputDir = args[++i];
                        break;
                    case "--constant-delay":
                        if (i + 1 < args.length) config.constantDelay = Long.parseLong(args[++i]);
                        break;
                    case "--adwin-delta":
                        if (i + 1 < args.length) {
                            double v = Double.parseDouble(args[++i]);
                            config.adwinDelta = v;
                            config.rmsdAdwinDelta = v;
                        }
                        break;
                    case "--adwin-delta-delta":
                        if (i + 1 < args.length) config.adwinDeltaDelta = Double.parseDouble(args[++i]);
                        break;
                    case "--spade-delta":
                    case "--rmsd-delta":
                        if (i + 1 < args.length) config.rmsdAdwinDelta = Double.parseDouble(args[++i]);
                        break;
                    case "--spade-delta-delta":
                    case "--rmsd-delta-delta":
                        if (i + 1 < args.length) config.rmsdAdwinDeltaDelta = Double.parseDouble(args[++i]);
                        break;
                    case "--spade-ls":
                    case "--rmsd-ls":
                    case "--ls":
                        if (i + 1 < args.length) {
                            double v = Double.parseDouble(args[++i]);
                            config.rmsdThresholdLs = v;
                            config.thresholdLs = v;
                        }
                        break;
                    case "--spade-lc":
                    case "--rmsd-lc":
                    case "--lc":
                        if (i + 1 < args.length) {
                            double v = Double.parseDouble(args[++i]);
                            config.rmsdThresholdLc = v;
                            config.thresholdLc = v;
                        }
                        break;
                    case "--span-baseline-size":
                        if (i + 1 < args.length) config.spanBaselineSize = Integer.parseInt(args[++i]);
                        break;
                    case "--spade-tau":
                    case "--rmsd-tau":
                    case "--tau":
                        if (i + 1 < args.length) {
                            double v = Double.parseDouble(args[++i]);
                            config.rmsdThresholdTau = v;
                            config.thresholdTau = v;
                            config.rmsdThresholdTauB = legacyTauRToBoundedTauB(v);
                            config.rmsdTauParameterization = "legacy-cli-converted";
                        }
                        break;
                    case "--spade-tau-b":
                    case "--rmsd-tau-b":
                        if (i + 1 < args.length) {
                            config.rmsdThresholdTauB = requireBoundedTauB(Double.parseDouble(args[++i]));
                            config.rmsdTauParameterization = "bounded-cli";
                        }
                        break;
                    case "--spade-sumin-timeout-ms":
                    case "--rmsd-sumin-timeout-ms":
                    case "--sumin-timeout":
                        if (i + 1 < args.length) {
                            config.rmsdSuminTimeoutMs = Long.parseLong(args[++i]);
                        }
                        break;
                    case "--spade-span-percentile":
                    case "--rmsd-span-percentile":
                    case "--span-percentile":
                        if (i + 1 < args.length) {
                            config.rmsdSpanPercentile = Double.parseDouble(args[++i]);
                        }
                        break;
                    case "--spade-warmup-observations":
                    case "--spade-warmup":
                    case "--rmsd-warmup-observations":
                    case "--rmsd-warmup":
                        if (i + 1 < args.length) {
                            config.rmsdWarmupObservations = Integer.parseInt(args[++i]);
                        }
                        break;
                    case "--max-event-size-warmup-completions":
                    case "--span-warmup-completions":
                    case "--span-warmup":
                        if (i + 1 < args.length) {
                            config.maxEventSizeWarmupCompletions = Integer.parseInt(args[++i]);
                        }
                        break;
                    case "--spade-warmup-completions":
                    case "--rmsd-warmup-completions":
                        if (i + 1 < args.length) {
                            int w = Integer.parseInt(args[++i]);
                            config.rmsdWarmupCompletions = w;
                            config.rmsdWarmupObservations = w;
                            config.maxEventSizeWarmupCompletions = w;
                        }
                        break;
                    case "--warmup-completions":
                    case "--warmup":
                        if (i + 1 < args.length) {
                            config.warmupCompletions = Integer.parseInt(args[++i]);
                        }
                        break;
                    case "--adwin-late-threshold":
                    case "--late-threshold":
                        if (i + 1 < args.length) {
                            config.adwinLateThreshold = Double.parseDouble(args[++i]);
                        }
                        break;
                    case "--serialization":
                        if (i + 1 < args.length) config.serialization = args[++i];
                        break;
                    case "--retention-trace":
                        if (i + 1 < args.length) config.retentionTrace = Boolean.parseBoolean(args[++i]);
                        break;
                    case "--retention-trace-dir":
                        if (i + 1 < args.length) config.retentionTraceDir = args[++i];
                        break;
                    case "--enable-object-reuse":
                        if (i + 1 < args.length) config.enableObjectReuse = Boolean.parseBoolean(args[++i]);
                        break;
                    case "--spade-failed-gate-mr-ratcheting":
                    case "--rmsd-failed-gate-mr-ratcheting":
                        if (i + 1 < args.length) config.rmsdEnableFailedGateMrRatcheting = Boolean.parseBoolean(args[++i]);
                        break;
                    case "--spade-max-mr":
                    case "--rmsd-max-mr":
                        if (i + 1 < args.length) {
                            String val = args[++i].trim();
                            if (val.equalsIgnoreCase("none") || val.equalsIgnoreCase("null") || val.equalsIgnoreCase("disabled") || val.isEmpty()) {
                                config.rmsdMaxMR = null;
                            } else {
                                long cap = Long.parseLong(val);
                                config.rmsdMaxMR = (cap > 0) ? cap : null;
                            }
                        }
                        break;
                    case "--spade-trajectory-file":
                    case "--rmsd-trajectory-file":
                        if (i + 1 < args.length) config.rmsdTrajectoryFile = args[++i];
                        break;
                    case "--rmsd-suq":
                        if (i + 1 < args.length) {
                            config.rmsdSuq = requireUnitInterval("--rmsd-suq", Double.parseDouble(args[++i]));
                        }
                        break;
                }
            }
        }

        return config;
    }

    /** Validates an experimental probability/quantile parameter without clamping. */
    public static double requireUnitInterval(String name, double value) {
        if (!Double.isFinite(value) || value < 0.0 || value > 1.0) {
            throw new IllegalArgumentException(name + " must be finite and in [0, 1], got " + value);
        }
        return value;
    }

    /**
     * CLI utility entry point allowing operators to inspect the active resolved configuration.
     *
     * @param args Optional CLI arguments to override loaded properties.
     */
    public static void main(String[] args) {
        StreamSpanConfig config = StreamSpanConfig.fromArgsAndProps(args, null);
        System.out.println("================================================================================");
        System.out.println("                   StreamSpan Active Configuration Summary                      ");
        System.out.println("================================================================================");
        System.out.println("Pipeline:                 " + config.pipeline);
        System.out.println("Mode:                     " + config.mode);
        System.out.println("Evaluator:                " + config.evaluator);
        System.out.println("Dataset:                  " + config.dataset + " (" + config.datasetPath + ")");
        System.out.println("Parallelism:              " + config.parallelism + " cores");
        System.out.println("Window Size:              " + config.windowSizeMs + " ms");
        System.out.println("Kafka Broker:             " + config.bootstrapServers);
        System.out.println("Kafka Topic:              " + config.topic);
        System.out.println("Kafka Consumer Group:     " + config.consumerGroup);
        System.out.println("Serialization:            " + config.serialization);
        System.out.println("Object Reuse:             " + config.enableObjectReuse);
        System.out.println("--- Baseline Parameters ---");
        System.out.println("Constant Delay:           " + config.constantDelay + " ms");
        System.out.println("--- ADWIN Parameters ---");
        System.out.println("ADWIN Delta:              " + config.adwinDelta);
        System.out.println("ADWIN DeltaDelta:         " + config.adwinDeltaDelta);
        System.out.println("--- RMSD + ADWIN Parameters (Paper Spec) ---");
        System.out.println("RMSD Delta:               " + config.rmsdAdwinDelta);
        System.out.println("RMSD DeltaDelta:          " + config.rmsdAdwinDeltaDelta);
        System.out.println("RMSD Ls (Late Start):     " + config.rmsdThresholdLs);
        System.out.println("RMSD Lc (Late Span):      " + config.rmsdThresholdLc);
        System.out.println("RMSD Tau_B (Bounded Gate 1): " + config.rmsdThresholdTauB);
        System.out.println("RMSD Tau Parameterization: " + config.rmsdTauParameterization);
        System.out.println("RMSD Tau_R (Legacy only):  " + config.rmsdThresholdTau);
        System.out.println("RMSD Span Percentile:     " + config.rmsdSpanPercentile);
        System.out.println("RMSD Warmup Completions:  " + config.rmsdWarmupCompletions);
        System.out.println("RMSD SUmin Timeout:       " + config.rmsdSuminTimeoutMs + " ms");
        System.out.println("RMSD Failed-Gate mR Ratchet: " + config.rmsdEnableFailedGateMrRatcheting);
        System.out.println("RMSD Max mR Cap:          " + (config.rmsdMaxMR == null ? "NONE" : config.rmsdMaxMR + " ms"));
        System.out.println("================================================================================");
    }
}
