package streamspan.watermark.spade;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.adwin.Adwin2;

import java.util.*;
import java.io.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * SPADE (Span-Aware, Drop-Sensitive Adaptive Watermarking) Generator for Bi-Signal Spanning Events.
 *
 * Core Research Paper Contribution (Algorithm 1 & Algorithm 2):
 * Designed specifically for distributed trace analysis where asynchronous operations are
 * represented as spans with distinct START and END signal boundaries.
 *
 * Algorithmic Workflow & Paper Equation Mapping:
 * 1. Span State Tracking (Section 3.1):
 *    - C: Completed spans with reconstructed [s_i, e_i] boundaries (completedEventCountForRmsd).
 *    - U_s: Unresolved START signals awaiting ENDs (activeStarts, |U_s|).
 *    - U_e: Unresolved/pending END signals awaiting STARTs (pendingEnds, |U_e|).
 *
 * 2. Delay Evidence Stream (Section 3.2):
 *    - Unresolved arrival: Raw endpoint delay z = d_x = p_x - t_x.
 *    - Span completion: Trajectory RMSD (Eq. 7):
 *        z = sqrt((d_s^2 + d_s*d_e + d_e^2) / 3.0)
 *
 * 3. Normalization & Scale Learning (Section 3.2, Eq. 8-9):
 *    - Delay scale m_R = max_{1 <= j <= w} z_j learned during warm-up over w observations.
 *    - Normalized delay evidence: \hat{z}_j = min(1, z_j / (m_R + \epsilon)).
 *
 * 4. Dual Concept-Drift Detectors (Section 3.2):
 *    - delay-ADWIN (rmsdAdwin, A_R): Detects concept drift in arrival delay volatility.
 *    - duration-ADWIN (spanAdwin, A_D): Detects structural shifts in completed-span duration.
 *
 * 5. Four Safety Gating Constraints (Section 3.3, Algorithm 1 lines 21-25):
 *    - Gate 1 (Unresolved-state gate, Eq. 10):
 *        \rho = (|U_s| + |U_e|) / max(|U_s| + |U_e| + |C|, 1)
 *        Gate passes iff \rho < \tau (thresholdTauB).
 *    - Gate 2 (Recent-lateness START gate, Eq. 11):
 *        L_s = (# late STARTs in chunk) / (# STARTs in chunk)
 *        Gate passes iff L_s < l_s (thresholdLs).
 *    - Gate 3 (Recent-lateness completed span gate, Eq. 11):
 *        L_c = (# late completed spans in chunk) / (# completed spans in chunk)
 *        Gate passes iff L_c < l_c (thresholdLc).
 *    - Gate 4 (Span-duration drift gate / Long-span guard, Eq. 13):
 *        \Delta_{span} = (P_{95}^{recent} - P_{95}^{base}) / max(P_{95}^{base}, 1)
 *        Suppresses emission once if relative duration shift exceeds margin (!blockNextEmissionForLongSpanDrift).
 *
 * 6. Structural Watermark Target & Candidate Construction (Section 3.1 & 3.3, Eq. 5 & 14-15):
 *    - Structural target: W^* = min(e_{max}(C), s_{min}(U_s)) (Wstar = min(ECmax, SUmin)).
 *    - Chunk mean delay evidence: \bar{d} = (1 / N_z) \sum_{j=1}^{N_z} \hat{z}_j (d = normalizedRmsdSum / count).
 *    - Candidate watermark: W_{cand} = W + floor((1 - \bar{d}) * (W^* - W)).
 *    - Watermark progression: Emitted iff W_{cand} > W.
 *
 * 7. Dynamic Sensitivity Adaptation & Scale Ratcheting (Algorithm 1 line 23 & Algorithm 2):
 *    - On gate failure: Ratchets m_R <- max(m_R, chunkMaxDelay) and cools sensitivity \delta <- max(\delta * \Delta_\delta, \delta_{min}).
 *    - On zero late arrivals: Recovers sensitivity \delta <- min(\delta / \Delta_\delta, \delta_{max}).
 *
 * 8. Unresolved Endpoint Expiry (Section 3.3, Eq. 12):
 *    - Fixes D_{max} = max(D_{min}, P_{q_D}(D_{warm})) from completed spans during warm-up.
 *    - Periodic sweep every K signals purges entries whose event-time age relative to
 *      T_{current} = max(e_{max}(C), T_{seen}^{max}) exceeds D_{max}.
 */
public class SpadeWatermarkGenerator implements WatermarkGenerator<SignalEvent> {

    /**
     * In-memory record representing an active open span (START received, awaiting END).
     */
    public static class IncompleteEvent {
        /** Unique trace / span ID */
        public String eventId;
        /** Logical event occurrence timestamp */
        public long startTime;
        /** Arrival delay at ingestion */
        public long startDelay;
        /** Physical processing time of ingestion */
        public long processingTime;
        /** Whether the start event arrived late relative to the watermark */
        public boolean startWasLate;

        public IncompleteEvent(String eventId, long startTime, long startDelay, long processingTime, boolean startWasLate) {
            this.eventId = eventId;
            this.startTime = startTime;
            this.startDelay = startDelay;
            this.processingTime = processingTime;
            this.startWasLate = startWasLate;
        }
    }

    /**
     * In-memory record representing an out-of-order END signal (END received before START).
     */
    public static class PendingEndSignal {
        /** Unique trace / span ID */
        public String eventId;
        /** Logical event occurrence timestamp */
        public long endTime;
        /** Arrival delay at ingestion */
        public long endDelay;
        /** Whether the end event arrived late relative to the watermark */
        public boolean endWasLate;

        public PendingEndSignal(String eventId, long endTime, long endDelay, boolean endWasLate) {
            this.eventId = eventId;
            this.endTime = endTime;
            this.endDelay = endDelay;
            this.endWasLate = endWasLate;
        }
    }

    /**
     * Telemetry container for a single watermark emission.
     */
    public static class EmissionRecord {
        public final String dataset;
        public final int subtask;
        public final long emissionIndex;
        public final long processingTime;
        public final long watermark;
        public final long Wstar;
        public final double mR;
        public final long Wstar_minus_mR;
        public final long previousWatermark;
        public final long candidateWatermark;
        public final double smoothingFactor;
        public final double chunkRmsdMax;
        public final double normalizedRmsd;
        public final double rho;
        public final double tauB;
        public final boolean tauGateResult;
        public final boolean gatesPass;
        public final double lateRatio;
        public final boolean spanDrift;
        public final boolean adwinDrift;
        public final long failedGateCount;
        public final long mrIncreaseCount;
        public final long mrDecreaseCount;
        public final double largestMrIncrease;
        public final double largestMrDecrease;

        public EmissionRecord(String dataset, int subtask, long emissionIndex, long processingTime,
                              long watermark, long Wstar, double mR, long candidateWatermark,
                              long previousWatermark, double smoothingFactor, double chunkRmsdMax,
                              double normalizedRmsd, double rho, double tauB, boolean tauGateResult,
                              boolean gatesPass, double lateRatio, boolean spanDrift, boolean adwinDrift,
                              long failedGateCount, long mrIncreaseCount, long mrDecreaseCount,
                              double largestMrIncrease, double largestMrDecrease) {
            this.dataset = dataset;
            this.subtask = subtask;
            this.emissionIndex = emissionIndex;
            this.processingTime = processingTime;
            this.watermark = watermark;
            this.Wstar = Wstar;
            this.mR = mR;
            this.Wstar_minus_mR = (Wstar == Long.MIN_VALUE) ? Long.MIN_VALUE : (long) (Wstar - mR);
            this.previousWatermark = previousWatermark;
            this.candidateWatermark = candidateWatermark;
            this.smoothingFactor = smoothingFactor;
            this.chunkRmsdMax = chunkRmsdMax;
            this.normalizedRmsd = normalizedRmsd;
            this.rho = rho;
            this.tauB = tauB;
            this.tauGateResult = tauGateResult;
            this.gatesPass = gatesPass;
            this.lateRatio = lateRatio;
            this.spanDrift = spanDrift;
            this.adwinDrift = adwinDrift;
            this.failedGateCount = failedGateCount;
            this.mrIncreaseCount = mrIncreaseCount;
            this.mrDecreaseCount = mrDecreaseCount;
            this.largestMrIncrease = largestMrIncrease;
            this.largestMrDecrease = largestMrDecrease;
        }
    }

    private static final AtomicInteger SUBTASK_ID_COUNTER = new AtomicInteger(0);
    private final int subtaskId;

    /** In-memory trajectory emission records for fine-grained trajectory reconstruction */
    private final List<EmissionRecord> subtaskEmissions = new ArrayList<>();

    // Trajectory running summary statistics
    private long minW = Long.MAX_VALUE;
    private long maxW = Long.MIN_VALUE;
    private long finalW = Long.MIN_VALUE;
    private long firstW = Long.MIN_VALUE;
    private Long firstW_ge_ET0 = null;
    private Long firstW_ge_0 = null;
    private long negWCount = 0;
    private long zeroWCount = 0;
    private long nonNegWCount = 0;
    private long posWCount = 0;

    // mR running summary statistics
    private double initialWarmupMR = -1.0;
    private double maxMR = 0.0;
    private double finalMR = 0.0;

    // Failed-gate metrics tracked separately
    private long failedGateCount = 0;
    private long failedGateMrEligibleCount = 0;
    private long actualMrIncreases = 0;
    private double largestMrIncrease = 0.0;
    private long actualMrDecreases = 0;
    private double totalMrIncrease = 0.0;
    private double totalMrDecrease = 0.0;
    private double largestMrDecrease = 0.0;
    private long capHitCount = 0;
    private double uncappedCandidateMRMax = 0.0;

    // Normalization saturation telemetry
    private long totalNormalizedObservations = 0;
    private long normalizedEqualsOneCount = 0;
    private double rawNormalizedRatioMax = 0.0;

    // Emission timing telemetry
    private long firstEmissionPT = Long.MIN_VALUE;
    private long lastEmissionPT = Long.MIN_VALUE;

    private boolean summaryEmitted = false;

    private final StreamSpanConfig config;

    /** Primary ADWIN2 detector monitoring normalized RMSD delay volatility */
    private final Adwin2 rmsdAdwin = new Adwin2();

    /** Secondary ADWIN2 detector monitoring structural shifts in span duration */
    private final Adwin2 spanAdwin = new Adwin2();

    /** Active open starts buffer keyed by eventId */
    private final Map<String, IncompleteEvent> activeStarts = new HashMap<>();

    /** Premature end signals buffer keyed by eventId */
    private final Map<String, PendingEndSignal> pendingEnds = new HashMap<>();

    /** Current watermark timestamp emitted to downstream operators */
    private long currentWatermark = Long.MIN_VALUE;

    /** Highest event timestamp observed so far */
    private long maxEventTimeSeen = Long.MIN_VALUE;

    /** Highest event timestamp observed among START signals */
    private long Smax = Long.MIN_VALUE;

    /** Highest event timestamp observed among completed span END signals */
    private long ECmax = Long.MIN_VALUE;

    /** Total number of completed spans matched and processed */
    private long completedEventCountForRmsd = 0;

    /** Cumulative sum of trajectory RMSD values observed */
    private double sumTrajectoryRmsd = 0.0;

    /** Most recent trajectory RMSD observation */
    private double latestTrajectoryRmsd = 0.0;

    /** Warmup counter for establishing baseline RMSD scale m_R */
    private int rmsdWarmupCount = 0;

    /** Number of warmup observations required before drift detection activates */
    private int rmsdWarmupLimit = 100;

    /** Number of completed spans required before maxEventSize is learned */
    private int maxEventSizeWarmupLimit = 100;

    /** Normalization scale parameter (maximum RMSD observed during warmup) */
    private double mR = 0.0;

    /** Small constant to prevent division by zero during normalization */
    private double epsilon = 0.000001;

    /** Peak RMSD observed within the current evaluation chunk */
    private double chunkRmsdMax = 0.0;

    /** Running sum of normalized RMSD values in the current chunk */
    private double normalizedRmsdSum = 0.0;

    /** Count of normalized RMSD values in the current chunk */
    private long normalizedRmsdCount = 0;

    /** Average normalized RMSD delay d in [0.0, 1.0] used for smoothing */
    private double d = 0.0;

    /** Flag indicating a new RMSD observation was registered since last evaluation */
    private boolean hasNewRmsdObservation = false;

    // Gating window statistics (reset on watermark emission)
    private long gateTotalStarts = 0;
    private long gateLateStarts = 0;
    private long gateTotalCompletedSpans = 0;
    private long gateLateCompletedSpans = 0;

    /** Active confidence parameter for rmsdAdwin (delta) */
    private double proposedAdwinDelta;

    /** Multiplicative sensitivity decay factor (delta_delta) */
    private double deltaDelta;

    /** Gate 2 threshold: Maximum allowable late start ratio (ls) */
    private double thresholdLs;

    /** Gate 3 threshold: Maximum allowable late completed span ratio (lc) */
    private double thresholdLc;

    /** Gate 1 bounded threshold tau_B in [0, 1]. */
    private double thresholdTauB;

    // Span-duration drift detection state
    private boolean spanBaselineReady = false;
    private final List<Long> spanBaselineSamples = new ArrayList<>();
    private final List<Long> recentSpanSamples = new ArrayList<>();
    private double baselineSpanP50 = 0.0;
    private double baselineSpanP95 = 0.0;
    private boolean blockNextEmissionForLongSpanDrift = false;

    // Adaptive maxEventSize span retention state
    private boolean maxEventSizeReady = false;
    private long maxEventSize = 1000;
    private final List<Long> warmupSpans = new ArrayList<>();
    private int warmupCompletedEvents = 0;
    private long maxEventSizeExpiredCount = 0;

    // Telemetry and diagnostic counters
    private long rmsdDriftDetectedCount = 0;
    private long noDriftCount = 0;
    private long noNewRmsdObservationCount = 0;
    private long blockedByLateRatioCount = 0;
    private long blockedByRhoCount = 0;
    private long blockedBySpanDriftCount = 0;
    private long candidateNotAdvancedCount = 0;
    private long longSpanDriftBlockCount = 0;
    private long longSpanDriftPassCount = 0;

    // --- DIAGNOSTIC TELEMETRY FIELDS ---
    private long diagEvalCount = 0;
    private long diagBlockAdwinRmsd = 0;
    private long diagBlockLateRatio = 0;
    private long diagBlockRho = 0;
    private long diagBlockSpanDrift = 0;
    private long diagBlockStructural = 0;
    private long diagBlockNonAdvancing = 0;
    private long diagWmReleases = 0;
    
    private double diagInitialDelta = -1.0;
    private double diagFinalDelta = -1.0;
    private double diagMinDelta = Double.MAX_VALUE;
    private double diagMaxDelta = Double.MIN_VALUE;
    private long diagDeltaDecreaseAttempts = 0;
    private long diagDeltaRecoveryAttempts = 0;

    // Metric counters
    private long totalSignals = 0;
    private long lateSignals = 0;
    // [UNUSED - COMMENTED OUT]: Legacy tumbling window tracking fields superseded by direct watermark evaluation
    // private long nextWindowEnd = Long.MIN_VALUE;
    // private long totalWindowDelay = 0;
    // private long closedWindowCount = 0;
    // private double avgWindowDelay = 0.0;

    // Reference time origins for watermark latency telemetry
    private long et0 = Long.MIN_VALUE;
    private static final List<SpadeWatermarkGenerator> ACTIVE_GENERATORS = Collections.synchronizedList(new ArrayList<>());
    private static final Object SUMMARY_LOCK = new Object();
    private static boolean globalSummaryPrinted = false;
    private volatile boolean eosReached = false;

    public static void resetState() {
        synchronized (SUMMARY_LOCK) {
            globalSummaryPrinted = false;
            synchronized (ACTIVE_GENERATORS) {
                ACTIVE_GENERATORS.clear();
            }
        }
    }

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            emitGlobalSummary();
        }, "RmsdTelemetryShutdownHook"));
    }

    private long pt0 = Long.MIN_VALUE;
    private long currentProcessingTime = Long.MIN_VALUE;

    private long watermarkEmissionCount = 0;
    private long firstWatermark = Long.MIN_VALUE;
    private long lastWatermark = Long.MIN_VALUE;
    private long windowBoundaryCrossings = 0;

    /**
     * Constructs a SpadeWatermarkGenerator using settings from StreamSpanConfig.
     *
     * @param config Active configuration instance.
     */
    public SpadeWatermarkGenerator(StreamSpanConfig config) {
        this.config = config;
        this.subtaskId = SUBTASK_ID_COUNTER.getAndIncrement();
        this.et0 = config.et0;
        this.pt0 = config.pt0;
        this.proposedAdwinDelta = config.rmsdAdwinDelta;
        this.diagInitialDelta = this.proposedAdwinDelta;
        this.deltaDelta = config.rmsdAdwinDeltaDelta;
        this.thresholdLs = config.rmsdThresholdLs;
        this.thresholdLc = config.rmsdThresholdLc;
        this.thresholdTauB = StreamSpanConfig.requireBoundedTauB(config.rmsdThresholdTauB);
        this.maxEventSize = config.rmsdMaxEventSizeMinMs;
        this.rmsdWarmupLimit = config.rmsdWarmupObservations;
        this.maxEventSizeWarmupLimit = config.maxEventSizeWarmupCompletions;
        ACTIVE_GENERATORS.add(this);
    }

    /**
     * Core event ingestion handler invoked for every SignalEvent.
     *
     * Workflow:
     * 1. Detects EOS sentinel to trigger terminal flush.
     * 2. Initializes reference origins (et0, pt0) on first record.
     * 3. Evaluates event lateness against currentWatermark.
     * 4. If START:
     *    - Feeds start arrival delay to RMSD observation stream.
     *    - Matches against pendingEnds. If matched, calculates trajectory RMSD and span duration.
     *    - If unmatched, registers into activeStarts.
     * 5. If END:
     *    - Matches against activeStarts. If matched, updates ECmax, trajectory RMSD, and span distribution.
     *    - If unmatched (premature end), buffers into pendingEnds.
     * 6. Periodically invokes expireOldSignals() every 5,000 events to purge stale unclosed starts.
     * 7. Attempts watermark generation via tryEmitProposedWatermark().
     *
     * @param event          Incoming SignalEvent.
     * @param eventTimestamp Event timestamp (ms).
     * @param output         WatermarkOutput collector.
     */
    @Override
    public void onEvent(SignalEvent event, long eventTimestamp, WatermarkOutput output) {
        if ("EOS_SENTINEL".equals(event.eventId) || eventTimestamp >= Long.MAX_VALUE - 2000000L) {
            output.emitWatermark(new Watermark(Long.MAX_VALUE - 1));
            this.eosReached = true;
            boolean allFinished;
            synchronized (ACTIVE_GENERATORS) {
                allFinished = !ACTIVE_GENERATORS.isEmpty() && ACTIVE_GENERATORS.stream().allMatch(g -> g.eosReached);
            }
            if (allFinished) {
                emitGlobalSummary();
            }
            return;
        }

        totalSignals++;

        if (et0 == Long.MIN_VALUE) {
            et0 = eventTimestamp;
            pt0 = event.processingTime;
        }
        if (event.processingTime > currentProcessingTime) {
            currentProcessingTime = event.processingTime;
        }

        if (eventTimestamp > maxEventTimeSeen) {
            maxEventTimeSeen = eventTimestamp;
        }

        // [UNUSED - COMMENTED OUT]: Legacy window boundary computation
        // if (nextWindowEnd == Long.MIN_VALUE) {
        //     long wStart = eventTimestamp - Math.floorMod(eventTimestamp, config.windowSizeMs);
        //     nextWindowEnd = wStart + config.windowSizeMs;
        // }

        long delay = Math.abs(event.processingTime - eventTimestamp);
        boolean isLate = (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark);
        if (isLate) {
            lateSignals++;
        }

        if (event.isStart()) {
            gateTotalStarts++;
            if (isLate) gateLateStarts++;
            Smax = Math.max(Smax, eventTimestamp);

            if (pendingEnds.containsKey(event.eventId)) {
                // Out-of-order resolution: matching premature END already buffered
                // POINT_END was observed when the unmatched END arrived, so completing
                // the span contributes only its trajectory observation here.
                PendingEndSignal pendingEnd = pendingEnds.remove(event.eventId);
                gateTotalCompletedSpans++;
                if (isLate || pendingEnd.endWasLate) {
                    gateLateCompletedSpans++;
                }
                long spanDuration = pendingEnd.endTime - eventTimestamp;
                ECmax = Math.max(ECmax, pendingEnd.endTime);
                observeCompletedEventForRmsd(delay, pendingEnd.endDelay);
                observeCompletedSpan(spanDuration);
                observeSpanDistribution(spanDuration);
            } else {
                // Unmatched START contributes the point-level observation for this span.
                processRmsdObservation(delay);
                activeStarts.put(event.eventId, new IncompleteEvent(event.eventId, eventTimestamp, delay, event.processingTime, isLate));
            }
        } else {
            if (activeStarts.containsKey(event.eventId)) {
                // In-order resolution: matching START buffered
                IncompleteEvent start = activeStarts.remove(event.eventId);
                gateTotalCompletedSpans++;
                if (isLate || start.startWasLate) {
                    gateLateCompletedSpans++;
                }
                long spanDuration = eventTimestamp - start.startTime;
                ECmax = Math.max(ECmax, eventTimestamp);
                observeCompletedEventForRmsd(start.startDelay, delay);
                observeCompletedSpan(spanDuration);
                observeSpanDistribution(spanDuration);
            } else {
                // Premature END arrived before its matching START
                // Observe the unresolved END immediately. Its eventual matching START
                // will contribute only the completed trajectory observation.
                processRmsdObservation(delay);
                pendingEnds.put(event.eventId, new PendingEndSignal(event.eventId, eventTimestamp, delay, isLate));
            }
        }

        // Periodic eviction check every 100 events to purge stale open starts past maxEventSize
        if (totalSignals % 500 == 0) {
            expireOldSignals();
        }
        tryEmitProposedWatermark(output);
    }

    /**
     * Learns and dynamically sets the adaptive maxEventSize span retention horizon (Option B).
     *
     * During warmup (first N completions), collects completed span durations and establishes
     * maxEventSize at the configured percentile (e.g. P75, P85, P90, P95, P99) of the observed
     * distribution.
     *
     * In Option B, outlier spans past warmup do not ratchet up maxEventSize, ensuring that
     * lingering unclosed starts exceeding the percentile horizon are adaptively purged in Event Time.
     *
     * @param span Observed span duration (endTime - startTime) in milliseconds.
     */
    private void observeCompletedSpan(long span) {
        if (span < 0) span = 0;

        if (maxEventSizeReady) {
            // Option B: Once the percentile horizon is established during warmup, do NOT inflate
            // maxEventSize on outliers, allowing spans past the target percentile horizon to be
            // adaptively expired by expireOldSignals() in Event Time.
            return;
        }

        warmupSpans.add(span);
        warmupCompletedEvents++;

        if (warmupCompletedEvents >= maxEventSizeWarmupLimit) {
            Collections.sort(warmupSpans);
            int index = (int) Math.ceil(config.rmsdSpanPercentile * warmupSpans.size()) - 1;
            if (index < 0) index = 0;
            if (index >= warmupSpans.size()) index = warmupSpans.size() - 1;
            long percentileSpan = warmupSpans.get(index);
            maxEventSize = Math.max(config.rmsdMaxEventSizeMinMs, percentileSpan);
            maxEventSizeReady = true;
        }
    }

    /**
     * Feeds completed span durations into spanAdwin to detect structural duration inflation.
     *
     * If span duration distribution undergoes a statistically significant upward shift
     * exceeding spanDriftMargin, blocks the upcoming watermark emission (Gate 4).
     *
     * @param span Observed span duration in milliseconds.
     */
    private void observeSpanDistribution(long span) {
        if (span < 0) span = 0;

        if (!spanBaselineReady) {
            spanBaselineSamples.add(span);
            if (spanBaselineSamples.size() < config.spanBaselineSize) return;

            baselineSpanP50 = percentileFromList(spanBaselineSamples, 0.50);
            baselineSpanP95 = percentileFromList(spanBaselineSamples, 0.95);
            spanBaselineReady = true;
            recentSpanSamples.clear();
            return;
        }

        recentSpanSamples.add(span);
        while (recentSpanSamples.size() > config.recentSpanSize) {
            recentSpanSamples.remove(0);
        }

        double normalizedSpan = normalizeSpanDuration(span);
        spanAdwin.add(normalizedSpan);

        boolean spanDrift = spanAdwin.detectDrift(config.adwinDelta);
        if (!spanDrift) return;

        double recentP95 = percentileFromList(recentSpanSamples, 0.95);
        double relativeShift = (recentP95 - baselineSpanP95) / Math.max(baselineSpanP95, 1.0);

        if (relativeShift > config.spanDriftMargin) {
            blockNextEmissionForLongSpanDrift = true;
        }
    }

    /**
     * Normalizes a raw span duration against the baseline P50 and P95 distribution.
     *
     * @param span Raw span duration in milliseconds.
     * @return Normalized span duration scaled into [0.0, 1.0].
     */
    private double normalizeSpanDuration(long span) {
        double denominator = baselineSpanP95 - baselineSpanP50;
        if (denominator < 1.0) denominator = 1.0;
        double normalized = (span - baselineSpanP50) / denominator;
        if (normalized < 0.0) normalized = 0.0;
        if (normalized > 1.0) normalized = 1.0;
        return normalized;
    }

    /**
     * Helper to compute an arbitrary percentile from an unordered list of long values.
     *
     * @param values     List of sample values.
     * @param percentile Desired percentile in [0.0, 1.0] (e.g. 0.50 for median, 0.95 for P95).
     * @return Interpolated percentile value.
     */
    private double percentileFromList(List<Long> values, double percentile) {
        if (values.isEmpty()) return 0.0;
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int index = (int) Math.ceil(percentile * sorted.size()) - 1;
        if (index < 0) index = 0;
        if (index >= sorted.size()) index = sorted.size() - 1;
        return sorted.get(index);
    }

    /**
     * Garbage collection routine purging unclosed starts and ends whose event-time
     * age exceeds the adaptively learned maxEventSize horizon.
     *
     * Unpins SUmin so that abandoned or corrupted trace starts do not permanently freeze watermarks.
     */
    private void expireOldSignals() {
        if (!maxEventSizeReady) return;
        long currentET = Math.max(ECmax, maxEventTimeSeen);
        if (currentET == Long.MIN_VALUE) return;

        activeStarts.entrySet().removeIf(entry -> {
            if (currentET - entry.getValue().startTime > maxEventSize) {
                maxEventSizeExpiredCount++;
                return true;
            }
            return false;
        });

        pendingEnds.entrySet().removeIf(entry -> {
            if (currentET - entry.getValue().endTime > maxEventSize) {
                maxEventSizeExpiredCount++;
                return true;
            }
            return false;
        });
    }

    /**
     * Computes the continuous trajectory RMSD for a completed span (Observation 2).
     *
     * Formula (Paper Equation 4):
     *   z = sqrt((startDelay^2 + startDelay * endDelay + endDelay^2) / 3.0)
     *
     * Models the root-mean-square arrival delay across the entire lifetime of the span.
     *
     * @param startDelay Arrival delay of the START signal (ms).
     * @param endDelay   Arrival delay of the END signal (ms).
     */
    private void observeCompletedEventForRmsd(long startDelay, long endDelay) {
        double trajectoryRmsd = Math.sqrt((startDelay * startDelay + startDelay * endDelay + endDelay * endDelay) / 3.0);
        processRmsdObservation(trajectoryRmsd);
        latestTrajectoryRmsd = trajectoryRmsd;
        sumTrajectoryRmsd += trajectoryRmsd;
        completedEventCountForRmsd++;
    }

    /**
     * Normalizes an RMSD observation against m_R, updates chunk statistics,
     * and feeds it into rmsdAdwin for drift detection.
     *
     * @param z Raw delay or trajectory RMSD observation.
     */
    private void processRmsdObservation(double z) {
        if (z < 0) z = 0;
        if (z > chunkRmsdMax) chunkRmsdMax = z;

        // Establish scale parameter m_R during warmup
        if (rmsdWarmupCount < rmsdWarmupLimit) {
            if (z > mR) {
                mR = z;
            }
            rmsdWarmupCount++;
            if (rmsdWarmupCount == rmsdWarmupLimit) {
                initialWarmupMR = mR;
                maxMR = mR;
            }
            return;
        }

        // Normalize observation into [0.0, 1.0]
        double rawRatio = z / (mR + epsilon);
        if (rawRatio > rawNormalizedRatioMax) {
            rawNormalizedRatioMax = rawRatio;
        }
        double normalizedValue = Math.min(1.0, rawRatio);
        totalNormalizedObservations++;
        if (normalizedValue >= 1.0 - 1e-9) {
            normalizedEqualsOneCount++;
        }
        rmsdAdwin.add(normalizedValue);
        normalizedRmsdSum += normalizedValue;
        normalizedRmsdCount++;
        d = normalizedRmsdSum / normalizedRmsdCount;
        hasNewRmsdObservation = true;
    }

    /**
     * Calculates Gate 1's bounded queue-incompleteness representation rho_B.
     *
     * This is the exact monotonic reparameterization of the historical ratio:
     *   rho_R = U / max(C, 1)
     *   rho_B = rho_R / (1 + rho_R) = U / (U + max(C, 1))
     *
     * Addition is performed in double precision to avoid integral overflow.
     *
     * @return Bounded incompleteness value rho_B in [0, 1).
     */
    private double getRho() {
        long unresolvedCount = (long) activeStarts.size() + (long) pendingEnds.size();
        return boundedRho(unresolvedCount, completedEventCountForRmsd);
    }

    /** Package-independent deterministic helper used by the Gate 1 equivalence test. */
    public static double boundedRho(long unresolvedCount, long completedCount) {
        if (unresolvedCount < 0L || completedCount < 0L) {
            throw new IllegalArgumentException("Gate 1 counts must be non-negative");
        }
        double unresolved = (double) unresolvedCount;
        double totalDenominator = Math.max(unresolved + (double) completedCount, 1.0);
        return unresolved / totalDenominator;
    }

    /**
     * Calculates the minimum event timestamp among all active open starts (SUmin).
     *
     * Serves as the trailing safety barrier: ensures watermarks do not advance past
     * the earliest incomplete transaction in flight. If sumin_timeout_ms > 0, skips
     * starts that have exceeded the processing-time timeout.
     *
     * @return Earliest active start timestamp, or Long.MAX_VALUE if activeStarts is empty.
     */
    private long getSUmin() {
        if (activeStarts.isEmpty()) return Long.MAX_VALUE;
        long minStart = Long.MAX_VALUE;
        for (IncompleteEvent start : activeStarts.values()) {
            // Option B: sumin_timeout check commented out per user instruction;
            // start expiration is governed adaptively by maxEventSize in Event Time.
            // if (config.rmsdSuminTimeoutMs <= 0 || (currentProcessingTime - start.processingTime) <= config.rmsdSuminTimeoutMs) {
            if (start.startTime < minStart) minStart = start.startTime;
            // }
        }
        return minStart;
    }

    /**
     * Calculates Gate 2: Fraction of late START signals in the current evaluation window.
     *
     * @return Ls ratio.
     */
    private double getLateStartRatio() {
        if (gateTotalStarts == 0) return 0.0;
        return (double) gateLateStarts / gateTotalStarts;
    }

    /**
     * Calculates Gate 3: Fraction of late completed spans in the current evaluation window.
     *
     * @return Lc ratio.
     */
    private double getLateCompletedSpanRatio() {
        if (gateTotalCompletedSpans == 0) return 0.0;
        return (double) gateLateCompletedSpans / gateTotalCompletedSpans;
    }

    /**
     * Core watermark evaluation and generation logic (Paper Algorithm 2).
     *
     * Evaluation Flow:
     * 1. Requires completed warmup and at least one new RMSD observation.
     * 2. Tests rmsdAdwin for concept drift at confidence proposedAdwinDelta.
     * 3. Evaluates all 4 safety gates:
     *    - Late start ratio Ls < thresholdLs
     *    - Late span ratio Lc < thresholdLc
     *    - Bounded queue incompleteness rho_B <= thresholdTauB
     *    - Span duration inflation check (!blockNextEmissionForLongSpanDrift)
     * 4. If any gate fails:
     *    - Updates normalization scale mR if needed.
     *    - Cools sensitivity: proposedAdwinDelta = proposedAdwinDelta * deltaDelta.
     *    - Aborts emission to avoid premature window closure.
     * 5. If all gates pass:
     *    - Computes structural ideal target: W* = min(ECmax, SUmin).
     *    - Applies linear interpolation smoothing with normalized delay d:
     *        candidateWatermark = Wprev + (1.0 - d) * (W* - Wprev)
     *    - If candidateWatermark > currentWatermark, emits new watermark and records latency.
     *    - Recovers sensitivity: proposedAdwinDelta = proposedAdwinDelta / deltaDelta.
     *    - Resets chunk accumulators for next cycle.
     *
     * @param output WatermarkOutput collector.
     */
    private void tryEmitProposedWatermark(WatermarkOutput output) {
        if (rmsdWarmupCount < rmsdWarmupLimit) {
            return;
        }
        if (!hasNewRmsdObservation) {
            noNewRmsdObservationCount++;
            return;
        }
        hasNewRmsdObservation = false;
        diagEvalCount++;

        // Detect concept drift in delay volatility
        boolean drift = rmsdAdwin.detectDrift(proposedAdwinDelta);
        if (!drift) {
            noDriftCount++;
            diagBlockAdwinRmsd++;
            return;
        }

        rmsdDriftDetectedCount++;

        // Evaluate the 4 safety gates
        double lateStartRatio = getLateStartRatio();
        double lateCompletedSpanRatio = getLateCompletedSpanRatio();
        double rho = getRho();

        boolean lateRatioGatesPass = lateStartRatio < thresholdLs && lateCompletedSpanRatio < thresholdLc;
        boolean rhoGatePass = rho < thresholdTauB;
        boolean spanDriftGatePass = !blockNextEmissionForLongSpanDrift;

        boolean gatesPass = lateRatioGatesPass && rhoGatePass && spanDriftGatePass;

        // -----------------------------------------------------------------
        // Paper Algorithm 2 Gating Adaptation:
        // If any of the four gates fails: abort emission, reset long-span guard,
        // ratchet mR using chunk maximum delay evidence, and decrease sensitivity.
        // -----------------------------------------------------------------
        if (!gatesPass) {
            failedGateCount++;
            if (!lateRatioGatesPass) {
                diagBlockLateRatio++;
            }
            if (!rhoGatePass) {
                diagBlockRho++;
            }
            if (!spanDriftGatePass) {
                diagBlockSpanDrift++;
                longSpanDriftBlockCount++;
            }
            blockNextEmissionForLongSpanDrift = false;

            // Paper Algorithm 2 Lines 30-31: Update mR and decrease sensitivity when any gate fails
            if (chunkRmsdMax > mR) {
                failedGateMrEligibleCount++;
                if (chunkRmsdMax > uncappedCandidateMRMax) {
                    uncappedCandidateMRMax = chunkRmsdMax;
                }
                if (config.rmsdEnableFailedGateMrRatcheting) {
                    if (config.rmsdMaxMR != null && config.rmsdMaxMR > 0L && chunkRmsdMax > config.rmsdMaxMR) {
                        capHitCount++;
                    }
                    double newMR = chunkRmsdMax;
                    if (config.rmsdMaxMR != null && config.rmsdMaxMR > 0L) {
                        newMR = Math.min(newMR, (double) config.rmsdMaxMR);
                    }
                    if (newMR > mR) {
                        double increase = newMR - mR;
                        mR = newMR;
                        actualMrIncreases++;
                        totalMrIncrease += increase;
                        if (increase > largestMrIncrease) {
                            largestMrIncrease = increase;
                        }
                        if (mR > maxMR) {
                            maxMR = mR;
                        }
                    }
                }
            }
            proposedAdwinDelta = proposedAdwinDelta * deltaDelta;
            diagDeltaDecreaseAttempts++;
            if (proposedAdwinDelta < diagMinDelta) diagMinDelta = proposedAdwinDelta;
            if (proposedAdwinDelta > diagMaxDelta) diagMaxDelta = proposedAdwinDelta;
            diagFinalDelta = proposedAdwinDelta;
            if (proposedAdwinDelta < 1e-23) {
                proposedAdwinDelta = 1e-23;
            }
            return;
        }

        longSpanDriftPassCount++;

        boolean isCleanChunk = (gateLateStarts == 0 && gateLateCompletedSpans == 0);
        if (isCleanChunk) {
            // Paper Algorithm 2 Line 25: increase sensitivity on clean chunk
            proposedAdwinDelta = proposedAdwinDelta / deltaDelta;
            diagDeltaRecoveryAttempts++;
            if (proposedAdwinDelta < diagMinDelta) diagMinDelta = proposedAdwinDelta;
            if (proposedAdwinDelta > diagMaxDelta) diagMaxDelta = proposedAdwinDelta;
            diagFinalDelta = proposedAdwinDelta;
            if (proposedAdwinDelta > 1.0) {
                proposedAdwinDelta = 1.0;
            }
        }

        // Gating Passed: compute structural target W*
        long SUmin = getSUmin();
        long Wstar = Math.min(ECmax, SUmin);

        if (Wstar == Long.MIN_VALUE || Wstar == Long.MAX_VALUE) {
            diagBlockStructural++;
            return;
        }

        // Initial previous watermark reference: strictly Wprev = 0
        long Wprev = (currentWatermark == Long.MIN_VALUE) ? 0L : currentWatermark;

        // Linear interpolation smoothing using mean normalized delay d
        double d = normalizedRmsdSum / Math.max(normalizedRmsdCount, 1);
        long candidateWatermark = Wprev + (long) ((1.0 - d) * (Wstar - Wprev));

        // Strictly monotonic watermark emission
        if (candidateWatermark > currentWatermark) {
            long prevWm = currentWatermark;
            currentWatermark = candidateWatermark;
            watermarkEmissionCount++;
            diagWmReleases++;
            if (firstWatermark == Long.MIN_VALUE) firstWatermark = currentWatermark;
            lastWatermark = currentWatermark;
            output.emitWatermark(new Watermark(currentWatermark));
            recordWatermarkEmission(currentWatermark, Wstar, mR, candidateWatermark, prevWm,
                (1.0 - d), chunkRmsdMax, d, rho, rhoGatePass, gatesPass,
                Math.max(lateStartRatio, lateCompletedSpanRatio), !spanDriftGatePass, drift,
                failedGateCount, actualMrIncreases, actualMrDecreases, largestMrIncrease, largestMrDecrease);

            // Reset chunk accumulators for next evaluation cycle ONLY upon advancing emission
            normalizedRmsdSum = 0.0;
            normalizedRmsdCount = 0;
            this.d = 0.0;
            chunkRmsdMax = 0.0;

            gateTotalStarts = 0;
            gateLateStarts = 0;
            gateTotalCompletedSpans = 0;
            gateLateCompletedSpans = 0;
        } else {
            candidateNotAdvancedCount++;
            diagBlockNonAdvancing++;
        }
    }

    private long totalWatermarkLatency = 0;
    private long watermarkReleaseCount = 0;
    private long lastRecordedWatermark = Long.MIN_VALUE;

    /**
     * Telemetry helper calculating watermark latency relative to ideal processing time.
     */
    private void recordWatermarkEmission(long watermark) {
        recordWatermarkEmission(watermark, Long.MIN_VALUE, mR, watermark, lastRecordedWatermark,
            1.0, 0.0, 0.0, 0.0, true, true, 0.0, false, false,
            failedGateCount, actualMrIncreases, actualMrDecreases, largestMrIncrease, largestMrDecrease);
    }

    private void recordWatermarkEmission(long watermark, long Wstar, double mR_val, long candidateWatermark,
                                         long previousWatermark, double smoothingFactor, double chunkRmsdMaxVal,
                                         double normalizedRmsdVal, double rho, boolean tauGateResult,
                                         boolean gatesPass, double lateRatio, boolean spanDrift, boolean adwinDrift,
                                         long failedGateCountVal, long mrIncreaseCountVal, long mrDecreaseCountVal,
                                         double largestMrIncreaseVal, double largestMrDecreaseVal) {
        if (watermark == Long.MIN_VALUE || watermark >= Long.MAX_VALUE - 2_000_000_000L) return;
        if (et0 == Long.MIN_VALUE || pt0 == Long.MIN_VALUE) return;
        if (watermark <= lastRecordedWatermark) return;

        long idealPT = pt0 + (watermark - et0);
        long latency = currentProcessingTime - idealPT;

        totalWatermarkLatency += latency;
        watermarkReleaseCount++;
        lastRecordedWatermark = watermark;

        if (watermark < minW) minW = watermark;
        if (watermark > maxW) maxW = watermark;
        finalW = watermark;
        if (firstW == Long.MIN_VALUE) firstW = watermark;
        if (firstW_ge_ET0 == null && watermark >= et0) firstW_ge_ET0 = watermark;
        if (firstW_ge_0 == null && watermark >= 0) firstW_ge_0 = watermark;
        if (watermark < 0) negWCount++;
        else if (watermark == 0) zeroWCount++;
        if (watermark >= 0) nonNegWCount++;
        if (watermark > 0) posWCount++;

        if (firstEmissionPT == Long.MIN_VALUE) {
            firstEmissionPT = currentProcessingTime;
        }
        lastEmissionPT = currentProcessingTime;

        subtaskEmissions.add(new EmissionRecord(
            config.dataset, subtaskId, watermarkReleaseCount, currentProcessingTime,
            watermark, Wstar, mR_val, candidateWatermark, previousWatermark,
            smoothingFactor, chunkRmsdMaxVal, normalizedRmsdVal, rho, thresholdTauB, tauGateResult,
            gatesPass, lateRatio, spanDrift, adwinDrift,
            failedGateCountVal, mrIncreaseCountVal, mrDecreaseCountVal,
            largestMrIncreaseVal, largestMrDecreaseVal
        ));

        System.out.println("WATERMARK_RELEASE_COUNT:1:LATENCY:" + latency);
        if (watermarkReleaseCount <= 10 || watermarkReleaseCount % 500 == 0) {
            System.out.println("[WATERMARK_LATENCY] W=" + watermark + " ET0=" + et0 + " PT0=" + pt0 + " PT_release=" + currentProcessingTime + " idealPT=" + idealPT + " latency=" + latency);
        }
    }

    /**
     * Emits terminal execution summary containing both run-level and mR statistics.
     */
    public static void emitGlobalSummary() {
        synchronized (SUMMARY_LOCK) {
            if (globalSummaryPrinted) return;
            globalSummaryPrinted = true;

            long totalK = 0;
            long minW = Long.MAX_VALUE;
            long maxW = Long.MIN_VALUE;
            long finalW = Long.MIN_VALUE;
            long firstW = Long.MIN_VALUE;
            Long firstW_ge_ET0 = null;
            Long firstW_ge_0 = null;
            long negW = 0;
            long zeroW = 0;
            long nonNegW = 0;
            long posW = 0;
            double initMR = 0;
            double maxMR = 0;
            double finalMR = 0;
            long failedGateCount = 0;
            long failedGateMrEligibleCount = 0;
            long actualMrIncreases = 0;
            double largestMrIncrease = 0.0;
            long actualMrDecreases = 0;
            double totalMrIncrease = 0.0;
            double totalMrDecrease = 0.0;
            double largestMrDecrease = 0.0;
            long capHitCount = 0;
            double uncappedCandidateMRMax = 0.0;
            long totalNormalizedObservations = 0;
            long normalizedEqualsOneCount = 0;
            double rawNormalizedRatioMax = 0.0;
            long globalEt0 = Long.MIN_VALUE;
            long firstEmissionPT = Long.MAX_VALUE;
            long lastEmissionPT = Long.MIN_VALUE;

            List<EmissionRecord> allEmissions = new ArrayList<>();
            String trajectoryFilePath = null;

            synchronized (ACTIVE_GENERATORS) {
                for (SpadeWatermarkGenerator gen : ACTIVE_GENERATORS) {
                    if (gen.et0 > Long.MIN_VALUE && (globalEt0 == Long.MIN_VALUE || gen.et0 < globalEt0)) {
                        globalEt0 = gen.et0;
                    }
                    gen.finalMR = gen.mR;
                    if (gen.initialWarmupMR < 0) gen.initialWarmupMR = gen.mR;
                    if (gen.mR > gen.maxMR) gen.maxMR = gen.mR;

                    totalK += gen.watermarkReleaseCount;
                    if (gen.minW < minW) minW = gen.minW;
                    if (gen.maxW > maxW) maxW = gen.maxW;
                    if (gen.finalW > Long.MIN_VALUE) finalW = gen.finalW;
                    if (firstW == Long.MIN_VALUE && gen.firstW > Long.MIN_VALUE) firstW = gen.firstW;
                    if (firstW_ge_ET0 == null && gen.firstW_ge_ET0 != null) firstW_ge_ET0 = gen.firstW_ge_ET0;
                    if (firstW_ge_0 == null && gen.firstW_ge_0 != null) firstW_ge_0 = gen.firstW_ge_0;
                    negW += gen.negWCount;
                    zeroW += gen.zeroWCount;
                    nonNegW += gen.nonNegWCount;
                    posW += gen.posWCount;

                    if (gen.initialWarmupMR > initMR) initMR = gen.initialWarmupMR;
                    if (gen.maxMR > maxMR) maxMR = gen.maxMR;
                    if (gen.finalMR > finalMR) finalMR = gen.finalMR;

                    failedGateCount += gen.failedGateCount;
                    failedGateMrEligibleCount += gen.failedGateMrEligibleCount;
                    actualMrIncreases += gen.actualMrIncreases;
                    actualMrDecreases += gen.actualMrDecreases;
                    totalMrIncrease += gen.totalMrIncrease;
                    totalMrDecrease += gen.totalMrDecrease;
                    if (gen.largestMrIncrease > largestMrIncrease) largestMrIncrease = gen.largestMrIncrease;
                    if (gen.largestMrDecrease > largestMrDecrease) largestMrDecrease = gen.largestMrDecrease;
                    capHitCount += gen.capHitCount;
                    if (gen.uncappedCandidateMRMax > uncappedCandidateMRMax) uncappedCandidateMRMax = gen.uncappedCandidateMRMax;
                    totalNormalizedObservations += gen.totalNormalizedObservations;
                    normalizedEqualsOneCount += gen.normalizedEqualsOneCount;
                    if (gen.rawNormalizedRatioMax > rawNormalizedRatioMax) rawNormalizedRatioMax = gen.rawNormalizedRatioMax;
                    if (gen.firstEmissionPT > Long.MIN_VALUE && gen.firstEmissionPT < firstEmissionPT) firstEmissionPT = gen.firstEmissionPT;
                    if (gen.lastEmissionPT > lastEmissionPT) lastEmissionPT = gen.lastEmissionPT;

                    allEmissions.addAll(gen.subtaskEmissions);
                    if (trajectoryFilePath == null && gen.config != null && gen.config.rmsdTrajectoryFile != null) {
                        trajectoryFilePath = gen.config.rmsdTrajectoryFile;
                    }
                }
            }

            if (minW == Long.MAX_VALUE) minW = Long.MIN_VALUE;
            if (firstEmissionPT == Long.MAX_VALUE) firstEmissionPT = Long.MIN_VALUE;

            if (!allEmissions.isEmpty()) {
                allEmissions.sort(Comparator.comparingLong((EmissionRecord r) -> r.processingTime).thenComparingLong(r -> r.emissionIndex));
                firstW = allEmissions.get(0).watermark;
                finalW = allEmissions.get(allEmissions.size() - 1).watermark;
                firstEmissionPT = allEmissions.get(0).processingTime;
                lastEmissionPT = allEmissions.get(allEmissions.size() - 1).processingTime;
                firstW_ge_ET0 = null;
                firstW_ge_0 = null;
                for (EmissionRecord r : allEmissions) {
                    if (firstW_ge_ET0 == null && globalEt0 > Long.MIN_VALUE && r.watermark >= globalEt0) {
                        firstW_ge_ET0 = r.watermark;
                    }
                    if (firstW_ge_0 == null && r.watermark >= 0) {
                        firstW_ge_0 = r.watermark;
                    }
                }
            }

            double normalizedSaturatedAtOnePercent = (totalNormalizedObservations > 0)
                ? (100.0 * (double) normalizedEqualsOneCount / (double) totalNormalizedObservations)
                : 0.0;

            System.out.println("[SPADE_EMISSION_SUMMARY]");
            System.out.println("K=" + totalK);
            System.out.println("minW=" + (minW == Long.MIN_VALUE ? "NONE" : minW));
            System.out.println("maxW=" + (maxW == Long.MIN_VALUE ? "NONE" : maxW));
            System.out.println("finalW=" + (finalW == Long.MIN_VALUE ? "NONE" : finalW));
            System.out.println("firstW=" + (firstW == Long.MIN_VALUE ? "NONE" : firstW));
            System.out.println("firstW_ge_ET0=" + (firstW_ge_ET0 == null ? "NONE" : firstW_ge_ET0));
            System.out.println("firstW_ge_0=" + (firstW_ge_0 == null ? "NONE" : firstW_ge_0));
            System.out.println("negW=" + negW);
            System.out.println("zeroW=" + zeroW);
            System.out.println("nonNegW=" + nonNegW);
            System.out.println("posW=" + posW);
            System.out.println("initMR=" + String.format(Locale.US, "%.4f", initMR));
            System.out.println("maxMR=" + String.format(Locale.US, "%.4f", maxMR));
            System.out.println("finalMR=" + String.format(Locale.US, "%.4f", finalMR));
            System.out.println("failedGateCount=" + failedGateCount);
            System.out.println("failedGateMrEligibleCount=" + failedGateMrEligibleCount);
            System.out.println("actualMrIncreases=" + actualMrIncreases);
            System.out.println("actualMrDecreases=" + actualMrDecreases);
            System.out.println("totalMrIncrease=" + String.format(Locale.US, "%.4f", totalMrIncrease));
            System.out.println("totalMrDecrease=" + String.format(Locale.US, "%.4f", totalMrDecrease));
            System.out.println("largestMrIncrease=" + String.format(Locale.US, "%.4f", largestMrIncrease));
            System.out.println("largestMrDecrease=" + String.format(Locale.US, "%.4f", largestMrDecrease));
            System.out.println("capHitCount=" + capHitCount);
            System.out.println("uncappedCandidateMRMax=" + String.format(Locale.US, "%.4f", uncappedCandidateMRMax));
            System.out.println("totalNormalizedObservations=" + totalNormalizedObservations);
            System.out.println("normalizedEqualsOneCount=" + normalizedEqualsOneCount);
            System.out.println("normalizedSaturatedAtOnePercent=" + String.format(Locale.US, "%.4f", normalizedSaturatedAtOnePercent));
            System.out.println("rawNormalizedRatioMax=" + String.format(Locale.US, "%.4f", rawNormalizedRatioMax));
            System.out.println("firstEmissionPT=" + (firstEmissionPT == Long.MIN_VALUE ? "NONE" : firstEmissionPT));
            System.out.println("lastEmissionPT=" + (lastEmissionPT == Long.MIN_VALUE ? "NONE" : lastEmissionPT));

            if (trajectoryFilePath != null && !allEmissions.isEmpty()) {
                writeTrajectoryFile(trajectoryFilePath, allEmissions);
            }
        }
    }

    private static void writeTrajectoryFile(String filePath, List<EmissionRecord> records) {
        File file = new File(filePath);
        if (file.getParentFile() != null) {
            file.getParentFile().mkdirs();
        }
        boolean writeHeader = !file.exists() || file.length() == 0;
        try (PrintWriter pw = new PrintWriter(new BufferedWriter(new FileWriter(file, true)))) {
            if (writeHeader) {
                pw.println("dataset,subtask,emission_index,processing_time,watermark,structural_watermark_Wstar,mR,Wstar_minus_mR,previous_watermark,candidate_watermark,smoothing_factor,chunk_rmsd_max,normalized_rmsd,rho_b,tau_b,tau_gate_result,gates_pass,late_ratio,span_drift,adwin_drift,failed_gate_count,mr_increase_count,mr_decrease_count,largest_mr_increase,largest_mr_decrease");
            }
            records.sort(Comparator.comparingLong((EmissionRecord r) -> r.processingTime).thenComparingLong(r -> r.emissionIndex));
            for (EmissionRecord r : records) {
                pw.printf(Locale.US, "%s,%d,%d,%d,%d,%d,%.4f,%d,%d,%d,%.6f,%.4f,%.6f,%.6f,%.6f,%b,%b,%.6f,%b,%b,%d,%d,%d,%.4f,%.4f%n",
                    r.dataset, r.subtask, r.emissionIndex, r.processingTime,
                    r.watermark, r.Wstar, r.mR, r.Wstar_minus_mR, r.previousWatermark, r.candidateWatermark,
                    r.smoothingFactor, r.chunkRmsdMax, r.normalizedRmsd, r.rho, r.tauB, r.tauGateResult,
                    r.gatesPass, r.lateRatio, r.spanDrift, r.adwinDrift,
                    r.failedGateCount, r.mrIncreaseCount, r.mrDecreaseCount, r.largestMrIncrease, r.largestMrDecrease);
            }
        } catch (IOException e) {
            System.err.println("[WARN] Failed to write SPADE trajectory file: " + e.getMessage());
        }
    }

    /**
     * Periodic callback invoked by Flink's timer service.
     * Re-evaluates watermark generation and prints diagnostic telemetry.
     *
     * @param output WatermarkOutput collector.
     */
    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        tryEmitProposedWatermark(output);
        System.out.println("DIAGNOSTIC_METRICS:emissions=" + watermarkReleaseCount + ":totalWatermarkLatency=" + totalWatermarkLatency + ":lateSignalsInternal=" + lateSignals + ":diagEvalCount=" + diagEvalCount + ":diagBlockStructural=" + diagBlockStructural + ":diagBlockRho=" + diagBlockRho + ":diagBlockAdwinRmsd=" + diagBlockAdwinRmsd + ":diagBlockNonAdvancing=" + diagBlockNonAdvancing + ":diagBlockLateRatio=" + diagBlockLateRatio + ":diagBlockSpanDrift=" + diagBlockSpanDrift + ":diagInitialDelta=" + diagInitialDelta + ":diagFinalDelta=" + diagFinalDelta + ":diagMinDelta=" + diagMinDelta + ":diagMaxDelta=" + diagMaxDelta + ":diagDeltaDecreaseAttempts=" + diagDeltaDecreaseAttempts + ":diagDeltaRecoveryAttempts=" + diagDeltaRecoveryAttempts);
    }
}
