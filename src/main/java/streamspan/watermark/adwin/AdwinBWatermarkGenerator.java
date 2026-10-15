package streamspan.watermark.adwin;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;

/**
 * Point-Event ADWIN Watermark Generator with Single Common Delay Scale (ADWIN-B Variant).
 *
 * Scientific Design:
 * - Treats every START and END signal as a point-event observation.
 * - Single common delay scale m learned from BOTH START and END delays.
 * - Single common ADWIN2 detector A monitoring normalized delays relative to m.
 * - Smax: Maximum raw observed START event timestamp.
 * - Emax: Maximum raw observed END event timestamp.
 * - Tmax: max(Smax, Emax).
 * - Candidate watermark: W_B = Tmax - m.
 * - Lateness gate: lateElements / totalElements < lateThreshold
 *   where late is defined strictly as eventTimestamp < currentWatermark,
 *   evaluated ONLY in the non-drift branch.
 * - Chunk reset: strictly after an actual advancing watermark emission.
 * - Does NOT use (ms + me) / 2.
 * - Does NOT use span pairing, completed-span state, activeStarts, pendingEnds, SUmin, rho, or tau.
 */
public class AdwinBWatermarkGenerator implements WatermarkGenerator<SignalEvent> {

    private final StreamSpanConfig config;

    /** Single common ADWIN2 detector monitoring combined START and END normalized delays */
    private final Adwin2 A = new Adwin2();

    /** Maximum event timestamp observed among raw START signals */
    private long Smax = Long.MIN_VALUE;

    /** Maximum event timestamp observed among raw END signals */
    private long Emax = Long.MIN_VALUE;

    /** Single common estimated delay scale learned from both START and END delays */
    private long m = 1;

    /** Running count of observed signals during warmup */
    private long count = 0;

    /** Running count of observed START signals (diagnostic) */
    private long count_s = 0;

    /** Running count of observed END signals (diagnostic) */
    private long count_e = 0;

    /** Peak delay observed during current drift chunk across all signals */
    private long maxDelayInChunk = Long.MIN_VALUE;

    /** Current active ADWIN confidence parameter (delta) */
    private double adwinSensitivity;

    /** Multiplicative sensitivity decay factor (delta_delta) */
    private final double deltaDelta;

    /** Warmup period count before drift detection activates */
    private final long warmupLimit;

    /** Maximum allowable fraction of late traffic before emissions are blocked */
    private final double adwinLateThreshold;

    /** Floor value preventing delta from underflowing to zero */
    private static final double MIN_DELTA = 1e-23;

    // Windowed chunk gating counters reset per successful advancing watermark
    private long totalElements = 0;
    private long lateElements = 0;

    // Diagnostic sub-counters
    private long totalStartSignals = 0;
    private long lateStartSignals = 0;
    private long totalEndSignals = 0;
    private long lateEndSignals = 0;

    /** Flag indicating concept drift was detected in current evaluation chunk */
    private boolean adwinDriftDetectedInChunk = false;

    /** Flag indicating late traffic gate passed and watermark emission is permitted */
    private boolean adwinEmissionAllowed = false;

    /** Current watermark timestamp emitted to Flink */
    private long currentWatermark = Long.MIN_VALUE;

    // Lateness metrics across full stream
    private long totalSignals = 0;
    private long lateSignals = 0;

    // Reference time origins for watermark latency telemetry
    private long et0 = Long.MIN_VALUE;
    private long pt0 = Long.MIN_VALUE;
    private long currentProcessingTime = Long.MIN_VALUE;

    // Telemetry and diagnostics counters
    private long watermarkEmissionCount = 0;
    private long firstWatermark = Long.MIN_VALUE;
    private long lastWatermark = Long.MIN_VALUE;
    private long maxEventTimeSeen = Long.MIN_VALUE;

    private long totalWatermarkLatency = 0;
    private long watermarkReleaseCount = 0;
    private long lastRecordedWatermark = Long.MIN_VALUE;

    /**
     * Constructs an AdwinBWatermarkGenerator using settings from StreamSpanConfig.
     *
     * @param config Active configuration instance.
     */
    public AdwinBWatermarkGenerator(StreamSpanConfig config) {
        this.config = config;
        this.et0 = config.et0;
        this.pt0 = config.pt0;
        this.adwinSensitivity = config.adwinDelta;
        this.deltaDelta = config.adwinDeltaDelta;
        this.warmupLimit = config.warmupCompletions;
        this.adwinLateThreshold = config.adwinLateThreshold;
    }

    public double getLateRatio() {
        if (totalElements == 0) return 0.0;
        return (double) lateElements / totalElements;
    }

    public long getTotalElements() { return totalElements; }
    public long getLateElements() { return lateElements; }
    public long getTotalStartSignals() { return totalStartSignals; }
    public long getLateStartSignals() { return lateStartSignals; }
    public long getTotalEndSignals() { return totalEndSignals; }
    public long getLateEndSignals() { return lateEndSignals; }
    public long getTotalChunkSignals() { return totalElements; }
    public long getLateChunkSignals() { return lateElements; }
    public long getSmax() { return Smax; }
    public long getEmax() { return Emax; }
    public long getTmax() { return Math.max(Smax, Emax); }
    public long getM() { return m; }
    public double getAdwinSensitivity() { return adwinSensitivity; }
    public long getCurrentWatermark() { return currentWatermark; }
    public long getCount() { return count; }
    public long getCountS() { return count_s; }
    public long getCountE() { return count_e; }

    /**
     * Handles concept drift detected by common detector A according to Algorithm 1 semantics.
     */
    private void handleAdwinDrift() {
        adwinDriftDetectedInChunk = true;
        double lateRatio = (totalElements == 0) ? 0.0 : (double) lateElements / totalElements;

        // Paper Algorithm 1 Line 13-14: if lateElements == 0, increase sensitivity
        if (lateElements == 0) {
            adwinSensitivity = adwinSensitivity / deltaDelta;
            if (adwinSensitivity > 1.0) {
                adwinSensitivity = 1.0;
            }
        }

        // Paper Algorithm 1 Line 15: check late arrival threshold
        if (lateRatio < adwinLateThreshold) {
            adwinEmissionAllowed = true;
        } else {
            adwinEmissionAllowed = false;
            
            // Paper Algorithm 1 Line 21-22: update skewness and decrease sensitivity
            if (maxDelayInChunk > m) {
                m = maxDelayInChunk;
            }

            adwinSensitivity = adwinSensitivity * deltaDelta;
            if (adwinSensitivity < MIN_DELTA) {
                adwinSensitivity = MIN_DELTA;
            }

            // DO NOT reset chunk counters on a failed gate!
        }
    }

    /**
     * Feeds point-event arrival delay into the common ADWIN2 detector.
     * Normalizes delay into the [0.0, 1.0] range relative to running common m.
     *
     * @param delay Arrival delay (processingTime - eventTime) in milliseconds.
     * @return true if concept drift was detected, false otherwise.
     */
    private boolean processAdwinDelay(long delay) {
        count++;
        if (count <= warmupLimit) {
            if (delay > 0 && delay > m) {
                m = delay;
            }
            return false;
        }

        totalElements++;
        double normalizedDelay = Math.min(1.0, (double) delay / Math.max(m, 1));
        A.add(normalizedDelay);
        if (delay > maxDelayInChunk) {
            maxDelayInChunk = delay;
        }
        return A.detectDrift(adwinSensitivity);
    }

    /**
     * Invoked for every event passing through this parallel task.
     *
     * Workflow (Algorithm 1 faithful control flow):
     * 1. Detects EOS sentinel to trigger terminal flush.
     * 2. Updates Smax or Emax immediately.
     * 3. Warmup check: updates common m and continues.
     * 4. Post-warmup: increments totalElements.
     * 5. Feeds arrival delay to common A to detect drift.
     * 6. If drift detected:
     *    - increase sensitivity if lateElements == 0
     *    - if lateRatio < l: evaluate candidate & emit if advancing, resetting counters
     *    - else: ratchet common m & decrease sensitivity (retaining counters)
     * 7. Else (NON-DRIFT BRANCH ONLY):
     *    - if eventTimestamp < currentWatermark: lateElements++
     *
     * @param event          Incoming SignalEvent.
     * @param eventTimestamp Event timestamp (ms).
     * @param output         WatermarkOutput collector.
     */
    @Override
    public void onEvent(SignalEvent event, long eventTimestamp, WatermarkOutput output) {
        if ("EOS_SENTINEL".equals(event.eventId) || eventTimestamp >= Long.MAX_VALUE - 2000000L) {
            output.emitWatermark(new Watermark(Long.MAX_VALUE - 1));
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

        long delay = Math.abs(event.processingTime - eventTimestamp);

        // General diagnostic lateness counter for telemetry
        if (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark) {
            lateSignals++;
        }

        // 1. Update max timestamp
        if (event.isStart()) {
            count_s++;
            if (eventTimestamp > Smax) {
                Smax = eventTimestamp;
            }
        } else if (event.isEnd()) {
            count_e++;
            if (eventTimestamp > Emax) {
                Emax = eventTimestamp;
            }
        }

        // 2. Warmup check
        if (count < warmupLimit) {
            processAdwinDelay(delay);
            return;
        }

        // 3. Post-warmup observation & drift detection
        boolean drift = processAdwinDelay(delay);
        if (event.isStart()) totalStartSignals++;
        else if (event.isEnd()) totalEndSignals++;

        if (drift) {
            handleAdwinDrift();
            tryEmitAdwinWatermark(output);
        } else {
            // NON-DRIFT branch only: strictly eventTimestamp < currentWatermark
            if (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark) {
                lateElements++;
                if (event.isStart()) lateStartSignals++;
                else if (event.isEnd()) lateEndSignals++;
            }
        }
    }

    /**
     * Attempts to emit a new watermark if drift occurred and gating passed.
     *
     * Emission Rule for ADWIN-B:
     *   Tmax = max(Smax, Emax)
     *   candidateWatermark = Tmax - m
     * Resets chunk counters ONLY AFTER a successful advancing watermark emission.
     *
     * @param output WatermarkOutput collector.
     */
    private void tryEmitAdwinWatermark(WatermarkOutput output) {
        if (!adwinDriftDetectedInChunk) {
            return;
        }

        if (!adwinEmissionAllowed) {
            adwinDriftDetectedInChunk = false;
            return;
        }

        long Tmax = Math.max(Smax, Emax);
        long candidateWatermark = (Tmax == Long.MIN_VALUE) ? Long.MIN_VALUE : (Tmax - m);

        if (candidateWatermark != Long.MIN_VALUE && candidateWatermark > currentWatermark) {
            currentWatermark = candidateWatermark;
            watermarkEmissionCount++;
            if (firstWatermark == Long.MIN_VALUE) firstWatermark = currentWatermark;
            lastWatermark = currentWatermark;
            output.emitWatermark(new Watermark(currentWatermark));
            recordWatermarkEmission(currentWatermark);

            // ONLY AFTER A SUCCESSFUL ADVANCING WATERMARK EMISSION:
            // Reset chunk accumulators and counters
            totalElements = 0;
            lateElements = 0;
            totalStartSignals = 0;
            lateStartSignals = 0;
            totalEndSignals = 0;
            lateEndSignals = 0;

            maxDelayInChunk = Long.MIN_VALUE;
        }

        adwinDriftDetectedInChunk = false;
        adwinEmissionAllowed = false;
    }

    /**
     * Telemetry helper calculating watermark latency relative to ideal processing time.
     *
     * @param watermark Newly emitted watermark timestamp.
     */
    private void recordWatermarkEmission(long watermark) {
        if (watermark == Long.MIN_VALUE || watermark >= Long.MAX_VALUE - 2_000_000_000L) return;
        if (et0 == Long.MIN_VALUE || pt0 == Long.MIN_VALUE) return;
        if (watermark <= lastRecordedWatermark) return;

        long idealPT = pt0 + (watermark - et0);
        long latency = currentProcessingTime - idealPT;

        totalWatermarkLatency += latency;
        watermarkReleaseCount++;
        lastRecordedWatermark = watermark;

        System.out.println("WATERMARK_RELEASE_COUNT:1:LATENCY:" + latency);
        if (watermarkReleaseCount <= 10 || watermarkReleaseCount % 500 == 0) {
            System.out.println("[WATERMARK_LATENCY] W=" + watermark + " ET0=" + et0 + " PT0=" + pt0 + " PT_release=" + currentProcessingTime + " idealPT=" + idealPT + " latency=" + latency);
        }
    }

    /**
     * Periodic callback triggered by Flink timer service.
     *
     * @param output WatermarkOutput collector.
     */
    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        tryEmitAdwinWatermark(output);
        System.out.println("DIAGNOSTIC_METRICS:emissions=" + watermarkReleaseCount + ":totalWatermarkLatency=" + totalWatermarkLatency + ":lateSignalsInternal=" + lateSignals);
    }
}
