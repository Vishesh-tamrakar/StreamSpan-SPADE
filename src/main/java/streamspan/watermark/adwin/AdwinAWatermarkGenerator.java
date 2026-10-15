package streamspan.watermark.adwin;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;

/**
 * ADWIN Adaptive (Point-Event ADWIN-A) Watermark Generator.
 *
 * Scientific Design:
 * Treats every START and END as an independent point observation.
 * Intentionally does NOT exploit span pairing, completed-span state,
 * activeStarts, pendingEnds, SUmin, rho, maxEventSize, or other span-aware mechanisms.
 *
 * Algorithm Concept:
 * - A_s: Tracks arrival delays of START signals d_s = processingTime - eventTime
 * - A_e: Tracks arrival delays of END signals d_e = processingTime - eventTime
 * - Smax: Maximum raw observed START event timestamp
 * - Emax: Maximum raw observed END event timestamp
 * - Candidate watermark: min(Smax - m_s, Emax - m_e)
 * - Lateness gate: lateSignals / totalSignals < lateThreshold
 *   where late is defined strictly as eventTimestamp < currentWatermark.
 * - Chunk reset: only after an actual advancing watermark emission.
 */
public class AdwinAWatermarkGenerator implements WatermarkGenerator<SignalEvent> {

    private final StreamSpanConfig config;

    /** ADWIN2 drift detector monitoring normalized START signal delays */
    private final Adwin2 A_s = new Adwin2();

    /** ADWIN2 drift detector monitoring normalized END signal delays */
    private final Adwin2 A_e = new Adwin2();

    /** Maximum event timestamp observed among raw START signals */
    private long Smax = Long.MIN_VALUE;

    /** Maximum event timestamp observed among raw END signals */
    private long Emax = Long.MIN_VALUE;

    /** Current estimated delay offset for START signals */
    private long m_s = 1;

    /** Current estimated delay offset for END signals */
    private long m_e = 1;

    /** Running count of observed START signals */
    private long count_s = 0;

    /** Running count of observed END signals */
    private long count_e = 0;

    /** Peak delay observed during current drift chunk for START signals */
    private long maxDelay_s = Long.MIN_VALUE;

    /** Peak delay observed during current drift chunk for END signals */
    private long maxDelay_e = Long.MIN_VALUE;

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
     * Constructs an AdwinAWatermarkGenerator using settings from StreamSpanConfig.
     *
     * @param config Active configuration instance.
     */
    public AdwinAWatermarkGenerator(StreamSpanConfig config) {
        this.config = config;
        this.et0 = config.et0;
        this.pt0 = config.pt0;
        this.adwinSensitivity = config.adwinDelta;
        this.deltaDelta = config.adwinDeltaDelta;
        this.warmupLimit = config.warmupCompletions;
        this.adwinLateThreshold = config.adwinLateThreshold;
    }

    /**
     * Calculates the proportion of late signals across START and END signals in the current chunk.
     *
     * @return Ratio of late signals to total signals in current chunk.
     */
    public double getLateRatio() {
        long total = totalStartSignals + totalEndSignals;
        long late = lateStartSignals + lateEndSignals;
        if (total == 0) return 0.0;
        return (double) late / total;
    }

    public long getTotalChunkSignals() {
        return totalStartSignals + totalEndSignals;
    }

    public long getLateChunkSignals() {
        return lateStartSignals + lateEndSignals;
    }

    public long getTotalStartSignals() { return totalStartSignals; }
    public long getLateStartSignals() { return lateStartSignals; }
    public long getTotalEndSignals() { return totalEndSignals; }
    public long getLateEndSignals() { return lateEndSignals; }
    public long getSmax() { return Smax; }
    public long getEmax() { return Emax; }
    public long getMs() { return m_s; }
    public long getMe() { return m_e; }
    public double getAdwinSensitivity() { return adwinSensitivity; }

    /**
     * Handles concept drift detected by either A_s or A_e according to Algorithm 1 semantics.
     */
    private void handleAdwinDrift() {
        adwinDriftDetectedInChunk = true;
        long total = totalStartSignals + totalEndSignals;
        long late = lateStartSignals + lateEndSignals;
        double lateRatio = (total == 0) ? 0.0 : (double) late / total;

        // Paper Algorithm 1 Line 13-14: if lateElements == 0, increase sensitivity
        if (late == 0) {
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
            // Update skewness scale m_s and m_e to track peak delay across observed drift chunks
            if (maxDelay_s > m_s) {
                m_s = maxDelay_s;
            }
            if (maxDelay_e > m_e) {
                m_e = maxDelay_e;
            }

            adwinSensitivity = adwinSensitivity * deltaDelta;
            if (adwinSensitivity < MIN_DELTA) {
                adwinSensitivity = MIN_DELTA;
            }

            // DO NOT reset chunk counters on a failed gate!
        }
    }

    /**
     * Feeds START signal arrival delay into the A_s ADWIN2 detector.
     * Normalizes delay into the [0.0, 1.0] range relative to running m_s.
     *
     * @param startDelay Arrival delay (processingTime - eventTime) in milliseconds.
     * @return true if concept drift was detected, false otherwise.
     */
    private boolean processAdwinStartDelay(long startDelay) {
        count_s++;
        if (count_s <= warmupLimit) {
            if (startDelay > 0 && startDelay > m_s) {
                m_s = startDelay;
            }
            return false;
        }

        totalStartSignals++;
        double normalizedStartDelay = Math.min(1.0, (double) startDelay / Math.max(m_s, 1));
        A_s.add(normalizedStartDelay);
        if (startDelay > maxDelay_s) {
            maxDelay_s = startDelay;
        }
        return A_s.detectDrift(adwinSensitivity);
    }

    /**
     * Feeds END signal arrival delay into the A_e ADWIN2 detector.
     * Normalizes delay into the [0.0, 1.0] range relative to running m_e.
     *
     * @param endDelay Arrival delay (processingTime - eventTime) in milliseconds.
     * @return true if concept drift was detected, false otherwise.
     */
    private boolean processAdwinEndDelay(long endDelay) {
        count_e++;
        if (count_e <= warmupLimit) {
            if (endDelay > 0 && endDelay > m_e) {
                m_e = endDelay;
            }
            return false;
        }

        totalEndSignals++;
        double normalizedEndDelay = Math.min(1.0, (double) endDelay / Math.max(m_e, 1));
        A_e.add(normalizedEndDelay);
        if (endDelay > maxDelay_e) {
            maxDelay_e = endDelay;
        }
        return A_e.detectDrift(adwinSensitivity);
    }

    /**
     * Invoked for every event passing through this parallel task.
     *
     * Workflow (Algorithm 1 faithful control flow):
     * 1. Detects EOS sentinel to trigger terminal flush.
     * 2. Updates Smax or Emax immediately.
     * 3. Warmup check: updates ms or me and continues.
     * 4. Post-warmup: increments totalStartSignals or totalEndSignals.
     * 5. Feeds arrival delay to A_s or A_e to detect drift.
     * 6. If drift detected:
     *    - increase sensitivity if lateElements == 0
     *    - if lateRatio < l: evaluate candidate & emit if advancing, resetting counters
     *    - else: ratchet m & decrease sensitivity (retaining counters)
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

        if (event.isStart()) {
            if (eventTimestamp > Smax) {
                Smax = eventTimestamp;
            }
            if (count_s < warmupLimit) {
                processAdwinStartDelay(delay);
                return;
            }
            boolean drift = processAdwinStartDelay(delay);
            if (drift) {
                handleAdwinDrift();
                tryEmitAdwinWatermark(output);
            } else {
                // NON-DRIFT branch only: strictly eventTimestamp < currentWatermark
                if (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark) {
                    lateStartSignals++;
                }
            }
        } else if (event.isEnd()) {
            if (eventTimestamp > Emax) {
                Emax = eventTimestamp;
            }
            if (count_e < warmupLimit) {
                processAdwinEndDelay(delay);
                return;
            }
            boolean drift = processAdwinEndDelay(delay);
            if (drift) {
                handleAdwinDrift();
                tryEmitAdwinWatermark(output);
            } else {
                // NON-DRIFT branch only: strictly eventTimestamp < currentWatermark
                if (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark) {
                    lateEndSignals++;
                }
            }
        }
    }

    /**
     * Attempts to emit a new watermark if drift occurred and gating passed.
     *
     * Emission Rule:
     *   Wcs = Smax - m_s
     *   Wce = Emax - m_e
     *   candidateWatermark = min(Wcs, Wce)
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

        long Wcs = (Smax == Long.MIN_VALUE) ? Long.MAX_VALUE : (Smax - m_s);
        long Wce = (Emax == Long.MIN_VALUE) ? Long.MAX_VALUE : (Emax - m_e);
        long candidateWatermark = Math.min(Wcs, Wce);
        if (candidateWatermark == Long.MAX_VALUE) {
            candidateWatermark = Long.MIN_VALUE;
        }

        if (candidateWatermark != Long.MIN_VALUE && candidateWatermark > currentWatermark) {
            currentWatermark = candidateWatermark;
            watermarkEmissionCount++;
            if (firstWatermark == Long.MIN_VALUE) firstWatermark = currentWatermark;
            lastWatermark = currentWatermark;
            output.emitWatermark(new Watermark(currentWatermark));
            recordWatermarkEmission(currentWatermark);

            // ONLY AFTER A SUCCESSFUL ADVANCING WATERMARK EMISSION:
            // Reset chunk accumulators and counters
            totalStartSignals = 0;
            lateStartSignals = 0;
            totalEndSignals = 0;
            lateEndSignals = 0;

            maxDelay_s = Long.MIN_VALUE;
            maxDelay_e = Long.MIN_VALUE;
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
