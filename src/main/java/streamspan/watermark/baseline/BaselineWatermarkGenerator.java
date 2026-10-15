package streamspan.watermark.baseline;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;

/**
 * Baseline Watermark Generator supporting 5 standard streaming delay strategies.
 *
 * All strategies operate in continuous event-time streaming (without window-snapping),
 * tracking event boundaries Smax and Emax, computing dual-track candidate watermarks,
 * and reporting continuous Average Watermark Latency (AWML) relative to physical processing time.
 *
 * Operational Strategies Supported:
 * 1. AVERAGE_DELAY:
 *    Maintains a running Welford mean of observed arrival delays (pt - et) separately for
 *    START signals (m_s) and END signals (m_e). Watermark advances as min(Smax - m_s, Emax - m_e).
 * 2. GLOBAL_MAX_DELAY:
 *    Uses the pre-scanned, dataset-wide peak delay for both m_s and m_e. Guarantees 0.00% late drops
 *    at the cost of substantial watermark latency.
 * 3. RUNNING_MAX_DELAY:
 *    Dynamically ratchets m_s and m_e to the highest delay observed so far in the stream.
 * 4. ZERO_RAW_DELAY:
 *    Canonical un-snapped zero-delay baseline: emits raw min(Smax, Emax) without delay offsets.
 * 5. FIXED_DELAY:
 *    Standard bounded-out-of-orderness subtracting a constant delay (e.g. 500 ms) from Smax and Emax.
 */
public class BaselineWatermarkGenerator implements WatermarkGenerator<SignalEvent> {

    /** Current estimated delay offset for START signals */
    private long m_s = 0;

    /** Current estimated delay offset for END signals */
    private long m_e = 0;

    /** Running count of observed START signals (for Welford average) */
    private long count_s = 0;

    /** Running count of observed END signals (for Welford average) */
    private long count_e = 0;

    /** Constant delay offset used by FIXED_DELAY mode (ms) */
    private long constantDelay = 500;

    /** Maximum event timestamp observed among START signals */
    private long Smax = Long.MIN_VALUE;

    /** Maximum event timestamp observed among END signals */
    private long Emax = Long.MIN_VALUE;

    /** Tumbling window duration in milliseconds */
    private final long windowSize;

    /** Active baseline mode string */
    private final String mode;

    /** Current watermark timestamp emitted to Flink */
    private long currentWatermark = Long.MIN_VALUE;

    // Reference time origins for watermark latency telemetry
    private long et0 = Long.MIN_VALUE;
    private long pt0 = Long.MIN_VALUE;
    private long currentProcessingTime = Long.MIN_VALUE;


    /**
     * Fully parameterized constructor with reference timestamp origins (et0, pt0)
     * for high-precision watermark latency evaluation.
     *
     * @param mode           Active strategy mode name.
     * @param globalMaxDelay Peak dataset delay in milliseconds.
     * @param constantDelay  Fixed delay offset in milliseconds.
     * @param windowSize     Tumbling window size in milliseconds.
     * @param et0            Reference origin event time (ms).
     * @param pt0            Reference origin processing time (ms).
     */
    public BaselineWatermarkGenerator(String mode, long globalMaxDelay, long constantDelay, long windowSize, long et0, long pt0) {
        this.mode = mode == null ? "AVERAGE_DELAY" : mode.toUpperCase();
        this.constantDelay = constantDelay;
        this.windowSize = windowSize;
        this.et0 = et0;
        this.pt0 = pt0;

        // Initialize static delay offsets if operating in fixed/global modes
        if ("GLOBAL_MAX_DELAY".equals(this.mode) || "MAX".equals(this.mode)) {
            this.m_s = globalMaxDelay;
            this.m_e = globalMaxDelay;
        } else if ("FIXED_DELAY".equals(this.mode) || "CONSTANT_DELAY".equals(this.mode) || "PERIODIC_BOUNDED".equals(this.mode)) {
            this.m_s = constantDelay;
            this.m_e = constantDelay;
        }
    }

    /** Cumulative count of late signals observed locally */
    private long lateSignals = 0;

    /**
     * Invoked by Apache Flink for every incoming SignalEvent.
     *
     * Workflow:
     * 1. Detects EOS sentinel to immediately emit terminal high watermark.
     * 2. Initializes reference origins (et0, pt0) on first valid event if not pre-set.
     * 3. Detects if event arrived late relative to currentWatermark.
     * 4. Updates running maximums (Smax, Emax) and delay offsets (m_s, m_e) per strategy.
     * 5. Computes candidate watermark: wm = min(Smax - m_s, Emax - m_e).
     * 6. Emits strictly monotonic watermark and logs latency telemetry.
     *
     * @param event          Incoming SignalEvent.
     * @param eventTimestamp Event timestamp in milliseconds.
     * @param output         WatermarkOutput collector.
     */
    @Override
    public void onEvent(SignalEvent event, long eventTimestamp, WatermarkOutput output) {
        // Handle terminal EOS sentinel
        if ("EOS_SENTINEL".equals(event.eventId) || eventTimestamp >= Long.MAX_VALUE - 2000000L) {
            output.emitWatermark(new Watermark(Long.MAX_VALUE - 1));
            return;
        }

        // Initialize Reference Origins on first record and track physical processing time
        if (et0 == Long.MIN_VALUE) {
            et0 = eventTimestamp;
            pt0 = event.processingTime;
        }
        if (event.processingTime > currentProcessingTime) {
            currentProcessingTime = event.processingTime;
        }

        // Check for late arrival
        if (currentWatermark != Long.MIN_VALUE && eventTimestamp < currentWatermark) {
            lateSignals++;
        }

        // Calculate arrival delay (processing time - source event time)
        long delay = Math.max(0, event.processingTime - eventTimestamp);

        // Update statistics based on signal type
        if (event.isStart()) {
            count_s++;
            Smax = Math.max(Smax, eventTimestamp);

            if ("ZERO_RAW_DELAY".equals(mode) || "ZERO_RAW".equals(mode) || "ZERO".equals(mode)) {
                m_s = 0;
            } else if ("RUNNING_MAX_DELAY".equals(mode) || "DYNAMIC_MAX".equals(mode) || "RUNNING_MAX".equals(mode)) {
                m_s = Math.max(m_s, delay);
            } else if ("FIXED_DELAY".equals(mode) || "CONSTANT_DELAY".equals(mode) || "PERIODIC_BOUNDED".equals(mode)) {
                m_s = constantDelay;
            } else if (!"GLOBAL_MAX_DELAY".equals(mode) && !"MAX".equals(mode)) {
                // Running Welford average for AVERAGE_DELAY
                m_s = m_s + (delay - m_s) / count_s;
            }
        } else {
            count_e++;
            Emax = Math.max(Emax, eventTimestamp);

            if ("ZERO_RAW_DELAY".equals(mode) || "ZERO_RAW".equals(mode) || "ZERO".equals(mode)) {
                m_e = 0;
            } else if ("RUNNING_MAX_DELAY".equals(mode) || "DYNAMIC_MAX".equals(mode) || "RUNNING_MAX".equals(mode)) {
                m_e = Math.max(m_e, delay);
            } else if ("FIXED_DELAY".equals(mode) || "CONSTANT_DELAY".equals(mode) || "PERIODIC_BOUNDED".equals(mode)) {
                m_e = constantDelay;
            } else if (!"GLOBAL_MAX_DELAY".equals(mode) && !"MAX".equals(mode)) {
                // Running Welford average for AVERAGE_DELAY
                m_e = m_e + (delay - m_e) / count_e;
            }
        }

        // Dual-track candidate watermarks: min(Smax - m_s, Emax - m_e)
        long Ws = (Smax == Long.MIN_VALUE) ? Long.MIN_VALUE : (Smax - m_s);
        long We = (Emax == Long.MIN_VALUE) ? Long.MIN_VALUE : (Emax - m_e);

        long wm;
        if (Ws == Long.MIN_VALUE) wm = We;
        else if (We == Long.MIN_VALUE) wm = Ws;
        else wm = Math.min(Ws, We);

        // Monotonic emission check
        if (wm != Long.MIN_VALUE && wm > currentWatermark) {
            currentWatermark = wm;
            output.emitWatermark(new Watermark(currentWatermark));
            recordWatermarkEmission(currentWatermark);
        }
    }

    /** Cumulative watermark latency accumulator */
    private long totalWatermarkLatency = 0;

    /** Number of monotonic watermark releases emitted */
    private long watermarkReleaseCount = 0;

    /** High-water mark of emitted watermarks */
    private long lastRecordedWatermark = Long.MIN_VALUE;

    /**
     * Telemetry helper calculating watermark latency relative to ideal processing time.
     *
     * Latency Formula:
     *   idealPT = pt0 + (watermark - et0)
     *   latency = currentProcessingTime - idealPT
     *
     * Prints parseable lines ("WATERMARK_RELEASE_COUNT:1:LATENCY:...") used by the research runner.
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
     * Periodic callback invoked by Flink's timer service (default: every 200 ms).
     * Re-emits currentWatermark to keep downstream operators active during input lulls.
     *
     * @param output WatermarkOutput collector.
     */
    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        if (currentWatermark != Long.MIN_VALUE) {
            output.emitWatermark(new Watermark(currentWatermark));
        }
        System.out.println("DIAGNOSTIC_METRICS:emissions=" + watermarkReleaseCount + ":totalWatermarkLatency=" + totalWatermarkLatency + ":lateSignalsInternal=" + lateSignals);
    }
}
