package streamspan.watermark;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.adwin.AdwinAWatermarkGenerator;
import streamspan.watermark.adwin.AdwinBWatermarkGenerator;
import streamspan.watermark.baseline.BaselineWatermarkGenerator;
import streamspan.watermark.spade.SpadeWatermarkGenerator;

import java.time.Duration;

/**
 * Factory class producing Apache Flink WatermarkStrategy instances for the requested pipeline.
 *
 * Supported Watermarking Strategies:
 * 1. SPADE Pipeline (`pipeline=spade` / `pipeline=spade_adwin` / `pipeline=rmsd_adwin` / `pipeline=rmsd`):
 *    - Proposed SPADE (Span-Aware, Drop-Sensitive Adaptive Watermarking) multi-gate algorithm combining
 *      root-mean-square span delay, unresolved-state ratio gating, and adaptive sensitivity scaling.
 * 2. ADWIN-A Pipeline (`pipeline=adwin` / `pipeline=adwin_a` / `pipeline=naive_adwin_a`):
 *    - ADWIN-A: min(Smax - ms, Emax - me) with independent start and end delay detectors.
 * 3. ADWIN-B Pipeline (`pipeline=adwin_b` / `pipeline=naive_adwin_b`):
 *    - ADWIN-B: max(Smax, Emax) - m with single pooled common delay scale m.
 * 4. Baseline Pipeline (`pipeline=baseline`):
 *    - ZERO_RAW_DELAY: Zero offset watermark (wm = Smax/Emax).
 *    - FIXED_DELAY: Static bounded-out-of-orderness (wm = Smax - constantDelay).
 *    - RUNNING_MAX_DELAY: Dynamically tracks maximum observed delay so far.
 *    - GLOBAL_MAX_DELAY: Pre-computed dataset-wide maximum delay.
 *    - AVERAGE_DELAY: Cumulative running mean delay.
 * 5. Experimental SUQ Pipeline (`pipeline=rmsd_suq_experimental` / `pipeline=suq`):
 *    - Scale-Uniform Quantization (SUq) quantile anchoring variant.
 */
public class WatermarkStrategyFactory {

    /**
     * Constructs and configures a Flink WatermarkStrategy tailored to the parameters in StreamSpanConfig.
     *
     * Setup steps performed:
     * 1. Instantiates the appropriate WatermarkGenerator (SPADE, Baseline, or ADWIN).
     * 2. Binds a TimestampAssigner that extracts `event.eventTime` from each SignalEvent.
     * 3. Configures stream idleness detection (`withIdleness(Duration.ofSeconds(5))`)
     *    so that if a partition temporarily stops receiving records, it does not hold back
     *    the global watermark across parallel tasks.
     *
     * @param config Active execution configuration containing pipeline choice, mode, and thresholds.
     * @return Fully assembled WatermarkStrategy for SignalEvent streams.
     */
    public static WatermarkStrategy<SignalEvent> createStrategy(StreamSpanConfig config) {
        String p = config.pipeline == null ? "baseline" : config.pipeline.toLowerCase().trim();

        WatermarkStrategy<SignalEvent> strategy;

        if ("naive_adwin_a".equals(p) || "adwin_a".equals(p) || "naive_adwin".equals(p) || "naiveadwin".equals(p) || "adwin".equals(p)) {
            // Instantiate canonical point-event ADWIN-A watermark generator (min(Smax - ms, Emax - me))
            strategy = WatermarkStrategy.<SignalEvent>forGenerator(ctx -> new AdwinAWatermarkGenerator(config));
        } else if ("naive_adwin_b".equals(p) || "adwin_b".equals(p)) {
            // Instantiate naive point-event ADWIN-B watermark generator (max(Smax, Emax) - m)
            strategy = WatermarkStrategy.<SignalEvent>forGenerator(ctx -> new AdwinBWatermarkGenerator(config));
        } else if ("rmsd_suq_experimental".equals(p) || "suq".equals(p) || "rmsd_suq".equals(p)) {
            throw new UnsupportedOperationException(
                    "Experimental SUQ pipeline is archived separately under experimental/suq/.");
        } else if ("spade".equals(p) || "spade_adwin".equals(p) || "rmsd_adwin".equals(p) || "rmsd".equals(p) || "proposed".equals(p)) {
            // Instantiate proposed SPADE (Span-Aware, Drop-Sensitive Adaptive Watermarking) generator
            strategy = WatermarkStrategy.<SignalEvent>forGenerator(ctx -> new SpadeWatermarkGenerator(config));
        } else {
            // Default: Baseline static/running delay watermark generator
            final String mode = config.mode;
            final long globalMax = config.globalMaxDelay;
            final long constantDelay = config.constantDelay;
            final long windowSize = config.windowSizeMs;
            final long et0 = config.et0;
            final long pt0 = config.pt0;

            strategy = WatermarkStrategy.<SignalEvent>forGenerator(ctx ->
                    new BaselineWatermarkGenerator(mode, globalMax, constantDelay, windowSize, et0, pt0)
            );
        }

        // Bind event-time extraction and 5-second idleness timeout
        return strategy
                .withTimestampAssigner((event, timestamp) -> event.eventTime)
                .withIdleness(Duration.ofSeconds(5));
    }
}
