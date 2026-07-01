package core.watermark.strategy;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import core.watermark.AbstractSpanningWatermarkGenerator;
import core.watermark.Adwin2;
import core.watermark.DeltaDeltaConfig;

import org.apache.flink.api.common.eventtime.WatermarkOutput;
import java.util.Properties;

/**
 * Pure Naive ADWIN2-based baseline.
 * Treats START and END signals as strictly independent point events.
 * No spanning-event structural logic (SUmin) and no heartbeats.
 */
public class AdwinWatermarkGenerator extends AbstractSpanningWatermarkGenerator {
    private static final long serialVersionUID = 1L;

    private long m_s = 1;
    private long m_e = 1;
    private final Adwin2 A_s;
    private final Adwin2 A_e;

    private double sensitivity;
    private final double deltaDelta;
    private static final double MIN_DELTA = 1e-23;
    private boolean driftDetectedInChunk = false;
    private long maxDelay_s = Long.MIN_VALUE;
    private long maxDelay_e = Long.MIN_VALUE;

    private final double LATE_THRESHOLD;
    private final long WARMUP;

    private long count_s = 0;
    private long count_e = 0;

    public AdwinWatermarkGenerator(Properties properties) {
        super(properties);
        this.sensitivity = Double.parseDouble(properties.getProperty("adwin.delta", "0.05"));
        this.deltaDelta = DeltaDeltaConfig.from(properties);
        this.LATE_THRESHOLD = Double.parseDouble(properties.getProperty("threshold.l_s", properties.getProperty("threshold.l", "0.1")));
        this.A_s = new Adwin2();
        this.A_e = new Adwin2();
        this.WARMUP = Long.parseLong(properties.getProperty("warmup.limit", "30"));
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
        count_s++;
        long d = startEvent.startDelay;
        if (count_s <= WARMUP) {
            m_s = Math.max(m_s, d);
            return;
        }
        A_s.add(Math.min(1.0, (double) d / Math.max(m_s, 1)));
        maxDelay_s = Math.max(maxDelay_s, d);
        if (A_s.detectDrift(sensitivity)) handleDrift();
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
        count_e++;
        long d = completedEvent.endDelay;
        if (count_e <= WARMUP) {
            m_e = Math.max(m_e, d);
            return;
        }
        A_e.add(Math.min(1.0, (double) d / Math.max(m_e, 1)));
        maxDelay_e = Math.max(maxDelay_e, d);
        if (A_e.detectDrift(sensitivity)) handleDrift();
    }

    private void handleDrift() {
        driftDetectedInChunk = true;
        if (getCombinedLateRatio() < LATE_THRESHOLD) {
            sensitivity = Math.min(sensitivity / deltaDelta, 1.0);
        } else {
            m_s = Math.max(m_s, maxDelay_s);
            m_e = Math.max(m_e, maxDelay_e);
            sensitivity = Math.max(sensitivity * deltaDelta, MIN_DELTA);
        }
    }

    @Override
    protected long calculateWatermark(long ECmax, long SUmin, long W_star) {
        // PURE NAIVE: Independent point-event watermarks. No SUmin.
        long Wcs = Smax - m_s;
        long Wce = ECmax - m_e;
        return Math.min(Wcs, Wce);
    }

    @Override
    protected void checkAndEmitWatermark(WatermarkOutput output) {
        getMetrics().recordAdwinStats(
            A_s.getTotalWidth() + A_e.getTotalWidth(),
            A_s.getBucketCount() + A_e.getBucketCount(),
            A_s.getDriftCount() + A_e.getDriftCount(),
            A_s.getCompressionCount() + A_e.getCompressionCount()
        );

        // Strictly on drift (No heartbeats)
        if (!driftDetectedInChunk) return;

        if (getCombinedLateRatio() < LATE_THRESHOLD) {
            long nextWm = calculateWatermark(ECmax, getSUmin(), getWstar());
            if (nextWm != Long.MIN_VALUE) {
                emitMonotonicWatermark(output, nextWm);
            }
            lateStart = 0; totalStart = 0; lateEnd = 0; totalEnd = 0;
            maxDelay_s = Long.MIN_VALUE; maxDelay_e = Long.MIN_VALUE;
        }
        driftDetectedInChunk = false;
    }
}
