package core.simulator;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import core.watermark.Adwin2;
import core.watermark.DeltaDeltaConfig;

/**
 * Non-Flink simulator implementation of the Naive ADWIN2 generator.
 * Pure point-event baseline (Independent start/end budgets, no structural bounds, no heartbeats).
 */
public class NonFlinkAdwinWatermarkGenerator extends NonFlinkAbstractSpanningWatermarkGenerator {
    private long m_s = 1;
    private long m_e = 1;

    private final Adwin2 A_s;
    private final Adwin2 A_e;

    private double sensitivity = 0.05;
    private final double deltaDelta;
    private static final double MIN_DELTA = 1e-23;
    private boolean driftDetectedInChunk = false;

    private long maxDelay_s = Long.MIN_VALUE;
    private long maxDelay_e = Long.MIN_VALUE;

    private final double LATE_THRESHOLD = 0.1;
    private final long WARMUP;

    private long count_s = 0;
    private long count_e = 0;

    public NonFlinkAdwinWatermarkGenerator(long warmupLimit) {
        this(0.05, warmupLimit);
    }

    public NonFlinkAdwinWatermarkGenerator(double sensitivity, long warmupLimit) {
        this(sensitivity, 1.0, warmupLimit);
    }

    public NonFlinkAdwinWatermarkGenerator(double sensitivity, double deltaDelta, long warmupLimit) {
        this.sensitivity = sensitivity;
        this.deltaDelta = DeltaDeltaConfig.validate(deltaDelta);
        this.A_s = new Adwin2();
        this.A_e = new Adwin2();
        this.WARMUP = warmupLimit;
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
        count_s++;
        long d = startEvent.startDelay;

        if (count_s <= WARMUP) {
            m_s = Math.max(m_s, d);
            return;
        }

        double x = Math.min(1.0, (double) d / Math.max(m_s, 1));
        A_s.add(x);
        
        maxDelay_s = Math.max(maxDelay_s, d);

        if (A_s.detectDrift(sensitivity)) {
            handleDrift();
        }
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
        count_e++;
        long d = completedEvent.endDelay;

        if (count_e <= WARMUP) {
            m_e = Math.max(m_e, d);
            return;
        }

        double x = Math.min(1.0, (double) d / Math.max(m_e, 1));
        A_e.add(x);

        maxDelay_e = Math.max(maxDelay_e, d);

        if (A_e.detectDrift(sensitivity)) {
            handleDrift();
        }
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
        // PURE NAIVE: min(Smax - ms, ECmax - me). No structural SUmin.
        long Wcs = Smax - m_s;
        long Wce = ECmax - m_e;
        return Math.min(Wcs, Wce);
    }

    @Override
    protected void checkAndEmitWatermark() {
        // Strictly on drift (No heartbeats)
        if (!driftDetectedInChunk) {
            return;
        }

        if (getCombinedLateRatio() < LATE_THRESHOLD) {
            long idealWatermark = getWstar();
            long nextWm = calculateWatermark(ECmax, getSUmin(), idealWatermark);
            if (nextWm != Long.MIN_VALUE) {
                emitMonotonicWatermark(nextWm);
            }

            lateStart = 0;
            totalStart = 0;
            lateEnd = 0;
            totalEnd = 0;
            maxDelay_s = Long.MIN_VALUE;
            maxDelay_e = Long.MIN_VALUE;
        }

        driftDetectedInChunk = false;
    }

    @Override
    protected long getWatermarkForStartLateness() {
        return lastEmittedWm;
    }

    @Override
    protected long getWatermarkForEndLateness() {
        return lastEmittedWm;
    }
}
