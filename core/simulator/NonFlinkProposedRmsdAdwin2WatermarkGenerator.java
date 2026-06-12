package core.simulator;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import core.algorithm.Adwin2;
import core.algorithm.DeltaDeltaConfig;

/**
 * Non-Flink simulator implementation of the Proposed RMSD ADWIN2 generator.
 * Strictly follows Algorithm 1 (No heartbeats).
 */
public class NonFlinkProposedRmsdAdwin2WatermarkGenerator extends NonFlinkAbstractSpanningWatermarkGenerator {
    private double delta;
    private final double deltaDelta;
    private static final double MIN_DELTA = 1e-23;
    private final int warmupLimit;
    private final double l_s;
    private final double l_c;
    private final double tau;
    private final double epsilon = 1e-6;

    private int warmupCount = 0;
    private double m_R = 0.0;
    private double chunkX_sum = 0.0;
    private double chunkRMSD_max = 0.0;
    private long totalRMSDObservations = 0;
    private boolean hasNewObservation = false;

    private final Adwin2 adwin2;

    public NonFlinkProposedRmsdAdwin2WatermarkGenerator(double delta, double deltaDelta, int warmupLimit, double l_s, double l_c, double tau) {
        this.delta = delta;
        this.deltaDelta = DeltaDeltaConfig.validate(deltaDelta);
        this.warmupLimit = warmupLimit;
        this.l_s = l_s;
        this.l_c = l_c;
        this.tau = tau;
        this.adwin2 = new Adwin2();
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
        processRMSDObservation(startEvent.startDelay);
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
        double ds = completedEvent.startDelay;
        double de = completedEvent.endDelay;
        double z_j = Math.sqrt((ds * ds + ds * de + de * de) / 3.0);
        processRMSDObservation(z_j);
    }

    private void processRMSDObservation(double z_j) {
        chunkRMSD_max = Math.max(chunkRMSD_max, z_j);
        if (warmupCount < warmupLimit) {
            m_R = Math.max(m_R, z_j);
            warmupCount++;
            return;
        }

        double x_j = Math.min(1.0, z_j / (m_R + epsilon));
        chunkX_sum += x_j;
        totalRMSDObservations++;
        adwin2.add(x_j);
        hasNewObservation = true;
    }

    @Override
    protected long calculateWatermark(long ECmax, long SUmin, long W_star) {
        if (W_star == Long.MAX_VALUE || W_star == Long.MIN_VALUE) return Long.MIN_VALUE;
        double d = chunkX_sum / Math.max(totalRMSDObservations, 1);
        long W_prev = (lastEmittedWm == Long.MIN_VALUE) ? (long) (W_star - m_R) : lastEmittedWm;
        long W_tp = W_prev + (long) ((1.0 - d) * (W_star - W_prev));
        return Math.max(W_prev, W_tp);
    }

    @Override
    protected void checkAndEmitWatermark() {
        if (warmupCount < warmupLimit || !hasNewObservation) return;
        hasNewObservation = false;

        if (adwin2.detectDrift(delta)) { // Strictly on drift
            if (lateStart == 0 && lateEnd == 0) delta = increaseSensitivity(delta);

            double rho = (double) activeSpans.size() / Math.max(globalCompletedCount, 1);
            if (rho <= tau && getLateRatioStart() < l_s && getLateRatioSpan() < l_c) {
                long W_tp = calculateWatermark(ECmax, getSUmin(), getWstar());
                if (W_tp != Long.MIN_VALUE) emitMonotonicWatermark(W_tp);
                lateStart = 0; totalStart = 0; lateEnd = 0; totalEnd = 0;
                totalRMSDObservations = 0; chunkX_sum = 0.0; chunkRMSD_max = 0.0;
            } else {
                m_R = Math.max(m_R, chunkRMSD_max);
                delta = decreaseSensitivity(delta);
            }
        }
    }

    private double increaseSensitivity(double currentDelta) {
        double nextDelta = currentDelta / deltaDelta;
        return nextDelta >= 1.0 ? 1.0 : nextDelta;
    }

    private double decreaseSensitivity(double currentDelta) {
        return Math.max(currentDelta * deltaDelta, MIN_DELTA);
    }
}
