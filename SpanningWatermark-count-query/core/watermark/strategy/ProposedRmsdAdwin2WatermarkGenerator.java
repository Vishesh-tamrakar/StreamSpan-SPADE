package core.watermark.strategy;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import core.watermark.AbstractSpanningWatermarkGenerator;
import core.watermark.Adwin2;
import core.watermark.DeltaDeltaConfig;

import org.apache.flink.api.common.eventtime.WatermarkOutput;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Proposed RMSD-based Spanning Watermark Generator using ADWIN2 drift detection.
 * Strictly follows Algorithm 1 (No heartbeats).
 */
public class ProposedRmsdAdwin2WatermarkGenerator extends AbstractSpanningWatermarkGenerator {
    private static final long serialVersionUID = 1L;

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

    private final boolean maxEventSizeEnabled;
    private final boolean maxEventSizeLearningEnabled;
    private final int maxEventSizeWarmupCompletions;
    private final double maxEventSizePercentile;
    private final double maxEventSizeSafetyMultiplier;
    private final long maxEventSizeMinMs;
    private final long maxEventSizeMaxMs;
    private final List<Long> maxEventSizeSamples = new ArrayList<>();
    private long learnedMaxEventSizeMs;
    private long maxEventSizeExpiredCount = 0;
    private boolean maxEventSizeReady = false;

    public ProposedRmsdAdwin2WatermarkGenerator(Properties properties) {
        super(properties);
        this.delta = Double.parseDouble(properties.getProperty("adwin.delta", "0.05"));
        this.deltaDelta = DeltaDeltaConfig.from(properties);
        this.warmupLimit = Integer.parseInt(properties.getProperty("warmup.limit", "30"));
        this.l_s = Double.parseDouble(properties.getProperty("threshold.l_s", "0.05"));
        this.l_c = Double.parseDouble(properties.getProperty("threshold.l_c", "0.05"));
        this.tau = Double.parseDouble(properties.getProperty("threshold.tau", "0.5"));
        this.adwin2 = new Adwin2();
        this.maxEventSizeEnabled = Boolean.parseBoolean(properties.getProperty("max_event_size.enabled", "false"));
        this.maxEventSizeLearningEnabled = Boolean.parseBoolean(properties.getProperty("max_event_size.learning.enabled", "true"));
        this.maxEventSizeWarmupCompletions = Integer.parseInt(properties.getProperty(
                "max_event_size.warmup.completions", "100"));
        this.maxEventSizePercentile = Double.parseDouble(properties.getProperty("max_event_size.percentile", "0.99"));
        this.maxEventSizeSafetyMultiplier = Double.parseDouble(properties.getProperty("max_event_size.safety.multiplier", "1.2"));
        this.maxEventSizeMinMs = Long.parseLong(properties.getProperty("max_event_size.min.ms", "1000"));
        this.maxEventSizeMaxMs = Long.parseLong(properties.getProperty("max_event_size.max.ms", "60000"));
        this.learnedMaxEventSizeMs = clampMaxEventSize(Long.parseLong(properties.getProperty("max_event_size.default.ms", "10000")));
        this.maxEventSizeReady = maxEventSizeEnabled && !maxEventSizeLearningEnabled;
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
        processRMSDObservation(startEvent.startDelay);
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
        observeCompletedSpanForMaxEventSize(completedEvent);
        double ds = completedEvent.startDelay;
        double de = completedEvent.endDelay;
        double z_j = Math.sqrt((ds * ds + ds * de + de * de) / 3.0);
        processRMSDObservation(z_j);
    }

    private void observeCompletedSpanForMaxEventSize(CompletedEvent completedEvent) {
        if (!maxEventSizeEnabled || !maxEventSizeLearningEnabled || maxEventSizeReady) return;

        maxEventSizeSamples.add(Math.max(0, completedEvent.spanDuration));
        if (maxEventSizeSamples.size() < Math.max(1, maxEventSizeWarmupCompletions)) return;

        List<Long> sorted = new ArrayList<>(maxEventSizeSamples);
        Collections.sort(sorted);
        int index = (int) Math.ceil(maxEventSizePercentile * sorted.size()) - 1;
        index = Math.max(0, Math.min(index, sorted.size() - 1));
        long percentileValue = sorted.get(index);
        long scaledValue = (long) Math.ceil(percentileValue * maxEventSizeSafetyMultiplier);
        learnedMaxEventSizeMs = clampMaxEventSize(scaledValue);
        maxEventSizeReady = true;
        getMetrics().recordMaxEventSizeStats(learnedMaxEventSizeMs, maxEventSizeExpiredCount);
        System.out.println("[MAX_EVENT_SIZE] Learned max_event_size=" + learnedMaxEventSizeMs
                + " ms from p" + maxEventSizePercentile + " of "
                + sorted.size() + " completed event-time spans.");
    }

    private long clampMaxEventSize(long value) {
        return Math.max(maxEventSizeMinMs, Math.min(value, maxEventSizeMaxMs));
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
        getMetrics().recordRmsdStats(z_j, m_R, chunkX_sum / Math.max(totalRMSDObservations, 1));
    }

    @Override
    protected long calculateWatermark(long ECmax, long SUmin, long W_star) {
        if (W_star == Long.MAX_VALUE || W_star == Long.MIN_VALUE) return Long.MIN_VALUE;
        double d = chunkX_sum / Math.max(totalRMSDObservations, 1);
        
        // Paper implementation detail: Initialize finite previous watermark if none exists
        long W_prev = (lastEmittedWm == Long.MIN_VALUE) ? (long) (W_star - m_R) : lastEmittedWm;
        
        // W(tp) = Wprev + (1 - d(tp))(W*(tp) - Wprev)
        long W_tp = W_prev + (long) ((1.0 - d) * (W_star - W_prev));
        
        // Log W_delay = W* - m_R as reference
        long W_delay = W_star - (long)m_R;
        // getMetrics().recordWdelay(W_delay); // Future metric addition
        
        return Math.max(W_prev, W_tp);
    }

    @Override
    protected void beforeWatermarkCheck() {
        expireActiveSpansByMaxEventSize();
    }

    private void expireActiveSpansByMaxEventSize() {
        if (!maxEventSizeEnabled || !maxEventSizeReady || learnedMaxEventSizeMs <= 0) return;
        if (activeSpans.isEmpty() && pendingEndSignals.isEmpty()) return;
        if (ECmax == Long.MIN_VALUE) return;

        long expiredNow = 0;
        Iterator<Map.Entry<String, IncompleteEvent>> startIterator = activeSpans.entrySet().iterator();
        while (startIterator.hasNext()) {
            Map.Entry<String, IncompleteEvent> entry = startIterator.next();
            IncompleteEvent startEvent = entry.getValue();
            if (ECmax - startEvent.startEventTime > learnedMaxEventSizeMs) {
                removeStartTimestamp(startEvent.startEventTime);
                startIterator.remove();
                expiredNow++;
            }
        }

        Iterator<Map.Entry<String, PendingEndSignal>> endIterator = pendingEndSignals.entrySet().iterator();
        while (endIterator.hasNext()) {
            Map.Entry<String, PendingEndSignal> entry = endIterator.next();
            PendingEndSignal pendingEnd = entry.getValue();
            if (ECmax - pendingEnd.endEventTime > learnedMaxEventSizeMs) {
                endIterator.remove();
                expiredNow++;
            }
        }

        if (expiredNow > 0) {
            maxEventSizeExpiredCount += expiredNow;
            recordAlgorithmStateMetrics();
            getMetrics().recordMaxEventSizeStats(learnedMaxEventSizeMs, maxEventSizeExpiredCount);
        }
    }

    @Override
    protected void checkAndEmitWatermark(WatermarkOutput output) {
        expireActiveSpansByMaxEventSize();
        if (warmupCount < warmupLimit || !hasNewObservation) return;
        hasNewObservation = false;

        boolean drift = adwin2.detectDrift(delta);
        getMetrics().recordAdwinStats(adwin2.getTotalWidth(), adwin2.getBucketCount(), adwin2.getDriftCount(), adwin2.getCompressionCount());
        if (drift) {
            if (lateStart == 0 && lateEnd == 0) {
                delta = increaseSensitivity(delta);
            }

            double rho = (double) (activeSpans.size() + pendingEndSignals.size()) / Math.max(globalCompletedCount, 1);
            boolean gatesPass = rho <= tau && getLateRatioStart() < l_s && getLateRatioSpan() < l_c;
            if (gatesPass) {
                long W_tp = calculateWatermark(ECmax, getSUmin(), getWstar());
                if (W_tp != Long.MIN_VALUE) {
                    emitMonotonicWatermark(output, W_tp);
                }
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
