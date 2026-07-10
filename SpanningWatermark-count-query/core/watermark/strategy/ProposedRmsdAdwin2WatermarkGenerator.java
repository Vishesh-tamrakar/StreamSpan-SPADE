package core.watermark.strategy;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import core.watermark.AbstractSpanningWatermarkGenerator;
import core.watermark.Adwin2;
import core.watermark.DeltaDeltaConfig;

import org.apache.flink.api.common.eventtime.WatermarkOutput;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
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

    private enum SpanDriftDirection {
        LONGER_SPANS,
        SHORTER_SPANS,
        NO_CLEAR_DIRECTION
    }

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
    private final Adwin2 spanAdwin;

    private final boolean spanDriftEnabled;
    private final int spanDriftBaselineSize;
    private final int spanDriftRecentSize;
    private final double spanDriftMargin;
    private final double spanDriftDelta;
    private final List<Long> spanBaselineSamples = new ArrayList<>();
    private final Deque<Long> recentSpanSamples = new ArrayDeque<>();
    private boolean spanBaselineReady = false;
    private double baselineSpanP50 = 0.0;
    private double baselineSpanP95 = 0.0;
    private double baselineSpanP99 = 0.0;
    private double baselineSpanMean = 0.0;
    private SpanDriftDirection lastSpanDriftDirection = SpanDriftDirection.NO_CLEAR_DIRECTION;
    private boolean blockNextEmissionForLongSpanDrift = false;
    private long longSpanDriftBlockCount = 0;
    private long longSpanDriftPassCount = 0;

    private final boolean maxEventSizeEnabled;
    private final boolean maxEventSizeLearningEnabled;
    private final int maxEventSizeWarmupCompletions;
    private final double maxEventSizePercentile;
    private final double maxEventSizeSafetyMultiplier;
    private final long maxEventSizeMinMs;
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
        this.spanAdwin = new Adwin2();
        this.spanDriftEnabled = Boolean.parseBoolean(properties.getProperty("span_drift.enabled", "true"));
        this.spanDriftBaselineSize = Math.max(1, Integer.parseInt(properties.getProperty("span_drift.baseline.size", "100")));
        this.spanDriftRecentSize = Math.max(1, Integer.parseInt(properties.getProperty("span_drift.recent.size", "100")));
        this.spanDriftMargin = Math.max(0.0, Double.parseDouble(properties.getProperty("span_drift.margin", "0.10")));
        this.spanDriftDelta = Double.parseDouble(properties.getProperty(
                "span_drift.adwin.delta",
                properties.getProperty("adwin.delta", "0.05")));
        this.maxEventSizeEnabled = Boolean.parseBoolean(properties.getProperty("max_event_size.enabled", "false"));
        this.maxEventSizeLearningEnabled = Boolean.parseBoolean(properties.getProperty("max_event_size.learning.enabled", "true"));
        this.maxEventSizeWarmupCompletions = Integer.parseInt(properties.getProperty(
                "max_event_size.warmup.completions", "100"));
        this.maxEventSizePercentile = Double.parseDouble(properties.getProperty("max_event_size.percentile", "0.99"));
        this.maxEventSizeSafetyMultiplier = Double.parseDouble(properties.getProperty("max_event_size.safety.multiplier", "1.2"));
        this.maxEventSizeMinMs = Long.parseLong(properties.getProperty("max_event_size.min.ms", "1000"));
        this.learnedMaxEventSizeMs = applyMaxEventSizeMinimum(Long.parseLong(properties.getProperty("max_event_size.default.ms", "10000")));
        this.maxEventSizeReady = maxEventSizeEnabled && !maxEventSizeLearningEnabled;
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
        processRMSDObservation(startEvent.startDelay);
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
        observeCompletedSpanForMaxEventSize(completedEvent);
        observeCompletedSpanDistribution(completedEvent);
        double ds = completedEvent.startDelay;
        double de = completedEvent.endDelay;
        double z_j = Math.sqrt((ds * ds + ds * de + de * de) / 3.0);
        processRMSDObservation(z_j);
    }

    private void observeCompletedSpanDistribution(CompletedEvent completedEvent) {
        if (!spanDriftEnabled) return;

        long spanDuration = Math.max(0, completedEvent.spanDuration);
        if (!spanBaselineReady) {
            spanBaselineSamples.add(spanDuration);
            if (spanBaselineSamples.size() >= spanDriftBaselineSize) {
                learnBaselineSpanDistribution();
                recentSpanSamples.clear();
            }
            return;
        }

        addRecentSpanSample(spanDuration);
        double normalizedSpan = normalizeSpanDuration(spanDuration);
        spanAdwin.add(normalizedSpan);
        boolean spanDrift = spanAdwin.detectDrift(spanDriftDelta);
        if (spanDrift) {
            lastSpanDriftDirection = detectSpanDriftDirection();
            blockNextEmissionForLongSpanDrift = lastSpanDriftDirection == SpanDriftDirection.LONGER_SPANS;
            System.out.println("[SPAN_DRIFT] direction=" + lastSpanDriftDirection
                    + " baseline_p95=" + String.format("%.2f", baselineSpanP95)
                    + " recent_p95=" + String.format("%.2f", percentile(recentSpanSamples, 0.95))
                    + " margin=" + spanDriftMargin);
        }
    }

    private void learnBaselineSpanDistribution() {
        baselineSpanP50 = percentile(spanBaselineSamples, 0.50);
        baselineSpanP95 = percentile(spanBaselineSamples, 0.95);
        baselineSpanP99 = percentile(spanBaselineSamples, 0.99);
        baselineSpanMean = mean(spanBaselineSamples);
        spanBaselineReady = true;
        System.out.println("[SPAN_DRIFT] Learned baseline span distribution from "
                + spanBaselineSamples.size() + " completed event-time spans: "
                + "p50=" + String.format("%.2f", baselineSpanP50)
                + " p95=" + String.format("%.2f", baselineSpanP95)
                + " p99=" + String.format("%.2f", baselineSpanP99)
                + " mean=" + String.format("%.2f", baselineSpanMean));
    }

    private void addRecentSpanSample(long spanDuration) {
        recentSpanSamples.addLast(spanDuration);
        while (recentSpanSamples.size() > spanDriftRecentSize) {
            recentSpanSamples.removeFirst();
        }
    }

    private double normalizeSpanDuration(long spanDuration) {
        double denominator = Math.max(baselineSpanP95 - baselineSpanP50, 1.0);
        double normalized = (spanDuration - baselineSpanP50) / denominator;
        return Math.max(0.0, Math.min(1.0, normalized));
    }

    private SpanDriftDirection detectSpanDriftDirection() {
        if (recentSpanSamples.isEmpty() || baselineSpanP95 <= 0.0) {
            return SpanDriftDirection.NO_CLEAR_DIRECTION;
        }

        double recentP95 = percentile(recentSpanSamples, 0.95);
        double relativeShift = (recentP95 - baselineSpanP95) / Math.max(baselineSpanP95, 1.0);
        if (relativeShift > spanDriftMargin) {
            return SpanDriftDirection.LONGER_SPANS;
        }
        if (relativeShift < -spanDriftMargin) {
            return SpanDriftDirection.SHORTER_SPANS;
        }
        return SpanDriftDirection.NO_CLEAR_DIRECTION;
    }

    private double percentile(Iterable<Long> values, double percentile) {
        List<Long> sorted = new ArrayList<>();
        for (Long value : values) {
            sorted.add(value);
        }
        if (sorted.isEmpty()) return 0.0;

        Collections.sort(sorted);
        int index = (int) Math.ceil(percentile * sorted.size()) - 1;
        index = Math.max(0, Math.min(index, sorted.size() - 1));
        return sorted.get(index);
    }

    private double mean(Iterable<Long> values) {
        double sum = 0.0;
        long count = 0;
        for (Long value : values) {
            sum += value;
            count++;
        }
        return count == 0 ? 0.0 : sum / count;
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
        learnedMaxEventSizeMs = applyMaxEventSizeMinimum(scaledValue);
        maxEventSizeReady = true;
        getMetrics().recordMaxEventSizeStats(learnedMaxEventSizeMs, maxEventSizeExpiredCount);
        System.out.println("[MAX_EVENT_SIZE] Learned max_event_size=" + learnedMaxEventSizeMs
                + " ms from p" + maxEventSizePercentile + " of "
                + sorted.size() + " completed event-time spans.");
    }

    private long applyMaxEventSizeMinimum(long value) {
        return Math.max(maxEventSizeMinMs, value);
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
            boolean baseGatesPass = rho <= tau && getLateRatioStart() < l_s && getLateRatioSpan() < l_c;
            boolean spanDriftGatePass = !blockNextEmissionForLongSpanDrift;
            boolean gatesPass = baseGatesPass && spanDriftGatePass;
            if (gatesPass) {
                longSpanDriftPassCount++;
                recordLongSpanDriftGateMetrics();
                long W_tp = calculateWatermark(ECmax, getSUmin(), getWstar());
                if (W_tp != Long.MIN_VALUE) {
                    emitMonotonicWatermark(output, W_tp);
                }
                lateStart = 0; totalStart = 0; lateEnd = 0; totalEnd = 0;
                totalRMSDObservations = 0; chunkX_sum = 0.0; chunkRMSD_max = 0.0;
            } else {
                if (baseGatesPass && !spanDriftGatePass) {
                    longSpanDriftBlockCount++;
                    recordLongSpanDriftGateMetrics();
                    blockNextEmissionForLongSpanDrift = false;
                }
                m_R = Math.max(m_R, chunkRMSD_max);
                delta = decreaseSensitivity(delta);
            }
        }
    }

    private void recordLongSpanDriftGateMetrics() {
        long totalGateChecks = longSpanDriftBlockCount + longSpanDriftPassCount;
        double blockRate = totalGateChecks == 0
                ? 0.0
                : (double) longSpanDriftBlockCount / totalGateChecks;
        getMetrics().recordLongSpanDriftGateStats(
                longSpanDriftBlockCount,
                longSpanDriftPassCount,
                blockRate
        );
    }

    private double increaseSensitivity(double currentDelta) {
        double nextDelta = currentDelta / deltaDelta;
        return nextDelta >= 1.0 ? 1.0 : nextDelta;
    }

    private double decreaseSensitivity(double currentDelta) {
        return Math.max(currentDelta * deltaDelta, MIN_DELTA);
    }
}
