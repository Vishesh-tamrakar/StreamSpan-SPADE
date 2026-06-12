package core.watermark;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import com.fasterxml.jackson.databind.ObjectMapper;

import core.event.SignalEvent;
import core.event.IncompleteEvent;
import core.event.CompletedEvent;

import core.metrics.MetricsCollector;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.Properties;

/**
 * Base abstract class for Flink Watermark Generators tracking spanning event state.
 * 
 * NOTE ON SEMANTICS: In Flink, each parallel source subtask owns one generator
 * instance. The spanning state here is therefore partition-local when source
 * parallelism is greater than 1.
 */
public abstract class AbstractSpanningWatermarkGenerator implements WatermarkGenerator<SignalEvent>, Serializable {
    private static final long serialVersionUID = 1L;

    protected transient ObjectMapper objectMapper;
    protected transient MetricsCollector metricsCollector = null;
    protected final Properties properties;
    protected boolean enableMetrics = true;

    public AbstractSpanningWatermarkGenerator(Properties properties) {
        this.properties = properties;
    }

    public void setEnableMetrics(boolean enableMetrics) {
        this.enableMetrics = enableMetrics;
    }

    protected MetricsCollector getMetrics() {
        if (metricsCollector == null) {
            if (!enableMetrics) {
                metricsCollector = new MetricsCollector();
                return metricsCollector;
            }
            String strategyName = getClass().getSimpleName();
            String runId = properties.getProperty("run.id", "unknown");
            String scenarioId = properties.getProperty("scenario.id", "unknown");
            String seed = properties.getProperty("random.seed", "unknown");
            String warmup = properties.getProperty("warmup.limit", "unknown");
            String delta = properties.getProperty("adwin.delta", "unknown");
            String ls = properties.getProperty("threshold.l_s", "unknown");
            String lc = properties.getProperty("threshold.l_c", "unknown");
            String tau = properties.getProperty("threshold.tau", "unknown");
            String topic = properties.getProperty("topics.input", "unknown");

            String csvPath = properties.getProperty("metrics.path", "metrics_log.csv");
            
            metricsCollector = new MetricsCollector(
                strategyName, 
                csvPath,
                runId, scenarioId, seed, warmup, delta, ls, lc, tau, topic
            );
        }
        return metricsCollector;
    }

    public long getDroppedCount() { return droppedCount; }
    public long getTotalWindowDelay() { return totalWindowDelay; }
    public long getTotalProcessedEvents() { return totalProcessedEvents; }

    // Partition-local state (one Algorithm 1 instance per source subtask).
    protected final Map<String, IncompleteEvent> activeSpans = new HashMap<>();
    protected final TreeMap<Long, Integer> minStartTimestamps = new TreeMap<>();

    protected long ECmax = Long.MIN_VALUE;
    protected long Smax = Long.MIN_VALUE;
    protected long totalStart = 0;
    protected long lateStart = 0;
    protected long totalEnd = 0;
    protected long lateEnd = 0;
    protected long globalCompletedCount = 0;

    protected long lastEmittedWm = Long.MIN_VALUE;
    protected long totalWindowDelay = 0;
    protected long totalProcessedEvents = 0;
    protected long droppedCount = 0;
    protected long windowSize = 1000;
    protected long nextWindowEnd = Long.MIN_VALUE;
    public long closedWindows = 0;

    public void setWindowSize(long windowSize) {
        this.windowSize = windowSize;
    }

    protected abstract void onStartSignal(IncompleteEvent startEvent);
    protected abstract void onEndSignal(CompletedEvent completedEvent);
    protected abstract long calculateWatermark(long ECmax, long SUmin, long W_star);
    protected abstract void checkAndEmitWatermark(WatermarkOutput output);
    protected void beforeWatermarkCheck() {}

    @Override
    public void onEvent(SignalEvent signal, long eventTimestamp, WatermarkOutput output) {
        try {
            beforeWatermarkCheck();
            totalProcessedEvents++;
            long t = signal.getTimestampEpoch();

            if (nextWindowEnd == Long.MIN_VALUE && t != Long.MIN_VALUE) {
                nextWindowEnd = (t / windowSize) * windowSize + windowSize;
            }

            boolean isLate = false;
            boolean isDropped = false;

            if (signal.isStart()) {
                totalStart++;
                if (t <= getWatermarkForStartLateness()) {
                    lateStart++;
                    isLate = true;
                    isDropped = true;
                    droppedCount++;
                }

                Smax = Math.max(Smax, t);
                IncompleteEvent incEvent = new IncompleteEvent(signal.event_id, t, signal.simulated_delay, System.currentTimeMillis());

                // Keep late starts in U(tp) so their future END can still produce
                // a completed-span observation. Dropped only affects metrics/lateness.
                activeSpans.put(signal.event_id, incEvent);
                minStartTimestamps.put(t, minStartTimestamps.getOrDefault(t, 0) + 1);
                recordAlgorithmStateMetrics();

                onStartSignal(incEvent);
                getMetrics().recordEvent(t, true, isLate, isDropped);
            } else if (signal.isEnd()) {
                if (t <= lastEmittedWm) {
                    isDropped = true;
                    droppedCount++;
                }

                IncompleteEvent startEvent = activeSpans.remove(signal.event_id);
                if (startEvent != null) {
                    totalEnd++;
                    globalCompletedCount++;
                    removeStartTimestamp(startEvent.startEventTime);

                    ECmax = Math.max(ECmax, t);
                    boolean startWasLate = (startEvent.startEventTime <= getWatermarkForStartLateness());
                    boolean endIsLate = (t <= getWatermarkForEndLateness());
                    if (startWasLate || endIsLate) {
                        lateEnd++;
                        isLate = true;
                    }

                    CompletedEvent compEvent = new CompletedEvent(startEvent, signal);
                    onEndSignal(compEvent);
                    recordAlgorithmStateMetrics();
                }
                getMetrics().recordEvent(t, false, isLate, isDropped);
            }

            beforeWatermarkCheck();
            getMetrics().recordWatermarkEmission(lastEmittedWm, getWstar(), false);
            checkAndEmitWatermark(output);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        beforeWatermarkCheck();
        checkAndEmitWatermark(output);
    }

    protected void removeStartTimestamp(long startTs) {
        Integer count = minStartTimestamps.get(startTs);
        if (count == null) return;
        if (count == 1) {
            minStartTimestamps.remove(startTs);
        } else {
            minStartTimestamps.put(startTs, count - 1);
        }
    }

    protected long getSUmin() {
        return minStartTimestamps.isEmpty() ? Long.MAX_VALUE : minStartTimestamps.firstKey();
    }

    protected long getWstar() {
        return Math.min(ECmax, getSUmin());
    }

    protected void emitMonotonicWatermark(WatermarkOutput output, long newWatermark) {
        if (newWatermark > lastEmittedWm) {
            if (nextWindowEnd != Long.MIN_VALUE) {
                while (newWatermark >= nextWindowEnd) {
                    long delay = newWatermark - nextWindowEnd;
                    totalWindowDelay += delay;
                    closedWindows++;
                    getMetrics().recordWindowDelay(delay);
                    nextWindowEnd += windowSize;
                }
            }
            lastEmittedWm = newWatermark;
            output.emitWatermark(new Watermark(lastEmittedWm));
            getMetrics().recordWatermarkEmission(lastEmittedWm, getWstar(), false);
        } else {
            getMetrics().recordWatermarkEmission(newWatermark, getWstar(), true);
        }
    }

    protected long getWatermarkForStartLateness() { return lastEmittedWm; }
    protected long getWatermarkForEndLateness() { return lastEmittedWm; }
    protected void recordAlgorithmStateMetrics() {
        getMetrics().recordAlgorithmState(activeSpans.size(), globalCompletedCount);
    }
    public double getLateRatioStart() { return (totalStart == 0) ? 0.0 : (double) lateStart / totalStart; }
    public double getLateRatioSpan() { return (totalEnd == 0) ? 0.0 : (double) lateEnd / totalEnd; }
    public double getCombinedLateRatio() {
        long total = totalStart + totalEnd;
        return (total == 0) ? 0.0 : (double) (lateStart + lateEnd) / total;
    }
}
