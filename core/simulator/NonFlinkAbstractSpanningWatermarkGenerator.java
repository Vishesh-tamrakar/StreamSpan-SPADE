package core.simulator;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

public abstract class NonFlinkAbstractSpanningWatermarkGenerator {
    // State for Incomplete set U(tp)
    protected final Map<String, IncompleteEvent> activeSpans = new HashMap<>();
    protected final TreeMap<Long, Integer> minStartTimestamps = new TreeMap<>();

    // Structural metrics
    protected long ECmax = Long.MIN_VALUE;
    protected long Smax = Long.MIN_VALUE;

    // Late metrics
    public long totalStart = 0;
    public long lateStart = 0;
    public long totalEnd = 0;
    public long lateEnd = 0;
    public long totalSignals = 0;
    public long droppedSignals = 0;

    // Global completed spans count |C(tp)| - never reset
    protected long globalCompletedCount = 0;

    public long lastEmittedWm = Long.MIN_VALUE;
    public long totalWindowDelay = 0;
    public long totalEvents = 0;
    protected long windowSize = 1000; 
    protected long nextWindowEnd = Long.MIN_VALUE;
    public long closedWindows = 0;

    public void setWindowSize(long windowSize) {
        this.windowSize = windowSize;
    }

    // Hooks for subclasses
    protected abstract void onStartSignal(IncompleteEvent startEvent);
    protected abstract void onEndSignal(CompletedEvent completedEvent);
    protected abstract long calculateWatermark(long ECmax, long SUmin, long W_star);
    protected abstract void checkAndEmitWatermark();

    public void onEvent(SimulatedSignal signal) {
        totalSignals++;
        totalEvents++;
        long t = signal.epochMillis;
        boolean isDropped = false;

        if (nextWindowEnd == Long.MIN_VALUE && t != Long.MIN_VALUE) {
            nextWindowEnd = (t / windowSize + 1) * windowSize;
        }

        if (signal.isStart()) {
            totalStart++;
            if (t <= getWatermarkForStartLateness()) {
                lateStart++;
                isDropped = true;
            }

            Smax = Math.max(Smax, t);
            IncompleteEvent incEvent = new IncompleteEvent(signal.event_id, t, signal.simulated_delay, signal.arrivalTime);

            // Keep late starts in U(tp) so their future END can still produce
            // a completed-span observation. Dropped only affects metrics/lateness.
            activeSpans.put(signal.event_id, incEvent);
            minStartTimestamps.put(t, minStartTimestamps.getOrDefault(t, 0) + 1);
            if (isDropped) {
                droppedSignals++;
            }

            onStartSignal(incEvent);
        } else if (signal.isEnd()) {
            if (t <= lastEmittedWm) {
                isDropped = true;
                droppedSignals++;
            }

            IncompleteEvent startEvent = activeSpans.remove(signal.event_id);
            if (startEvent != null) {
                totalEnd++;
                globalCompletedCount++;
                long startTs = startEvent.startEventTime;
                int count = minStartTimestamps.get(startTs);
                if (count == 1) {
                    minStartTimestamps.remove(startTs);
                } else {
                    minStartTimestamps.put(startTs, count - 1);
                }

                ECmax = Math.max(ECmax, t);

                boolean startWasLate = (startEvent.startEventTime <= getWatermarkForStartLateness());
                boolean endIsLate = (t <= getWatermarkForEndLateness());
                if (startWasLate || endIsLate) {
                    lateEnd++;
                }

                CompletedEvent compEvent = new CompletedEvent(startEvent, signal);
                onEndSignal(compEvent);
            }
        }
        checkAndEmitWatermark();
    }

    protected long getSUmin() {
        if (minStartTimestamps.isEmpty()) {
            return Long.MAX_VALUE;
        }
        return minStartTimestamps.firstKey();
    }

    protected long getWstar() {
        return Math.min(ECmax, getSUmin());
    }

    protected void emitMonotonicWatermark(long newWatermark) {
        if (newWatermark > lastEmittedWm) {
            // Calculate delay for windows closed by this jump
            if (nextWindowEnd != Long.MIN_VALUE) {
                while (newWatermark >= nextWindowEnd) {
                    totalWindowDelay += (newWatermark - nextWindowEnd);
                    closedWindows++;
                    nextWindowEnd += windowSize;
                }
            }
            lastEmittedWm = newWatermark;
        }
    }

    protected long getWatermarkForStartLateness() {
        return lastEmittedWm;
    }

    protected long getWatermarkForEndLateness() {
        return lastEmittedWm;
    }

    public double getLateRatioStart() {
        return (totalStart == 0) ? 0.0 : (double) lateStart / totalStart;
    }

    public double getLateRatioSpan() {
        return (totalEnd == 0) ? 0.0 : (double) lateEnd / totalEnd;
    }

    public double getCombinedLateRatio() {
        long total = totalStart + totalEnd;
        return (total == 0) ? 0.0 : (double) (lateStart + lateEnd) / total;
    }

    public int getActiveSpansCount() {
        return activeSpans.size();
    }
}
