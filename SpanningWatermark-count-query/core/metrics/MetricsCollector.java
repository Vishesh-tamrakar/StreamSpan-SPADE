package core.metrics;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.io.Serializable;
import java.io.File;
import java.util.UUID;

public class MetricsCollector implements Serializable {
    private static final long serialVersionUID = 1L;

    static {
        System.err.println("[METRICS] CLASS LOADED IN JVM: " + System.getProperty("sun.java.command"));
    }

    private final String csvPath;
    private final String strategyName;

    // Metadata fields
    private final String runId;
    private final String scenarioId;
    private final String seed;
    private final String warmup;
    private final String adwinDelta;
    private final String l_s;
    private final String l_c;
    private final String tau;
    private final String topic;

    // Current metrics snapshot
    private long totalStartCount = 0;
    private long lateStartCount = 0;
    private long totalEndCount = 0;
    private long lateEndCount = 0;
    private long droppedEventsCount = 0;
    private long lastEmittedWmValue = Long.MIN_VALUE;
    private long idealWmValue = Long.MIN_VALUE;
    private long driftCountValue = 0;
    private long compressionCountValue = 0;
    private long algorithmStateSizeValue = 0;
    private double algorithmRhoValue = 0.0;
    private int adwinWidthValue = 0;
    private int adwinBucketsValue = 0;
    private double currentRmsdValue = 0.0;
    private double scaleR_mValue = 0.0;
    private double normalizedDelay_dValue = 0.0;
    private long rollbackPreventionCountValue = 0;
    private long lastWmAdvanceTimeValue = System.currentTimeMillis();
    private long totalProcessedEventsValue = 0;
    private long totalWindowFiresValue = 0;
    private long totalWindowDelaySumValue = 0;
    private long maxEventSizeMsValue = 0;
    private long maxEventSizeExpiredCountValue = 0;
    private long longSpanDriftBlockCountValue = 0;
    private long longSpanDriftPassCountValue = 0;
    private double longSpanDriftBlockRateValue = 0.0;

    private final long startTime = System.currentTimeMillis();
    private long lastLogTime = System.currentTimeMillis();
    private transient volatile long lastEventTime = System.currentTimeMillis();
    private transient volatile long completionMarkerCount = -1;
    private transient volatile boolean completionWatcherStarted = false;
    private final String completionMarkerId = UUID.randomUUID().toString();
    private final long idleCompletionMs = Long.parseLong(System.getProperty("metrics.idle.completion.ms", "1500"));

    public MetricsCollector() {
        this.strategyName = "noop";
        this.csvPath = null;
        this.runId = null;
        this.scenarioId = null;
        this.seed = null;
        this.warmup = null;
        this.adwinDelta = null;
        this.l_s = null;
        this.l_c = null;
        this.tau = null;
        this.topic = null;
    }

    public MetricsCollector(String strategyName, String csvPath,
                            String runId, String scenarioId, String seed,
                            String warmup, String adwinDelta, String l_s,
                            String l_c, String tau, String topic) {
        this.strategyName = strategyName;
        this.csvPath = csvPath;
        this.runId = runId;
        this.scenarioId = scenarioId;
        this.seed = seed;
        this.warmup = warmup;
        this.adwinDelta = adwinDelta;
        this.l_s = l_s;
        this.l_c = l_c;
        this.tau = tau;
        this.topic = topic;
        initCsv();
    }

    private void initCsv() {
        if (csvPath == null) return;
        synchronized (MetricsCollector.class) {
            try {
                File file = new File(csvPath);
                boolean exists = file.exists();
                System.out.println("[METRICS] Opening CSV file for initialization: " + file.getAbsolutePath() + " (exists=" + exists + ")");
                try (PrintWriter pw = new PrintWriter(new FileWriter(file, true))) {
                    if (!exists || file.length() == 0) {
                        pw.println("strategy,run_id,scenario_id,seed,warmup,delta,l_s,l_c,tau,topic,elapsed_ms,throughput,watermark_lag,late_start_pct,late_end_pct,dropped_events,drift_count,state_size,rho,current_rmsd,scale_m_r,normalized_delay,adwin_width,adwin_buckets,rollback_prevention_count,stagnation_duration_ms,emitted_watermark,ideal_watermark,avg_window_delay,total_processed_events,max_event_size_ms,max_event_size_expired,long_span_drift_block_count,long_span_drift_pass_count,long_span_drift_block_rate");
                    }
                    pw.flush();
                }
                System.out.println("[METRICS] Successfully initialized CSV.");
            } catch (Exception e) {
                System.err.println("[METRICS] ERROR INITIALIZING CSV: " + e.getMessage());
                e.printStackTrace();
            }
        }
    }

    public synchronized void recordEvent(long timestamp, boolean isStart, boolean isLate, boolean isDropped) {
        if (csvPath == null) return;
        startCompletionWatcher();
        lastEventTime = System.currentTimeMillis();
        totalProcessedEventsValue++;
        
        // Progress logger for cluster visibility
        if (totalProcessedEventsValue % 10000 == 0) {
            System.out.println("[PROGRESS] Processed " + totalProcessedEventsValue + " events for strategy " + strategyName);
        }

        if (isStart) {
            totalStartCount++;
            if (isLate) lateStartCount++;
        } else {
            totalEndCount++;
            if (isLate) lateEndCount++;
        }
        if (isDropped) {
            droppedEventsCount++;
        }
        
        long now = System.currentTimeMillis();
        if (totalProcessedEventsValue % 50 == 0 || now - lastLogTime >= 1000) {
            logMetrics();
            lastLogTime = now;
        }
    }

    private synchronized void startCompletionWatcher() {
        if (completionWatcherStarted || csvPath == null) return;
        completionWatcherStarted = true;
        Thread watcher = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(250);
                    long currentCount;
                    synchronized (this) {
                        currentCount = totalProcessedEventsValue;
                        if (currentCount <= 0 || currentCount == completionMarkerCount) {
                            continue;
                        }
                        if (System.currentTimeMillis() - lastEventTime < idleCompletionMs) {
                            continue;
                        }
                        logCompletionMarker();
                        completionMarkerCount = currentCount;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    System.err.println("[METRICS] ERROR LOGGING COMPLETION MARKER: " + e.getMessage());
                }
            }
        }, "metrics-completion-marker-" + runId);
        watcher.setDaemon(true);
        watcher.start();
    }

    private void logCompletionMarker() {
        long now = System.currentTimeMillis();
        long elapsed = now - startTime;
        double avgWindowDelay = (totalWindowFiresValue == 0) ? 0.0 : (double) totalWindowDelaySumValue / totalWindowFiresValue;
        try (PrintWriter pw = new PrintWriter(new FileWriter(csvPath, true))) {
                pw.printf("RUN_COMPLETE,%s,%s,%s,%s,%s,%s,%s,%s,%s,%d,0.00,0,0.00,0.00,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%d,%d,%d,%.2f,%d,%d,%d,%d,%d,%.6f\n",
                    runId, scenarioId, seed, warmup, adwinDelta, l_s, l_c, tau, topic + "#" + completionMarkerId,
                    elapsed, droppedEventsCount, driftCountValue, algorithmStateSizeValue,
                    algorithmRhoValue, currentRmsdValue, scaleR_mValue, normalizedDelay_dValue,
                    adwinWidthValue, adwinBucketsValue, rollbackPreventionCountValue,
                    now - lastWmAdvanceTimeValue, lastEmittedWmValue, idealWmValue,
                    avgWindowDelay, totalProcessedEventsValue, maxEventSizeMsValue, maxEventSizeExpiredCountValue,
                    longSpanDriftBlockCountValue, longSpanDriftPassCountValue, longSpanDriftBlockRateValue
            );
            pw.flush();
        } catch (Exception e) {
            System.err.println("[METRICS] ERROR LOGGING COMPLETION MARKER: " + e.getMessage());
        }
    }

    public synchronized void recordWatermarkEmission(long nextWm, long idealWm, boolean rollbackPrevented) {
        if (csvPath == null) return;
        this.idealWmValue = idealWm;
        if (rollbackPrevented) {
            this.rollbackPreventionCountValue++;
        } else {
            if (nextWm > this.lastEmittedWmValue) {
                this.lastEmittedWmValue = nextWm;
                this.lastWmAdvanceTimeValue = System.currentTimeMillis();
            }
        }
    }

    public synchronized void recordAdwinStats(int width, int buckets, long drifts, long compressions) {
        if (csvPath == null) return;
        this.adwinWidthValue = width;
        this.adwinBucketsValue = buckets;
        this.driftCountValue = drifts;
        this.compressionCountValue = compressions;
    }

    public synchronized void recordAlgorithmState(long activeSpanCount, long completedSpanCount) {
        if (csvPath == null) return;
        this.algorithmStateSizeValue = activeSpanCount;
        this.algorithmRhoValue = (double) activeSpanCount / Math.max(completedSpanCount, 1);
    }

    public synchronized void recordRmsdStats(double rmsd, double scale, double normalizedDelay) {
        if (csvPath == null) return;
        this.currentRmsdValue = rmsd;
        this.scaleR_mValue = scale;
        this.normalizedDelay_dValue = normalizedDelay;
    }

    public synchronized void recordMaxEventSizeStats(long maxEventSizeMs, long expiredCount) {
        if (csvPath == null) return;
        this.maxEventSizeMsValue = maxEventSizeMs;
        this.maxEventSizeExpiredCountValue = expiredCount;
    }

    public synchronized void recordLongSpanDriftGateStats(long blockCount, long passCount, double blockRate) {
        if (csvPath == null) return;
        this.longSpanDriftBlockCountValue = blockCount;
        this.longSpanDriftPassCountValue = passCount;
        this.longSpanDriftBlockRateValue = blockRate;
    }

    public synchronized void recordWindowDelay(long delayMs) {
        if (csvPath == null) return;
        totalWindowFiresValue++;
        totalWindowDelaySumValue += delayMs;
        logWindowMetrics(delayMs);
    }

    private void logWindowMetrics(long delayMs) {
        try (PrintWriter pw = new PrintWriter(new FileWriter(csvPath, true))) {
            long now = System.currentTimeMillis();
            long elapsed = now - startTime;
                pw.printf("%s-window,%s,%s,%s,%s,%s,%s,%s,%s,%s,%d,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,%.2f,%d,%d,%d,%d,%d,%.6f\n",
                    strategyName, runId, scenarioId, seed, warmup, adwinDelta, l_s, l_c, tau, topic,
                    elapsed, (double) delayMs, totalProcessedEventsValue, maxEventSizeMsValue, maxEventSizeExpiredCountValue,
                    longSpanDriftBlockCountValue, longSpanDriftPassCountValue, longSpanDriftBlockRateValue
            );
            pw.flush();
        } catch (Exception e) {
            System.err.println("[METRICS] ERROR LOGGING WINDOW METRICS: " + e.getMessage());
        }
    }

    public long getTotalProcessedEvents() {
        return totalProcessedEventsValue;
    }

    private void logMetrics() {
        if (csvPath == null) return;
        try {
            long now = System.currentTimeMillis();
            long elapsed = now - startTime;
            double throughput = (double) totalProcessedEventsValue / (elapsed / 1000.0 + 0.001);
            
            long lag = (idealWmValue == Long.MIN_VALUE || lastEmittedWmValue == Long.MIN_VALUE) ? 0 : (idealWmValue - lastEmittedWmValue);
            double lateStartPct = (totalStartCount == 0) ? 0.0 : (double) lateStartCount * 100.0 / totalStartCount;
            double lateEndPct = (totalEndCount == 0) ? 0.0 : (double) lateEndCount * 100.0 / totalEndCount;
            
            long stagnation = now - lastWmAdvanceTimeValue;
            double avgWindowDelay = (totalWindowFiresValue == 0) ? 0.0 : (double) totalWindowDelaySumValue / totalWindowFiresValue;

            try (PrintWriter pw = new PrintWriter(new FileWriter(csvPath, true))) {
                pw.printf("%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%d,%.2f,%d,%.2f,%.2f,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%d,%d,%d,%.2f,%d,%d,%d,%d,%d,%.6f\n",
                        strategyName, runId, scenarioId, seed, warmup, adwinDelta, l_s, l_c, tau, topic,
                        elapsed, throughput, lag, lateStartPct, lateEndPct, droppedEventsCount,
                        driftCountValue, algorithmStateSizeValue, algorithmRhoValue, currentRmsdValue, scaleR_mValue, normalizedDelay_dValue,
                        adwinWidthValue, adwinBucketsValue, rollbackPreventionCountValue, stagnation,
                        lastEmittedWmValue, idealWmValue, avgWindowDelay, totalProcessedEventsValue,
                        maxEventSizeMsValue, maxEventSizeExpiredCountValue,
                        longSpanDriftBlockCountValue, longSpanDriftPassCountValue, longSpanDriftBlockRateValue
                );
                pw.flush();
            }
        } catch (Exception e) {
            System.err.println("[METRICS] ERROR LOGGING METRICS: " + e.getMessage());
        }
    }
}
