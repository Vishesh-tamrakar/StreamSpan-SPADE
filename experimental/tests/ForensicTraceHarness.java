package streamspan.scratch;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.adwin.AdwinWatermarkGenerator;
import streamspan.watermark.baseline.BaselineWatermarkGenerator;
import streamspan.watermark.rmsd_adwin.RmsdAdwinWatermarkGenerator;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;

/**
 * READ-ONLY Forensic Trace Harness for StreamSpan.
 * Evaluates watermark generators row-by-row with passive observability checkpoints.
 * NO production algorithm logic is altered.
 */
public class ForensicTraceHarness {

    public static void main(String[] args) throws Exception {
        String strategy = "RMSD_ADWIN";
        String datasetPath = "";
        String label = "run";
        long checkpointInterval = 100_000L;
        long maxRecords = -1L;
        String outputPath = "forensic_trace.csv";

        for (int i = 0; i < args.length; i++) {
            if ("--strategy".equals(args[i])) strategy = args[++i];
            else if ("--dataset".equals(args[i])) datasetPath = args[++i];
            else if ("--label".equals(args[i])) label = args[++i];
            else if ("--interval".equals(args[i])) checkpointInterval = Long.parseLong(args[++i]);
            else if ("--max-records".equals(args[i])) maxRecords = Long.parseLong(args[++i]);
            else if ("--output".equals(args[i])) outputPath = args[++i];
        }

        System.out.println("============================================================");
        System.out.println("FORENSIC TRACE HARNESS: " + strategy + " on " + label);
        System.out.println("Dataset: " + datasetPath);
        System.out.println("Checkpoint interval: " + checkpointInterval);
        System.out.println("Max records: " + (maxRecords > 0 ? maxRecords : "ALL"));
        System.out.println("Output: " + outputPath);
        System.out.println("============================================================\n");

        String pipeline = "baseline";
        if ("ADWIN".equalsIgnoreCase(strategy)) {
            pipeline = "adwin";
        } else if ("RMSD_ADWIN".equalsIgnoreCase(strategy)) {
            pipeline = "rmsd_adwin";
        }

        StreamSpanConfig config = StreamSpanConfig.fromArgsAndProps(
                new String[]{"--mode", strategy, "--pipeline", pipeline, "--dataset-path", datasetPath}, null);
        config.mode = strategy;
        config.windowSizeMs = 1000L;
        config.datasetPath = datasetPath;


        // Resolve dataset origins
        StreamSpanConfig.resolveDatasetOrigins(datasetPath, config);

        // Pre-scan peak delay only for GLOBAL_MAX_DELAY
        if ("GLOBAL_MAX_DELAY".equalsIgnoreCase(strategy)) {
            // calculated if needed
        }

        // Initialize generator
        Object generator;
        if ("ADWIN".equalsIgnoreCase(strategy)) {
            generator = new AdwinWatermarkGenerator(config);
        } else if ("RMSD_ADWIN".equalsIgnoreCase(strategy)) {
            generator = new RmsdAdwinWatermarkGenerator(config);
        } else {
            generator = new BaselineWatermarkGenerator(strategy, config.globalMaxDelay, config.constantDelay, config.windowSizeMs, config.et0, config.pt0);
        }

        // Passive Watermark Output
        final long[] lastEmittedWm = {Long.MIN_VALUE};
        final long[] emissionCount = {0L};
        WatermarkOutput output = new WatermarkOutput() {
            @Override
            public void emitWatermark(Watermark watermark) {
                lastEmittedWm[0] = watermark.getTimestamp();
                emissionCount[0]++;
            }
            @Override
            public void markIdle() {}
            @Override
            public void markActive() {}
        };

        // Reflection handles for read-only inspection
        Class<?> genClass = generator.getClass();
        Field fCurrentWm = null, fActiveStarts = null, fPendingEnds = null, fCompletedSpans = null;
        Field fSmax = null, fECmax = null, fDriftCount = null, fBlockedRho = null, fBlockedLate = null;
        Field fMR = null, fAdwinDelta = null;

        try { fCurrentWm = getField(genClass, "currentWatermark"); } catch (Exception ignored) {}
        try { fActiveStarts = getField(genClass, "activeStarts"); } catch (Exception ignored) {}
        try { fPendingEnds = getField(genClass, "pendingEnds"); } catch (Exception ignored) {}
        try { fCompletedSpans = getField(genClass, "completedEventCountForRmsd"); } catch (Exception ignored) {}
        try { fSmax = getField(genClass, "Smax"); } catch (Exception ignored) {}
        try { fECmax = getField(genClass, "ECmax"); } catch (Exception ignored) {}
        try { fDriftCount = getField(genClass, "rmsdDriftDetectedCount"); } catch (Exception ignored) {}
        try { fBlockedRho = getField(genClass, "blockedByRhoCount"); } catch (Exception ignored) {}
        try { fBlockedLate = getField(genClass, "blockedByLateRatioCount"); } catch (Exception ignored) {}
        try { fMR = getField(genClass, "mR"); } catch (Exception ignored) {}
        try { fAdwinDelta = getField(genClass, "proposedAdwinDelta"); } catch (Exception ignored) {}

        MemoryMXBean memBean = ManagementFactory.getMemoryMXBean();
        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        List<GarbageCollectorMXBean> gcBeans = ManagementFactory.getGarbageCollectorMXBeans();

        PrintWriter csv = new PrintWriter(new FileWriter(outputPath));
        csv.println("record_num,elapsed_s,throughput_rec_s,event_id,signal_type,event_time,proc_time,delay," +
                "current_wm,wm_emissions,active_starts,pending_ends,completed_spans,rho_b,tau_b,rho_pass," +
                "Smax,ECmax,mR,adwin_delta,drifts_detected,blocked_by_rho,blocked_by_late," +
                "heap_used_mb,heap_max_mb,gc_count,gc_time_ms");

        long recordsRead = 0;
        long t0 = System.currentTimeMillis();
        long lastCheckpointTime = t0;
        long lastCheckpointRecords = 0;
        long lastPeriodicEmitTime = t0;

        try (BufferedReader reader = new BufferedReader(new FileReader(datasetPath), 1024 * 1024)) {
            String line = reader.readLine(); // Header
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("event_id") || line.startsWith("\"event_id\"")) continue;

                String[] parts = line.split(",");
                if (parts.length < 5) continue;

                recordsRead++;
                String eventId = parts[0].trim();
                String signalType = parts[2].trim();
                long eventTime = (long) Double.parseDouble(parts[3].trim());
                long procTime = (long) Double.parseDouble(parts[4].trim());

                SignalEvent event = new SignalEvent(eventId, signalType, eventTime, procTime);

                // Process event in generator (EXACT production call)
                if (generator instanceof RmsdAdwinWatermarkGenerator) {
                    ((RmsdAdwinWatermarkGenerator) generator).onEvent(event, eventTime, output);
                } else if (generator instanceof AdwinWatermarkGenerator) {
                    ((AdwinWatermarkGenerator) generator).onEvent(event, eventTime, output);
                } else if (generator instanceof BaselineWatermarkGenerator) {
                    ((BaselineWatermarkGenerator) generator).onEvent(event, eventTime, output);
                }

                long now = System.currentTimeMillis();
                if (now - lastPeriodicEmitTime >= 50) {
                    lastPeriodicEmitTime = now;
                    if (generator instanceof org.apache.flink.api.common.eventtime.WatermarkGenerator) {
                        ((org.apache.flink.api.common.eventtime.WatermarkGenerator<?>) generator).onPeriodicEmit(output);
                    }
                }

                // Checkpoint
                if (recordsRead % checkpointInterval == 0) {
                    now = System.currentTimeMillis();
                    double elapsedS = (now - t0) / 1000.0;
                    double windowThroughput = (recordsRead - lastCheckpointRecords) / Math.max(0.001, (now - lastCheckpointTime) / 1000.0);
                    lastCheckpointTime = now;
                    lastCheckpointRecords = recordsRead;

                    // Extract reflective state
                    long currentWm = fCurrentWm != null ? (long) fCurrentWm.get(generator) : lastEmittedWm[0];
                    int activeStartsSize = fActiveStarts != null ? ((Map<?, ?>) fActiveStarts.get(generator)).size() : 0;
                    int pendingEndsSize = fPendingEnds != null ? ((Map<?, ?>) fPendingEnds.get(generator)).size() : 0;
                    long completedCount = fCompletedSpans != null ? (long) fCompletedSpans.get(generator) : 0L;
                    long sMaxVal = fSmax != null ? (long) fSmax.get(generator) : 0L;
                    long ecMaxVal = fECmax != null ? (long) fECmax.get(generator) : 0L;
                    long driftVal = fDriftCount != null ? (long) fDriftCount.get(generator) : 0L;
                    long bRhoVal = fBlockedRho != null ? (long) fBlockedRho.get(generator) : 0L;
                    long bLateVal = fBlockedLate != null ? (long) fBlockedLate.get(generator) : 0L;
                    double mRVal = fMR != null ? (double) fMR.get(generator) : 0.0;
                    double deltaVal = fAdwinDelta != null ? (double) fAdwinDelta.get(generator) : 0.0;

                    long unresolvedCount = (long) activeStartsSize + (long) pendingEndsSize;
                    double rho = RmsdAdwinWatermarkGenerator.boundedRho(unresolvedCount, completedCount);
                    double tau = config.rmsdThresholdTauB;
                    boolean rhoPass = rho <= tau;

                    // Memory & GC
                    long heapUsedMb = memBean.getHeapMemoryUsage().getUsed() / (1024 * 1024);
                    long heapMaxMb = memBean.getHeapMemoryUsage().getMax() / (1024 * 1024);
                    long totalGcCount = 0;
                    long totalGcTimeMs = 0;
                    for (GarbageCollectorMXBean gcBean : gcBeans) {
                        totalGcCount += gcBean.getCollectionCount();
                        totalGcTimeMs += gcBean.getCollectionTime();
                    }

                    csv.printf("%d,%.2f,%.1f,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%.4f,%.2f,%b,%d,%d,%.4f,%.6e,%d,%d,%d,%d,%d,%d,%d%n",
                            recordsRead, elapsedS, windowThroughput, eventId, signalType, eventTime, procTime, (procTime - eventTime),
                            currentWm, emissionCount[0], activeStartsSize, pendingEndsSize, completedCount, rho, tau, rhoPass,
                            sMaxVal, ecMaxVal, mRVal, deltaVal, driftVal, bRhoVal, bLateVal,
                            heapUsedMb, heapMaxMb, totalGcCount, totalGcTimeMs);
                    csv.flush();

                    System.out.printf("[%8d rec | %6.1fs | %8.0f r/s] WM=%10d (emits=%5d) | starts=%7d ends=%7d comp=%6d | rho=%10.4f (pass=%b) | drift=%4d bRho=%4d | heap=%5d/%5d MB | GC=%dms%n",
                            recordsRead, elapsedS, windowThroughput, currentWm, emissionCount[0],
                            activeStartsSize, pendingEndsSize, completedCount, rho, rhoPass,
                            driftVal, bRhoVal, heapUsedMb, heapMaxMb, totalGcTimeMs);

                    if (maxRecords > 0 && recordsRead >= maxRecords) {
                        System.out.println("Reached max-records limit: " + maxRecords);
                        break;
                    }
                }
            }
        }

        csv.close();
        System.out.println("\n[COMPLETE] Processed " + recordsRead + " records in " + ((System.currentTimeMillis() - t0) / 1000.0) + "s");
        System.out.println("Trace written to: " + outputPath);
    }

    private static Field getField(Class<?> clazz, String fieldName) throws NoSuchFieldException {
        while (clazz != null) {
            try {
                Field f = clazz.getDeclaredField(fieldName);
                f.setAccessible(true);
                return f;
            } catch (NoSuchFieldException e) {
                clazz = clazz.getSuperclass();
            }
        }
        throw new NoSuchFieldException(fieldName);
    }
}
