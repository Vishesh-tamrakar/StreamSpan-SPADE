package core.simulator;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;

public class NonFlinkParameterSweep {
    public static class SweepResult {
        public final String strategy;
        public final String configName;
        public final long windowSize;
        public final double droppedPercent;
        public final double avgWindowDelay;

        public SweepResult(String strategy, String configName, long windowSize, double droppedPercent, double avgWindowDelay) {
            this.strategy = strategy;
            this.configName = configName;
            this.windowSize = windowSize;
            this.droppedPercent = droppedPercent;
            this.avgWindowDelay = avgWindowDelay;
        }
    }

    public static void main(String[] args) throws Exception {
        int numEvents = 50000;
        long startTime = System.currentTimeMillis();
        long minSpanMs = 1000;
        long maxSpanMs = 2000;
        long maxDelayMs = 2000;
        double eventsPerSec = 10000;
        long seed = 42;
        String scenario = "X"; 

        // Generate data stream
        JavaSpanDataGen generator = new JavaSpanDataGen(numEvents, startTime, minSpanMs, maxSpanMs, maxDelayMs, eventsPerSec, seed, scenario);
        List<SimulatedSignal> signals = generator.generate();

        long minEventTime = Long.MAX_VALUE;
        long maxEventTime = Long.MIN_VALUE;
        for (SimulatedSignal sig : signals) {
            minEventTime = Math.min(minEventTime, sig.epochMillis);
            maxEventTime = Math.max(maxEventTime, sig.epochMillis);
        }

        long[] windowSizes = {100, 500, 1000};
        List<SweepResult> sweepResults = new ArrayList<>();

        // 1. Sweep Periodic configurations
        long[] allowedLatenessVals = {500, 1000, 2000};
        for (long lateness : allowedLatenessVals) {
            for (long winSize : windowSizes) {
                NonFlinkPeriodicWatermarkGenerator watermarkGen = new NonFlinkPeriodicWatermarkGenerator(lateness);
                List<Long> watermarkHistory = new ArrayList<>(signals.size());
                
                for (SimulatedSignal sig : signals) {
                    watermarkGen.onEvent(sig);
                    watermarkHistory.add(watermarkGen.lastEmittedWm);
                }

                double droppedPercent = (double) watermarkGen.droppedSignals / watermarkGen.totalSignals * 100.0;
                double avgDelay = calculateAvgWindowDelay(minEventTime, maxEventTime, winSize, watermarkHistory);

                sweepResults.add(new SweepResult("Periodic", "Lateness=" + lateness + "ms", winSize, droppedPercent, avgDelay));
            }
        }

        // 2. Sweep ADWIN configurations
        double[] adwinSensitivities = {0.1, 0.01, 0.001};
        for (double sens : adwinSensitivities) {
            for (long winSize : windowSizes) {
                NonFlinkAdwinWatermarkGenerator watermarkGen = new NonFlinkAdwinWatermarkGenerator(sens, 1000);
                List<Long> watermarkHistory = new ArrayList<>(signals.size());
                
                for (SimulatedSignal sig : signals) {
                    watermarkGen.onEvent(sig);
                    watermarkHistory.add(watermarkGen.lastEmittedWm);
                }

                double droppedPercent = (double) watermarkGen.droppedSignals / watermarkGen.totalSignals * 100.0;
                double avgDelay = calculateAvgWindowDelay(minEventTime, maxEventTime, winSize, watermarkHistory);

                sweepResults.add(new SweepResult("ADWIN", "Delta=" + sens, winSize, droppedPercent, avgDelay));
            }
        }

        // 3. Sweep Proposed configurations
        double[] proposedThresholds = {0.01, 0.05, 0.10};
        for (double th : proposedThresholds) {
            for (long winSize : windowSizes) {
                // Config: delta=0.05, deltaDelta=0.1, warmup=30, l_s=th, l_c=th, tau=0.5
                NonFlinkProposedRmsdAdwin2WatermarkGenerator watermarkGen = 
                    new NonFlinkProposedRmsdAdwin2WatermarkGenerator(0.05, 0.1, 30, th, th, 0.5);
                
                List<Long> watermarkHistory = new ArrayList<>(signals.size());
                
                for (SimulatedSignal sig : signals) {
                    watermarkGen.onEvent(sig);
                    watermarkHistory.add(watermarkGen.lastEmittedWm);
                }

                double droppedPercent = (double) watermarkGen.droppedSignals / watermarkGen.totalSignals * 100.0;
                double avgDelay = calculateAvgWindowDelay(minEventTime, maxEventTime, winSize, watermarkHistory);

                sweepResults.add(new SweepResult("Proposed", "Threshold=" + th, winSize, droppedPercent, avgDelay));
            }
        }

        // Write results to Markdown format in console and file
        String artifactPath = "parameter_sweep_report.md";
        try (PrintWriter writer = new PrintWriter(new FileWriter(artifactPath))) {
            writer.println("# Spanning Watermark - Parameter Sweep Benchmark Report");
            writer.println();
            writer.println("This report documents a multi-dimensional parameter sweep across different watermark generation strategies, sensitivities, thresholds, and window sizes.");
            writer.println();
            writer.println("## Parameter Sweep Results Table");
            writer.println();
            writer.println("| Strategy | Parameter Config | Window Size (ms) | Dropped (%) | Avg Window Delay (ms) |");
            writer.println("| :--- | :--- | :--- | :--- | :--- |");

            System.out.printf("%-10s | %-20s | %-16s | %-12s | %-20s\n", "Strategy", "Config", "Window Size (ms)", "Dropped %", "Avg Delay (ms)");
            System.out.println("-".repeat(85));

            for (SweepResult res : sweepResults) {
                String line = String.format("| %-8s | %-18s | %16d | %11.4f | %20.2f |",
                    res.strategy, res.configName, res.windowSize, res.droppedPercent, res.avgWindowDelay);
                writer.println(line);
                System.out.printf("%-10s | %-20s | %-16d | %-12.4f | %-20.2f\n",
                    res.strategy, res.configName, res.windowSize, res.droppedPercent, res.avgWindowDelay);
            }
        }
        System.out.println("\nSuccessfully wrote parameter sweep report to " + artifactPath);
    }

    private static double calculateAvgWindowDelay(long minEventTime, long maxEventTime, long windowSizeMs, List<Long> watermarkHistory) {
        long startWin = (minEventTime / windowSizeMs) * windowSizeMs + windowSizeMs;
        List<Long> windowEnds = new ArrayList<>();
        for (long w = startWin; w <= maxEventTime; w += windowSizeMs) {
            windowEnds.add(w);
            // Protect against infinite loop or overflow
            if (Long.MAX_VALUE - windowSizeMs < w) {
                break;
            }
        }

        double totalDelay = 0;
        int triggeredWindows = 0;

        for (long winEnd : windowEnds) {
            long triggeringWm = Long.MIN_VALUE;
            for (long wm : watermarkHistory) {
                if (wm >= winEnd) {
                    triggeringWm = wm;
                    break;
                }
            }

            if (triggeringWm != Long.MIN_VALUE) {
                totalDelay += (triggeringWm - winEnd);
                triggeredWindows++;
            }
        }

        return triggeredWindows == 0 ? 0.0 : totalDelay / triggeredWindows;
    }
}
