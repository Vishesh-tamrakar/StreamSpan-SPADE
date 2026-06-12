package core.simulator;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

public class NonFlinkSimulator {
    public static class SimulationResult {
        public final String strategy;
        public final String scenario;
        public final double throughput; // signals per second
        public final double droppedPercent;
        public final double avgWindowDelay;
        public final long totalSignals;
        public final long droppedSignals;

        public SimulationResult(String strategy, String scenario, double throughput, double droppedPercent, double avgWindowDelay, long totalSignals, long droppedSignals) {
            this.strategy = strategy;
            this.scenario = scenario;
            this.throughput = throughput;
            this.droppedPercent = droppedPercent;
            this.avgWindowDelay = avgWindowDelay;
            this.totalSignals = totalSignals;
            this.droppedSignals = droppedSignals;
        }
    }

    public static void main(String[] args) {
        System.out.println("================================================================================");
        System.out.println(" STANDALONE NON-FLINK SPANNING WATERMARK SIMULATION");
        System.out.println("================================================================================");

        int numEvents = 100000;
        long startTime = System.currentTimeMillis();
        long minSpanMs = 1000;
        long maxSpanMs = 2000;
        long maxDelayMs = 2000;
        double eventsPerSec = 25000; // Ingestion rate
        long seed = 42;
        long windowSizeMs = 1000;

        Properties props = new Properties();
        props.setProperty("sim.min_span", String.valueOf(minSpanMs));
        props.setProperty("sim.max_span", String.valueOf(maxSpanMs));
        props.setProperty("sim.max_delay", String.valueOf(maxDelayMs));
        props.setProperty("sim.events_per_sec", String.valueOf(eventsPerSec));
        props.setProperty("random.seed", String.valueOf(seed));
        props.setProperty("warmup.limit", "30");
        props.setProperty("adwin.delta", "0.05");
        props.setProperty("adwin.deltaDelta", "0.1");
        props.setProperty("threshold.l_s", "0.05");
        props.setProperty("threshold.l_c", "0.05");
        props.setProperty("threshold.tau", "0.5");
        props.setProperty("watermark.max.out.of.orderness.ms", "1000");

        String[] scenarios = {"A", "B", "C", "D", "E"};
        List<SimulationResult> results = new ArrayList<>();

        for (String scenario : scenarios) {
            System.out.println("\n--- RUNNING SCENARIO " + scenario + " (" + numEvents + " events) ---");
            
            // 1. Generate stream signals
            JavaSpanDataGen generator = SimulationFactory.createDataGen(props, numEvents, scenario);
            List<SimulatedSignal> signals = generator.generate();
            System.out.println("Generated " + signals.size() + " signals sorted by arrival time.");

            // 2. Find min and max event times for window delay calculations
            long minEventTime = Long.MAX_VALUE;
            long maxEventTime = Long.MIN_VALUE;
            for (SimulatedSignal sig : signals) {
                minEventTime = Math.min(minEventTime, sig.epochMillis);
                maxEventTime = Math.max(maxEventTime, sig.epochMillis);
            }

            // Define window ends
            long startWin = (minEventTime / windowSizeMs) * windowSizeMs + windowSizeMs;
            List<Long> windowEnds = new ArrayList<>();
            for (long w = startWin; w <= maxEventTime; w += windowSizeMs) {
                windowEnds.add(w);
            }

            // 3. Test each strategy
            String[] strategies = {"Periodic", "ADWIN", "Proposed"};
            for (String stratName : strategies) {
                props.setProperty("watermark.strategy", stratName);
                NonFlinkAbstractSpanningWatermarkGenerator watermarkGen = SimulationFactory.createGenerator(props);

                // Record watermark history for delay calculations
                List<Long> watermarkHistory = new ArrayList<>(signals.size());

                long runStart = System.nanoTime();
                for (SimulatedSignal sig : signals) {
                    watermarkGen.onEvent(sig);
                    watermarkHistory.add(watermarkGen.lastEmittedWm);
                }
                long runEnd = System.nanoTime();

                double durationSeconds = (runEnd - runStart) / 1_000_000_000.0;
                double throughput = signals.size() / durationSeconds; // signals/sec

                // Calculate Dropped %
                double droppedPercent = (double) watermarkGen.droppedSignals / watermarkGen.totalSignals * 100.0;

                // Calculate Window Delay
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

                double avgWindowDelay = triggeredWindows == 0 ? 0.0 : totalDelay / triggeredWindows;

                results.add(new SimulationResult(
                    stratName,
                    scenario,
                    throughput,
                    droppedPercent,
                    avgWindowDelay,
                    watermarkGen.totalSignals,
                    watermarkGen.droppedSignals
                ));

                System.out.printf("  %-10s | Throughput: %11.2f sig/s | Dropped: %5.2f%% | Avg Delay: %8.2f ms\n",
                    stratName, throughput, droppedPercent, avgWindowDelay);
            }
        }

        // Print final comparison matrix
        System.out.println("\n" + "=".repeat(80));
        System.out.println(" STANDALONE SIMULATOR FINAL PERFORMANCE MATRIX");
        System.out.println("=".repeat(80));
        System.out.printf("%-10s | %-8s | %-20s | %-12s | %-15s\n", "Strategy", "Scenario", "Throughput (sig/s)", "Dropped %", "Avg Delay (ms)");
        System.out.println("-".repeat(80));
        for (SimulationResult res : results) {
            System.out.printf("%-10s | %-8s | %-20.2f | %-12.4f | %-15.2f\n",
                res.strategy, res.scenario, res.throughput, res.droppedPercent, res.avgWindowDelay);
        }
        System.out.println("=".repeat(80) + "\n");
    }
}
