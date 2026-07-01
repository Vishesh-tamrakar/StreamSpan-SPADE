package core.simulator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class NonFlinkParallelSimulator {
    public static void main(String[] args) throws Exception {
        System.out.println("================================================================================");
        System.out.println(" PARALLEL STANDALONE NON-FLINK WATERMARK SIMULATION");
        System.out.println("================================================================================");

        int numEvents = 200000; // Larger workload to showcase core scaling
        long startTime = System.currentTimeMillis();
        long minSpanMs = 1000;
        long maxSpanMs = 2000;
        long maxDelayMs = 2000;
        double eventsPerSec = 50000;
        long seed = 42;
        String scenario = "C"; // Test on Congestion scenario C

        // Generate signals
        JavaSpanDataGen generator = new JavaSpanDataGen(numEvents, startTime, minSpanMs, maxSpanMs, maxDelayMs, eventsPerSec, seed, scenario);
        List<SimulatedSignal> signals = generator.generate();
        int totalSignals = signals.size();
        System.out.println("Generated " + totalSignals + " signals for parallel execution.");

        // We will compare different parallelism factors
        int[] threadConfigs = {1, 2, 4, 8, 12, 16, 24};

        for (int numThreads : threadConfigs) {
            // Partition signals by eventId hash
            List<List<SimulatedSignal>> partitions = new ArrayList<>(numThreads);
            for (int i = 0; i < numThreads; i++) {
                partitions.add(new ArrayList<>());
            }

            for (SimulatedSignal sig : signals) {
                int partId = Math.abs(sig.event_id.hashCode()) % numThreads;
                partitions.get(partId).add(sig);
            }

            // Ensure each partition is sorted by arrival time (they are already sorted globally, so sublists remain sorted)
            ExecutorService executor = Executors.newFixedThreadPool(numThreads);
            List<Callable<Long>> tasks = new ArrayList<>();

            long runStart = System.nanoTime();

            for (int i = 0; i < numThreads; i++) {
                final List<SimulatedSignal> partSignals = partitions.get(i);
                tasks.add(() -> {
                    // Create local Proposed generator instance
                    NonFlinkAbstractSpanningWatermarkGenerator watermarkGen = 
                        new NonFlinkProposedRmsdAdwin2WatermarkGenerator(0.05, 0.1, 30, 0.05, 0.05, 0.5);
                    
                    for (SimulatedSignal sig : partSignals) {
                        watermarkGen.onEvent(sig);
                    }
                    return watermarkGen.lastEmittedWm;
                });
            }

            List<Future<Long>> futures = executor.invokeAll(tasks);
            
            // Wait for all threads to complete
            long finalMinWm = Long.MAX_VALUE;
            for (Future<Long> f : futures) {
                finalMinWm = Math.min(finalMinWm, f.get());
            }

            long runEnd = System.nanoTime();
            executor.shutdown();

            double durationSeconds = (runEnd - runStart) / 1_000_000_000.0;
            double throughput = totalSignals / durationSeconds;

            System.out.printf("  Parallelism: %2d Threads | Duration: %6.3f sec | Throughput: %11.2f sig/s\n",
                numThreads, durationSeconds, throughput);
        }
        System.out.println("================================================================================");
    }
}
