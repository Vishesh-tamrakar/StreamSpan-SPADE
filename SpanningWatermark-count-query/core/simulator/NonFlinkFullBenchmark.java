package core.simulator;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Comprehensive standalone benchmark runner.
 * 
 * Usage: NonFlinkFullBenchmark <numEvents> <numThreads> <strategy> [heapMB]
 * 
 * strategy: periodic | adwin | rmsd | proposed
 * heapMB:   optional, for reporting only (actual limit set via -Xmx)
 * 
 * Output line:  RESULT:strategy=X,threads=Y,events=Z,duration=D,throughput=T
 */
public class NonFlinkFullBenchmark {

    private static NonFlinkAbstractSpanningWatermarkGenerator createGenerator(String strategy) {
        switch (strategy) {
            case "periodic":
                return new NonFlinkPeriodicWatermarkGenerator(1000);
            case "adwin":
                return new NonFlinkAdwinWatermarkGenerator(1000, 1000);
            case "rmsd":
                return new NonFlinkProposedRmsdAdwin2WatermarkGenerator(0.05, 0.1, 30, 0.05, 0.05, 0.5);
            case "proposed":
            default:
                return new NonFlinkProposedRmsdAdwin2WatermarkGenerator(0.05, 0.1, 30, 0.05, 0.05, 0.5);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("Usage: NonFlinkFullBenchmark <numEvents> <numThreads> <strategy>");
            return;
        }

        int numEvents = Integer.parseInt(args[0]);
        int numThreads = Integer.parseInt(args[1]);
        String strategy = args[2];

        // Generate events once
        long startTime = System.currentTimeMillis();
        JavaSpanDataGen generator = new JavaSpanDataGen(
            numEvents, startTime, 1000, 2000, 2000, 100000, 42, "B");
        List<SimulatedSignal> signals = generator.generate();
        int totalSignals = signals.size();

        // Partition signals by event_id hash
        List<List<SimulatedSignal>> partitions = new ArrayList<>(numThreads);
        for (int i = 0; i < numThreads; i++) {
            partitions.add(new ArrayList<>());
        }
        for (SimulatedSignal sig : signals) {
            int partId = Math.abs(sig.event_id.hashCode()) % numThreads;
            partitions.get(partId).add(sig);
        }

        // Execute parallel watermark processing
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        List<Callable<long[]>> tasks = new ArrayList<>();

        long runStart = System.nanoTime();
        for (int i = 0; i < numThreads; i++) {
            final List<SimulatedSignal> partSignals = partitions.get(i);
            final String strat = strategy;
            tasks.add(() -> {
                NonFlinkAbstractSpanningWatermarkGenerator wmGen = createGenerator(strat);
                long processed = 0;
                for (SimulatedSignal sig : partSignals) {
                    wmGen.onEvent(sig);
                    processed++;
                }
                return new long[]{processed, wmGen.lastEmittedWm};
            });
        }

        List<Future<long[]>> futures = executor.invokeAll(tasks);
        long totalProcessed = 0;
        for (Future<long[]> f : futures) {
            totalProcessed += f.get()[0];
        }
        long runEnd = System.nanoTime();
        executor.shutdown();

        double durationSeconds = (runEnd - runStart) / 1_000_000_000.0;
        double throughput = totalSignals / durationSeconds;

        System.out.printf("RESULT:strategy=%s,threads=%d,events=%d,duration=%.4f,throughput=%.2f%n",
            strategy, numThreads, totalSignals, durationSeconds, throughput);
    }
}
