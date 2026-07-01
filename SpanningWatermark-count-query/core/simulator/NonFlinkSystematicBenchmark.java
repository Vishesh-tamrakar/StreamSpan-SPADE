package core.simulator;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class NonFlinkSystematicBenchmark {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: NonFlinkSystematicBenchmark <numEvents> <numThreads>");
            return;
        }

        int numEvents = Integer.parseInt(args[0]);
        int numThreads = Integer.parseInt(args[1]);

        long startTime = System.currentTimeMillis();
        long minSpanMs = 1000;
        long maxSpanMs = 2000;
        long maxDelayMs = 2000;
        double eventsPerSec = 100000; // Generate high ingestion rate
        long seed = 42;
        String scenario = "B";

        JavaSpanDataGen generator = new JavaSpanDataGen(numEvents, startTime, minSpanMs, maxSpanMs, maxDelayMs, eventsPerSec, seed, scenario);
        List<SimulatedSignal> signals = generator.generate();
        int totalSignals = signals.size();

        // Partition signals
        List<List<SimulatedSignal>> partitions = new ArrayList<>(numThreads);
        for (int i = 0; i < numThreads; i++) {
            partitions.add(new ArrayList<>());
        }
        for (SimulatedSignal sig : signals) {
            int partId = Math.abs(sig.event_id.hashCode()) % numThreads;
            partitions.get(partId).add(sig);
        }

        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        List<Callable<Long>> tasks = new ArrayList<>();

        long runStart = System.nanoTime();
        for (int i = 0; i < numThreads; i++) {
            final List<SimulatedSignal> partSignals = partitions.get(i);
            tasks.add(() -> {
                NonFlinkAbstractSpanningWatermarkGenerator watermarkGen = 
                    new NonFlinkProposedRmsdAdwin2WatermarkGenerator(0.05, 0.1, 30, 0.05, 0.05, 0.5);
                for (SimulatedSignal sig : partSignals) {
                    watermarkGen.onEvent(sig);
                }
                return watermarkGen.lastEmittedWm;
            });
        }

        List<Future<Long>> futures = executor.invokeAll(tasks);
        for (Future<Long> f : futures) {
            f.get();
        }
        long runEnd = System.nanoTime();
        executor.shutdown();

        double durationSeconds = (runEnd - runStart) / 1_000_000_000.0;
        double throughput = totalSignals / durationSeconds;

        System.out.printf("RESULT:threads=%d,duration=%.3f,throughput=%.2f\n", 
            numThreads, durationSeconds, throughput);
    }
}
