package core.simulator;

import core.event.CompletedEvent;
import core.event.IncompleteEvent;
import core.event.SignalEvent;
import core.watermark.strategy.AdwinWatermarkGenerator;
import core.watermark.strategy.ProposedRmsdAdwin2WatermarkGenerator;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class StressBenchmark {
    public static void main(String[] args) throws InterruptedException {
        int numEvents = args.length > 0 ? Integer.parseInt(args[0]) : 1000000;
        int numCores = args.length > 1 ? Integer.parseInt(args[1]) : 1;
        double eventsPerSec = args.length > 2 ? Double.parseDouble(args[2]) : 50000;
        String scenario = args.length > 3 ? args[3] : "F";
        long windowSize = args.length > 4 ? Long.parseLong(args[4]) : 1000;

        Properties props = new Properties();
        props.setProperty("sim.min_span", "1000");
        props.setProperty("sim.max_span", "2000");
        props.setProperty("sim.max_delay", "2000");
        props.setProperty("sim.events_per_sec", String.valueOf(eventsPerSec));
        props.setProperty("sim.window_size", String.valueOf(windowSize));
        props.setProperty("random.seed", "42");
        props.setProperty("warmup.limit", "30");
        props.setProperty("adwin.delta", "0.05");
        props.setProperty("adwin.deltaDelta", "0.1");
        props.setProperty("threshold.l_s", "0.05");
        props.setProperty("threshold.l_c", "0.05");
        props.setProperty("threshold.tau", "0.5");
        props.setProperty("watermark.max.out.of.orderness.ms", "1000");

        JavaSpanDataGen generator = SimulationFactory.createDataGen(props, numEvents, scenario);
        List<SimulatedSignal> signals = generator.generate();

        // 1. Standalone Naive (Sequential)
        props.setProperty("watermark.strategy", "adwin");
        runBenchmark("NAIVE_STD", SimulationFactory.createGenerator(props), signals, 1);

        // 2. Standalone Proposed (Sequential Blueprint)
        props.setProperty("watermark.strategy", "proposed");
        runBenchmark("PROPOSED_STD", SimulationFactory.createGenerator(props), signals, 1);

        // 3. Flink Naive (Parallel Framework)
        props.setProperty("watermark.strategy", "adwin");
        runParallelFlinkBenchmark("NAIVE_FLINK", props, signals, numCores);

        // 4. Proposed Manual Parallel (Manually Optimized Pure Java)
        runManualParallelBenchmark("PROPOSED_JAVA_PARALLEL", props, signals, numCores);

        // 5. Flink Proposed (Parallel Framework)
        props.setProperty("watermark.strategy", "proposed");
        runParallelFlinkBenchmark("PROPOSED_FLINK", props, signals, numCores);
    }

    private static void runBenchmark(String label, NonFlinkAbstractSpanningWatermarkGenerator gen, List<SimulatedSignal> signals, int cores) {
        long start = System.nanoTime();
        for (SimulatedSignal sig : signals) {
            gen.onEvent(sig);
        }
        double duration = (System.nanoTime() - start) / 1_000_000_000.0;
        printMetrics(label, signals.size(), duration, gen.droppedSignals, gen.totalWindowDelay, gen.closedWindows, cores);
    }

    private static void runParallelFlinkBenchmark(String label, Properties props, List<SimulatedSignal> signals, int cores) throws InterruptedException {
        List<List<SimulatedSignal>> partitions = partitionSignals(signals, cores);
        ExecutorService executor = Executors.newFixedThreadPool(cores);
        final long[] metrics = {0, 0, 0}; // dropped, delay, windows

        WatermarkOutput dummyOutput = new WatermarkOutput() {
            @Override public void emitWatermark(Watermark watermark) {}
            @Override public void markIdle() {}
            @Override public void markActive() {}
        };

        long start = System.nanoTime();
        for (int i = 0; i < cores; i++) {
            final int idx = i;
            executor.submit(() -> {
                core.watermark.AbstractSpanningWatermarkGenerator gen = (core.watermark.AbstractSpanningWatermarkGenerator) core.watermark.WatermarkGeneratorFactory.create(props);
                gen.setEnableMetrics(false);
                for (SimulatedSignal sig : partitions.get(idx)) {
                    gen.onEvent(sig, sig.epochMillis, dummyOutput);
                }
                synchronized (metrics) {
                    metrics[0] += gen.getDroppedCount();
                    metrics[1] += gen.getTotalWindowDelay();
                    metrics[2] += gen.closedWindows;
                }
            });
        }
        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.HOURS);
        double duration = (System.nanoTime() - start) / 1_000_000_000.0;
        printMetrics(label, signals.size(), duration, metrics[0], metrics[1], metrics[2], cores);
    }

    private static void runManualParallelBenchmark(String label, Properties props, List<SimulatedSignal> signals, int cores) throws InterruptedException {
        List<List<SimulatedSignal>> partitions = partitionSignals(signals, cores);
        ExecutorService executor = Executors.newFixedThreadPool(cores);
        final long[] metrics = {0, 0, 0}; // dropped, delay, windows

        long start = System.nanoTime();
        for (int i = 0; i < cores; i++) {
            final int idx = i;
            executor.submit(() -> {
                props.setProperty("watermark.strategy", "proposed");
                NonFlinkAbstractSpanningWatermarkGenerator gen = SimulationFactory.createGenerator(props);
                for (SimulatedSignal sig : partitions.get(idx)) {
                    gen.onEvent(sig);
                }
                synchronized (metrics) {
                    metrics[0] += gen.droppedSignals;
                    metrics[1] += gen.totalWindowDelay;
                    metrics[2] += gen.closedWindows;
                }
            });
        }
        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.HOURS);
        double duration = (System.nanoTime() - start) / 1_000_000_000.0;
        printMetrics(label, signals.size(), duration, metrics[0], metrics[1], metrics[2], cores);
    }

    private static List<List<SimulatedSignal>> partitionSignals(List<SimulatedSignal> signals, int cores) {
        List<List<SimulatedSignal>> partitions = new ArrayList<>();
        for (int i = 0; i < cores; i++) partitions.add(new ArrayList<>());
        for (SimulatedSignal sig : signals) {
            int coreIdx = Math.abs(sig.event_id.hashCode()) % cores;
            partitions.get(coreIdx).add(sig);
        }
        return partitions;
    }

    private static void printMetrics(String label, int totalSigs, double duration, long dropped, long delay, long closedWindows, int cores) {
        double tp = totalSigs / duration;
        double dropPct = (double) dropped / totalSigs * 100.0;
        double avgDelay = (double) delay / Math.max(closedWindows, 1);
        System.out.printf("METRICS|%s|CORES:%d|TP:%.2f|DROP:%.4f|DELAY:%.2f\n", label, cores, tp, dropPct, avgDelay);
    }
}
