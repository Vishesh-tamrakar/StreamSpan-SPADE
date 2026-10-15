package streamspan;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.WatermarkStrategyFactory;

import java.io.BufferedReader;
import java.io.FileReader;

/**
 * Unified Main Entry Point for the StreamSpan Kafka-Flink Streaming Pipeline.
 *
 * Core Responsibilities:
 * 1. Configuration & Pre-scan:
 *    - Parses CLI flags and properties files via StreamSpanConfig.
 *    - Pre-scans the input dataset for reference origins (ET0, PT0) to enable precision AWML calculations.
 *    - Pre-scans for globalMaxDelay if GLOBAL_MAX_DELAY strategy is selected.
 * 2. Kafka Source Ingestion:
 *    - Bounded KafkaSource reading from offsets earliest to latest.
 *    - Supports high-throughput zero-dependency Protobuf deserialization as well as fallback CSV text parsing.
 * 3. Watermark Strategy Binding:
 *    - Dynamically binds the chosen strategy (Baseline, ADWIN Adaptive, or SPADE) using WatermarkStrategyFactory.
 * 4. Dual Evaluation Paths:
 *    - Watermark-Only Path (--evaluator watermark_only): Research-grade direct lateness observer
 *      without downstream window state tables, ideal for massive scale (300M records).
 *    - Windowing Path (--evaluator window): Traditional tumbling event-time windows with late-data side-outputs.
 * 5. Metric Aggregation & Reporting:
 *    - Collects Flink accumulators and logs parseable FINAL_METRICS lines.
 */
public class StreamSpanFlinkJob {

    /**
     * Application entry point executing the streaming Flink job.
     *
     * @param args Command-line arguments controlling pipeline, mode, dataset, parallelism, etc.
     * @throws Exception If an unhandled execution, configuration, or runtime exception occurs.
     */
    public static void main(String[] args) throws Exception {
        // Step 1: Parse configuration hierarchy (CLI overrides properties file)
        StreamSpanConfig config = StreamSpanConfig.fromArgsAndProps(args, null);
        System.out.println("[RESOLVED_CONFIG] pipeline=" + config.pipeline
                + ":dataset=" + config.dataset
                + ":parallelism=" + config.parallelism
                + ":spadeDelta=" + config.rmsdAdwinDelta
                + ":spadeDeltaDelta=" + config.rmsdAdwinDeltaDelta
                + ":spadeLs=" + config.rmsdThresholdLs
                + ":spadeLc=" + config.rmsdThresholdLc
                + ":spadeTauB=" + config.rmsdThresholdTauB
                + ":rmsdDelta=" + config.rmsdAdwinDelta
                + ":rmsdDeltaDelta=" + config.rmsdAdwinDeltaDelta
                + ":rmsdLs=" + config.rmsdThresholdLs
                + ":rmsdLc=" + config.rmsdThresholdLc
                + ":rmsdTauB=" + config.rmsdThresholdTauB
                + ":rmsdTauSource=" + config.rmsdTauParameterization
                + ":rmsdLegacyTauR=" + config.rmsdThresholdTau
                + ":rmsdWarmupObservations=" + config.rmsdWarmupObservations
                + ":rmsdSpanPercentile=" + config.rmsdSpanPercentile
                + ":adwinDelta=" + config.adwinDelta
                + ":adwinDeltaDelta=" + config.adwinDeltaDelta
                + ":adwinLateThreshold=" + config.adwinLateThreshold);

        // Step 2: Pre-scan dataset for dataset-global ET0 and PT0 reference origins
        if (config.datasetPath != null && !config.datasetPath.isEmpty()) {
            StreamSpanConfig.resolveDatasetOrigins(config.datasetPath, config);
        }

        // Step 3: Pre-scan dataset for peak delay only if GLOBAL_MAX_DELAY mode is active
        if (("GLOBAL_MAX_DELAY".equalsIgnoreCase(config.mode) || "MAX".equalsIgnoreCase(config.mode))
                && config.datasetPath != null && !config.datasetPath.isEmpty()) {
            config.globalMaxDelay = calculateGlobalMaxDelay(config.datasetPath, config);
        }

        // Step 4: Configure Flink runtime environment and timeouts
        org.apache.flink.configuration.Configuration flinkConfig = new org.apache.flink.configuration.Configuration();
        flinkConfig.setString("heartbeat.timeout", "120000");
        flinkConfig.setString("akka.ask.timeout", "120s");
        flinkConfig.setString("web.timeout", "120000");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(config.parallelism);
        env.getConfig().setAutoWatermarkInterval(50); // 50ms periodic watermark interval
        if (config.enableObjectReuse) {
            env.getConfig().enableObjectReuse(); // Eliminate per-record object allocations
        }

        // Step 5: Construct KafkaSource with bounded bounds (earliest to latest offset)
        DataStream<SignalEvent> events;

        if ("protobuf".equalsIgnoreCase(config.serialization)) {
            // High-throughput binary Protobuf source
            KafkaSource<byte[]> kafkaSource = KafkaSource.<byte[]>builder()
                    .setBootstrapServers(config.bootstrapServers)
                    .setTopics(config.topic)
                    .setGroupId(config.consumerGroup)
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setBounded(OffsetsInitializer.latest())
                    .setValueOnlyDeserializer(new org.apache.flink.api.common.serialization.AbstractDeserializationSchema<byte[]>() {
                        @Override
                        public byte[] deserialize(byte[] message) {
                            return message;
                        }
                    })
                    .build();

            DataStream<byte[]> rawBytes = env.fromSource(
                    kafkaSource,
                    WatermarkStrategy.noWatermarks(),
                    "kafka-protobuf-source"
            );

            events = rawBytes.map(new MapFunction<byte[], SignalEvent>() {
                @Override
                public SignalEvent map(byte[] bytes) {
                    return streamspan.common.SignalEventProtoSerializer.deserialize(bytes);
                }
            });
        } else {
            // Text-based fallback CSV source
            KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                    .setBootstrapServers(config.bootstrapServers)
                    .setTopics(config.topic)
                    .setGroupId(config.consumerGroup)
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setBounded(OffsetsInitializer.latest())
                    .setValueOnlyDeserializer(new SimpleStringSchema())
                    .build();

            DataStream<String> rawLines = env.fromSource(
                    kafkaSource,
                    WatermarkStrategy.noWatermarks(),
                    "kafka-source"
            );

            events = rawLines
                    .filter(line -> line != null && !line.trim().isEmpty() && !line.startsWith("event_id"))
                    .map(new MapFunction<String, SignalEvent>() {
                        @Override
                        public SignalEvent map(String line) {
                            String[] parts = line.split(",");
                            SignalEvent e = new SignalEvent();
                            e.eventId = parts[0].trim();
                            e.signalType = parts[2].trim();
                            e.eventTime = (long) Double.parseDouble(parts[3].trim());
                            e.processingTime = (long) Double.parseDouble(parts[4].trim());
                            return e;
                        }
                    });
        }

        // Step 6: Attach dynamically selected WatermarkStrategy
        WatermarkStrategy<SignalEvent> watermarkStrategy = WatermarkStrategyFactory.createStrategy(config);
        DataStream<SignalEvent> eventsWithWatermarks = events.assignTimestampsAndWatermarks(watermarkStrategy);

        // Step 7: Route execution through the requested evaluator
        if (config.isWatermarkOnly()) {
            // Research-Grade Watermark-Only Path:
            // Observes watermarks directly with zero downstream state or windowing tables
            eventsWithWatermarks
                    .transform(
                            "WatermarkDirectEvaluator",
                            org.apache.flink.api.common.typeinfo.TypeInformation.of(SignalEvent.class),
                            new streamspan.watermark.WatermarkDirectEvaluatorOperator(config.retentionTrace, config.retentionTraceDir, config.dataset, config.pipeline)
                    )
                    .addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction<SignalEvent>() {});
        } else {
            // Traditional Windowing Benchmark Path:
            // Keys by eventId and aggregates into tumbling event-time windows
            OutputTag<SignalEvent> lateTag = new OutputTag<SignalEvent>("late-data") {};
            final long windowSize = config.windowSizeMs;

            SingleOutputStreamOperator<Tuple2<Long, Integer>> windowCounts = eventsWithWatermarks
                    .keyBy(e -> e.eventId)
                    .window(TumblingEventTimeWindows.of(Time.milliseconds(windowSize)))
                    .sideOutputLateData(lateTag)
                    .aggregate(
                            new org.apache.flink.api.common.functions.AggregateFunction<SignalEvent, Tuple3<Integer, Long, Long>, Tuple3<Integer, Long, Long>>() {
                                @Override
                                public Tuple3<Integer, Long, Long> createAccumulator() {
                                    return new Tuple3<>(0, Long.MIN_VALUE, Long.MIN_VALUE);
                                }

                                @Override
                                public Tuple3<Integer, Long, Long> add(SignalEvent value, Tuple3<Integer, Long, Long> accumulator) {
                                    accumulator.f0 += 1;
                                    if (value.eventTime > accumulator.f1) {
                                        accumulator.f1 = value.eventTime;
                                    }
                                    if (value.processingTime > accumulator.f2) {
                                        accumulator.f2 = value.processingTime;
                                    }
                                    return accumulator;
                                }

                                @Override
                                public Tuple3<Integer, Long, Long> getResult(Tuple3<Integer, Long, Long> accumulator) {
                                    return accumulator;
                                }

                                @Override
                                public Tuple3<Integer, Long, Long> merge(Tuple3<Integer, Long, Long> a, Tuple3<Integer, Long, Long> b) {
                                    return new Tuple3<>(a.f0 + b.f0, Math.max(a.f1, b.f1), Math.max(a.f2, b.f2));
                                }
                            },
                            new ProcessWindowFunction<Tuple3<Integer, Long, Long>, Tuple2<Long, Integer>, String, TimeWindow>() {
                                private org.apache.flink.api.common.accumulators.LongCounter closedWindowsCounter;
                                private org.apache.flink.api.common.accumulators.LongCounter totalDelayCounter;

                                @Override
                                public void open(org.apache.flink.configuration.Configuration parameters) {
                                    closedWindowsCounter = getRuntimeContext().getLongCounter("closed_windows");
                                    totalDelayCounter = getRuntimeContext().getLongCounter("total_delay");
                                }

                                @Override
                                public void process(String key, Context context, Iterable<Tuple3<Integer, Long, Long>> elements, Collector<Tuple2<Long, Integer>> out) {
                                    Tuple3<Integer, Long, Long> aggregated = elements.iterator().next();
                                    int count = aggregated.f0;
                                    long windowEnd = context.window().getEnd();
                                    if (closedWindowsCounter != null) closedWindowsCounter.add(1);
                                    out.collect(new Tuple2<>(windowEnd, count));
                                }
                            }
                    );

            windowCounts.addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction<Tuple2<Long, Integer>>() {});

            // Late data side-output stream counting late signals
            DataStream<SignalEvent> lateData = windowCounts.getSideOutput(lateTag);
            lateData.map(new org.apache.flink.api.common.functions.RichMapFunction<SignalEvent, String>() {
                private org.apache.flink.api.common.accumulators.LongCounter lateCounter;
                @Override
                public void open(org.apache.flink.configuration.Configuration parameters) {
                    lateCounter = getRuntimeContext().getLongCounter("late_signals");
                }
                @Override
                public String map(SignalEvent value) {
                    if (lateCounter != null) lateCounter.add(1);
                    return "";
                }
            }).addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction<String>() {});
        }

        // Step 8: Execute job and print final metrics
        long startTime = System.currentTimeMillis();
        org.apache.flink.api.common.JobExecutionResult jobResult = env.execute("StreamSpan Unified Flink Job - " + config.pipeline + " (" + config.mode + ")");
        long durationMs = System.currentTimeMillis() - startTime;

        Long closedWins = jobResult.getAccumulatorResult("closed_windows");
        Long lateSigs = jobResult.getAccumulatorResult("late_signals");

        long finalClosedWins = (closedWins != null) ? closedWins : 0L;
        long finalLateSigs = (lateSigs != null) ? lateSigs : 0L;

        System.out.println("FINAL_METRICS:closedWindows=" + finalClosedWins + ":lateSignals=" + finalLateSigs);
        System.out.println("Job Execution Complete. Total Duration: " + durationMs + " ms");
    }

    /**
     * Pre-scans the input CSV dataset to compute the global maximum arrival delay.
     *
     * Used exclusively by GLOBAL_MAX_DELAY mode:
     * Discovers the peak delay across all records before the Flink job starts,
     * allowing the watermark generator to subtract this static maximum from the arrival frontier.
     *
     * @param csvPath Path to the CSV dataset.
     * @param config  Target configuration to store globalMaxEventTime.
     * @return Global peak delay observed in milliseconds.
     */
    private static long calculateGlobalMaxDelay(String csvPath, StreamSpanConfig config) {
        long maxDelay = 0;
        long maxEventTimeSeen = 0;
        try (BufferedReader reader = new BufferedReader(new FileReader(csvPath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty() || line.startsWith("event_id") || line.startsWith("\"event_id\"")) continue;
                String[] parts = line.split(",");
                if (parts.length >= 5) {
                    long eventTime = (long) Double.parseDouble(parts[3].trim());
                    long procTime  = (long) Double.parseDouble(parts[4].trim());
                    long delay = Math.max(0, procTime - eventTime);
                    if (delay > maxDelay) maxDelay = delay;
                    if (eventTime > maxEventTimeSeen) maxEventTimeSeen = eventTime;
                }
            }
        } catch (Exception ignored) {}
        config.globalMaxEventTime = maxEventTimeSeen;
        System.out.println("[PRESCAN] Peak delay: " + maxDelay + " ms, Max event time: " + maxEventTimeSeen);
        return maxDelay;
    }
}
