package core.pipeline.operator;

import core.event.SignalEvent;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

public class WindowAggregator {

    public static DataStream<String> aggregate(DataStream<SignalEvent> inputStream, Properties properties) {
        
        // 1. Map SignalEvent to Tuple2<event_id, +1/-1> directly with zero JSON parsing overhead
        var mapped = inputStream.map(new MapFunction<SignalEvent, Tuple2<String, Integer>>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Tuple2<String, Integer> map(SignalEvent signal) throws Exception {
                return Tuple2.of(signal.event_id, signal.isEnd() ? 1 : -1);
            }
        });

        // 2. KeyBy event_id to ensure per-event order
        var perEvent = mapped
                .keyBy(t -> t.f0)
                .map(t -> t.f1);

        // 3. Windowed aggregation
        int windowSizeMs = Integer.parseInt(properties.getProperty("window.size.ms", "10000"));

        return perEvent
                .keyBy(v -> 0)
                .window(TumblingEventTimeWindows.of(
                        Duration.ofMillis(windowSizeMs)
                ))
                .process(new ProcessWindowFunction<Integer, String, Integer, TimeWindow>() {
                    private static final long serialVersionUID = 1L;
                    private transient core.metrics.MetricsCollector metricsCollector;

                    private void initMetrics() {
                        if (metricsCollector == null) {
                            String strategy = properties.getProperty("watermark.strategy", "unknown");
                            String runId = properties.getProperty("run.id", "unknown");
                            String scenarioId = properties.getProperty("scenario.id", "unknown");
                            String seed = properties.getProperty("random.seed", "unknown");
                            String warmup = properties.getProperty("warmup.limit", "unknown");
                            String delta = properties.getProperty("adwin.delta", "unknown");
                            String ls = properties.getProperty("threshold.l_s", "unknown");
                            String lc = properties.getProperty("threshold.l_c", "unknown");
                            String tau = properties.getProperty("threshold.tau", "unknown");
                            String topic = properties.getProperty("topics.input", "unknown");

                            // Reproducibility Fix: Use configurable metrics path
                            String csvPath = properties.getProperty("metrics.path", "metrics_log.csv");

                            metricsCollector = new core.metrics.MetricsCollector(
                                    strategy + "-window",
                                    csvPath,
                                    runId, scenarioId, seed, warmup, delta, ls, lc, tau, topic
                            );
                        }
                    }

                    @Override
                    public void process(Integer key,
                                        Context context,
                                        Iterable<Integer> elements,
                                        Collector<String> out) {
                        initMetrics();
                        long windowEnd = context.window().getEnd();
                        long wm = context.currentWatermark();
                        
                        // Window Delay = Watermark that triggered it - Window End
                        metricsCollector.recordWindowDelay(wm - windowEnd);

                        int sum = 0;
                        for (Integer v : elements) sum += v;

                        String result = String.format(
                                "{\"window_start\":\"%s\",\"window_end\":\"%s\",\"count\":%d}",
                                Instant.ofEpochMilli(context.window().getStart()),
                                Instant.ofEpochMilli(windowEnd),
                                sum
                        );
                        out.collect(result);
                    }
                });
    }
}
