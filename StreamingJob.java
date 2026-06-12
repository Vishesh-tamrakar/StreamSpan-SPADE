import core.watermark.strategy.*;
import core.watermark.WatermarkGeneratorFactory;
import core.pipeline.source.KafkaIngestor;
import core.pipeline.operator.WindowAggregator;
import core.pipeline.sink.KafkaSinkBuilder;
import core.event.SignalEvent;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;

public class StreamingJob {

    private final Properties properties;

    public StreamingJob(String configPath) throws IOException {
        this.properties = new Properties();
        try (FileInputStream fis = new FileInputStream(configPath)) {
            properties.load(fis);
        }
    }

    public void run() throws Exception {
        System.out.println("[JOB] Starting job with properties: " + properties);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        int parallelism = Integer.parseInt(properties.getProperty("flink.parallelism", "1"));
        env.setParallelism(parallelism);

        final Properties localProperties = this.properties;
        // 1. Ingest Data from Kafka with periodic watermark generation
        WatermarkGeneratorSupplier<SignalEvent> wmSupplier = context -> {
            try {
                return WatermarkGeneratorFactory.create(localProperties);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        DataStream<SignalEvent> inputStream = KafkaIngestor.ingest(env, localProperties, wmSupplier);

        // 2. Aggregate spanning events into windows
        DataStream<String> results = WindowAggregator.aggregate(inputStream, properties);

        // 3. Sink results back to Kafka
        results.sinkTo(KafkaSinkBuilder.build(properties));

        env.execute("Spanning Watermark Count-Query");
    }

    public static void main(String[] args) throws Exception {
        String configPath = (args.length > 0)
                ? args[0]
                : System.getProperty("user.dir") + File.separator + "config.properties";

        new StreamingJob(configPath).run();
    }
}
