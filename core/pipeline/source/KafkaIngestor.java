package core.pipeline.source;

import core.event.SignalEvent;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Properties;

public class KafkaIngestor {

    public static class SignalEventDeserializer implements DeserializationSchema<SignalEvent> {
        private static final long serialVersionUID = 1L;
        private transient ObjectMapper mapper;

        @Override
        public SignalEvent deserialize(byte[] message) throws IOException {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper.readValue(message, SignalEvent.class);
        }

        @Override
        public boolean isEndOfStream(SignalEvent nextElement) {
            return false;
        }

        @Override
        public TypeInformation<SignalEvent> getProducedType() {
            return TypeInformation.of(SignalEvent.class);
        }
    }

    private static class SignalEventTimestampAssigner implements SerializableTimestampAssigner<SignalEvent> {
        private static final long serialVersionUID = 1L;

        @Override
        public long extractTimestamp(SignalEvent signal, long recordTimestamp) {
            return signal.getTimestampEpoch();
        }
    }

    public static DataStream<SignalEvent> ingest(
            StreamExecutionEnvironment env,
            Properties properties,
            WatermarkGeneratorSupplier<SignalEvent> generatorSupplier) {

        // Use the supplier to enable periodic watermark emission in Flink
        WatermarkStrategy<SignalEvent> wmStrategy = WatermarkStrategy
                .forGenerator(generatorSupplier)
                .withTimestampAssigner(new SignalEventTimestampAssigner());

        KafkaSource<SignalEvent> source = KafkaSource.<SignalEvent>builder()
                .setBootstrapServers(properties.getProperty("kafka.bootstrap.servers"))
                .setTopics(properties.getProperty("topics.input", "span-events"))
                .setGroupId(properties.getProperty("kafka.group.id", "span-group"))
                .setValueOnlyDeserializer(new SignalEventDeserializer())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .build();

        return env.fromSource(source, wmStrategy, "KafkaSource");
    }
}
