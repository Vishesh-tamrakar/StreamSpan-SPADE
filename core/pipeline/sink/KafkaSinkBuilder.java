package core.pipeline.sink;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;

import java.util.Properties;

public class KafkaSinkBuilder {

    public static KafkaSink<String> build(Properties properties) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(properties.getProperty("kafka.bootstrap.servers"))
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(properties.getProperty("topics.output", "span-counts"))
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
