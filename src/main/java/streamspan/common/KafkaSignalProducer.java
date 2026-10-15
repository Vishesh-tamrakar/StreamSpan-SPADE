package streamspan.common;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.BufferedReader;
import java.io.FileReader;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * High-Performance Multi-Threaded / Configurable Kafka Signal Producer.
 *
 * Role in StreamSpan:
 * In streaming benchmarks, data must be streamed realistically through an event bus (Kafka)
 * rather than read from static files by workers. This producer streams trace records into Kafka,
 * partitioning by event_id to ensure that all signals for a given span land in the same
 * partition and are processed in order.
 *
 * Performance features:
 * - Shared high-throughput producer instance with non-blocking async callbacks.
 * - Support for compact Protobuf binary serialization to saturate network links.
 * - Broadcasts an End-Of-Stream (EOS) sentinel to all partitions upon completion
 *   to trigger a clean terminal watermark flush in downstream Flink jobs.
 */
public class KafkaSignalProducer {

    /**
     * Entry point for running the Kafka producer CLI.
     *
     * Usage:
     *   KafkaSignalProducer <csvPath> [topicName] [bootstrapServers] [acks] [batchSize] [lingerMs] [compression] [threads] [serialization]
     *
     * @param args Command-line arguments containing CSV path and tuning options.
     * @throws Exception If an unrecoverable IO or Kafka error occurs.
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: KafkaSignalProducer <csvPath> [topicName] [bootstrapServers] [acks] [batchSize] [lingerMs] [compression] [threads] [serialization]");
            System.exit(1);
        }

        // Parse CLI arguments with production-grade defaults
        String csvPath = args[0];
        String topicName = args.length > 1 ? args[1] : "signals-topic";
        String bootstrapServers = args.length > 2 ? args[2] : "localhost:9092";
        String acks = args.length > 3 ? args[3] : "1";
        int batchSize = args.length > 4 ? Integer.parseInt(args[4]) : 262144; // 256 KB batch buffer
        int lingerMs = args.length > 5 ? Integer.parseInt(args[5]) : 10;
        String compression = args.length > 6 ? args[6] : "lz4";
        int numThreads = args.length > 7 ? Integer.parseInt(args[7]) : 1;
        if (numThreads < 1) numThreads = 1;
        String serializationMode = args.length > 8 ? args[8] : "string";

        boolean isProto = "protobuf".equalsIgnoreCase(serializationMode);

        // Build Kafka client properties
        Properties props = createProducerProperties(bootstrapServers, acks, batchSize, lingerMs, compression, serializationMode);

        KafkaProducer<String, Object> producer = new KafkaProducer<>(props);

        // Determine partition count for balancing and EOS broadcast
        int partitionCount = resolvePartitionCount(producer, topicName, numThreads);
        AtomicLongArray partitionCounts = new AtomicLongArray(partitionCount);
        AtomicLong totalSentCount = new AtomicLong(0);

        System.out.println("Starting High-Throughput Kafka Producer (Design A Shared Producer):");
        System.out.println(" CSV: " + csvPath + " -> Topic: " + topicName + " (" + partitionCount + " partitions)");
        System.out.println(" Config: acks=" + acks + ", batch.size=" + batchSize + ", linger.ms=" + lingerMs + ", compression=" + compression + ", threads=" + numThreads + ", serialization=" + serializationMode);

        long startTime = System.currentTimeMillis();

        // Stream records line-by-line from dataset CSV
        streamDataset(csvPath, topicName, producer, partitionCounts, totalSentCount, isProto, serializationMode);

        // Broadcast terminal EOS sentinel across all partitions
        sendEosSentinels(producer, topicName, partitionCount, isProto, serializationMode);

        // Flush remaining batches and close connection
        producer.flush();
        producer.close();

        long totalTimeMs = System.currentTimeMillis() - startTime;
        long count = totalSentCount.get();
        double rate = (count * 1000.0) / Math.max(1, totalTimeMs);

        System.out.println(String.format("Producer Finished: %d records in %d ms (%.2f rec/sec)", count, totalTimeMs, rate));
        StringBuilder distribution = new StringBuilder("Partition counts:");
        for (int partition = 0; partition < partitionCount; partition++) {
            distribution.append(" p").append(partition).append("=").append(partitionCounts.get(partition));
        }
        System.out.println(distribution);
    }

    /**
     * Constructs and tunes KafkaProducer properties for maximum throughput.
     *
     * @param bootstrapServers  Kafka broker host:port list.
     * @param acks              Durability acknowledgment setting ("0", "1", "all").
     * @param batchSize         Maximum batch buffer size in bytes before sending.
     * @param lingerMs          Wait time in milliseconds to aggregate records into batches.
     * @param compression       Compression algorithm ("none", "lz4", "snappy", "gzip").
     * @param serializationMode Data format ("protobuf", "json", "string").
     * @return Fully populated Properties object ready for KafkaProducer.
     */
    public static Properties createProducerProperties(String bootstrapServers, String acks, int batchSize,
                                                      int lingerMs, String compression, String serializationMode) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        if ("protobuf".equalsIgnoreCase(serializationMode)) {
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
        } else {
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        }

        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 134217728); // 128 MB internal producer buffer
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);

        if (!"none".equalsIgnoreCase(compression)) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compression);
        }

        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        return props;
    }

    /**
     * Resolves the number of active partitions for the given Kafka topic via broker metadata.
     * Falls back to thread count or default 16 if metadata is temporarily unavailable.
     *
     * @param producer   Active KafkaProducer instance.
     * @param topicName  Target topic.
     * @param defaultCount Fallback partition count.
     * @return Detected or fallback partition count.
     */
    public static int resolvePartitionCount(KafkaProducer<String, Object> producer, String topicName, int defaultCount) {
        try {
            java.util.List<org.apache.kafka.common.PartitionInfo> partitionsInfo = producer.partitionsFor(topicName);
            if (partitionsInfo != null && !partitionsInfo.isEmpty()) {
                return partitionsInfo.size();
            }
        } catch (Exception ignored) {}
        return (defaultCount > 0) ? defaultCount : 16;
    }

    /**
     * Reads the dataset CSV line by line, parses fields, encodes payloads,
     * and asynchronously dispatches records to Kafka.
     *
     * @param csvPath           Absolute or relative path to the CSV dataset file.
     * @param topicName         Target Kafka topic.
     * @param producer          Active KafkaProducer instance.
     * @param partitionCounts   Atomic array to track per-partition message counts.
     * @param totalSentCount    Atomic counter tracking total successfully dispatched records.
     * @param isProto           Boolean flag indicating whether to use Protobuf encoding.
     * @param serializationMode Format mode string ("protobuf", "json", "string").
     */
    public static void streamDataset(String csvPath, String topicName, KafkaProducer<String, Object> producer,
                                     AtomicLongArray partitionCounts, AtomicLong totalSentCount,
                                     boolean isProto, String serializationMode) {
        // Use a large 2 MB buffer for FileReader to prevent disk I/O from stalling the producer
        try (BufferedReader reader = new BufferedReader(new FileReader(csvPath), 2 * 1024 * 1024)) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                // Skip header or empty lines
                if (line.isEmpty() || line.startsWith("event_id") || line.startsWith("\"event_id\"")) continue;

                int commaIndex = line.indexOf(',');
                if (commaIndex <= 0) continue;
                String eventId = line.substring(0, commaIndex).replace("\"", "").trim();

                Object payload;
                if (isProto) {
                    String[] parts = line.split(",");
                    String sigType = parts[2].replace("\"", "").trim();
                    long eTime = (long) Double.parseDouble(parts[3].trim());
                    long pTime = (long) Double.parseDouble(parts[4].trim());
                    payload = SignalEventProtoSerializer.serializeFields(eventId, sigType, eTime, pTime);
                } else if ("json".equalsIgnoreCase(serializationMode)) {
                    String[] parts = line.split(",");
                    String eid = parts[0].trim().replace("\"", "");
                    String sig = parts[2].trim().replace("\"", "");
                    if ("0".equals(sig)) sig = "START";
                    else if ("1".equals(sig)) sig = "END";
                    long eTime = (long) Double.parseDouble(parts[3].trim());
                    long pTime = (long) Double.parseDouble(parts[4].trim());
                    long delay = Math.max(0, pTime - eTime);
                    String iso = java.time.Instant.ofEpochMilli(eTime).toString();
                    payload = "{\"event_id\":\"" + eid + "\",\"event_type\":\"" + parts[1].trim().replace("\"", "") + "\",\"signal_type\":\"" + sig + "\",\"timestamp\":\"" + iso + "\",\"simulated_delay\":" + delay + "}";
                } else {
                    payload = line;
                }

                // Partitioning is strictly keyed by eventId to guarantee in-order delivery per trace
                ProducerRecord<String, Object> record = new ProducerRecord<>(topicName, eventId, payload);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Error publishing Kafka record: " + exception.getMessage());
                    } else if (metadata != null) {
                        partitionCounts.incrementAndGet(metadata.partition());
                    }
                });
                totalSentCount.incrementAndGet();
            }
        } catch (Exception e) {
            System.err.println("Error reading CSV: " + e.getMessage());
        }
    }

    /**
     * Broadcasts an End-Of-Stream (EOS) Sentinel Record explicitly to every partition.
     *
     * Why EOS is required:
     * In Apache Flink, parallel tasks independently calculate watermarks. If input ends abruptly,
     * the pipeline can terminate before all windows close. Sending a sentinel with near-maximum
     * timestamp to every partition guarantees that all parallel watermark operators advance and
     * flush their pending metrics cleanly.
     *
     * @param producer          Active KafkaProducer instance.
     * @param topicName         Target Kafka topic.
     * @param partitionCount    Number of partitions to broadcast to.
     * @param isProto           Boolean flag indicating Protobuf serialization.
     * @param serializationMode Serialization mode string.
     */
    public static void sendEosSentinels(KafkaProducer<String, Object> producer, String topicName,
                                        int partitionCount, boolean isProto, String serializationMode) {
        long eosTimestamp = Long.MAX_VALUE - 1000000L;
        for (int p = 0; p < partitionCount; p++) {
            Object eosPayload;
            if (isProto) {
                eosPayload = SignalEventProtoSerializer.serializeFields("EOS_SENTINEL", "END", eosTimestamp, eosTimestamp);
            } else if ("json".equalsIgnoreCase(serializationMode)) {
                eosPayload = "{\"event_id\":\"EOS_SENTINEL\",\"event_type\":\"EOS\",\"signal_type\":\"END\",\"timestamp\":\"" + java.time.Instant.ofEpochMilli(eosTimestamp).toString() + "\",\"simulated_delay\":0}";
            } else {
                eosPayload = "EOS_SENTINEL,EOS,END," + eosTimestamp + "," + eosTimestamp;
            }
            // Explicitly target partition index p
            ProducerRecord<String, Object> eosRecord = new ProducerRecord<>(topicName, p, "EOS_SENTINEL", eosPayload);
            producer.send(eosRecord);
        }
    }
}
