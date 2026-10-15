package streamspan.common;

import java.io.ByteArrayOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;

/**
 * High-Performance Zero-Dependency Protobuf Wire-Format Serializer/Deserializer for SignalEvent.
 *
 * Why this exists:
 * In high-throughput streaming (millions of records/sec), standard JSON and Java native serialization
 * create severe CPU bottlenecks and excessive garbage collection overhead.
 * This class implements Google Protocol Buffers wire format encoding (proto/SignalEvent.proto) directly
 * without needing the heavy external protobuf compiler/runtime JAR.
 *
 * Wire specification:
 *  - Field 1: string event_id       (Wire Type 2, Tag = (1 << 3) | 2 = 0x0A)
 *  - Field 2: string signal_type    (Wire Type 2, Tag = (2 << 3) | 2 = 0x12)
 *  - Field 3: int64 event_time      (Wire Type 0, Tag = (3 << 3) | 0 = 0x18)
 *  - Field 4: int64 processing_time (Wire Type 0, Tag = (4 << 3) | 0 = 0x20)
 */
public class SignalEventProtoSerializer implements Serializable {
    private static final long serialVersionUID = 1L;

    // [UNUSED - COMMENTED OUT]: Serializer overload taking a SignalEvent object.
    // The active Kafka producer directly invokes serializeFields(...) below to avoid allocating intermediate POJOs.
    /*
    public static byte[] serialize(SignalEvent event) {
        return serializeFields(event.eventId, event.signalType, event.eventTime, event.processingTime);
    }
    */

    /**
     * Serializes individual event fields directly into Protobuf binary format.
     * Useful for Kafka producers that parse CSV strings directly without allocating
     * an intermediate SignalEvent POJO, saving millions of heap allocations.
     *
     * @param eventId        Unique trace/span ID
     * @param signalType     Signal classification ("0", "1", "START", "END")
     * @param eventTime      Logical event timestamp (ms)
     * @param processingTime Physical arrival timestamp (ms)
     * @return Compact Protobuf-encoded byte array.
     */
    public static byte[] serializeFields(String eventId, String signalType, long eventTime, long processingTime) {
        // Pre-allocate buffer with 128 bytes (sufficient for standard trace records)
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);

        // Field 1: event_id (Length-delimited string, Tag 0x0A)
        if (eventId != null && !eventId.isEmpty()) {
            byte[] bytes = eventId.getBytes(StandardCharsets.UTF_8);
            out.write(0x0A);
            writeVarint(out, bytes.length);
            out.write(bytes, 0, bytes.length);
        }

        // Field 2: signal_type (Length-delimited string, Tag 0x12)
        if (signalType != null && !signalType.isEmpty()) {
            byte[] bytes = signalType.getBytes(StandardCharsets.UTF_8);
            out.write(0x12);
            writeVarint(out, bytes.length);
            out.write(bytes, 0, bytes.length);
        }

        // Field 3: event_time (64-bit varint, Tag 0x18)
        out.write(0x18);
        writeVarint(out, eventTime);

        // Field 4: processing_time (64-bit varint, Tag 0x20)
        out.write(0x20);
        writeVarint(out, processingTime);

        return out.toByteArray();
    }

    /**
     * Decodes a Protobuf binary byte array into a newly allocated SignalEvent instance.
     *
     * @param data Binary byte array received from Kafka.
     * @return Fully populated SignalEvent instance.
     */
    public static SignalEvent deserialize(byte[] data) {
        return deserializeInto(data, new SignalEvent());
    }

    /**
     * In-place deserialization into a mutable target SignalEvent.
     *
     * In Apache Flink with Object Reuse enabled, this method avoids allocating
     * a new SignalEvent object for every incoming Kafka record. Instead, the same
     * memory buffer is mutated in place, drastically reducing GC pressure.
     *
     * @param data   Binary byte array from Kafka.
     * @param target Reusable SignalEvent POJO to populate.
     * @return The populated target instance.
     */
    public static SignalEvent deserializeInto(byte[] data, SignalEvent target) {
        if (target == null) target = new SignalEvent();
        target.eventId = null;
        target.signalType = null;
        target.eventTime = 0;
        target.processingTime = 0;
        if (data == null || data.length == 0) return target;

        int pos = 0;
        int len = data.length;

        // Iterate over Protobuf tags and wire types
        while (pos < len) {
            int tag = data[pos++] & 0xFF;
            int wireType = tag & 0x07;
            int fieldNum = tag >> 3;

            if (wireType == 2) {
                // Wire Type 2: Length-delimited string (event_id or signal_type)
                int strLen = readVarint(data, pos);
                pos += varintSize(strLen);
                String strVal = new String(data, pos, strLen, StandardCharsets.UTF_8);
                pos += strLen;

                if (fieldNum == 1) {
                    target.eventId = strVal;
                } else if (fieldNum == 2) {
                    target.signalType = strVal;
                }
            } else if (wireType == 0) {
                // Wire Type 0: Varint (event_time or processing_time)
                long val = readLongVarint(data, pos);
                pos += varintLongSize(data, pos);

                if (fieldNum == 3) {
                    target.eventTime = val;
                } else if (fieldNum == 4) {
                    target.processingTime = val;
                }
            } else {
                // Unknown wire type encountered; exit parsing
                break;
            }
        }
        return target;
    }

    /**
     * Encodes an arbitrary long integer using Google Protobuf's standard Base 128 Varint encoding.
     * Uses the 7 least significant bits for data and the 8th bit as a continuation indicator.
     *
     * @param out   Output stream to write varint bytes to.
     * @param value 64-bit integer to encode.
     */
    private static void writeVarint(ByteArrayOutputStream out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.write((int) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        out.write((int) (value & 0x7F));
    }

    /**
     * Reads a 32-bit varint from a byte array starting at a specific index.
     *
     * @param data Raw binary data buffer.
     * @param pos  Starting byte position.
     * @return Decoded 32-bit integer.
     */
    private static int readVarint(byte[] data, int pos) {
        int result = 0;
        int shift = 0;
        while (pos < data.length) {
            byte b = data[pos++];
            result |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) break;
            shift += 7;
        }
        return result;
    }

    /**
     * Reads a 64-bit varint from a byte array starting at a specific index.
     *
     * @param data Raw binary data buffer.
     * @param pos  Starting byte position.
     * @return Decoded 64-bit long integer.
     */
    private static long readLongVarint(byte[] data, int pos) {
        long result = 0;
        int shift = 0;
        while (pos < data.length) {
            byte b = data[pos++];
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) break;
            shift += 7;
        }
        return result;
    }

    /**
     * Calculates the number of bytes required to represent a given 32-bit integer as a varint.
     *
     * @param value Integer value.
     * @return Byte count (between 1 and 5 bytes).
     */
    private static int varintSize(int value) {
        int count = 0;
        do {
            count++;
            value >>>= 7;
        } while (value != 0);
        return count;
    }

    /**
     * Computes the byte length of a varint in a raw byte array by inspecting continuation bits.
     *
     * @param data     Byte buffer containing the varint.
     * @param startPos Starting index of the varint.
     * @return Total bytes consumed by this varint.
     */
    private static int varintLongSize(byte[] data, int startPos) {
        int pos = startPos;
        while (pos < data.length) {
            byte b = data[pos++];
            if ((b & 0x80) == 0) break;
        }
        return pos - startPos;
    }
}
