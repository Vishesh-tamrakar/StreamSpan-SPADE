package streamspan.common;

import java.io.Serializable;

/**
 * SignalEvent POJO representing a single trace span signal event (START or END)
 * parsed from input datasets or received over Kafka.
 *
 * In distributed tracing (like OpenTelemetry or Jaeger), operations are represented
 * as Spans having a discrete begin boundary (START) and completion boundary (END).
 *
 * This class is designed as a standard Apache Flink POJO to enable Flink's type
 * extractor to utilize high-speed PojoSerializer rather than generic Kryo.
 */
public class SignalEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Unique transaction / span identifier.
     * Pairs matching START and END signals of the same distributed operation.
     */
    public String eventId;

    /**
     * Type identifier of the signal:
     * - "0", "START", or "VIEW" indicates the beginning of a span.
     * - "1", "END", or "CLICK" indicates the termination/completion of a span.
     */
    public String signalType;

    /**
     * Timestamp (in milliseconds) representing the logical occurrence time
     * of the event at the source system (Event Time).
     */
    public long eventTime;

    /**
     * Timestamp (in milliseconds) representing physical ingestion / arrival time
     * at the stream processing broker or worker (Processing Time).
     */
    public long processingTime;

    /**
     * Default no-argument constructor.
     * Strictly required by Apache Flink POJO serialization rules so Flink can instantiate
     * objects via reflection without invoking full constructors.
     */
    public SignalEvent() {}

    /**
     * Fully parameterized constructor for explicit event construction during dataset parsing
     * and Kafka record deserialization.
     *
     * @param eventId        Unique trace/span ID
     * @param signalType     Signal classification ("0"/"1", "START"/"END", "VIEW"/"CLICK")
     * @param eventTime      Logical source timestamp in milliseconds
     * @param processingTime Physical arrival timestamp in milliseconds
     */
    public SignalEvent(String eventId, String signalType, long eventTime, long processingTime) {
        this.eventId = eventId;
        this.signalType = signalType;
        this.eventTime = eventTime;
        this.processingTime = processingTime;
    }

    /**
     * Evaluates whether this signal marks the beginning of an asynchronous operation (START).
     *
     * In the benchmark datasets, start signals can be encoded numerically ("0")
     * or by semantic name ("START", "VIEW").
     *
     * @return true if the event represents an opening span boundary; false otherwise.
     */
    public boolean isStart() {
        if (signalType == null) return false;
        String s = signalType.trim();
        return s.equals("0") || s.equalsIgnoreCase("START") || s.equalsIgnoreCase("VIEW");
    }

    /**
     * Evaluates whether this signal marks the completion of an asynchronous operation (END).
     *
     * Any signal that is not a START signal is treated as an END boundary ("1", "END", "CLICK").
     *
     * @return true if the event represents a closing span boundary; false otherwise.
     */
    public boolean isEnd() {
        return !isStart();
    }

    /**
     * Returns a human-readable string representation of the SignalEvent for debugging and logging.
     *
     * @return formatted string containing event ID, signal type, event time, and processing time.
     */
    @Override
    public String toString() {
        return "SignalEvent{" +
                "eventId='" + eventId + '\'' +
                ", signalType='" + signalType + '\'' +
                ", eventTime=" + eventTime +
                ", processingTime=" + processingTime +
                '}';
    }
}
