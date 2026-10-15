package streamspan.watermark;

import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import streamspan.common.SignalEvent;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;

/**
 * Direct Watermark Evaluator Operator for research-grade watermark quality evaluation.
 *
 * Why this operator exists:
 * Traditional Flink benchmarks evaluate watermark lateness by routing all events through
 * keyBy(eventId).window(TumblingEventTimeWindows.of(...)). While functional, windowing introduces
 * massive state overhead (StateTable, RocksDB/Heap timers, per-window accumulators) which distorts
 * memory usage and GC characteristics at scale (300M records).
 *
 * This operator replaces the synthetic window with an O(1) memory, zero-state stream observer:
 * - Listens directly to incoming Watermark markers forwarded by upstream WatermarkGenerator.
 * - Compares each incoming event's eventTime against the current active watermark.
 * - Counts late signals via the strict mathematical definition: event.eventTime < currentWatermark.
 * - Records late events into a distributed Flink accumulator ("late_signals") aggregated at job termination.
 * - Optionally writes an exact, observational-only per-subtask retention trace.
 */
public class WatermarkDirectEvaluatorOperator extends AbstractStreamOperator<SignalEvent>
        implements OneInputStreamOperator<SignalEvent, SignalEvent> {

    private static final long serialVersionUID = 1L;

    /**
     * Distributed Flink LongCounter accumulator that aggregates late signal counts
     * across all parallel subtasks into the client JobExecutionResult.
     */
    private transient LongCounter lateCounter;

    /**
     * The latest event-time watermark timestamp received by this subtask.
     * Initialized to Long.MIN_VALUE until the first valid watermark arrives.
     */
    private transient long currentWatermark = Long.MIN_VALUE;

    /** Diagnostic-only evaluator subtask id for downstream watermark trajectory logging. */
    private transient int evaluatorSubtask = -1;

    /** Diagnostic-only count of input records observed by this evaluator subtask. */
    private transient long evaluatorRecordCount = 0L;

    /** Diagnostic-only count of watermark callbacks received by this evaluator subtask. */
    private transient long watermarkCallbackCount = 0L;

    /** Diagnostic-only latest event-derived processing-time basis seen by this evaluator. */
    private transient long latestProcessingTime = Long.MIN_VALUE;

    /** Diagnostic-only local event-time origin seen by this evaluator. */
    private transient long evaluatorEt0 = Long.MIN_VALUE;

    /** Diagnostic-only local processing-time origin seen by this evaluator. */
    private transient long evaluatorPt0 = Long.MIN_VALUE;

    /** Optional retention trace configuration parameters. */
    private final boolean retentionTraceEnabled;
    private final String retentionTraceDir;
    private final String datasetId;
    private final String algorithmId;

    /** Per-subtask buffered writer for observational retention tracing. */
    private transient BufferedWriter traceWriter;

    public WatermarkDirectEvaluatorOperator() {
        this(false, null, "UNKNOWN", "UNKNOWN");
    }

    public WatermarkDirectEvaluatorOperator(boolean retentionTraceEnabled, String retentionTraceDir, String datasetId, String algorithmId) {
        this.retentionTraceEnabled = retentionTraceEnabled;
        this.retentionTraceDir = retentionTraceDir;
        this.datasetId = (datasetId != null) ? datasetId : "UNKNOWN";
        this.algorithmId = (algorithmId != null) ? algorithmId : "UNKNOWN";
    }

    /**
     * Operator lifecycle initialization method.
     * Called once per parallel subtask when the Flink execution graph starts.
     *
     * @throws Exception If runtime context or accumulator registration fails.
     */
    @Override
    public void open() throws Exception {
        super.open();
        // Register the "late_signals" accumulator with Flink's runtime context
        this.lateCounter = getRuntimeContext().getLongCounter("late_signals");
        this.currentWatermark = Long.MIN_VALUE;
        this.evaluatorSubtask = getRuntimeContext().getIndexOfThisSubtask();
        this.evaluatorRecordCount = 0L;
        this.watermarkCallbackCount = 0L;
        this.latestProcessingTime = Long.MIN_VALUE;
        this.evaluatorEt0 = Long.MIN_VALUE;
        this.evaluatorPt0 = Long.MIN_VALUE;

        if (this.retentionTraceEnabled && this.retentionTraceDir != null && !this.retentionTraceDir.isEmpty()) {
            File dir = new File(this.retentionTraceDir);
            if (!dir.exists()) {
                dir.mkdirs();
            }
            String fname = String.format("retention_trace_subtask_%02d.csv", this.evaluatorSubtask);
            File f = new File(dir, fname);
            this.traceWriter = new BufferedWriter(new FileWriter(f, false), 65536);
            this.traceWriter.write("dataset,algorithm,subtask,local_sequence,event_id,event_type,signal_type,event_time,processing_time,current_watermark,watermark_initialized,is_late,retained\n");
        }
    }

    /**
     * Processes every individual data element streaming through the pipeline.
     *
     * Evaluation Logic:
     * 1. Filters out EOS_SENTINEL markers (which carry near-maximum timestamps to flush pipelines).
     * 2. If a valid watermark has already been established (currentWatermark != Long.MIN_VALUE),
     *    and the event's eventTime is strictly less than currentWatermark, the event has arrived
     *    too late to be processed by a window matching its timestamp, so lateCounter is incremented.
     * 3. Forwards the element downstream unchanged (non-invasive observation).
     *
     * @param element StreamRecord wrapping the SignalEvent instance.
     * @throws Exception If downstream emission fails.
     */
    @Override
    public void processElement(StreamRecord<SignalEvent> element) throws Exception {
        SignalEvent event = element.getValue();

        // Exclude EOS sentinels from lateness evaluation
        if (event != null && !"EOS_SENTINEL".equals(event.eventId) && event.eventTime < Long.MAX_VALUE - 2_000_000L) {
            evaluatorRecordCount++;
            if (evaluatorEt0 == Long.MIN_VALUE) {
                evaluatorEt0 = event.eventTime;
                evaluatorPt0 = event.processingTime;
            }
            if (event.processingTime > latestProcessingTime) {
                latestProcessingTime = event.processingTime;
            }

            boolean watermarkInitialized = (currentWatermark != Long.MIN_VALUE);
            boolean isLate = watermarkInitialized && (event.eventTime < currentWatermark);

            if (isLate) {
                if (lateCounter != null) {
                    lateCounter.add(1);
                }
            }

            if (traceWriter != null) {
                boolean retained = !isLate;
                traceWriter.write(datasetId);
                traceWriter.write(',');
                traceWriter.write(algorithmId);
                traceWriter.write(',');
                traceWriter.write(Integer.toString(evaluatorSubtask));
                traceWriter.write(',');
                traceWriter.write(Long.toString(evaluatorRecordCount));
                traceWriter.write(',');
                traceWriter.write(event.eventId != null ? event.eventId : "");
                traceWriter.write(',');
                traceWriter.write(event.signalType != null ? event.signalType : "");
                traceWriter.write(',');
                traceWriter.write(event.isStart() ? "0" : "1");
                traceWriter.write(',');
                traceWriter.write(Long.toString(event.eventTime));
                traceWriter.write(',');
                traceWriter.write(Long.toString(event.processingTime));
                traceWriter.write(',');
                traceWriter.write(Long.toString(currentWatermark));
                traceWriter.write(',');
                traceWriter.write(Boolean.toString(watermarkInitialized));
                traceWriter.write(',');
                traceWriter.write(Boolean.toString(isLate));
                traceWriter.write(',');
                traceWriter.write(Boolean.toString(retained));
                traceWriter.write('\n');
            }
        }
        // Forward element downstream to sink
        output.collect(element);
    }

    /**
     * Processes watermark markers flowing down the stream from upstream generators.
     *
     * Monotonicity Enforcement:
     * Updates currentWatermark only when a strictly higher, non-sentinel timestamp arrives,
     * ensuring watermark progression remains strictly non-decreasing.
     *
     * @param mark Incoming Watermark marker.
     * @throws Exception If downstream watermark forwarding fails.
     */
    @Override
    public void processWatermark(Watermark mark) throws Exception {
        long markTs = mark.getTimestamp();
        long previousWatermark = currentWatermark;
        boolean advanced = (markTs != Long.MIN_VALUE && markTs > currentWatermark);
        watermarkCallbackCount++;

        // Diagnostic-only downstream watermark trajectory line. This intentionally uses
        // the evaluator's latest event-derived processing time instead of wall-clock time
        // so downstream latency analysis remains on the same processing-time basis as
        // generator AWML telemetry. It does not alter watermark/lateness decisions.
        long deltaWatermark = (previousWatermark == Long.MIN_VALUE || !advanced)
                ? 0L
                : (markTs - previousWatermark);
        System.out.println("[DOWNSTREAM_WATERMARK_CALLBACK]"
                + " evaluator_subtask=" + evaluatorSubtask
                + " callback_index=" + watermarkCallbackCount
                + " watermark=" + markTs
                + " previous_watermark=" + previousWatermark
                + " delta_watermark=" + deltaWatermark
                + " advanced=" + advanced
                + " evaluator_record_count=" + evaluatorRecordCount
                + " latest_processing_time=" + latestProcessingTime
                + " et0=" + evaluatorEt0
                + " pt0=" + evaluatorPt0);

        // Discard Long.MIN_VALUE or backward timestamps to enforce strict monotonicity
        if (markTs != Long.MIN_VALUE && markTs > currentWatermark) {
            currentWatermark = markTs;
        }
        // Forward watermark marker downstream
        output.emitWatermark(mark);
    }

    @Override
    public void close() throws Exception {
        if (traceWriter != null) {
            traceWriter.flush();
            traceWriter.close();
            traceWriter = null;
        }
        super.close();
    }
}
