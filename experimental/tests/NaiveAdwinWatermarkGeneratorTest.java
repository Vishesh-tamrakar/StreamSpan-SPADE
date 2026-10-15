package streamspan;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.adwin.NaiveAdwinWatermarkGenerator;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

/**
 * Deterministic unit validation for NaiveAdwinWatermarkGenerator.
 * Validates:
 * 1. START-only sequence
 * 2. END-only sequence
 * 3. START followed by END
 * 4. END followed by START
 * 5. Mixed START/END sequence
 * 6. Late START handling (eventTimestamp < currentWatermark)
 * 7. Late END handling (eventTimestamp < currentWatermark)
 * 8. END arriving before matching START (immediate Emax update & candidate influence)
 * 9. START arriving after matching END (no duplicate/incorrect contribution)
 * 10. Late ratio counts signals, not completed spans:
 *     lateRatio = (lateStartSignals + lateEndSignals) / (totalStartSignals + totalEndSignals)
 */
public class NaiveAdwinWatermarkGeneratorTest {

    private static class TestOutput implements WatermarkOutput {
        final List<Long> emittedWatermarks = new ArrayList<>();
        long lastEmitted = Long.MIN_VALUE;

        @Override
        public void emitWatermark(Watermark watermark) {
            lastEmitted = watermark.getTimestamp();
            emittedWatermarks.add(watermark.getTimestamp());
        }

        @Override
        public void markIdle() {}

        @Override
        public void markActive() {}
    }

    private static Object getField(Object target, String name) {
        try {
            Field f = target.getClass().getDeclaredField(name);
            f.setAccessible(true);
            return f.get(target);
        } catch (Exception e) {
            throw new RuntimeException("Failed to get field: " + name, e);
        }
    }

    private static void setField(Object target, String name, Object value) {
        try {
            Field f = target.getClass().getDeclaredField(name);
            f.setAccessible(true);
            f.set(target, value);
        } catch (Exception e) {
            throw new RuntimeException("Failed to set field: " + name, e);
        }
    }

    private static StreamSpanConfig createBaseConfig() {
        StreamSpanConfig config = new StreamSpanConfig();
        config.windowSizeMs = 1000L;
        config.et0 = 0L;
        config.pt0 = 0L;
        config.adwinDelta = 1.0;
        config.adwinDeltaDelta = 0.5;
        config.adwinLateThreshold = 0.01;
        config.warmupCompletions = 0; // Post-warmup for immediate evaluation
        return config;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("============================================================");
        System.out.println("RUNNING NAIVE ADWIN VALIDATION TEST SUITE");
        System.out.println("============================================================\n");

        int passed = 0;
        int failed = 0;

        try { test1_StartOnlySequence(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 1: " + t); t.printStackTrace(); }
        try { test2_EndOnlySequence(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 2: " + t); t.printStackTrace(); }
        try { test3_StartFollowedByEnd(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 3: " + t); t.printStackTrace(); }
        try { test4_EndFollowedByStart(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 4: " + t); t.printStackTrace(); }
        try { test5_MixedSequence(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 5: " + t); t.printStackTrace(); }
        try { test6_LateStart(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 6: " + t); t.printStackTrace(); }
        try { test7_LateEnd(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 7: " + t); t.printStackTrace(); }
        try { test8_EndBeforeStartImmediateEmax(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 8: " + t); t.printStackTrace(); }
        try { test9_StartAfterEndNoDuplicate(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 9: " + t); t.printStackTrace(); }
        try { test10_SignalCountingNotSpans(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 10: " + t); t.printStackTrace(); }

        System.out.println("\n============================================================");
        System.out.println("NAIVE ADWIN TEST SUITE SUMMARY: " + passed + " PASSED, " + failed + " FAILED");
        System.out.println("============================================================\n");

        if (failed > 0) {
            System.exit(1);
        }
    }

    public static void test1_StartOnlySequence() {
        System.out.println("Test 1: START-only sequence");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("s1", "START", 1000L, 1050L), 1000L, output);
        gen.onEvent(new SignalEvent("s2", "START", 2000L, 2050L), 2000L, output);

        assertEquals("Total START signals", 2L, gen.getTotalStartSignals());
        assertEquals("Total END signals", 0L, gen.getTotalEndSignals());
        assertEquals("Total chunk signals", 2L, gen.getTotalChunkSignals());
        assertEquals("Smax", 2000L, gen.getSmax());
        assertEquals("Emax", Long.MIN_VALUE, gen.getEmax());
        System.out.println("  ✓ PASS");
    }

    public static void test2_EndOnlySequence() {
        System.out.println("Test 2: END-only sequence");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("e1", "END", 1500L, 1600L), 1500L, output);
        gen.onEvent(new SignalEvent("e2", "END", 2500L, 2600L), 2500L, output);

        assertEquals("Total START signals", 0L, gen.getTotalStartSignals());
        assertEquals("Total END signals", 2L, gen.getTotalEndSignals());
        assertEquals("Total chunk signals", 2L, gen.getTotalChunkSignals());
        assertEquals("Smax", Long.MIN_VALUE, gen.getSmax());
        assertEquals("Emax", 2500L, gen.getEmax());
        System.out.println("  ✓ PASS");
    }

    public static void test3_StartFollowedByEnd() {
        System.out.println("Test 3: START followed by END");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("spanA", "START", 1000L, 1050L), 1000L, output);
        gen.onEvent(new SignalEvent("spanA", "END", 2000L, 2100L), 2000L, output);

        assertEquals("Total START signals", 1L, gen.getTotalStartSignals());
        assertEquals("Total END signals", 1L, gen.getTotalEndSignals());
        assertEquals("Total chunk signals", 2L, gen.getTotalChunkSignals());
        assertEquals("Smax", 1000L, gen.getSmax());
        assertEquals("Emax", 2000L, gen.getEmax());
        System.out.println("  ✓ PASS");
    }

    public static void test4_EndFollowedByStart() {
        System.out.println("Test 4: END followed by START (out-of-order span)");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("spanB", "END", 2000L, 2100L), 2000L, output);
        assertEquals("Emax updated immediately on END", 2000L, gen.getEmax());
        assertEquals("Total chunk signals after END", 1L, gen.getTotalChunkSignals());

        gen.onEvent(new SignalEvent("spanB", "START", 1000L, 2200L), 1000L, output);
        assertEquals("Smax updated on START", 1000L, gen.getSmax());
        assertEquals("Emax remains 2000", 2000L, gen.getEmax());
        assertEquals("Total chunk signals after START", 2L, gen.getTotalChunkSignals());
        System.out.println("  ✓ PASS");
    }

    public static void test5_MixedSequence() {
        System.out.println("Test 5: Mixed START/END sequence");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("s1", "START", 100L, 110L), 100L, output);
        gen.onEvent(new SignalEvent("e2", "END", 300L, 350L), 300L, output);
        gen.onEvent(new SignalEvent("s3", "START", 200L, 210L), 200L, output);
        gen.onEvent(new SignalEvent("e1", "END", 250L, 260L), 250L, output);

        assertEquals("Total START signals", 2L, gen.getTotalStartSignals());
        assertEquals("Total END signals", 2L, gen.getTotalEndSignals());
        assertEquals("Total chunk signals", 4L, gen.getTotalChunkSignals());
        assertEquals("Smax", 200L, gen.getSmax());
        assertEquals("Emax", 300L, gen.getEmax());
        System.out.println("  ✓ PASS");
    }

    public static void test6_LateStart() {
        System.out.println("Test 6: Late START handling");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        // Set current watermark to 5000L
        setField(gen, "currentWatermark", 5000L);

        // Arrives at 4000L < 5000L -> late!
        gen.onEvent(new SignalEvent("s1", "START", 4000L, 6000L), 4000L, output);
        assertEquals("Late START signals", 1L, gen.getLateStartSignals());
        assertEquals("Late chunk signals", 1L, gen.getLateChunkSignals());

        // Arrives at 5000L == currentWatermark -> NOT late (strictly < rule)
        gen.onEvent(new SignalEvent("s2", "START", 5000L, 6100L), 5000L, output);
        assertEquals("Late START signals unchanged on boundary", 1L, gen.getLateStartSignals());
        assertEquals("Total START signals", 2L, gen.getTotalStartSignals());

        // Arrives at 6000L > currentWatermark -> NOT late
        gen.onEvent(new SignalEvent("s3", "START", 6000L, 6200L), 6000L, output);
        assertEquals("Late START signals unchanged", 1L, gen.getLateStartSignals());
        assertEquals("Total START signals", 3L, gen.getTotalStartSignals());
        System.out.println("  ✓ PASS");
    }

    public static void test7_LateEnd() {
        System.out.println("Test 7: Late END handling");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        setField(gen, "currentWatermark", 5000L);

        // Arrives at 4500L < 5000L -> late!
        gen.onEvent(new SignalEvent("e1", "END", 4500L, 6000L), 4500L, output);
        assertEquals("Late END signals", 1L, gen.getLateEndSignals());
        assertEquals("Late chunk signals", 1L, gen.getLateChunkSignals());

        // Arrives at 5000L == currentWatermark -> NOT late
        gen.onEvent(new SignalEvent("e2", "END", 5000L, 6100L), 5000L, output);
        assertEquals("Late END signals unchanged on boundary", 1L, gen.getLateEndSignals());
        assertEquals("Total END signals", 2L, gen.getTotalEndSignals());

        // Arrives at 7000L > currentWatermark -> NOT late
        gen.onEvent(new SignalEvent("e3", "END", 7000L, 7100L), 7000L, output);
        assertEquals("Late END signals unchanged", 1L, gen.getLateEndSignals());
        assertEquals("Total END signals", 3L, gen.getTotalEndSignals());
        System.out.println("  ✓ PASS");
    }

    public static void test8_EndBeforeStartImmediateEmax() throws Exception {
        System.out.println("Test 8: END before START immediately updates Emax and influences candidate");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        // Feed END signal first
        gen.onEvent(new SignalEvent("spanX", "END", 30000L, 1000L), 30000L, output);
        assertEquals("Emax immediately updated to 30000", 30000L, gen.getEmax());

        // Configure candidate test: Smax=40000, ms=2000, me=1000
        setField(gen, "Smax", 40000L);
        setField(gen, "m_s", 2000L);
        setField(gen, "m_e", 1000L);
        setField(gen, "adwinDriftDetectedInChunk", true);
        setField(gen, "adwinEmissionAllowed", true);

        Method tryEmit = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("tryEmitAdwinWatermark", WatermarkOutput.class);
        tryEmit.setAccessible(true);
        tryEmit.invoke(gen, output);

        // Expected candidate = min(40000 - 2000, 30000 - 1000) = min(38000, 29000) = 29000
        assertEquals("Watermark candidate directly reflects Emax - me", 29000L, output.lastEmitted);
        System.out.println("  ✓ PASS");
    }

    public static void test9_StartAfterEndNoDuplicate() {
        System.out.println("Test 9: START arriving after END maintains clean state");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        gen.onEvent(new SignalEvent("spanY", "END", 50000L, 1000L), 50000L, output);
        gen.onEvent(new SignalEvent("spanY", "START", 20000L, 1200L), 20000L, output);

        assertEquals("Total START signals", 1L, gen.getTotalStartSignals());
        assertEquals("Total END signals", 1L, gen.getTotalEndSignals());
        assertEquals("Total chunk signals", 2L, gen.getTotalChunkSignals());
        assertEquals("Smax", 20000L, gen.getSmax());
        assertEquals("Emax", 50000L, gen.getEmax());
        System.out.println("  ✓ PASS");
    }

    public static void test10_SignalCountingNotSpans() {
        System.out.println("Test 10: Late ratio counts signals, not completed spans");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator gen = new NaiveAdwinWatermarkGenerator(config);
        TestOutput output = new TestOutput();

        setField(gen, "currentWatermark", 10000L);

        // 3 STARTs: 1 late (9000L < 10000L), 2 on-time (11000L, 12000L)
        gen.onEvent(new SignalEvent("p1", "START", 9000L, 10000L), 9000L, output);
        gen.onEvent(new SignalEvent("p2", "START", 11000L, 12000L), 11000L, output);
        gen.onEvent(new SignalEvent("p3", "START", 12000L, 13000L), 12000L, output);

        // 2 ENDs: 1 late (8000L < 10000L), 1 on-time (15000L)
        gen.onEvent(new SignalEvent("p4", "END", 8000L, 10000L), 8000L, output);
        gen.onEvent(new SignalEvent("p5", "END", 15000L, 16000L), 15000L, output);

        assertEquals("Total START signals", 3L, gen.getTotalStartSignals());
        assertEquals("Late START signals", 1L, gen.getLateStartSignals());
        assertEquals("Total END signals", 2L, gen.getTotalEndSignals());
        assertEquals("Late END signals", 1L, gen.getLateEndSignals());

        // Combined: 2 late / 5 total = 0.40
        assertEquals("Total chunk signals", 5L, gen.getTotalChunkSignals());
        assertEquals("Late chunk signals", 2L, gen.getLateChunkSignals());
        assertEquals("Late ratio calculation", 0.40, gen.getLateRatio(), 1e-6);

        System.out.println("  ✓ PASS: lateRatio = (1+1)/(3+2) = 0.40 (pure signal counting, zero span pairing).");
    }

    private static void assertEquals(String testName, Object expected, Object actual) {
        if (!expected.equals(actual)) {
            throw new AssertionError(testName + " FAILED: expected " + expected + " but got " + actual);
        }
    }

    private static void assertEquals(String testName, double expected, double actual, double eps) {
        if (Math.abs(expected - actual) > eps) {
            throw new AssertionError(testName + " FAILED: expected " + expected + " but got " + actual);
        }
    }
}
