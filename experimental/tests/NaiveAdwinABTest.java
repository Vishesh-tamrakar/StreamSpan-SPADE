package streamspan;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.adwin.Adwin2;
import streamspan.watermark.adwin.NaiveAdwinCommonMWatermarkGenerator;
import streamspan.watermark.adwin.NaiveAdwinWatermarkGenerator;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

/**
 * Focused validation test suite for ADWIN-A vs ADWIN-B according to Section 10 of the audit requirement.
 *
 * TEST 1: No drift + eventTimestamp < currentWatermark -> lateElements increments.
 * TEST 2: Drift detected + eventTimestamp < currentWatermark -> lateElements does NOT increment.
 * TEST 3: Drift detected + lateElements == 0 -> sensitivity increases: delta = min(1.0, delta / deltaDelta).
 * TEST 4: Drift detected + late ratio < l -> candidate watermark is evaluated and emitted.
 * TEST 5: Drift detected + late ratio >= l -> delay-scale ratchets and sensitivity decreases: delta = max(min, delta * deltaDelta).
 * TEST 6: ADWIN-A candidate: W == min(Smax - ms, Emax - me).
 * TEST 7: ADWIN-B candidate: W == max(Smax, Emax) - m.
 * TEST 8: ADWIN-B common m: START and END observations both contribute to common m.
 * TEST 9: ADWIN-B does NOT calculate (ms + me) / 2.
 * TEST 10: No span-aware state is used by either variant.
 */
public class NaiveAdwinABTest {

    private static class TestOutput implements WatermarkOutput {
        final List<Long> emittedWatermarks = new ArrayList<>();
        long lastEmitted = Long.MIN_VALUE;

        @Override
        public void emitWatermark(Watermark watermark) {
            lastEmitted = watermark.getTimestamp();
            emittedWatermarks.add(watermark.getTimestamp());
        }

        @Override public void markIdle() {}
        @Override public void markActive() {}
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
        config.adwinDelta = 0.5;
        config.adwinDeltaDelta = 0.5;
        config.adwinLateThreshold = 0.05;
        config.warmupCompletions = 0; // Immediate post-warmup evaluation
        return config;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("============================================================");
        System.out.println("RUNNING FOCUSED ADWIN-A VS ADWIN-B TEST SUITE (SECTION 10)");
        System.out.println("============================================================\n");

        int passed = 0;
        int failed = 0;

        try { test1_NoDriftLateElementsIncrement(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 1: " + t); t.printStackTrace(); }
        try { test2_DriftDetectedNoLateElementsIncrement(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 2: " + t); t.printStackTrace(); }
        try { test3_DriftZeroLateSensitivityIncrease(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 3: " + t); t.printStackTrace(); }
        try { test4_DriftLateRatioBelowLWatermarkCandidateEvaluated(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 4: " + t); t.printStackTrace(); }
        try { test5_DriftLateRatioAboveLDelayScaleRatchetedSensitivityDecreased(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 5: " + t); t.printStackTrace(); }
        try { test6_AdwinACandidateFormula(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 6: " + t); t.printStackTrace(); }
        try { test7_AdwinBCandidateFormula(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 7: " + t); t.printStackTrace(); }
        try { test8_AdwinBCommonMContributions(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 8: " + t); t.printStackTrace(); }
        try { test9_AdwinBDoesNotAverageMsMe(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 9: " + t); t.printStackTrace(); }
        try { test10_NoSpanAwareStateInEitherVariant(); passed++; } catch (Throwable t) { failed++; System.err.println("FAILED test 10: " + t); t.printStackTrace(); }

        System.out.println("\n============================================================");
        System.out.println("TEST SUMMARY: " + passed + " PASSED, " + failed + " FAILED");
        System.out.println("============================================================\n");

        if (failed > 0) {
            System.exit(1);
        }
    }

    /**
     * TEST 1: No drift + eventTimestamp < currentWatermark -> lateElements increments.
     */
    public static void test1_NoDriftLateElementsIncrement() {
        System.out.println("TEST 1: No drift + eventTimestamp < currentWatermark -> lateElements increments");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);
        TestOutput out = new TestOutput();

        // Set current watermark = 5000L
        setField(genA, "currentWatermark", 5000L);
        setField(genB, "currentWatermark", 5000L);

        // Feed event with timestamp 4000L < 5000L with steady delay (no drift)
        genA.onEvent(new SignalEvent("s1", "START", 4000L, 4010L), 4000L, out);
        genB.onEvent(new SignalEvent("s1", "START", 4000L, 4010L), 4000L, out);

        assertEquals("ADWIN-A lateStartSignals increments on late non-drift", 1L, genA.getLateStartSignals());
        assertEquals("ADWIN-A totalChunkSignals increments", 1L, genA.getTotalChunkSignals());

        assertEquals("ADWIN-B lateElements increments on late non-drift", 1L, genB.getLateElements());
        assertEquals("ADWIN-B totalElements increments", 1L, genB.getTotalElements());
        System.out.println("  ✓ PASS");
    }

    /**
     * TEST 2: Drift detected + eventTimestamp < currentWatermark -> lateElements does NOT increment.
     */
    public static void test2_DriftDetectedNoLateElementsIncrement() {
        System.out.println("TEST 2: Drift detected + eventTimestamp < currentWatermark -> lateElements does NOT increment");
        StreamSpanConfig config = createBaseConfig();
        // Use high sensitivity delta so drift triggers readily
        config.adwinDelta = 0.99;
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);
        TestOutput out = new TestOutput();

        // Inject initial values into detector to create a baseline: 60 near-zero values then 20 ones
        Adwin2 a_s = (Adwin2) getField(genA, "A_s");
        for (int i = 0; i < 60; i++) a_s.add(0.0);
        for (int i = 0; i < 20; i++) a_s.add(1.0);

        Adwin2 a_b = (Adwin2) getField(genB, "A");
        for (int i = 0; i < 60; i++) a_b.add(0.0);
        for (int i = 0; i < 20; i++) a_b.add(1.0);

        setField(genA, "currentWatermark", 5000L);
        setField(genB, "currentWatermark", 5000L);
        setField(genA, "m_s", 1000L);
        setField(genB, "m", 1000L);

        // Reset chunk counters before drift event
        setField(genA, "lateStartSignals", 0L);
        setField(genA, "totalStartSignals", 0L);
        setField(genB, "lateElements", 0L);
        setField(genB, "totalElements", 0L);

        // Now fire the late event (eventTimestamp 4000L < currentWatermark 5000L) with delay 1000L (norm 1.0)
        // onEvent will call detectDrift, which triggers true and enters the DRIFT branch.
        genA.onEvent(new SignalEvent("s_drift", "START", 4000L, 5000L), 4000L, out);
        genB.onEvent(new SignalEvent("s_drift", "START", 4000L, 5000L), 4000L, out);

        // Late elements must remain 0 because the event occurred in the drift branch!
        assertEquals("ADWIN-A: lateElements not incremented during drift event", 0L, genA.getLateStartSignals());
        assertEquals("ADWIN-B: lateElements not incremented during drift event", 0L, genB.getLateElements());
        System.out.println("  ✓ PASS");
    }

    /**
     * TEST 3: Drift detected + lateElements == 0 -> sensitivity increases: delta = min(1.0, delta / deltaDelta).
     */
    public static void test3_DriftZeroLateSensitivityIncrease() {
        System.out.println("TEST 3: Drift detected + lateElements == 0 -> sensitivity increases: delta = min(1.0, delta / deltaDelta)");
        StreamSpanConfig config = createBaseConfig();
        config.adwinDelta = 0.4;
        config.adwinDeltaDelta = 0.5; // Dividing by 0.5 multiplies sensitivity by 2.0 -> 0.8
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);

        setField(genA, "totalStartSignals", 10L);
        setField(genA, "lateStartSignals", 0L);
        setField(genA, "adwinSensitivity", 0.4);

        setField(genB, "totalElements", 10L);
        setField(genB, "lateElements", 0L);
        setField(genB, "adwinSensitivity", 0.4);

        try {
            Method hA = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hA.setAccessible(true);
            hA.invoke(genA);

            Method hB = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hB.setAccessible(true);
            hB.invoke(genB);

            // delta should increase: 0.4 / 0.5 = 0.8
            assertEquals("ADWIN-A sensitivity increased to 0.8", 0.8, genA.getAdwinSensitivity(), 1e-6);
            assertEquals("ADWIN-B sensitivity increased to 0.8", 0.8, genB.getAdwinSensitivity(), 1e-6);
            System.out.println("  ✓ PASS");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * TEST 4: Drift detected + late ratio < l -> candidate watermark is evaluated and emitted.
     */
    public static void test4_DriftLateRatioBelowLWatermarkCandidateEvaluated() {
        System.out.println("TEST 4: Drift detected + late ratio < l -> candidate evaluated and emitted");
        StreamSpanConfig config = createBaseConfig();
        config.adwinLateThreshold = 0.10;
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);
        TestOutput outA = new TestOutput();
        TestOutput outB = new TestOutput();

        // 0 late out of 10 -> ratio = 0.0 < 0.10
        setField(genA, "totalStartSignals", 10L);
        setField(genA, "lateStartSignals", 0L);
        setField(genA, "Smax", 50000L);
        setField(genA, "Emax", 50000L);
        setField(genA, "m_s", 2000L);
        setField(genA, "m_e", 2000L);

        setField(genB, "totalElements", 10L);
        setField(genB, "lateElements", 0L);
        setField(genB, "Smax", 50000L);
        setField(genB, "Emax", 50000L);
        setField(genB, "m", 2000L);

        try {
            Method hA = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hA.setAccessible(true);
            hA.invoke(genA);

            Method eA = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("tryEmitAdwinWatermark", WatermarkOutput.class);
            eA.setAccessible(true);
            eA.invoke(genA, outA);

            Method hB = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hB.setAccessible(true);
            hB.invoke(genB);

            Method eB = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredMethod("tryEmitAdwinWatermark", WatermarkOutput.class);
            eB.setAccessible(true);
            eB.invoke(genB, outB);

            assertEquals("ADWIN-A emitted candidate (50000 - 2000)", 48000L, outA.lastEmitted);
            assertEquals("ADWIN-B emitted candidate (50000 - 2000)", 48000L, outB.lastEmitted);

            // Chunk counters reset upon successful emission
            assertEquals("ADWIN-A chunk counters reset after emission", 0L, genA.getTotalChunkSignals());
            assertEquals("ADWIN-B chunk counters reset after emission", 0L, genB.getTotalElements());
            System.out.println("  ✓ PASS");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * TEST 5: Drift detected + late ratio >= l -> delay-scale ratchets and sensitivity decreases.
     */
    public static void test5_DriftLateRatioAboveLDelayScaleRatchetedSensitivityDecreased() {
        System.out.println("TEST 5: Drift detected + late ratio >= l -> delay-scale ratchets, sensitivity decreases, counters retained");
        StreamSpanConfig config = createBaseConfig();
        config.adwinLateThreshold = 0.05;
        config.adwinDelta = 0.8;
        config.adwinDeltaDelta = 0.5; // Multiplied by 0.5 -> 0.4
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);

        // 2 late out of 10 -> ratio = 0.20 >= 0.05
        setField(genA, "totalStartSignals", 10L);
        setField(genA, "lateStartSignals", 2L);
        setField(genA, "m_s", 1000L);
        setField(genA, "maxDelay_s", 3500L);
        setField(genA, "adwinSensitivity", 0.8);

        setField(genB, "totalElements", 10L);
        setField(genB, "lateElements", 2L);
        setField(genB, "m", 1000L);
        setField(genB, "maxDelayInChunk", 3500L);
        setField(genB, "adwinSensitivity", 0.8);

        try {
            Method hA = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hA.setAccessible(true);
            hA.invoke(genA);

            Method hB = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredMethod("handleAdwinDrift");
            hB.setAccessible(true);
            hB.invoke(genB);

            assertEquals("ADWIN-A ms ratcheted to peak chunk delay", 3500L, genA.getMs());
            assertEquals("ADWIN-A sensitivity decreased to 0.4", 0.4, genA.getAdwinSensitivity(), 1e-6);
            assertEquals("ADWIN-A counters retained on failed gate", 10L, genA.getTotalChunkSignals());

            assertEquals("ADWIN-B common m ratcheted to peak chunk delay", 3500L, genB.getM());
            assertEquals("ADWIN-B sensitivity decreased to 0.4", 0.4, genB.getAdwinSensitivity(), 1e-6);
            assertEquals("ADWIN-B counters retained on failed gate", 10L, genB.getTotalElements());
            System.out.println("  ✓ PASS");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * TEST 6: ADWIN-A candidate: W == min(Smax - ms, Emax - me).
     */
    public static void test6_AdwinACandidateFormula() {
        System.out.println("TEST 6: ADWIN-A candidate: W == min(Smax - ms, Emax - me)");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinWatermarkGenerator genA = new NaiveAdwinWatermarkGenerator(config);
        TestOutput out = new TestOutput();

        // Case 1: Smax - ms (40000 - 3000 = 37000) is less than Emax - me (50000 - 4000 = 46000)
        setField(genA, "Smax", 40000L);
        setField(genA, "Emax", 50000L);
        setField(genA, "m_s", 3000L);
        setField(genA, "m_e", 4000L);
        setField(genA, "adwinDriftDetectedInChunk", true);
        setField(genA, "adwinEmissionAllowed", true);

        try {
            Method eA = NaiveAdwinWatermarkGenerator.class.getDeclaredMethod("tryEmitAdwinWatermark", WatermarkOutput.class);
            eA.setAccessible(true);
            eA.invoke(genA, out);
            assertEquals("ADWIN-A selects Smax - ms when smaller", 37000L, out.lastEmitted);

            // Case 2: Emax - me (55000 - 10000 = 45000) is less than Smax - ms (60000 - 3000 = 57000)
            setField(genA, "Smax", 60000L);
            setField(genA, "Emax", 55000L);
            setField(genA, "m_s", 3000L);
            setField(genA, "m_e", 10000L);
            setField(genA, "adwinDriftDetectedInChunk", true);
            setField(genA, "adwinEmissionAllowed", true);

            eA.invoke(genA, out);
            assertEquals("ADWIN-A selects Emax - me when smaller", 45000L, out.lastEmitted);
            System.out.println("  ✓ PASS");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * TEST 7: ADWIN-B candidate: W == max(Smax, Emax) - m.
     */
    public static void test7_AdwinBCandidateFormula() {
        System.out.println("TEST 7: ADWIN-B candidate: W == max(Smax, Emax) - m");
        StreamSpanConfig config = createBaseConfig();
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);
        TestOutput out = new TestOutput();

        // Smax = 40000, Emax = 50000 -> Tmax = 50000. m = 3500. Expected W = 50000 - 3500 = 46500
        setField(genB, "Smax", 40000L);
        setField(genB, "Emax", 50000L);
        setField(genB, "m", 3500L);
        setField(genB, "adwinDriftDetectedInChunk", true);
        setField(genB, "adwinEmissionAllowed", true);

        try {
            Method eB = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredMethod("tryEmitAdwinWatermark", WatermarkOutput.class);
            eB.setAccessible(true);
            eB.invoke(genB, out);
            assertEquals("ADWIN-B emits max(Smax, Emax) - m", 46500L, out.lastEmitted);

            // Smax = 65000 > Emax = 50000 -> Tmax = 65000. m = 3500. Expected W = 65000 - 3500 = 61500
            setField(genB, "Smax", 65000L);
            setField(genB, "adwinDriftDetectedInChunk", true);
            setField(genB, "adwinEmissionAllowed", true);

            eB.invoke(genB, out);
            assertEquals("ADWIN-B emits Smax - m when Smax > Emax", 61500L, out.lastEmitted);
            System.out.println("  ✓ PASS");
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * TEST 8: ADWIN-B common m: START and END observations both contribute to m.
     */
    public static void test8_AdwinBCommonMContributions() {
        System.out.println("TEST 8: ADWIN-B common m: START and END observations both contribute to m");
        StreamSpanConfig config = createBaseConfig();
        config.warmupCompletions = 10; // Warmup active
        NaiveAdwinCommonMWatermarkGenerator genB = new NaiveAdwinCommonMWatermarkGenerator(config);
        TestOutput out = new TestOutput();

        // Feed START with delay = 2000
        genB.onEvent(new SignalEvent("s1", "START", 1000L, 3000L), 1000L, out);
        assertEquals("START observation updates common m to 2000", 2000L, genB.getM());

        // Feed END with delay = 4500
        genB.onEvent(new SignalEvent("e1", "END", 1500L, 6000L), 1500L, out);
        assertEquals("END observation updates common m to 4500", 4500L, genB.getM());

        // Feed another START with smaller delay = 1000 -> m remains 4500
        genB.onEvent(new SignalEvent("s2", "START", 2000L, 3000L), 2000L, out);
        assertEquals("Common m maintains maximum delay 4500 across START and END", 4500L, genB.getM());
        System.out.println("  ✓ PASS");
    }

    /**
     * TEST 9: ADWIN-B does NOT calculate (ms + me) / 2.
     */
    public static void test9_AdwinBDoesNotAverageMsMe() {
        System.out.println("TEST 9: ADWIN-B does NOT calculate (ms + me) / 2");
        // Verify via reflection that NaiveAdwinCommonMWatermarkGenerator has NO ms or me fields
        Field[] fields = NaiveAdwinCommonMWatermarkGenerator.class.getDeclaredFields();
        for (Field f : fields) {
            if ("m_s".equals(f.getName()) || "m_e".equals(f.getName()) || "ms".equals(f.getName()) || "me".equals(f.getName())) {
                throw new AssertionError("Found separate ms/me field in ADWIN-B: " + f.getName());
            }
        }
        System.out.println("  ✓ PASS: NaiveAdwinCommonMWatermarkGenerator maintains only single common m, zero ms/me averaging.");
    }

    /**
     * TEST 10: No span-aware state is used by either variant.
     */
    public static void test10_NoSpanAwareStateInEitherVariant() {
        System.out.println("TEST 10: No span-aware state is used by either variant");
        Class<?>[] classes = new Class<?>[] {
                NaiveAdwinWatermarkGenerator.class,
                NaiveAdwinCommonMWatermarkGenerator.class
        };

        String[] forbidden = new String[] {
                "activeStarts", "pendingEnds", "SUmin", "sumin", "rho", "tau",
                "completedSpans", "openSpans", "maxEventSize", "ECmax", "ecmax"
        };

        for (Class<?> clazz : classes) {
            Field[] fields = clazz.getDeclaredFields();
            for (Field f : fields) {
                for (String forb : forbidden) {
                    if (f.getName().toLowerCase().contains(forb.toLowerCase())) {
                        throw new AssertionError("Found forbidden span-aware state '" + f.getName() + "' in " + clazz.getSimpleName());
                    }
                }
            }
        }
        System.out.println("  ✓ PASS: Neither variant contains any span-aware state or structures.");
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

    private static void assertTrue(String testName, boolean condition) {
        if (!condition) {
            throw new AssertionError(testName + " FAILED: expected true but got false");
        }
    }
}
