package streamspan;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.rmsd_adwin.RmsdAdwinWatermarkGenerator;

import java.lang.reflect.Field;

/** Deterministic regression tests for canonical symmetric RMSD observations. */
public class CanonicalRmsdObservationSemanticsTest {

    private static final class NoOpOutput implements WatermarkOutput {
        @Override public void emitWatermark(Watermark watermark) {}
        @Override public void markIdle() {}
        @Override public void markActive() {}
    }

    private static final WatermarkOutput OUTPUT = new NoOpOutput();

    public static void main(String[] args) throws Exception {
        testFourCases();
        testInterleavedMixedOrderingAndNoThirdObservation();
        testWarmupCountsCorrectedObservations();
        CanonicalSemanticChangesTest.testA_ChunkReset();
        CanonicalSemanticChangesTest.testC_SensitivitySemantics();
        CanonicalSemanticChangesTest.testD_InitialWprevZero();
        System.out.println("CANONICAL RMSD OBSERVATION SEMANTICS: ALL TESTS PASSED");
    }

    private static StreamSpanConfig config() {
        StreamSpanConfig config = new StreamSpanConfig();
        config.et0 = 0L;
        config.pt0 = 0L;
        config.rmsdWarmupObservations = 1_000_000;
        config.maxEventSizeWarmupCompletions = 1_000_000;
        config.rmsdAdwinDeltaDelta = 1.0;
        return config;
    }

    private static SignalEvent event(String id, String type, long eventTime, long delay) {
        return new SignalEvent(id, type, eventTime, eventTime + delay);
    }

    private static void send(RmsdAdwinWatermarkGenerator generator, SignalEvent event) {
        generator.onEvent(event, event.eventTime, OUTPUT);
    }

    private static void testFourCases() throws Exception {
        RmsdAdwinWatermarkGenerator generator = new RmsdAdwinWatermarkGenerator(config());

        send(generator, event("start_end", "START", 1_000, 100));
        assertObservationState(generator, 1, 100.0, "START first must add POINT_START");
        send(generator, event("start_end", "END", 2_000, 250));
        double trajectoryA = trajectory(100, 250);
        assertObservationState(generator, 2, trajectoryA, "matching END must add TRAJECTORY only");

        send(generator, event("end_start", "END", 3_000, 300));
        assertObservationState(generator, 3, 300.0, "END first must add POINT_END");
        send(generator, event("end_start", "START", 2_500, 400));
        double trajectoryB = trajectory(400, 300);
        assertObservationState(generator, 4, Math.max(300.0, trajectoryB),
                "matching START must add TRAJECTORY without POINT_START");

        send(generator, event("start_only", "START", 4_000, 700));
        assertObservationState(generator, 5, 700.0, "unpaired START must add one POINT_START");

        send(generator, event("end_only", "END", 5_000, 800));
        assertObservationState(generator, 6, 800.0, "unpaired END must add one POINT_END");
    }

    private static void testInterleavedMixedOrderingAndNoThirdObservation() throws Exception {
        RmsdAdwinWatermarkGenerator generator = new RmsdAdwinWatermarkGenerator(config());
        SignalEvent[] stream = {
                event("a", "START", 100, 10),
                event("b", "END", 400, 20),
                event("c", "START", 500, 30),
                event("a", "END", 200, 40),
                event("d", "END", 800, 50),
                event("b", "START", 300, 60),
                event("e", "START", 900, 70),
                event("f", "END", 1_200, 80),
                event("e", "END", 1_000, 90),
                event("f", "START", 1_100, 100)
        };

        int[] expectedCumulativeCounts = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        for (int i = 0; i < stream.length; i++) {
            send(generator, stream[i]);
            assertEquals(expectedCumulativeCounts[i], warmupCount(generator),
                    "unexpected observation count after interleaved record " + i);
        }

        // a, b, e and f are paired (2 each); c and d are unpaired (1 each).
        assertEquals(10, warmupCount(generator), "mixed stream total must be 10, never 3 per pair");
    }

    private static void testWarmupCountsCorrectedObservations() throws Exception {
        StreamSpanConfig config = config();
        config.rmsdWarmupObservations = 4;
        RmsdAdwinWatermarkGenerator generator = new RmsdAdwinWatermarkGenerator(config);

        send(generator, event("one", "END", 200, 10));       // POINT_END: 1
        send(generator, event("one", "START", 100, 20));     // TRAJECTORY: 2
        send(generator, event("two", "START", 300, 30));     // POINT_START: 3
        send(generator, event("two", "END", 400, 40));       // TRAJECTORY: 4

        assertEquals(4, warmupCount(generator), "corrected observations must satisfy warmup exactly");
        assertEquals(0, ((Number) field(generator, "rmsdAdwin").getClass()
                .getMethod("getTotalWidth").invoke(field(generator, "rmsdAdwin"))).intValue(),
                "warmup observations must not be inserted into ADWIN");

        send(generator, event("three", "END", 600, 50));     // POINT_END post-warmup
        assertEquals(1, ((Number) field(generator, "rmsdAdwin").getClass()
                .getMethod("getTotalWidth").invoke(field(generator, "rmsdAdwin"))).intValue(),
                "first post-warmup POINT_END must enter existing RMSD ADWIN path");
    }

    private static double trajectory(long startDelay, long endDelay) {
        return Math.sqrt((startDelay * startDelay
                + startDelay * endDelay
                + endDelay * endDelay) / 3.0);
    }

    private static void assertObservationState(RmsdAdwinWatermarkGenerator generator,
                                               int expectedCount,
                                               double expectedMax,
                                               String message) throws Exception {
        assertEquals(expectedCount, warmupCount(generator), message + " (count)");
        double actualMax = ((Number) field(generator, "mR")).doubleValue();
        if (Math.abs(expectedMax - actualMax) > 0.000001) {
            throw new AssertionError(message + " (expected mR=" + expectedMax + ", actual=" + actualMax + ")");
        }
    }

    private static int warmupCount(Object generator) throws Exception {
        return ((Number) field(generator, "rmsdWarmupCount")).intValue();
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void assertEquals(int expected, int actual, String message) {
        if (expected != actual) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }
}
