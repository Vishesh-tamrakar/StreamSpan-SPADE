package streamspan;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.rmsd_adwin.RmsdAdwinWatermarkGenerator;
import streamspan.watermark.rmsd_adwin.experimental.CurrentCanonicalSuqWatermarkGenerator;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Differential q=0 test against the current canonical implementation. */
public final class CurrentCanonicalSuqDifferentialTest {
    private static final String[] SCALARS = {
            "rmsdWarmupCount", "mR", "proposedAdwinDelta", "currentWatermark",
            "completedEventCountForRmsd", "ECmax", "maxEventSize",
            "gateTotalStarts", "gateLateStarts", "gateTotalCompletedSpans", "gateLateCompletedSpans",
            "normalizedRmsdSum", "normalizedRmsdCount", "chunkRmsdMax", "watermarkReleaseCount",
            "diagEvalCount", "rmsdDriftDetectedCount", "noDriftCount", "failedGateCount",
            "diagBlockRho", "diagBlockLateRatio", "diagBlockSpanDrift", "diagBlockStructural",
            "diagBlockNonAdvancing", "blockNextEmissionForLongSpanDrift"
    };

    private static final class Capture implements WatermarkOutput {
        final List<Long> values = new ArrayList<>();
        @Override public void emitWatermark(Watermark watermark) { values.add(watermark.getTimestamp()); }
        @Override public void markIdle() {}
        @Override public void markActive() {}
    }

    public static void main(String[] args) throws Exception {
        StreamSpanConfig c = new StreamSpanConfig();
        c.et0 = 0; c.pt0 = 0; c.rmsdSuq = 0.0;
        c.rmsdWarmupObservations = 4; c.maxEventSizeWarmupCompletions = 3;
        c.rmsdAdwinDeltaDelta = 1.0; c.rmsdThresholdTauB = 0.5;
        RmsdAdwinWatermarkGenerator canonical = new RmsdAdwinWatermarkGenerator(c);
        CurrentCanonicalSuqWatermarkGenerator experimental = new CurrentCanonicalSuqWatermarkGenerator(c);
        Capture a = new Capture(); Capture b = new Capture();

        for (int i = 0; i < 240; i++) {
            String id = "e" + (i / 2);
            boolean reverse = (i / 2) % 3 == 1;
            boolean start = (i % 2 == 0) ^ reverse;
            long base = (i / 2) * 100L + 100L;
            long eventTime = start ? base : base + 40L;
            long delay = (i < 100 ? 10L : 250L) + (i % 7);
            SignalEvent event = new SignalEvent(id, start ? "START" : "END", eventTime, eventTime + delay);
            canonical.onEvent(event, event.eventTime, a);
            experimental.onEvent(event, event.eventTime, b);
            assertEquivalent(canonical, experimental, a, b, "event " + i);
            if (i % 5 == 0) {
                canonical.onPeriodicEmit(a);
                experimental.onPeriodicEmit(b);
                assertEquivalent(canonical, experimental, a, b, "periodic " + i);
            }
        }
        assertSuMinEquality(experimental);
        System.out.println("CURRENT-CANONICAL SUq q=0 DIFFERENTIAL: ALL TESTS PASSED");
    }

    private static void assertEquivalent(Object a, Object b, Capture ao, Capture bo, String at) throws Exception {
        for (String name : SCALARS) {
            Object av = value(a, name), bv = value(b, name);
            if (!String.valueOf(av).equals(String.valueOf(bv))) {
                throw new AssertionError(at + " field " + name + ": canonical=" + av + ", experimental=" + bv);
            }
        }
        for (String name : new String[]{"activeStarts", "pendingEnds"}) {
            Map<?, ?> am = (Map<?, ?>) value(a, name), bm = (Map<?, ?>) value(b, name);
            if (!am.keySet().equals(bm.keySet())) throw new AssertionError(at + " map mismatch: " + name);
        }
        Object aa = value(a, "rmsdAdwin"), ba = value(b, "rmsdAdwin");
        long aw = ((Number) aa.getClass().getMethod("getTotalWidth").invoke(aa)).longValue();
        long bw = ((Number) ba.getClass().getMethod("getTotalWidth").invoke(ba)).longValue();
        if (aw != bw) throw new AssertionError(at + " ADWIN width mismatch");
        if (!ao.values.equals(bo.values)) throw new AssertionError(at + " watermark sequence mismatch");
    }

    private static void assertSuMinEquality(Object generator) throws Exception {
        long min = (long) method(generator, "getSUmin");
        long q = (long) method(generator, "getSUq");
        if (min != q) throw new AssertionError("q=0 SUq=" + q + " but SUmin=" + min);
    }

    private static Object method(Object target, String name) throws Exception {
        var m = target.getClass().getDeclaredMethod(name); m.setAccessible(true); return m.invoke(target);
    }
    private static Object value(Object target, String name) throws Exception {
        Field f = target.getClass().getDeclaredField(name); f.setAccessible(true); return f.get(target);
    }
}
