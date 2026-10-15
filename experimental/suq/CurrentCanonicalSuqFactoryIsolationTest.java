package streamspan;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import streamspan.common.SignalEvent;
import streamspan.common.StreamSpanConfig;
import streamspan.watermark.WatermarkStrategyFactory;
import streamspan.watermark.rmsd_adwin.RmsdAdwinWatermarkGenerator;
import streamspan.watermark.rmsd_adwin.experimental.CurrentCanonicalSuqWatermarkGenerator;

/** Ensures only the explicit experimental strategy selects SUq. */
public final class CurrentCanonicalSuqFactoryIsolationTest {
    public static void main(String[] args) {
        expect("rmsd_suq_experimental", CurrentCanonicalSuqWatermarkGenerator.class);
        expect("rmsd_adwin", RmsdAdwinWatermarkGenerator.class);
        expect("rmsd", RmsdAdwinWatermarkGenerator.class);
        expect("proposed", RmsdAdwinWatermarkGenerator.class);
        System.out.println("CURRENT-CANONICAL SUq FACTORY ISOLATION: ALL TESTS PASSED");
    }

    private static void expect(String pipeline, Class<?> expected) {
        StreamSpanConfig c = new StreamSpanConfig();
        c.pipeline = pipeline;
        c.rmsdSuq = 0.99;
        WatermarkStrategy<SignalEvent> strategy = WatermarkStrategyFactory.createStrategy(c);
        WatermarkGenerator<SignalEvent> generator = strategy.createWatermarkGenerator(null);
        try {
            var wrapped = generator.getClass().getDeclaredField("watermarks");
            wrapped.setAccessible(true);
            generator = (WatermarkGenerator<SignalEvent>) wrapped.get(generator);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Could not inspect idleness wrapper", e);
        }
        if (generator.getClass() != expected) {
            throw new AssertionError(pipeline + " selected " + generator.getClass().getName());
        }
    }
}
