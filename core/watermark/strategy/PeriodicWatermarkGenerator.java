package core.watermark.strategy;

import core.event.CompletedEvent;
import core.event.IncompleteEvent;
import core.watermark.AbstractSpanningWatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import java.util.Properties;

public class PeriodicWatermarkGenerator extends AbstractSpanningWatermarkGenerator {
    private static final long serialVersionUID = 1L;
    private final long maxOutOfOrdernessMs;

    public PeriodicWatermarkGenerator(Properties properties) {
        super(properties);
        this.maxOutOfOrdernessMs = Long.parseLong(properties.getProperty("watermark.max.out.of.orderness.ms", "1000"));
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {
    }

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {
    }

    @Override
    protected long calculateWatermark(long ECmax, long SUmin, long W_star) {
        if (W_star == Long.MIN_VALUE) return Long.MIN_VALUE;
        return W_star - maxOutOfOrdernessMs;
    }

    @Override
    protected void checkAndEmitWatermark(WatermarkOutput output) {
        long ideal = getWstar();
        long nextWm = calculateWatermark(ECmax, getSUmin(), ideal);
        if (nextWm != Long.MIN_VALUE) {
            emitMonotonicWatermark(output, nextWm);
        }
    }
}
