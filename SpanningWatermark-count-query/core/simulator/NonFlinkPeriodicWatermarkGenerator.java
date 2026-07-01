package core.simulator;

import core.event.IncompleteEvent;
import core.event.CompletedEvent;

public class NonFlinkPeriodicWatermarkGenerator extends NonFlinkAbstractSpanningWatermarkGenerator {
    private final long maxOutOfOrderness;

    public NonFlinkPeriodicWatermarkGenerator(long maxOutOfOrdernessMs) {
        this.maxOutOfOrderness = maxOutOfOrdernessMs;
    }

    @Override
    protected void onStartSignal(IncompleteEvent startEvent) {}

    @Override
    protected void onEndSignal(CompletedEvent completedEvent) {}

    @Override
    protected long calculateWatermark(long ECmax, long SUmin, long W_star) {
        if (W_star == Long.MAX_VALUE || W_star == Long.MIN_VALUE) {
            return Long.MIN_VALUE;
        }
        return W_star - maxOutOfOrderness;
    }

    @Override
    protected void checkAndEmitWatermark() {
        long idealWatermark = getWstar();
        long nextWm = calculateWatermark(ECmax, getSUmin(), idealWatermark);
        if (nextWm != Long.MIN_VALUE) {
            emitMonotonicWatermark(nextWm);
        }
    }
}
