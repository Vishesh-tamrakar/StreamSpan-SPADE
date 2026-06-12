package core.simulator;

import java.util.Properties;
import core.algorithm.DeltaDeltaConfig;

/**
 * Factory for creating modular simulation components.
 */
public class SimulationFactory {

    public static NonFlinkAbstractSpanningWatermarkGenerator createGenerator(Properties props) {
        String strategy = props.getProperty("watermark.strategy", "proposed");
        long windowSize = Long.parseLong(props.getProperty("sim.window_size", "1000"));
        NonFlinkAbstractSpanningWatermarkGenerator gen;
        
        switch (strategy.toLowerCase()) {
            case "periodic":
                int maxOutOfOrderness = Integer.parseInt(props.getProperty("watermark.max.out.of.orderness.ms", "1000"));
                gen = new NonFlinkPeriodicWatermarkGenerator(maxOutOfOrderness);
                break;
            case "adwin":
                double deltaAdwin = Double.parseDouble(props.getProperty("adwin.delta", "0.05"));
                double deltaDeltaAdwin = DeltaDeltaConfig.from(props);
                long warmupAdwin = Long.parseLong(props.getProperty("warmup.limit", "1000"));
                gen = new NonFlinkAdwinWatermarkGenerator(deltaAdwin, deltaDeltaAdwin, warmupAdwin);
                break;
            case "proposed":
                double delta = Double.parseDouble(props.getProperty("adwin.delta", "0.05"));
                double deltaDelta = DeltaDeltaConfig.from(props);
                int warmupProp = Integer.parseInt(props.getProperty("warmup.limit", "30"));
                double ls = Double.parseDouble(props.getProperty("threshold.l_s", "0.05"));
                double lc = Double.parseDouble(props.getProperty("threshold.l_c", "0.05"));
                double tau = Double.parseDouble(props.getProperty("threshold.tau", "0.5"));
                gen = new NonFlinkProposedRmsdAdwin2WatermarkGenerator(delta, deltaDelta, warmupProp, ls, lc, tau);
                break;
            default:
                throw new IllegalArgumentException("Unknown non-Flink strategy: " + strategy);
        }
        gen.setWindowSize(windowSize);
        return gen;
    }

    public static JavaSpanDataGen createDataGen(Properties props, int numEvents, String scenario) {
        long startTime = System.currentTimeMillis();
        long minSpanMs = Long.parseLong(props.getProperty("sim.min_span", "1000"));
        long maxSpanMs = Long.parseLong(props.getProperty("sim.max_span", "2000"));
        long maxDelayMs = Long.parseLong(props.getProperty("sim.max_delay", "2000"));
        double eventsPerSec = Double.parseDouble(props.getProperty("sim.events_per_sec", "100000"));
        long seed = Long.parseLong(props.getProperty("random.seed", "42"));
        
        return new JavaSpanDataGen(numEvents, startTime, minSpanMs, maxSpanMs, maxDelayMs, eventsPerSec, seed, scenario);
    }
}
