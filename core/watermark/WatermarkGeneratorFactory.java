package core.watermark;

import core.watermark.strategy.*;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import core.event.SignalEvent;
import java.util.Properties;

/**
 * Factory for creating modular Watermark Generators based on configuration.
 */
public class WatermarkGeneratorFactory {

    public static WatermarkGenerator<SignalEvent> create(Properties properties) {
        String strategy = properties.getProperty("watermark.strategy", "periodic").toLowerCase();
        long windowSize = Long.parseLong(properties.getProperty("window.size.ms", "1000"));

        AbstractSpanningWatermarkGenerator gen;

        switch (strategy) {
            case "periodic":
                gen = new PeriodicWatermarkGenerator(properties);
                break;
            case "rmsd":
                gen = new RmsdWatermarkGenerator(properties);
                break;
            case "adwin":
                gen = new AdwinWatermarkGenerator(properties);
                break;
            case "proposed":
                gen = new ProposedRmsdAdwin2WatermarkGenerator(properties);
                break;
            default:
                throw new IllegalArgumentException("Unknown watermark strategy: " + strategy);
        }
        gen.setWindowSize(windowSize);
        return gen;
    }
}
