package core.watermark;

import java.util.Properties;

/**
 * Parses and validates the sensitivity update ratio used by the proposed
 * RMSD+ADWIN2 watermark generator.
 */
public final class DeltaDeltaConfig {
    public static final String PROPERTY = "adwin.deltaDelta";
    public static final String LEGACY_PROPERTY = "adwin.deltadelta";
    private static final double[] ALLOWED_VALUES = {1.0, 0.1, 0.01};
    private static final double EPSILON = 1e-12;

    private DeltaDeltaConfig() {}

    public static double from(Properties properties) {
        String value = properties.getProperty(
            PROPERTY,
            properties.getProperty(LEGACY_PROPERTY, "1.0")
        );
        return parse(value);
    }

    public static double parse(String value) {
        try {
            return validate(Double.parseDouble(value.trim()));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                PROPERTY + " must be one of 1.0, 0.1, 0.01; got '" + value + "'",
                e
            );
        }
    }

    public static double validate(double value) {
        for (double allowed : ALLOWED_VALUES) {
            if (Math.abs(value - allowed) < EPSILON) {
                return allowed;
            }
        }
        throw new IllegalArgumentException(
            PROPERTY + " must be one of 1.0, 0.1, 0.01; got " + value
        );
    }
}
