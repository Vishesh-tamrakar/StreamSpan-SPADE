package streamspan;

import streamspan.common.StreamSpanConfig;
import streamspan.watermark.rmsd_adwin.experimental.CurrentCanonicalSuqWatermarkGenerator;

/** Exact, deterministic specification tests for the experimental SUq order statistic. */
public final class CurrentCanonicalSuqQuantileTest {
    public static void main(String[] args) {
        long[] odd = {500, 100, 300, 200, 400};
        expect(100, odd, 0.00);
        expect(300, odd, 0.50);
        expect(500, odd, 0.90);
        expect(500, odd, 0.99);
        expect(500, odd, 1.00);

        long[] even = {40, 10, 30, 20};
        expect(10, even, 0.00);
        expect(20, even, 0.50);
        expect(40, even, 0.90);
        expect(40, even, 0.99);
        expect(40, even, 1.00);

        expect(7, new long[]{7}, 0.00);
        expect(7, new long[]{7}, 1.00);
        expect(200, new long[]{100, 100, 200, 200}, 0.75); // duplicates retain rank
        expect(Long.MAX_VALUE, new long[0], 0.90);          // canonical empty sentinel

        expectInvalid(-0.01);
        expectInvalid(1.01);
        expectInvalid(Double.NaN);
        StreamSpanConfig parsed = StreamSpanConfig.fromArgsAndProps(
                new String[]{"--rmsd-suq", "0.99"}, null);
        if (parsed.rmsdSuq != 0.99) throw new AssertionError("CLI SUq did not resolve");
        System.out.println("CURRENT-CANONICAL SUq QUANTILES: ALL TESTS PASSED");
    }

    private static void expect(long expected, long[] values, double q) {
        long actual = CurrentCanonicalSuqWatermarkGenerator.selectSuQuantile(values, q);
        if (actual != expected) {
            throw new AssertionError("q=" + q + ": expected=" + expected + ", actual=" + actual);
        }
    }

    private static void expectInvalid(double q) {
        try {
            CurrentCanonicalSuqWatermarkGenerator.selectSuQuantile(new long[]{1}, q);
            throw new AssertionError("Expected invalid q rejection: " + q);
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }
}
