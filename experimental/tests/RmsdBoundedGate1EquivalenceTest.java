package streamspan;

import streamspan.common.StreamSpanConfig;
import streamspan.watermark.spade.SpadeWatermarkGenerator;

/** Deterministic proof-by-cases regression test for bounded RMSD Gate 1. */
public final class RmsdBoundedGate1EquivalenceTest {
    private static final double[] LEGACY_TAUS = {
            0.0, 0.1, 0.5, 1.0, 2.0, 3.0, 4.0, 5.0,
            10.0, 20.0, 50.0, 1_000_000_000.0
    };

    private static final long[][] STATES = {
            {0L, 0L}, {1L, 0L}, {10L, 0L}, {0L, 1L}, {0L, 100L},
            {1L, 1L}, {5L, 10L}, {10L, 5L}, {1_000_000L, 1L},
            {Long.MAX_VALUE, 0L}, {Long.MAX_VALUE, 1L},
            {Long.MAX_VALUE, Long.MAX_VALUE}
    };

    public static void main(String[] args) {
        verifyMappings();
        verifyRequiredAndGridStates();
        verifyFullyRelaxedEndpoint();
        verifyConfigurationCompatibility();
        System.out.println("BOUNDED RMSD GATE 1: ALL EQUIVALENCE TESTS PASSED");
    }

    private static void verifyMappings() {
        assertClose(0.0, boundedTau(0.0), "tau_R=0");
        assertClose(1.0 / 11.0, boundedTau(0.1), "tau_R=0.1");
        assertClose(1.0 / 3.0, boundedTau(0.5), "tau_R=0.5");
        assertClose(0.5, boundedTau(1.0), "tau_R=1");
        assertClose(2.0 / 3.0, boundedTau(2.0), "tau_R=2");
        assertClose(0.75, boundedTau(3.0), "tau_R=3");
        assertClose(0.8, boundedTau(4.0), "tau_R=4");
        assertClose(5.0 / 6.0, boundedTau(5.0), "tau_R=5");
        assertClose(10.0 / 11.0, boundedTau(10.0), "tau_R=10");
        assertClose(20.0 / 21.0, boundedTau(20.0), "tau_R=20");
        assertClose(50.0 / 51.0, boundedTau(50.0), "tau_R=50");
    }

    private static void verifyRequiredAndGridStates() {
        for (long[] state : STATES) {
            for (double tauR : LEGACY_TAUS) {
                assertEquivalent(state[0], state[1], tauR);
            }
        }
        for (long unresolved = 0; unresolved <= 1_000; unresolved++) {
            for (long completed = 0; completed <= 1_000; completed++) {
                for (double tauR : LEGACY_TAUS) {
                    assertEquivalent(unresolved, completed, tauR);
                }
            }
        }
    }

    private static void verifyFullyRelaxedEndpoint() {
        for (long[] state : STATES) {
            double rhoB = SpadeWatermarkGenerator.boundedRho(state[0], state[1]);
            // The mathematical value is < 1 for every finite state. At artificial
            // counts near Long.MAX_VALUE, IEEE-754 may round it to exactly 1.0;
            // the fully relaxed endpoint must still pass.
            if (!(rhoB <= 1.0)) {
                throw new AssertionError("tau_B=1 must pass finite state U=" + state[0] + ", C=" + state[1]);
            }
        }
    }

    private static void verifyConfigurationCompatibility() {
        StreamSpanConfig defaults = new StreamSpanConfig();
        assertClose(0.5, defaults.rmsdThresholdTauB, "bounded canonical default");
        assertClose(1.0, defaults.rmsdThresholdTau, "legacy default");

        StreamSpanConfig legacy = StreamSpanConfig.fromArgsAndProps(
                new String[]{"--rmsd-tau", "1"}, null);
        assertClose(0.5, legacy.rmsdThresholdTauB, "legacy CLI conversion");

        StreamSpanConfig bounded = StreamSpanConfig.fromArgsAndProps(
                new String[]{"--rmsd-tau-b", "0.5"}, null);
        assertClose(0.5, bounded.rmsdThresholdTauB, "bounded CLI");
    }

    private static void assertEquivalent(long unresolved, long completed, double tauR) {
        // When completed spans C >= 1, U / (U + C) <= tau_R / (1 + tau_R) is mathematically
        // identical to U / C <= tau_R. When C == 0 and U > 0, the SPADE paper formula
        // evaluates to rho = U / max(U + 0, 1) = 1.0 (100% unresolved queue backlog).
        double rhoB = SpadeWatermarkGenerator.boundedRho(unresolved, completed);
        if (completed == 0L) {
            if (unresolved == 0L) {
                assertClose(0.0, rhoB, "U=0, C=0 must yield rho=0");
            } else {
                assertClose(1.0, rhoB, "U>0, C=0 must yield rho=1.0 (100% unresolved)");
            }
            return;
        }
        double denominator = (double) completed;
        boolean oldPass = ((double) unresolved / denominator) <= tauR;
        boolean newPass = rhoB <= boundedTau(tauR);
        if (oldPass != newPass) {
            throw new AssertionError("Decision mismatch U=" + unresolved + ", C=" + completed
                    + ", tau_R=" + tauR + ", rho_B=" + rhoB);
        }
    }

    private static double boundedTau(double tauR) {
        return StreamSpanConfig.legacyTauRToBoundedTauB(tauR);
    }

    private static void assertClose(double expected, double actual, String label) {
        if (Math.abs(expected - actual) > 1.0e-12) {
            throw new AssertionError(label + ": expected=" + expected + ", actual=" + actual);
        }
    }
}
