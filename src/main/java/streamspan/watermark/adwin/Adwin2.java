package streamspan.watermark.adwin;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * ADWIN2 (Adaptive Windowing) Concept Drift Detector.
 *
 * Theoretical Foundations:
 * Implements the ADWIN2 algorithm designed by Albert Bifet and Ricard Gavalda.
 * ADWIN2 maintains a variable-length window of recent real-valued observations.
 * Automatically grows the window when data is stationary, and shrinks it when
 * statistically significant concept drift is detected.
 *
 * Data Structure:
 * Uses an exponential histogram of Buckets to achieve O(log W) memory and time complexity,
 * where W is the window width. Each bucket stores capacity (power of 2), running sum, and variance.
 */
public class Adwin2 implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Exponential histogram bucket storing aggregated statistics for 2^k elements.
     */
    public static class Bucket implements Serializable {
        private static final long serialVersionUID = 1L;

        /** Number of individual items represented by this bucket (power of 2) */
        public int capacity;

        /** Sum of values stored in this bucket */
        public double sum;

        /** Cumulative variance within this bucket */
        public double variance;

        /**
         * Bucket constructor.
         *
         * @param capacity Number of items aggregated.
         * @param sum      Sum of elements.
         * @param variance Variance of elements.
         */
        public Bucket(int capacity, double sum, double variance) {
            this.capacity = capacity;
            this.sum = sum;
            this.variance = variance;
        }
    }

    /** List of active exponential histogram buckets, ordered from newest to oldest */
    private List<Bucket> buckets = new ArrayList<>();

    /** Maximum allowed buckets of the same capacity (M = 5 in standard ADWIN2) */
    private int M = 5;

    /** Cumulative count of concept drift events detected */
    private long driftCount = 0;

    /** Cumulative count of bucket merge/compression operations */
    private long compressionCount = 0;

    /** Mean value of the older sub-window at the time of last drift */
    private double lastMu0 = 0.0;

    /** Mean value of the newer sub-window at the time of last drift */
    private double lastMu1 = 0.0;

    /**
     * Default constructor initializing an empty ADWIN2 window.
     */
    public Adwin2() {}

    /**
     * Inserts a new real-valued observation into the sliding window.
     * Appends a new bucket of capacity 1 at the head (newest position)
     * and performs histogram compression to maintain O(log W) size.
     *
     * @param value The numerical observation (e.g. latency, delay, trajectory RMSD).
     */
    public void add(double value) {
        // Insert new unit bucket at position 0 (newest)
        buckets.add(0, new Bucket(1, value, 0.0));
        compress();
    }

    // [UNUSED - COMMENTED OUT]: Alias for add(double) retained for API compatibility with standard stream mining libraries.
    // The active pipeline directly calls add(double).
    /*
    public void insertElement(double value) {
        add(value);
    }
    */

    /**
     * Compresses the exponential bucket histogram.
     *
     * Algorithmic Rule:
     * If there are more than M buckets of the same capacity, the two oldest buckets
     * of that capacity are merged into a single bucket of capacity 2 * cap, combining
     * their sum and pooled variance. This maintains the invariant that bucket capacities
     * increase geometrically, bounding total buckets to O(M * log(W / M)).
     */
    private void compress() {
        int i = 0;
        while (i < buckets.size()) {
            int cap = buckets.get(i).capacity;
            int count = 0;
            int firstIdx = -1;
            for (int j = 0; j < buckets.size(); j++) {
                if (buckets.get(j).capacity == cap) {
                    count++;
                    if (firstIdx == -1) {
                        firstIdx = j;
                    }
                }
            }
            // If count exceeds M, merge the two oldest buckets of this capacity
            if (count > M) {
                int idx1 = firstIdx + count - 2;
                int idx2 = firstIdx + count - 1;
                Bucket b1 = buckets.get(idx1);
                Bucket b2 = buckets.get(idx2);

                double mean1 = b1.sum / b1.capacity;
                double mean2 = b2.sum / b2.capacity;
                double diff = mean1 - mean2;
                // Pooled variance adjustment formula
                double varExtra = (b1.capacity * b2.capacity * diff * diff) / (b1.capacity + b2.capacity);

                Bucket merged = new Bucket(
                    b1.capacity * 2,
                    b1.sum + b2.sum,
                    b1.variance + b2.variance + varExtra
                );

                buckets.remove(idx2);
                buckets.remove(idx1);
                buckets.add(idx1, merged);
                compressionCount++;
            } else {
                i = firstIdx + count;
            }
        }
    }

    /**
     * Evaluates the window for concept drift using Hoeffding-style statistical bounds.
     *
     * Drift Detection Logic:
     * Tests every possible partition of the window into two sub-windows W0 (older) and W1 (newer).
     * If the absolute difference in means |mu0 - mu1| exceeds the statistical threshold epsilonCut:
     *   epsilonCut = sqrt((2 * variance * dd) / m) + (2/3 * dd) / m
     * where:
     *   m = harmonic mean of sub-window sizes
     *   dd = ln(2 * ln(totalWidth) / delta)
     * Then a concept drift is confirmed: the oldest bucket is removed, and testing repeats.
     *
     * @param delta Confidence parameter representing allowable false-alarm error probability bound (0.0 < delta <= 1.0).
     * @return true if statistically significant concept drift was detected; false otherwise.
     */
    public boolean detectDrift(double delta) {
        boolean driftDetected = false;
        boolean changed = true;

        while (changed) {
            changed = false;
            int totalWidth = getTotalWidth();
            if (totalWidth < 2) break;

            int n0 = 0;
            double sum0 = 0.0;
            double totalSum = getTotalSum();

            // Evaluate all possible partition cut points
            for (int i = 0; i < buckets.size() - 1; i++) {
                Bucket b = buckets.get(i);
                n0 += b.capacity;
                sum0 += b.sum;

                int n1 = totalWidth - n0;
                double sum1 = totalSum - sum0;

                if (n0 == 0 || n1 == 0) continue;

                double mu0 = sum0 / n0;
                double mu1 = sum1 / n1;

                // Harmonic mean of sub-window sample sizes
                double m = 1.0 / (1.0 / n0 + 1.0 / n1);
                double dd = Math.log((2.0 * Math.log(totalWidth)) / delta);
                if (dd < 0) dd = 0;

                double totalVar = getTotalVariance();
                // Hoeffding / Bennett adaptive cut threshold
                double epsilonCut = Math.sqrt((2.0 * totalVar * dd) / m) + (2.0 / 3.0 * dd) / m;

                if (Math.abs(mu0 - mu1) > epsilonCut) {
                    driftDetected = true;
                    driftCount++;
                    lastMu0 = mu1;
                    lastMu1 = mu0;
                    // Evict oldest bucket to adapt window to the new distribution
                    buckets.remove(buckets.size() - 1);
                    changed = true;
                    break;
                }
            }
        }
        return driftDetected;
    }

    /**
     * Calculates the total number of items currently tracked in the adaptive window.
     *
     * @return Total window width W (sum of all bucket capacities).
     */
    public int getTotalWidth() {
        int width = 0;
        for (Bucket b : buckets) {
            width += b.capacity;
        }
        return width;
    }

    /**
     * Calculates the cumulative sum of all values stored in the adaptive window.
     *
     * @return Total sum across all buckets.
     */
    public double getTotalSum() {
        double sum = 0.0;
        for (Bucket b : buckets) {
            sum += b.sum;
        }
        return sum;
    }

    /**
     * Calculates the total empirical variance across the entire adaptive window.
     * Combines within-bucket variances with between-bucket mean deviations.
     *
     * @return Population variance across all window items.
     */
    public double getTotalVariance() {
        int totalWidth = getTotalWidth();
        if (totalWidth <= 1) return 0.0;
        double totalMean = getTotalSum() / totalWidth;

        double totalVar = 0.0;
        for (Bucket b : buckets) {
            double mean = b.sum / b.capacity;
            double diff = mean - totalMean;
            totalVar += b.variance + b.capacity * diff * diff;
        }
        return totalVar / totalWidth;
    }

    // [UNUSED - COMMENTED OUT]: Diagnostic getters not queried in the active streaming pipeline
    /*
    public int getBucketCount() { return buckets.size(); }
    public long getDriftCount() { return driftCount; }
    public long getCompressionCount() { return compressionCount; }
    public double getLastMu0() { return lastMu0; }
    public double getLastMu1() { return lastMu1; }
    */
}
