package core.watermark;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Full canonical ADWIN2 drift detector.
 * Implements exponential-histogram buckets and exact variance tracking
 * as described in the original ADWIN2 paper (2007) for accurate comparison.
 */
public class Adwin2 implements Serializable {
    private static final long serialVersionUID = 1L;

    public static class Bucket implements Serializable {
        private static final long serialVersionUID = 1L;
        public final int capacity;
        public double sum;
        public double variance;

        public Bucket(int capacity, double sum, double variance) {
            this.capacity = capacity;
            this.sum = sum;
            this.variance = variance;
        }
    }

    private final List<Bucket> buckets = new ArrayList<>();
    private final int M = 5; // Max buckets per capacity (standard ADWIN2)

    // Statistics for benchmarking
    private long driftCount = 0;
    private long compressionCount = 0;
    private double lastMu0 = 0.0;
    private double lastMu1 = 0.0;

    public void add(double value) {
        // Insert new bucket at head (index 0)
        buckets.add(0, new Bucket(1, value, 0.0));
        compress();
    }

    private void compress() {
        int i = 0;
        while (i < buckets.size()) {
            int capacity = buckets.get(i).capacity;
            int count = 0;
            int firstIdx = -1;

            for (int j = 0; j < buckets.size(); j++) {
                if (buckets.get(j).capacity == capacity) {
                    count++;
                    if (firstIdx == -1) {
                        firstIdx = j;
                    }
                }
            }

            if (count > M) {
                // Merge the two oldest buckets of this capacity (at the end of the group)
                int idx1 = firstIdx + count - 2;
                int idx2 = firstIdx + count - 1;

                Bucket b1 = buckets.get(idx1);
                Bucket b2 = buckets.get(idx2);

                double u1 = b1.sum / b1.capacity;
                double u2 = b2.sum / b2.capacity;
                // Incremental variance calculation for merging two groups
                double incVariance = (double) b1.capacity * b2.capacity * (u1 - u2) * (u1 - u2) / (b1.capacity + b2.capacity);

                Bucket merged = new Bucket(b1.capacity * 2, b1.sum + b2.sum, b1.variance + b2.variance + incVariance);

                buckets.remove(idx2);
                buckets.remove(idx1);

                buckets.add(idx1, merged);
                compressionCount++;
            } else {
                i = firstIdx + count;
            }
        }
    }

    public double getTotalVariance() {
        int n = getTotalWidth();
        if (n <= 1) {
            return 0.0;
        }
        double totalSum = getTotalSum();
        double totalMean = totalSum / n;
        double ssd = 0.0;
        for (Bucket b : buckets) {
            double u = b.sum / b.capacity;
            double diff = u - totalMean;
            // Var(X) = (Sum(ssd_i) + Sum(n_i * (mu_i - mu_total)^2)) / N
            ssd += b.variance + b.capacity * diff * diff;
        }
        return ssd / n;
    }

    public boolean detectDrift(double delta) {
        boolean driftDetected = false;
        boolean checkAgain = true;

        while (checkAgain) {
            checkAgain = false;
            int n = getTotalWidth();
            if (n < 2) {
                break;
            }

            int n1 = 0;
            double sum1 = 0.0;
            double totalSum = getTotalSum();

            for (int k = 0; k < buckets.size() - 1; k++) {
                Bucket b = buckets.get(k);
                n1 += b.capacity;
                sum1 += b.sum;

                int n0 = n - n1;
                double sum0 = totalSum - sum1;

                if (n0 == 0 || n1 == 0) {
                    continue;
                }

                double mu1 = sum1 / n1;
                double mu0 = sum0 / n0;

                // m is the harmonic mean of n0 and n1
                double m = 1.0 / (1.0 / n0 + 1.0 / n1);
                
                // dd relates to the confidence parameter
                double dd = Math.log(2.0 * Math.log(n) / delta);
                if (dd < 0) {
                    dd = 0.0;
                }
                double v = getTotalVariance();
                
                // Bernstein bound as per ADWIN2 paper (Eq. 3 in original paper)
                double epsilon = Math.sqrt(2.0 * v * dd / m) + (2.0 / 3.0) * dd / m;

                if (Math.abs(mu1 - mu0) > epsilon) {
                    driftDetected = true;
                    driftCount++;
                    lastMu0 = mu0;
                    lastMu1 = mu1;

                    // Shrink window by removing the oldest bucket at tail
                    buckets.remove(buckets.size() - 1);
                    checkAgain = true;
                    break;
                }
            }
        }
        return driftDetected;
    }

    public int getTotalWidth() {
        int width = 0;
        for (Bucket b : buckets) {
            width += b.capacity;
        }
        return width;
    }

    public double getTotalSum() {
        double sum = 0.0;
        for (Bucket b : buckets) {
            sum += b.sum;
        }
        return sum;
    }

    public int getBucketCount() {
        return buckets.size();
    }

    public long getDriftCount() {
        return driftCount;
    }

    public long getCompressionCount() {
        return compressionCount;
    }

    public double getLastMu0() {
        return lastMu0;
    }

    public double getLastMu1() {
        return lastMu1;
    }
}
