/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.Arrays;

/**
 * Reusable DDSketch builder. Populates sum, min, max, count and distribution bins from
 * observations.
 *
 * <p>A sketch can be filled in two ways:
 *
 * <ul>
 *   <li>{@link #build} replaces the content with a batch of collected observations.
 *   <li>{@link #add} and {@link #merge} accumulate into the existing content, so applications can
 *       maintain a sketch per timeseries as observations happen instead of collecting values, and
 *       {@link #clear} it after each flush.
 * </ul>
 *
 * <p>Both give the same bins for the same observations, regardless of the order they are added in.
 *
 * <p>This implementation maintains at most 4096 bins with 64-bit counters.
 *
 * <p>Prioritizes accuracy of higher key bins (higher percentiles) over lower ones when the number
 * of bins exceeds the limit.
 *
 * <p>Not thread safe.
 */
public class Sketch {
    static final double gamma = 130.0 / 128;
    static final double minValue = 1e-9;
    static final double logGamma = Math.log(gamma);
    static final int bias = 1 - (int) (Math.floor(Math.log(minValue) / logGamma));
    static final short posInfKey = (1 << 15) - 1;
    static final short negInfKey = -posInfKey;
    static final int binLimit = 4096;

    // Growable ring buffer up to binLimit elements.
    short[] binKeys = new short[0];
    long[] binCounts = new long[0];
    int size;
    int head;

    private double[] values = new double[0];

    double min;
    double max;
    double sum;
    long count;

    static short key(double value) {
        if (value < 0) {
            return (short) -key(-value);
        }

        if (value < minValue) {
            return 0;
        }

        // Compare as a double: casting first overflows for infinity.
        final double key = Math.rint(Math.log(value) / logGamma) + bias;
        if (key > posInfKey) {
            return posInfKey;
        }
        return (short) key;
    }

    /** Receives (key, count) pairs from {@link #bins(BinConsumer)}. */
    public interface BinConsumer {
        /**
         * Process one sketch bin.
         *
         * @param key a value that specifies the range of observations counted in this bin.
         * @param count number of observations in the bin.
         */
        void consumeBin(short key, long count);
    }

    /**
     * @return the number of populated bins fed to {@link #bins(BinConsumer)}.
     */
    public int size() {
        return size;
    }

    /**
     * Feeds each populated bin to {@code consumer} in order.
     *
     * @param consumer a consumer to feed sketch bins to.
     */
    public void bins(BinConsumer consumer) {
        int idx = head;
        for (int i = 0; i < size; i++) {
            consumer.consumeBin(binKeys[idx], binCounts[idx]);
            idx++;
            if (idx == binKeys.length) {
                idx = 0;
            }
        }
    }

    /**
     * @return the minimum observation in the sketch, or {@code 0} if the sketch is empty.
     */
    public double min() {
        return min;
    }

    /**
     * @return the maximum observation in the sketch, or {@code 0} if the sketch is empty.
     */
    public double max() {
        return max;
    }

    /**
     * @return the sum of observations in the sketch.
     */
    public double sum() {
        return sum;
    }

    /**
     * @return the total count of observations represented by the sketch.
     */
    public long count() {
        return count;
    }

    /**
     * Builds the sketch from the given values.
     *
     * @param observations the observations to include in the sketch.
     * @param sampleRate the sampling rate used to collect {@code observations}, in {@code (0, 1]}.
     *     Each observation is weighted by {@code 1 / sampleRate} when accumulating counts and sums.
     *     Rates below ~1.08e-19 saturate the per-observation weight; bin counts and the total
     *     {@code count} field saturate at {@link Long#MAX_VALUE} on overflow.
     * @throws IllegalArgumentException if {@code sampleRate} is {@code NaN}, not positive, or
     *     greater than 1.
     */
    public void build(long[] observations, double sampleRate) {
        validateSampleRate(sampleRate);
        reset();
        if (observations == null || observations.length == 0) {
            return;
        }
        ensureCapacity(observations.length);
        for (int i = 0; i < observations.length; i++) {
            values[i] = observations[i];
        }
        buildInner(observations.length, sampleRate);
    }

    /**
     * Builds the sketch from the given values.
     *
     * @param observations the observations to include in the sketch.
     * @param sampleRate the sampling rate used to collect {@code observations}, in {@code (0, 1]}.
     *     Each observation is weighted by {@code 1 / sampleRate} when accumulating counts and sums.
     *     Rates below ~1.08e-19 saturate the per-observation weight; bin counts and the total
     *     {@code count} field saturate at {@link Long#MAX_VALUE} on overflow.
     * @throws IllegalArgumentException if {@code sampleRate} is {@code NaN}, not positive, or
     *     greater than 1.
     */
    public void build(double[] observations, double sampleRate) {
        validateSampleRate(sampleRate);
        reset();
        if (observations == null || observations.length == 0) {
            return;
        }
        ensureCapacity(observations.length);
        System.arraycopy(observations, 0, values, 0, observations.length);
        buildInner(observations.length, sampleRate);
    }

    /** Removes every observation from the sketch, so it can be reused for the next interval. */
    public void clear() {
        reset();
    }

    /**
     * Adds one observation to the sketch, keeping its existing content.
     *
     * @param value the observation.
     * @throws IllegalArgumentException if {@code value} is {@code NaN}.
     */
    public void add(double value) {
        add(value, 1);
    }

    /**
     * Adds {@code count} occurrences of an observation to the sketch, keeping its existing content.
     *
     * <p>This can be used to weight sampled observations by the inverse of their sample rate, or to
     * import a histogram from another library, adding each of its buckets as a representative value
     * and the bucket count.
     *
     * @param value the observation.
     * @param count the number of times {@code value} was observed. Nothing is added if it is zero.
     *     The sketch count and bin counts saturate at {@link Long#MAX_VALUE} on overflow.
     * @throws IllegalArgumentException if {@code value} is {@code NaN} or {@code count} is
     *     negative.
     */
    public void add(double value, long count) {
        if (Double.isNaN(value)) {
            throw new IllegalArgumentException("value is NaN");
        }
        if (count < 0) {
            throw new IllegalArgumentException("count is negative");
        }
        if (count == 0) {
            return;
        }
        addSummary(value, value, value * count, count);
        insert(key(value), count);
    }

    /**
     * Adds every observation of {@code other} to this sketch, keeping its existing content. {@code
     * other} is not modified.
     *
     * @param other the sketch to merge into this one.
     */
    public void merge(Sketch other) {
        if (other.count == 0) {
            return;
        }

        // Snapshot the other bins first, which also makes merging a sketch into itself safe.
        final int otherSize = other.size;
        final short[] otherKeys = new short[otherSize];
        final long[] otherCounts = new long[otherSize];
        other.bins(
                new BinConsumer() {
                    int i;

                    @Override
                    public void consumeBin(short key, long count) {
                        otherKeys[i] = key;
                        otherCounts[i] = count;
                        i++;
                    }
                });
        addSummary(other.min, other.max, other.sum, other.count);

        unwrap();
        final short[] keys = new short[size + otherSize];
        final long[] counts = new long[size + otherSize];
        int n = 0;
        int i = 0;
        int j = 0;
        while (i < size || j < otherSize) {
            if (j == otherSize || (i < size && binKeys[i] < otherKeys[j])) {
                keys[n] = binKeys[i];
                counts[n++] = binCounts[i++];
            } else if (i == size || otherKeys[j] < binKeys[i]) {
                keys[n] = otherKeys[j];
                counts[n++] = otherCounts[j++];
            } else {
                keys[n] = binKeys[i];
                counts[n++] = satAdd(binCounts[i++], otherCounts[j++]);
            }
        }

        // Fold the lowest bins into the lowest remaining one, as build() and insert() do.
        int start = 0;
        if (n > binLimit) {
            start = n - binLimit;
            for (int k = 0; k < start; k++) {
                counts[start] = satAdd(counts[start], counts[k]);
            }
        }
        size = n - start;
        binKeys = Arrays.copyOfRange(keys, start, n);
        binCounts = Arrays.copyOfRange(counts, start, n);
    }

    private void addSummary(double min, double max, double sum, long count) {
        if (this.count == 0) {
            this.min = min;
            this.max = max;
        } else {
            this.min = Math.min(this.min, min);
            this.max = Math.max(this.max, max);
        }
        this.sum += sum;
        this.count = satAdd(this.count, count);
    }

    /**
     * Adds count to the bin for key, keeping bins sorted. When the bin limit is reached, the lowest
     * bins are folded into the lowest remaining one, which gives the same result as {@link
     * #buildInner} for the same set of keys.
     */
    private void insert(short key, long count) {
        unwrap();
        final int found = Arrays.binarySearch(binKeys, 0, size, key);
        if (found >= 0) {
            binCounts[found] = satAdd(binCounts[found], count);
            return;
        }
        final int pos = -found - 1;

        if (size < binLimit) {
            if (size == binKeys.length) {
                final int cap = Math.min(binLimit, Math.max(4, size * 2));
                binKeys = Arrays.copyOf(binKeys, cap);
                binCounts = Arrays.copyOf(binCounts, cap);
            }
            System.arraycopy(binKeys, pos, binKeys, pos + 1, size - pos);
            System.arraycopy(binCounts, pos, binCounts, pos + 1, size - pos);
            binKeys[pos] = key;
            binCounts[pos] = count;
            size++;
            return;
        }

        if (pos == 0) {
            // Below every bin: fold into the lowest one.
            binCounts[0] = satAdd(binCounts[0], count);
            return;
        }
        if (pos == 1) {
            // The new bin becomes the lowest: it takes over the lowest bin's count.
            binKeys[0] = key;
            binCounts[0] = satAdd(binCounts[0], count);
            return;
        }
        // Fold the lowest bin into the next one, then make room for the new bin below pos.
        binCounts[1] = satAdd(binCounts[1], binCounts[0]);
        System.arraycopy(binKeys, 1, binKeys, 0, pos - 1);
        System.arraycopy(binCounts, 1, binCounts, 0, pos - 1);
        binKeys[pos - 1] = key;
        binCounts[pos - 1] = count;
    }

    /** Rotates the ring buffer left by build() so that bins start at index 0. */
    private void unwrap() {
        if (head == 0) {
            return;
        }
        final short[] keys = new short[binKeys.length];
        final long[] counts = new long[binCounts.length];
        final int tail = binKeys.length - head;
        System.arraycopy(binKeys, head, keys, 0, tail);
        System.arraycopy(binKeys, 0, keys, tail, head);
        System.arraycopy(binCounts, head, counts, 0, tail);
        System.arraycopy(binCounts, 0, counts, tail, head);
        binKeys = keys;
        binCounts = counts;
        head = 0;
    }

    private static void validateSampleRate(double sampleRate) {
        if (Double.isNaN(sampleRate) || sampleRate <= 0 || sampleRate > 1) {
            throw new IllegalArgumentException("sampleRate is out of range");
        }
    }

    private void buildInner(int length, double sampleRate) {
        Arrays.sort(values, 0, length);

        final long sampleSize = (long) (1 / sampleRate);
        min = values[0];
        max = values[length - 1];
        count = satMul(sampleSize, length);

        short topKey = negInfKey - 1;
        long topCount = 0;

        for (int i = 0; i < length; i++) {
            double val = values[i];
            sum += val / sampleRate;

            short key = key(val);

            if (key == topKey) {
                topCount = satAdd(topCount, sampleSize);
            } else {
                if (topCount > 0) {
                    append(topKey, topCount);
                }
                topKey = key;
                topCount = sampleSize;
            }
        }

        append(topKey, topCount);
    }

    private void ensureCapacity(int needed) {
        if (values.length < needed) {
            values = new double[needed];
        }
    }

    private void reset() {
        min = 0;
        max = 0;
        sum = 0;
        count = 0;
        size = 0;
        head = 0;
    }

    private void append(short key, long count) {
        if (size >= binLimit) {
            int next = head + 1;
            if (next == binLimit) {
                next = 0;
            }
            binCounts[next] = satAdd(binCounts[next], binCounts[head]);
            binKeys[head] = key;
            binCounts[head] = count;
            head = next;
            return;
        }

        if (size == binKeys.length) {
            // The ring buffer below wraps at binLimit, so the arrays must not grow past it. They
            // can
            // have any size up to it after merge().
            int cap = Math.min(binLimit, Math.max(4, size * 2));
            binKeys = Arrays.copyOf(binKeys, cap);
            binCounts = Arrays.copyOf(binCounts, cap);
        }
        binKeys[size] = key;
        binCounts[size] = count;
        size++;
    }

    // a >= 0 && b >= 0
    private static long satAdd(long a, long b) {
        long r = a + b;
        if (r < 0) {
            r = Long.MAX_VALUE;
        }
        return r;
    }

    // a >= 0 && b >= 0
    private static long satMul(long a, long b) {
        long r = a * b;
        if ((a > Integer.MAX_VALUE || b > Integer.MAX_VALUE) && a != 0 && r / a != b) {
            r = Long.MAX_VALUE;
        }
        return r;
    }
}
