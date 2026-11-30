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
 * <p>Bin counts are kept in pages of {@value #pageSize} counters indexed by key, allocated as
 * observations reach them, so adding an observation takes constant time. At most {@value #binLimit}
 * bins are reported, with 64-bit counters: when more are populated, {@link #bins} folds the lowest
 * ones into the lowest reported bin, prioritizing the accuracy of higher percentiles.
 *
 * <p>Not thread safe: see {@link SketchRecorder} to record from several threads.
 */
public class Sketch {
    static final double gamma = 130.0 / 128;
    static final double minValue = 1e-9;
    static final double logGamma = Math.log(gamma);
    static final int bias = 1 - (int) (Math.floor(Math.log(minValue) / logGamma));
    static final short posInfKey = (1 << 15) - 1;
    static final short negInfKey = -posInfKey;
    static final int binLimit = 4096;

    // Keys span [negInfKey, posInfKey]; index = key - keyOffset is in [1, 65535].
    static final int keyOffset = Short.MIN_VALUE;
    static final int pageBits = 8;
    static final int pageSize = 1 << pageBits;
    static final int pageCount = 1 << (16 - pageBits);

    long[][] pages = new long[pageCount][];
    // Number of non-zero bins.
    int populated;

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

    /**
     * Returns a value that maps to {@code key}, the inverse of {@link #key} up to the bin width.
     */
    static double value(short key) {
        if (key < 0) {
            return -value((short) -key);
        }
        if (key == 0) {
            return 0;
        }
        if (key == posInfKey) {
            return Double.POSITIVE_INFINITY;
        }
        // The center of the lowest bins falls below minValue, which would map back to key 0.
        return Math.max(minValue, Math.exp((key - bias) * logGamma));
    }

    /** Returns the key of the bin at the given page and position. */
    static short keyAt(int page, int pos) {
        return (short) (((page << pageBits) | pos) + keyOffset);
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
        return Math.min(populated, binLimit);
    }

    /**
     * Feeds each populated bin to {@code consumer} in increasing key order. When more than {@value
     * #binLimit} bins are populated, the lowest ones are folded into the lowest bin fed.
     *
     * @param consumer a consumer to feed sketch bins to.
     */
    public void bins(BinConsumer consumer) {
        int fold = populated - binLimit;
        long folded = 0;
        for (int p = 0; p < pageCount; p++) {
            final long[] page = pages[p];
            if (page == null) {
                continue;
            }
            for (int i = 0; i < pageSize; i++) {
                long c = page[i];
                if (c == 0) {
                    continue;
                }
                if (fold > 0) {
                    folded = satAdd(folded, c);
                    fold--;
                    continue;
                }
                if (folded != 0) {
                    c = satAdd(c, folded);
                    folded = 0;
                }
                consumer.consumeBin(keyAt(p, i), c);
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
        clear();
        if (observations == null || observations.length == 0) {
            return;
        }
        final long weight = (long) (1 / sampleRate);
        double lo = observations[0];
        double hi = lo;
        for (int i = 0; i < observations.length; i++) {
            final double val = observations[i];
            lo = Math.min(lo, val);
            hi = Math.max(hi, val);
            sum += val / sampleRate;
            increment(key(val), weight);
        }
        setSummary(lo, hi, observations.length, weight);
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
        clear();
        if (observations == null || observations.length == 0) {
            return;
        }
        final long weight = (long) (1 / sampleRate);
        double lo = observations[0];
        double hi = lo;
        for (int i = 0; i < observations.length; i++) {
            final double val = observations[i];
            lo = Math.min(lo, val);
            hi = Math.max(hi, val);
            sum += val / sampleRate;
            increment(key(val), weight);
        }
        setSummary(lo, hi, observations.length, weight);
    }

    private void setSummary(double lo, double hi, int length, long weight) {
        min = lo;
        max = hi;
        count = satMul(weight, length);
    }

    /** Removes every observation from the sketch, so it can be reused for the next interval. */
    public void clear() {
        if (populated > 0) {
            for (long[] page : pages) {
                if (page != null) {
                    Arrays.fill(page, 0);
                }
            }
        }
        populated = 0;
        min = 0;
        max = 0;
        sum = 0;
        count = 0;
    }

    /**
     * Moves the content of this sketch into {@code dst}, replacing what {@code dst} held, and
     * leaves this sketch empty.
     *
     * <p>This swaps internal buffers and does not allocate: draining into the same {@code dst}
     * every interval reuses its buffers.
     *
     * @param dst the sketch receiving the content.
     * @throws IllegalArgumentException if {@code dst} is this sketch.
     */
    public void drainTo(Sketch dst) {
        if (dst == this) {
            throw new IllegalArgumentException("cannot drain a sketch into itself");
        }
        final long[][] dstPages = dst.pages;
        final int dstPopulated = dst.populated;
        dst.pages = pages;
        dst.populated = populated;
        dst.min = min;
        dst.max = max;
        dst.sum = sum;
        dst.count = count;
        pages = dstPages;
        populated = dstPopulated;
        clear();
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
        increment(key(value), count);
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
        addSummary(other.min, other.max, other.sum, other.count);
        // Reads each bin of other before updating it, so merging a sketch into itself works too.
        for (int p = 0; p < pageCount; p++) {
            final long[] page = other.pages[p];
            if (page == null) {
                continue;
            }
            for (int i = 0; i < pageSize; i++) {
                final long c = page[i];
                if (c != 0) {
                    increment(keyAt(p, i), c);
                }
            }
        }
    }

    void addSummary(double min, double max, double sum, long count) {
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

    /** Adds n, which must be positive, to the bin for key. */
    void increment(short key, long n) {
        final int index = key - keyOffset;
        final int p = index >>> pageBits;
        long[] page = pages[p];
        if (page == null) {
            page = new long[pageSize];
            pages[p] = page;
        }
        final int i = index & (pageSize - 1);
        final long c = page[i];
        if (c == 0) {
            populated++;
        }
        page[i] = satAdd(c, n);
    }

    private static void validateSampleRate(double sampleRate) {
        if (Double.isNaN(sampleRate) || sampleRate <= 0 || sampleRate > 1) {
            throw new IllegalArgumentException("sampleRate is out of range");
        }
    }

    // a >= 0 && b >= 0
    static long satAdd(long a, long b) {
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
