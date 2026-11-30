/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe, lock-free {@link Sketch} accumulator for one timeseries: application threads record
 * observations while a flushing thread periodically drains them.
 *
 * <pre>{@code
 * SketchRecorder latency = new SketchRecorder();   // kept per timeseries
 * latency.add(12.5);                               // any thread, on every observation
 *
 * Sketch scratch = new Sketch();                   // owned by the flushing thread
 * latency.drainTo(scratch);                        // takes everything recorded so far
 * client.distribution("req.latency", scratch, ts, tags);
 * }</pre>
 *
 * <p>Recording never blocks: it updates the observation's bin, the sum and, when needed, the
 * minimum and maximum with atomic operations. Bins are striped per thread once threads collide on
 * one, see {@link AtomicBins}.
 *
 * <p>Bin counts are exact: every observation is counted in exactly one drain, and the count of a
 * drained sketch always matches its bins. The sum of an observation recorded while a drain is in
 * progress may be reported in the previous or next drain instead. Its minimum and maximum may be
 * replaced by an estimate from the bins, within the sketch's relative accuracy, so that the minimum
 * and maximum of a drained sketch always fall in its lowest and highest bins.
 */
public final class SketchRecorder {
    private static final long posInfBits = Double.doubleToRawLongBits(Double.POSITIVE_INFINITY);
    private static final long negInfBits = Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY);
    private static final long zeroBits = Double.doubleToRawLongBits(0.0);

    // Number of sum cells used once threads contend on the sum, and the spacing between them so
    // that each sits on its own 128-byte cache line (Apple silicon; adjacent line pairs on x86).
    private static final int sumCells = 16;
    private static final int sumCellSpacing = 16;

    // Bin counts, indexed like a Sketch.
    private final AtomicBins bins = new AtomicBins(Sketch.indexCount);
    private final AtomicLong minBits = new AtomicLong(posInfBits);
    private final AtomicLong maxBits = new AtomicLong(negInfBits);
    private final AtomicLong sumBase = new AtomicLong(zeroBits);
    private final AtomicReference<AtomicLongArray> sumStripes =
            new AtomicReference<AtomicLongArray>();

    /**
     * Records one observation.
     *
     * @param value the observation.
     * @throws IllegalArgumentException if {@code value} is {@code NaN}.
     */
    public void add(double value) {
        add(value, 1);
    }

    /**
     * Records {@code count} occurrences of an observation, see {@link Sketch#add(double, long)}.
     *
     * @param value the observation.
     * @param count the number of times {@code value} was observed. Nothing is recorded if it is
     *     zero.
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
        // Summary first, bin last: a drain that sees the bin has seen the rest, unless an earlier
        // drain took it.
        updateMin(value);
        updateMax(value);
        addSum(value * count);
        bins.increment(Sketch.indexOf(Sketch.key(value)), count);
    }

    /**
     * Records every observation of {@code other}, for example a sketch a thread filled on its own.
     * {@code other} is not modified, and must not be modified concurrently with this call.
     *
     * @param other the sketch to merge.
     */
    public void merge(Sketch other) {
        if (other.count == 0) {
            return;
        }
        updateMin(other.min);
        updateMax(other.max);
        addSum(other.sum);
        bins.addAll(other);
    }

    /**
     * Moves everything recorded since the previous drain into {@code dst}, replacing what {@code
     * dst} held. Recording can continue concurrently.
     *
     * @param dst the sketch receiving the observations, owned by the caller.
     */
    public void drainTo(Sketch dst) {
        dst.clear();
        final int[] range = new int[2];
        final long count = bins.drainTo(dst, range);
        double min = Double.longBitsToDouble(minBits.getAndSet(posInfBits));
        double max = Double.longBitsToDouble(maxBits.getAndSet(negInfBits));
        final double sum = drainSum();
        if (count == 0) {
            // Observations whose summary is recorded but whose bin is not yet: hand their summary
            // back to the next drain, which will see their bins.
            if (sum != 0) {
                addSum(sum);
            }
            updateMin(min);
            updateMax(max);
            return;
        }
        // Observations recorded while a drain runs can have their summary and their bin taken by
        // different drains, so the minimum and maximum may belong to observations outside these
        // bins, or be missing. Keep them only when they fall in the lowest and highest bins;
        // otherwise estimate them from the bins, within the sketch's relative accuracy.
        final short lowest = Sketch.keyOf(range[0]);
        final short highest = Sketch.keyOf(range[1]);
        final boolean estimatedMin = Sketch.key(min) != lowest;
        final boolean estimatedMax = Sketch.key(max) != highest;
        if (estimatedMin) {
            min = Sketch.value(lowest);
        }
        if (estimatedMax) {
            max = Sketch.value(highest);
        }
        if (min > max) {
            // Only possible with a single bin and one estimate: keep the recorded value.
            if (estimatedMin) {
                min = max;
            } else {
                max = min;
            }
        }
        dst.count = count;
        dst.sum = sum;
        dst.min = min;
        dst.max = max;
    }

    // The steps of add(), package-private so tests can interleave them with drains.

    void increment(short key, long n) {
        bins.increment(Sketch.indexOf(key), n);
    }

    /** Switches to per-thread bin tables. Package-private for tests. */
    void useStripes() {
        bins.useStripes();
    }

    void updateMin(double value) {
        while (true) {
            final long bits = minBits.get();
            if (!(value < Double.longBitsToDouble(bits))) {
                return;
            }
            if (minBits.compareAndSet(bits, Double.doubleToRawLongBits(value))) {
                return;
            }
        }
    }

    void updateMax(double value) {
        while (true) {
            final long bits = maxBits.get();
            if (!(value > Double.longBitsToDouble(bits))) {
                return;
            }
            if (maxBits.compareAndSet(bits, Double.doubleToRawLongBits(value))) {
                return;
            }
        }
    }

    /**
     * Adds to the sum, with a single cell while uncontended, and per-thread cells once a thread
     * loses a race on it.
     */
    void addSum(double value) {
        AtomicLongArray stripes = sumStripes.get();
        if (stripes == null) {
            final long bits = sumBase.get();
            if (sumBase.compareAndSet(bits, plus(bits, value))) {
                return;
            }
            sumStripes.compareAndSet(null, new AtomicLongArray(sumCells * sumCellSpacing));
            stripes = sumStripes.get();
        }
        final int cell = (int) (Thread.currentThread().getId() & (sumCells - 1)) * sumCellSpacing;
        while (true) {
            final long bits = stripes.get(cell);
            if (stripes.compareAndSet(cell, bits, plus(bits, value))) {
                return;
            }
        }
    }

    private double drainSum() {
        double sum = Double.longBitsToDouble(sumBase.getAndSet(zeroBits));
        final AtomicLongArray stripes = sumStripes.get();
        if (stripes != null) {
            for (int i = 0; i < sumCells; i++) {
                sum += Double.longBitsToDouble(stripes.getAndSet(i * sumCellSpacing, zeroBits));
            }
        }
        return sum;
    }

    private static long plus(long bits, double value) {
        return Double.doubleToRawLongBits(Double.longBitsToDouble(bits) + value);
    }
}
