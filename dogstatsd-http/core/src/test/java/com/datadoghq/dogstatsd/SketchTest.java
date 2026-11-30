/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import static com.datadoghq.dogstatsd.Sketch.key;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

public class SketchTest {
    Sketch s = new Sketch();

    void assertBins(final short[] expectedKeys, final long[] expectedCounts) {
        assertEquals(expectedKeys.length, expectedCounts.length);
        assertEquals(expectedKeys.length, s.size());
        final int[] i = {0};
        s.bins(
                new Sketch.BinConsumer() {
                    @Override
                    public void consumeBin(short key, long count) {
                        assertEquals(expectedKeys[i[0]], key);
                        assertEquals(expectedCounts[i[0]], count);
                        i[0]++;
                    }
                });
        assertEquals(i[0], s.size());
    }

    static List<long[]> binsOf(Sketch sketch) {
        final List<long[]> bins = new ArrayList<>();
        sketch.bins(
                new Sketch.BinConsumer() {
                    @Override
                    public void consumeBin(short key, long count) {
                        bins.add(new long[] {key, count});
                    }
                });
        return bins;
    }

    static void assertSameSketch(Sketch expected, Sketch actual) {
        assertSameSketch(expected, actual, 0);
    }

    /**
     * Sums depend on the order observations are added in, so they are compared with sumDelta.
     * Everything else must match exactly.
     */
    static void assertSameSketch(Sketch expected, Sketch actual, double sumDelta) {
        assertEquals(expected.min(), actual.min(), 0);
        assertEquals(expected.max(), actual.max(), 0);
        assertEquals(expected.count(), actual.count());
        assertSameBins(expected, actual);
        assertEquals(expected.sum(), actual.sum(), sumDelta);
    }

    static void assertSameBins(Sketch expected, Sketch actual) {
        assertEquals(expected.size(), actual.size());
        final List<long[]> e = binsOf(expected);
        final List<long[]> a = binsOf(actual);
        for (int i = 0; i < e.size(); i++) {
            assertArrayEquals("bin " + i, e.get(i), a.get(i));
        }
    }

    /** A bound on the rounding error of summing values in any order. */
    static double sumDelta(double[] values) {
        double abs = 0;
        for (double v : values) {
            abs += Math.abs(v);
        }
        return abs * values.length * Math.ulp(1.0);
    }

    /** Values spanning more distinct keys than the bin limit, on both sides of zero. */
    static double[] overflowingValues() {
        double[] values = new double[Sketch.binLimit + 100];
        double val = 1;
        for (int i = 0; i < values.length / 2; i++) {
            val = Math.max(val + 1, Math.ceil(val * Sketch.gamma));
            values[2 * i] = val;
            values[2 * i + 1] = -val;
        }
        return values;
    }

    static double[] shuffled(double[] values, long seed) {
        final List<Double> l = new ArrayList<>();
        for (double v : values) {
            l.add(v);
        }
        Collections.shuffle(l, new Random(seed));
        final double[] out = new double[values.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = l.get(i);
        }
        return out;
    }

    @Test
    public void addMatchesBuild() {
        final double[] values = {4, 2, 3.5, 1, 0, 3, -1, -2, 1e-12, 1000, 2, 2};
        final Sketch built = new Sketch();
        built.build(values, 1);
        for (double v : shuffled(values, 1)) {
            s.add(v);
        }
        assertSameSketch(built, s, sumDelta(values));
    }

    @Test
    public void addOverflowingMatchesBuildInAnyOrder() {
        final double[] values = overflowingValues();
        final Sketch built = new Sketch();
        built.build(values, 1);
        assertEquals(Sketch.binLimit, built.size());
        for (long seed = 0; seed < 5; seed++) {
            s.clear();
            for (double v : shuffled(values, seed)) {
                s.add(v);
            }
            assertSameSketch(built, s, sumDelta(values));
        }
    }

    @Test
    public void addWithCountMatchesSampledBuild() {
        final Sketch built = new Sketch();
        built.build(new double[] {5, 7, 5}, 0.25);
        s.add(5, 8);
        s.add(7, 4);
        s.add(9, 0);
        assertSameSketch(built, s);
    }

    @Test
    public void addAfterBuildKeepsContent() {
        final double[] values = overflowingValues();
        final Sketch built = new Sketch();
        built.build(values, 1);

        // Build leaves its bin ring buffer rotated once it overflows; add must cope with it.
        final double[] firstHalf = Arrays.copyOfRange(values, 0, values.length - 10);
        s.build(firstHalf, 1);
        for (int i = values.length - 10; i < values.length; i++) {
            s.add(values[i]);
        }
        assertSameSketch(built, s, sumDelta(values));
    }

    @Test
    public void addRejectsInvalidArguments() {
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        s.add(Double.NaN);
                    }
                });
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        s.add(1, -1);
                    }
                });
        assertEquals(0, s.count());
    }

    @Test
    public void addSaturatesCounts() {
        s.add(1, Long.MAX_VALUE - 1);
        s.add(1, 10);
        assertEquals(Long.MAX_VALUE, s.count());
        assertBins(new short[] {key(1)}, new long[] {Long.MAX_VALUE});
    }

    @Test
    public void clearEmptiesTheSketch() {
        s.add(3);
        s.add(-4);
        s.clear();
        assertEquals(0, s.min(), 0);
        assertEquals(0, s.max(), 0);
        assertEquals(0, s.sum(), 0);
        assertEquals(0, s.count());
        assertBins(new short[] {}, new long[] {});

        s.add(7);
        assertEquals(7, s.min(), 0);
        assertEquals(7, s.max(), 0);
    }

    @Test
    public void mergeMatchesBuild() {
        final double[] values = overflowingValues();
        final Sketch built = new Sketch();
        built.build(values, 1);

        final double[] mixed = shuffled(values, 42);
        final Sketch a = new Sketch();
        final Sketch b = new Sketch();
        a.build(Arrays.copyOfRange(mixed, 0, mixed.length / 3), 1);
        for (int i = mixed.length / 3; i < mixed.length; i++) {
            b.add(mixed[i]);
        }
        s.merge(a);
        s.merge(b);
        assertSameSketch(built, s, sumDelta(values));

        // merge leaves its argument alone
        final Sketch a2 = new Sketch();
        a2.build(Arrays.copyOfRange(mixed, 0, mixed.length / 3), 1);
        assertSameSketch(a2, a);
    }

    @Test
    public void buildOverflowingAfterMerge() {
        // merge() leaves bin arrays sized to its result, which is not a power of two.
        final Sketch small = new Sketch();
        small.build(new double[] {1, 2, 3}, 1);
        s.merge(small);

        final double[] values = overflowingValues();
        s.build(values, 1);
        final Sketch built = new Sketch();
        built.build(values, 1);
        assertSameSketch(built, s);
    }

    @Test
    public void addInfinities() {
        s.add(Double.POSITIVE_INFINITY);
        s.add(Double.NEGATIVE_INFINITY);
        assertBins(new short[] {Sketch.negInfKey, Sketch.posInfKey}, new long[] {1, 1});
    }

    @Test
    public void drainToMovesContentAndEmptiesSource() {
        s.add(3);
        s.add(-4, 2);
        final Sketch expected = new Sketch();
        expected.merge(s);

        final Sketch dst = new Sketch();
        dst.add(100);
        s.drainTo(dst);
        assertSameSketch(expected, dst);
        assertEquals(0, s.count());
        assertEquals(0, s.size());

        // Both keep working independently afterwards.
        s.add(7);
        dst.add(8);
        assertEquals(1, s.count());
        assertEquals(4, dst.count());
    }

    @Test
    public void drainToAfterOverflowingBuild() {
        final double[] values = overflowingValues();
        final Sketch expected = new Sketch();
        expected.build(values, 1);
        s.build(values, 1);
        final Sketch dst = new Sketch();
        s.drainTo(dst);
        assertSameSketch(expected, dst);

        // The source got dst's old (empty) buffers and can overflow again.
        s.build(values, 1);
        assertSameSketch(expected, s);
    }

    @Test
    public void drainToItselfIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        s.drainTo(s);
                    }
                });
    }

    @Test
    public void mergeEmpty() {
        s.add(2);
        s.merge(new Sketch());
        assertEquals(1, s.count());

        final Sketch empty = new Sketch();
        empty.merge(s);
        assertSameSketch(s, empty);
    }

    @Test
    public void mergeIntoItselfDoubles() {
        s.build(new double[] {1, 2, 3}, 1);
        s.merge(s);
        final Sketch expected = new Sketch();
        expected.build(new double[] {1, 2, 3}, 0.5);
        assertSameSketch(expected, s);
    }

    @Test
    public void keys() {
        final double oneSmaller = Double.longBitsToDouble(Double.doubleToLongBits(1e-9) - 1);
        assertEquals(32767, key(1e300));
        assertEquals(Sketch.bias, key(1));
        assertEquals(0, key(oneSmaller));
        assertEquals(0, key(0));
        assertEquals(0, key(-oneSmaller));
        assertEquals(-Sketch.bias, key(-1));
        assertEquals(-32767, key(-1e300));
        assertEquals(32767, key(Double.MAX_VALUE));
        assertEquals(32767, key(Double.POSITIVE_INFINITY));
        assertEquals(-32767, key(Double.NEGATIVE_INFINITY));
    }

    @Test
    public void keyMatchesExactKey() {
        final Random rnd = new Random(1);
        for (int n = 0; n < 5_000_000; n++) {
            // Uniform over exponents, from below minValue to above the largest key.
            final double v =
                    Math.exp((rnd.nextDouble() * 2 - 1) * 750) * (rnd.nextBoolean() ? 1 : -1);
            assertEquals("value " + v, Sketch.exactKey(v), key(v));
        }
        for (int k = 1; k < Sketch.posInfKey; k++) {
            // Values right around every rounding boundary, where the estimate is least precise.
            final double boundary = Math.exp((k - 0.5 - Sketch.bias) * Sketch.logGamma);
            double v = boundary;
            for (int ulp = 0; ulp < 4; ulp++) {
                assertEquals("value " + v, Sketch.exactKey(v), key(v));
                assertEquals("value " + -v, Sketch.exactKey(-v), key(-v));
                v = Math.nextUp(v);
            }
            v = boundary;
            for (int ulp = 0; ulp < 4; ulp++) {
                v = Math.nextAfter(v, Double.NEGATIVE_INFINITY);
                assertEquals("value " + v, Sketch.exactKey(v), key(v));
            }
        }
        for (double v :
                new double[] {
                    0,
                    -0.0,
                    1e-9,
                    Double.MIN_VALUE,
                    Double.MIN_NORMAL,
                    1,
                    2,
                    Double.MAX_VALUE,
                    Double.POSITIVE_INFINITY,
                    Double.NEGATIVE_INFINITY
                }) {
            assertEquals("value " + v, Sketch.exactKey(v), key(v));
        }
    }

    @Test
    public void nanAndReservedKeys() {
        // NaN maps to key 0, whatever its sign bit; build() does not reject it.
        final double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
        for (double v : new double[] {Double.NaN, negativeNaN}) {
            assertEquals(0, key(v));
            assertEquals(0, Sketch.exactKey(v));
        }
        s.build(new double[] {1, negativeNaN}, 1);
        assertEquals(2, s.count());
        // Short.MIN_VALUE is never a key: the backend reserves it for non-DDSketch data.
        assertEquals(Short.MIN_VALUE + 1, key(Double.NEGATIVE_INFINITY));
        assertEquals(Short.MIN_VALUE + 1, key(-Double.MAX_VALUE));
    }

    @Test
    public void valueIsTheInverseOfKey() {
        for (double v : new double[] {0, 1e-9, 0.5, 1, 3.7, 1234.5, 1e30, -2, -1e12}) {
            assertEquals(key(v), key(Sketch.value(key(v))));
        }
        assertEquals(Double.POSITIVE_INFINITY, Sketch.value(Sketch.posInfKey), 0);
        assertEquals(Double.NEGATIVE_INFINITY, Sketch.value(Sketch.negInfKey), 0);
    }

    @Test
    public void basic() {
        s.build((long[]) null, 1);
        assertEquals(0, s.min(), 0);
        assertEquals(0, s.max(), 0);
        assertEquals(0, s.sum(), 0);
        assertEquals(0, s.count(), 0);
        assertBins(new short[] {}, new long[] {});

        s.build(new long[] {423, 234}, 0.25);
        assertEquals(234, s.min(), 0);
        assertEquals(423, s.max(), 0);
        assertEquals(2628, s.sum(), 0);
        assertEquals(8, s.count(), 0);
        assertBins(new short[] {1690, 1728}, new long[] {4, 4});

        s.build(new long[] {}, 1);
        assertEquals(0, s.min(), 0);
        assertEquals(0, s.max(), 0);
        assertEquals(0, s.sum(), 0);
        assertEquals(0, s.count(), 0);
        assertBins(new short[] {}, new long[] {});

        final long[] values = new long[] {4, 2, 3, 1, 0, 3, -1, -2};
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        s.build(values, 2);
                    }
                });
    }

    @Test
    public void subIntSampleRate() {
        s.build(new long[] {1, 1}, 1e-15);
        long expected = 2L * (long) (1 / 1e-15);
        assertEquals(expected, s.count());
        assertBins(new short[] {1338}, new long[] {expected});
    }

    @Test
    public void saturatingCount() {
        long[] values = new long[16];
        java.util.Arrays.fill(values, 1);
        s.build(values, 1e-18);
        assertEquals(Long.MAX_VALUE, s.count());
        assertBins(new short[] {1338}, new long[] {Long.MAX_VALUE});
    }

    @Test
    public void saturatingExtremeRate() {
        s.build(new long[] {1}, Double.MIN_VALUE);
        assertEquals(Long.MAX_VALUE, s.count());
        assertBins(new short[] {1338}, new long[] {Long.MAX_VALUE});
    }

    @Test
    public void binMerge() {
        long[] values = new long[Sketch.binLimit + 4];
        long val = 1;
        for (int i = 0; i < values.length / 2; i++) {
            val = Math.max(val + 1, (long) Math.ceil(val * Sketch.gamma));
            values[i] = val;
            values[i + values.length / 2] = -val;
        }
        long[] sortedValues = values.clone();
        Arrays.sort(sortedValues);
        s.build(values, 1);
        assertEquals(sortedValues[0], s.min(), 0);
        assertEquals(sortedValues[sortedValues.length - 1], s.max(), 0);

        final short foldedKey = Sketch.key(sortedValues[4]);

        s.bins(
                new Sketch.BinConsumer() {
                    int i;

                    @Override
                    public void consumeBin(short key, long count) {
                        if (i == 0) {
                            assertEquals(foldedKey, key);
                            assertEquals(5, count);
                        } else {
                            assertEquals(1, count);
                        }
                        i++;
                    }
                });
    }

    @Test
    public void saturatingBinMerge() {
        long[] values = new long[Sketch.binLimit + 2];
        long val = 1;
        for (int i = 0; i < values.length / 2; i++) {
            val = Math.max(val + 1, (long) Math.ceil(val * Sketch.gamma));
            values[i] = val;
            values[i + values.length / 2] = -val;
        }

        final long expectedCount = (long) 5.0e18;

        s.build(values, 1.0 / expectedCount);
        s.bins(
                new Sketch.BinConsumer() {
                    int i;

                    @Override
                    public void consumeBin(short key, long count) {
                        if (i == 0) {
                            assertEquals(Long.MAX_VALUE, count);
                        } else {
                            assertEquals(expectedCount, count);
                        }
                        i++;
                    }
                });
    }
}
