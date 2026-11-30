/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

public class SketchRecorderTest {
    @Test
    public void drainTakesEverythingRecorded() {
        final SketchRecorder r = new SketchRecorder();
        r.add(1);
        r.add(2, 3);
        final Sketch other = new Sketch();
        other.add(5);
        r.merge(other);

        final Sketch expected = new Sketch();
        expected.add(1);
        expected.add(2, 3);
        expected.add(5);

        final Sketch dst = new Sketch();
        r.drainTo(dst);
        SketchTest.assertSameSketch(expected, dst);

        r.drainTo(dst);
        assertEquals(0, dst.count());
    }

    @Test
    public void matchesSketchForTheSameObservations() {
        final double[] values = SketchTest.overflowingValues();
        final Sketch expected = new Sketch();
        expected.build(values, 1);

        final SketchRecorder r = new SketchRecorder();
        for (double v : SketchTest.shuffled(values, 7)) {
            r.add(v);
        }
        final Sketch dst = new Sketch();
        r.drainTo(dst);
        SketchTest.assertSameSketch(expected, dst, SketchTest.sumDelta(values));
    }

    @Test
    public void stripedTablesDrainExactly() throws Exception {
        final double[] values = SketchTest.overflowingValues();
        final Sketch expected = new Sketch();
        expected.build(values, 1);

        final SketchRecorder r = new SketchRecorder();
        // Some bins in the shared table, the rest spread over per-thread tables.
        for (int i = 0; i < values.length / 3; i++) {
            r.add(values[i]);
        }
        r.useStripes();
        final List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 4; t++) {
            final int first = values.length / 3 + t;
            final Thread thread =
                    new Thread(
                            new Runnable() {
                                @Override
                                public void run() {
                                    for (int i = first; i < values.length; i += 4) {
                                        r.add(values[i]);
                                    }
                                }
                            });
            thread.start();
            thread.join();
            threads.add(thread);
        }
        final Sketch dst = new Sketch();
        r.drainTo(dst);
        SketchTest.assertSameSketch(expected, dst, SketchTest.sumDelta(values));

        r.drainTo(dst);
        assertEquals(0, dst.count());
    }

    @Test
    public void drainWithoutBinsKeepsSummaryForNextDrain() {
        final SketchRecorder r = new SketchRecorder();
        final Sketch dst = new Sketch();
        // An add whose summary is recorded, but not yet its bin, when a drain runs.
        r.updateMin(5);
        r.updateMax(5);
        r.addSum(5);
        r.drainTo(dst);
        assertEquals(0, dst.count());
        r.increment(Sketch.key(5), 1);
        r.drainTo(dst);
        assertEquals(1, dst.count());
        assertEquals(5, dst.sum(), 0);
        assertEquals(5, dst.min(), 0);
        assertEquals(5, dst.max(), 0);
    }

    @Test
    public void minAndMaxFallInDrainedBins() {
        final SketchRecorder r = new SketchRecorder();
        final Sketch dst = new Sketch();
        // x = 1 records its summary, then a drain runs before its bin is written.
        r.updateMin(1);
        r.updateMax(1);
        r.addSum(1);
        r.add(2);
        r.drainTo(dst);
        assertEquals(1, dst.count());
        assertEquals(Sketch.key(2), Sketch.key(dst.min()));
        assertEquals(2, dst.max(), 0);
        // x's sum went with this drain.
        assertEquals(3, dst.sum(), 0);
        // Its bin lands in the next drain, along with y = 50, which records min 50.
        r.add(50);
        r.increment(Sketch.key(1), 1);
        r.drainTo(dst);
        assertEquals(2, dst.count());
        assertEquals(Sketch.key(1), Sketch.key(dst.min()));
        assertEquals(50, dst.max(), 0);
        assertEquals(50, dst.sum(), 0);
    }

    @Test
    public void drainReplacesDestinationContent() {
        final SketchRecorder r = new SketchRecorder();
        final Sketch dst = new Sketch();
        dst.add(1000);
        r.add(3);
        r.drainTo(dst);
        assertEquals(1, dst.count());
        assertEquals(3, dst.min(), 0);
        assertEquals(3, dst.max(), 0);
        assertEquals(3, dst.sum(), 0);
    }

    @Test
    public void infinitiesAndSaturation() {
        final SketchRecorder r = new SketchRecorder();
        r.add(Double.POSITIVE_INFINITY);
        r.add(Double.NEGATIVE_INFINITY);
        r.add(1, Long.MAX_VALUE - 1);
        r.add(1, 10);
        final Sketch dst = new Sketch();
        r.drainTo(dst);
        assertEquals(Long.MAX_VALUE, dst.count());
        assertEquals(Double.NEGATIVE_INFINITY, dst.min(), 0);
        assertEquals(Double.POSITIVE_INFINITY, dst.max(), 0);
        assertEquals(3, dst.size());
    }

    @Test
    public void singleObservationsSaturateToo() {
        for (boolean striped : new boolean[] {false, true}) {
            final SketchRecorder r = new SketchRecorder();
            if (striped) {
                r.useStripes();
            }
            r.add(1, Long.MAX_VALUE);
            r.add(1);
            r.add(1);
            r.add(1, Long.MAX_VALUE);
            final Sketch dst = new Sketch();
            r.drainTo(dst);
            assertEquals(Long.MAX_VALUE, dst.count());
            final List<long[]> bins = SketchTest.binsOf(dst);
            assertEquals(1, bins.size());
            assertEquals(Long.MAX_VALUE, bins.get(0)[1]);
        }
    }

    @Test
    public void rejectsInvalidArguments() {
        final SketchRecorder r = new SketchRecorder();
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        r.add(Double.NaN);
                    }
                });
        assertThrows(
                IllegalArgumentException.class,
                new ThrowingRunnable() {
                    @Override
                    public void run() {
                        r.add(1, -1);
                    }
                });
        r.add(5, 0);
        final Sketch dst = new Sketch();
        r.drainTo(dst);
        assertEquals(0, dst.count());
        assertEquals(0, dst.size());
    }

    @Test
    public void concurrentRecordingAndDrainingLosesNothing() throws Exception {
        final int writers = 4;
        final int perWriter = 200000;
        final SketchRecorder r = new SketchRecorder();
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicBoolean done = new AtomicBoolean();

        final List<Thread> threads = new ArrayList<>();
        for (int w = 0; w < writers; w++) {
            final int id = w;
            final Thread t =
                    new Thread(
                            new Runnable() {
                                @Override
                                public void run() {
                                    try {
                                        start.await();
                                    } catch (InterruptedException e) {
                                        return;
                                    }
                                    for (int i = 0; i < perWriter; i++) {
                                        // Spread over many bins so drains see bins being inserted.
                                        r.add((id + 1) * (1 + i % 5000));
                                    }
                                }
                            });
            t.start();
            threads.add(t);
        }

        // Drain continuously while writers run, accumulating what each drain returned.
        final Sketch drained = new Sketch();
        final Sketch total = new Sketch();
        start.countDown();
        int drains = 0;
        while (!done.get()) {
            done.set(true);
            for (Thread t : threads) {
                if (t.isAlive()) {
                    done.set(false);
                }
            }
            r.drainTo(drained);
            assertConsistent(drained);
            total.merge(drained);
            drains++;
        }
        for (Thread t : threads) {
            t.join();
        }
        r.drainTo(drained);
        total.merge(drained);

        final Sketch expected = new Sketch();
        for (int w = 0; w < writers; w++) {
            for (int i = 0; i < perWriter; i++) {
                expected.add((w + 1) * (1 + i % 5000));
            }
        }
        // Bins and counts are exact. Sums are exact up to rounding: every observation is a small
        // integer. Min and max may be estimates within their bin when drains raced with adds.
        SketchTest.assertSameBins(expected, total);
        assertEquals(expected.count(), total.count());
        assertEquals(expected.sum(), total.sum(), 1e-9 * expected.sum());
        assertEquals(Sketch.key(expected.min()), Sketch.key(total.min()));
        assertEquals(Sketch.key(expected.max()), Sketch.key(total.max()));
        assertEquals(true, drains > 1);
    }

    /** The bins of a drained sketch add up to its count, and its min and max fall in its bins. */
    private static void assertConsistent(Sketch sketch) {
        if (sketch.count() > 0) {
            final List<long[]> bins = SketchTest.binsOf(sketch);
            assertEquals(bins.get(0)[0], Sketch.key(sketch.min()));
            assertEquals(bins.get(bins.size() - 1)[0], Sketch.key(sketch.max()));
        }
        final long[] sum = {0};
        sketch.bins(
                new Sketch.BinConsumer() {
                    @Override
                    public void consumeBin(short key, long count) {
                        sum[0] += count;
                    }
                });
        assertEquals(sketch.count(), sum[0]);
    }
}
