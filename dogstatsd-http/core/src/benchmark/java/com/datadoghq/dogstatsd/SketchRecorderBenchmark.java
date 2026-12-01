/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Cost of recording one observation into a single timeseries, from one or several threads.
 *
 * <ul>
 *   <li>{@code sketchAdd}: plain {@link Sketch} owned by the thread, no synchronization.
 *   <li>{@code lockedAdd}: one {@link Sketch} shared by all threads behind a lock.
 *   <li>{@code recorderAdd}: one {@link SketchRecorder} shared by all threads.
 *   <li>{@code reservoirAdd}: for reference, a uniform sampling reservoir of 1028 values in the
 *       style of Dropwizard Metrics' {@code UniformReservoir}: one shared atomic counter and random
 *       replacement. It keeps a sample instead of a sketch, so it is not lossless.
 * </ul>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
public class SketchRecorderBenchmark {
    static final int valueCount = 1 << 16;
    static final double[] values = new double[valueCount];

    static {
        final Random rnd = new Random(42);
        for (int i = 0; i < valueCount; i++) {
            values[i] = Math.exp(3 + 1.5 * rnd.nextGaussian());
        }
    }

    /** Reference: uniform reservoir sampling, as Dropwizard Metrics' UniformReservoir. */
    static final class UniformReservoir {
        final AtomicLong count = new AtomicLong();
        final AtomicLongArray samples = new AtomicLongArray(1028);

        void update(double value) {
            final long c = count.incrementAndGet();
            final long bits = Double.doubleToRawLongBits(value);
            if (c <= samples.length()) {
                samples.set((int) c - 1, bits);
            } else {
                final long r = ThreadLocalRandom.current().nextLong(c);
                if (r < samples.length()) {
                    samples.set((int) r, bits);
                }
            }
        }
    }

    @State(Scope.Benchmark)
    public static class Shared {
        final Object lock = new Object();
        final Sketch locked = new Sketch();
        final SketchRecorder recorder = new SketchRecorder();
        final UniformReservoir reservoir = new UniformReservoir();
    }

    @State(Scope.Thread)
    public static class PerThread {
        final Sketch sketch = new Sketch();
        int next;

        @Setup
        public void setup() {
            next = (int) (Thread.currentThread().getId() * 7919) & (valueCount - 1);
        }

        double nextValue() {
            next = (next + 1) & (valueCount - 1);
            return values[next];
        }
    }

    private static void locked(Shared s, double v) {
        synchronized (s.lock) {
            s.locked.add(v);
        }
    }

    @Benchmark
    @Threads(1)
    public void sketchAdd_t01(PerThread t) {
        t.sketch.add(t.nextValue());
    }

    @Benchmark
    @Threads(1)
    public void lockedAdd_t01(Shared s, PerThread t) {
        locked(s, t.nextValue());
    }

    @Benchmark
    @Threads(4)
    public void lockedAdd_t04(Shared s, PerThread t) {
        locked(s, t.nextValue());
    }

    @Benchmark
    @Threads(16)
    public void lockedAdd_t16(Shared s, PerThread t) {
        locked(s, t.nextValue());
    }

    @Benchmark
    @Threads(1)
    public void recorderAdd_t01(Shared s, PerThread t) {
        s.recorder.add(t.nextValue());
    }

    @Benchmark
    @Threads(4)
    public void recorderAdd_t04(Shared s, PerThread t) {
        s.recorder.add(t.nextValue());
    }

    @Benchmark
    @Threads(16)
    public void recorderAdd_t16(Shared s, PerThread t) {
        s.recorder.add(t.nextValue());
    }

    @Benchmark
    @Threads(1)
    public void reservoirAdd_t01(Shared s, PerThread t) {
        s.reservoir.update(t.nextValue());
    }

    @Benchmark
    @Threads(4)
    public void reservoirAdd_t04(Shared s, PerThread t) {
        s.reservoir.update(t.nextValue());
    }

    @Benchmark
    @Threads(16)
    public void reservoirAdd_t16(Shared s, PerThread t) {
        s.reservoir.update(t.nextValue());
    }
}
