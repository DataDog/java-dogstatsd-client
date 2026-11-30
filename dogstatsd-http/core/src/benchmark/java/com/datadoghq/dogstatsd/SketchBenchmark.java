/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Cost of turning one flush interval worth of observations into a sketch, for a single timeseries.
 *
 * <p>Each operation records {@code observations} values, then produces the sketch that would be
 * sent at flush:
 *
 * <ul>
 *   <li>{@code collectThenBuild}: the application appends every value to a buffer and builds the
 *       sketch at flush, which is what {@link Sketch#build} required so far.
 *   <li>{@code sampleThenBuild}: same, keeping one value in ten to bound memory, at the cost of
 *       accuracy.
 *   <li>{@code accumulate}: the application adds every value to a sketch as it happens with {@link
 *       Sketch#add}, and clears it after flush. Memory stays bounded by the number of bins.
 *   <li>{@code mergeThreadSketches}: the flush-time cost of merging per-thread sketches, each
 *       holding a share of the observations.
 * </ul>
 *
 * <p>Values follow a log-normal distribution, typical of latencies. Use {@code -prof gc} to compare
 * allocation rates.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Thread)
public class SketchBenchmark {
    @Param({"10", "1000", "100000"})
    int observations;

    static final int threads = 4;

    double[] values;

    // Application-side state that lives across intervals.
    double[] buffer = new double[16];
    final Sketch sketch = new Sketch();
    final Sketch[] threadSketches = new Sketch[threads];

    @Setup(Level.Trial)
    public void setup() {
        final Random rnd = new Random(42);
        values = new double[observations];
        for (int i = 0; i < observations; i++) {
            values[i] = Math.exp(3 + 1.5 * rnd.nextGaussian());
        }
        for (int t = 0; t < threads; t++) {
            threadSketches[t] = new Sketch();
            for (int i = t; i < observations; i += threads) {
                threadSketches[t].add(values[i]);
            }
        }
    }

    private int append(int n, double v) {
        if (n == buffer.length) {
            buffer = Arrays.copyOf(buffer, n * 2);
        }
        buffer[n] = v;
        return n + 1;
    }

    @Benchmark
    public Sketch collectThenBuild() {
        int n = 0;
        for (int i = 0; i < values.length; i++) {
            n = append(n, values[i]);
        }
        sketch.build(Arrays.copyOf(buffer, n), 1);
        return sketch;
    }

    @Benchmark
    public Sketch sampleThenBuild() {
        int n = 0;
        for (int i = 0; i < values.length; i += 10) {
            n = append(n, values[i]);
        }
        sketch.build(Arrays.copyOf(buffer, n), 0.1);
        return sketch;
    }

    @Benchmark
    public Sketch accumulate() {
        sketch.clear();
        for (int i = 0; i < values.length; i++) {
            sketch.add(values[i]);
        }
        return sketch;
    }

    @Benchmark
    public Sketch mergeThreadSketches() {
        sketch.clear();
        for (int t = 0; t < threads; t++) {
            sketch.merge(threadSketches[t]);
        }
        return sketch;
    }
}
