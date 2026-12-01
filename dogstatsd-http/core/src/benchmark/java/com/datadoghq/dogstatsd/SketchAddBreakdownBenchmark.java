/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Where the time of a single-threaded {@link Sketch#add} goes. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
@State(Scope.Thread)
public class SketchAddBreakdownBenchmark {
    static final int valueCount = 1 << 16;
    final double[] values = new double[valueCount];
    final short[] keys = new short[valueCount];
    final Sketch sketch = new Sketch();
    int next;

    public SketchAddBreakdownBenchmark() {
        final Random rnd = new Random(42);
        for (int i = 0; i < valueCount; i++) {
            values[i] = Math.exp(3 + 1.5 * rnd.nextGaussian());
            keys[i] = Sketch.exactKey(values[i]);
        }
    }

    private int nextIndex() {
        next = (next + 1) & (valueCount - 1);
        return next;
    }

    @Benchmark
    public double mathLog() {
        return Math.log(values[nextIndex()]);
    }

    @Benchmark
    public short exactKey() {
        return Sketch.exactKey(values[nextIndex()]);
    }

    @Benchmark
    public short key() {
        return Sketch.key(values[nextIndex()]);
    }

    @Benchmark
    public void incrementOnly() {
        sketch.increment(keys[nextIndex()], 1);
    }

    @Benchmark
    public void add() {
        sketch.add(values[nextIndex()]);
    }

    /** add() with the reference key computation. */
    @Benchmark
    public void addWithExactKey() {
        final double v = values[nextIndex()];
        sketch.addSummary(v, v, v, 1);
        sketch.increment(Sketch.exactKey(v), 1);
    }
}
