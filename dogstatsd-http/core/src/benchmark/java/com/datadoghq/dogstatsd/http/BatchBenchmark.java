/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd.http;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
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
 * Cost of flushing an application metric registry, organized as groups of metrics sharing the same
 * tags, through {@link DirectHttpClient}.
 *
 * <p>Each operation flushes {@code groups} groups of {@code metricsPerGroup} gauges, each group
 * carrying {@code tagsPerGroup} tags, then flushes the client so payload encoding is included.
 *
 * <ul>
 *   <li>{@code perMetric}: one {@link DirectHttpClient#gauge} call per metric, passing the tags
 *       every time.
 *   <li>{@code batchPerFlush}: one {@link DirectHttpClient#batch} per group at flush time.
 *   <li>{@code cachedBatch}: batches created once and kept alongside the registry groups.
 * </ul>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
@State(Scope.Thread)
public class BatchBenchmark {
    @Param({"1", "10", "100"})
    int metricsPerGroup;

    @Param({"5", "20"})
    int tagsPerGroup;

    static final int groups = 100;
    static final long ts = 1700000000;

    /** Discards payloads, keeping their total size so the work cannot be optimized away. */
    static final class NullForwarder implements DirectHttpClient.Forwarder {
        long bytes;

        @Override
        public void send(URI uri, byte[] payload) {
            bytes += payload.length;
        }
    }

    NullForwarder forwarder;
    DirectHttpClient client;
    List<List<String>> tags;
    String[][] names;
    DirectHttpClient.Batch[] batches;

    @Setup(Level.Trial)
    public void setup() {
        forwarder = new NullForwarder();
        client = DirectHttpClient.builder(forwarder).prefix("app").build();
        tags = new ArrayList<>();
        names = new String[groups][metricsPerGroup];
        batches = new DirectHttpClient.Batch[groups];
        for (int g = 0; g < groups; g++) {
            final List<String> t = new ArrayList<>();
            for (int i = 0; i < tagsPerGroup; i++) {
                t.add("tag" + i + ":value-" + g + "-" + i);
            }
            tags.add(t);
            for (int m = 0; m < metricsPerGroup; m++) {
                names[g][m] = "metric." + m;
            }
            batches[g] = client.batch(t);
        }
    }

    @Benchmark
    public long perMetric() {
        for (int g = 0; g < groups; g++) {
            final List<String> t = tags.get(g);
            final String[] n = names[g];
            for (int m = 0; m < n.length; m++) {
                client.gauge(n[m], m, ts, t);
            }
        }
        client.flush();
        return forwarder.bytes;
    }

    @Benchmark
    public long batchPerFlush() {
        for (int g = 0; g < groups; g++) {
            final DirectHttpClient.Batch b = client.batch(tags.get(g));
            final String[] n = names[g];
            for (int m = 0; m < n.length; m++) {
                b.gauge(n[m], m, ts);
            }
        }
        client.flush();
        return forwarder.bytes;
    }

    @Benchmark
    public long cachedBatch() {
        for (int g = 0; g < groups; g++) {
            final DirectHttpClient.Batch b = batches[g];
            final String[] n = names[g];
            for (int m = 0; m < n.length; m++) {
                b.gauge(n[m], m, ts);
            }
        }
        client.flush();
        return forwarder.bytes;
    }
}
