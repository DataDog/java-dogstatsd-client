/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd.http;

import com.datadoghq.dogstatsd.Sketch;
import com.datadoghq.dogstatsd.http.serializer.DirectPayloadBuilder;
import com.datadoghq.dogstatsd.http.serializer.DirectScalar;
import com.datadoghq.dogstatsd.http.serializer.Metric;
import com.datadoghq.dogstatsd.http.serializer.PayloadConsumer;
import com.datadoghq.dogstatsd.http.serializer.TagsCardinality;
import java.net.URI;
import java.nio.BufferOverflowException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Simple Dogstatsd HTTP client for sending pre-aggregated metrics.
 *
 * <p>By default, tags containing commas are split into separate tags and empty pieces are dropped,
 * like the agent does for tags received over UDP or UDS. Splitting happens before the special tags
 * below are handled. It can be disabled with {@link Builder#splitTags}.
 *
 * <p>Two tags are given special treatment: their value is submitted as a property of the
 * timeseries.
 *
 * <ul>
 *   <li>{@code host:} — the value of the first one becomes the host resource. Every {@code host:}
 *       tag is removed from the tags.
 *   <li>{@code dd.internal.card:} — the value of the first one becomes the tags cardinality. Values
 *       the agent does not recognize ask for the cardinality the agent is configured to use. The
 *       tags are sent unchanged, so that agents that only understand the tag keep working; agents
 *       that understand the cardinality drop the tag themselves.
 * </ul>
 *
 * <p>Not thread safe.
 *
 * <p>Caveat: if the forwarder throws {@code InterruptedException}, the payload in progress is lost.
 */
public class DirectHttpClient {
    private static URI seriesUri = URI.create("series");
    private static URI sketchesUri = URI.create("sketches");
    private final DirectPayloadBuilder seriesBuilder;
    private final DirectPayloadBuilder sketchesBuilder;
    private final Sketch sketchBuffer = new Sketch();
    private final String prefix;
    private final boolean splitTags;
    private static final int defaultInterval = 10;
    private static final String hostTagPrefix = "host:";
    private static final String hostResourceType = "host";
    private static final String cardinalityTagPrefix = "dd.internal.card:";

    /**
     * Creates a builder for a client sending its payloads through the given forwarder.
     *
     * @param forwarder the forwarder used to send payloads, required.
     * @return a new builder.
     * @throws NullPointerException if {@code forwarder} is null.
     */
    public static Builder builder(final Forwarder forwarder) {
        return new Builder(forwarder);
    }

    private DirectHttpClient(final Builder builder) {
        final Forwarder forwarder = builder.forwarder;

        if (builder.prefix != null && !builder.prefix.isEmpty()) {
            prefix = builder.prefix + ".";
        } else {
            prefix = "";
        }
        splitTags = builder.splitTags;

        seriesBuilder =
                new DirectPayloadBuilder(
                        new PayloadConsumer() {
                            @Override
                            public void handle(byte[] payload) {
                                try {
                                    forwarder.send(seriesUri, payload);
                                } catch (InterruptedException ex) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        });
        sketchesBuilder =
                new DirectPayloadBuilder(
                        new PayloadConsumer() {
                            @Override
                            public void handle(byte[] payload) {
                                try {
                                    forwarder.send(sketchesUri, payload);
                                } catch (InterruptedException ex) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        });
    }

    /** Sends the payloads produced by a {@link DirectHttpClient} to their destination. */
    public static interface Forwarder {
        /**
         * Sends a single payload.
         *
         * @param uri the endpoint the payload is destined for, relative to the forwarder's base
         *     URI.
         * @param payload the encoded payload.
         * @throws InterruptedException if the calling thread is interrupted while sending.
         */
        void send(URI uri, byte[] payload) throws InterruptedException;
    }

    /** Builds a {@link DirectHttpClient}. Obtained via {@link DirectHttpClient#builder}. */
    public static class Builder {
        private final Forwarder forwarder;
        private String prefix;
        private boolean splitTags = true;

        private Builder(final Forwarder forwarder) {
            this.forwarder = Objects.requireNonNull(forwarder, "forwarder");
        }

        /**
         * Sets the prefix to apply to the names of the metrics sent via this client. The prefix is
         * separated from the metric name by a dot.
         *
         * @param val the prefix, or null for no prefix.
         * @return this builder.
         */
        public Builder prefix(final String val) {
            prefix = val;
            return this;
        }

        /**
         * Sets whether tags containing commas are split into separate tags, as the agent does for
         * tags received over UDP or UDS. Enabled by default.
         *
         * @param val true to split tags on commas, false to send every tag unchanged.
         * @return this builder.
         */
        public Builder splitTags(final boolean val) {
            splitTags = val;
            return this;
        }

        /**
         * Builds the client.
         *
         * @return a new client.
         */
        public DirectHttpClient build() {
            return new DirectHttpClient(this);
        }
    }

    /**
     * Records a gauge point.
     *
     * @param name the metric name, to which the client prefix is prepended.
     * @param value the gauge value.
     * @param ts the timestamp of the point in seconds since Unix epoch.
     * @param tags the tags to attach to the point, see {@link DirectHttpClient} for the handling of
     *     special values.
     * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
     */
    public void gauge(String name, double value, long ts, List<String> tags) {
        gaugePoint(withTags(seriesBuilder.gauge(prefixed(name)), tags), value, ts);
    }

    /**
     * Records a count point.
     *
     * <p>For compatibility with aggregated dogstatsd counts, assumes an aggregation interval of
     * 10s.
     *
     * @param name the metric name, to which the client prefix is prepended.
     * @param value the count accumulated over the interval starting at {@code ts}.
     * @param ts the timestamp of the point in seconds since Unix epoch.
     * @param tags the tags to attach to the point, see {@link DirectHttpClient} for the handling of
     *     special values.
     * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
     */
    public void count(String name, double value, long ts, List<String> tags) {
        countPoint(withTags(seriesBuilder.rate(prefixed(name)), tags), value, ts);
    }

    /**
     * Records a distribution point summarizing the given observations as a sketch.
     *
     * @param name the metric name, to which the client prefix is prepended.
     * @param values the observations to summarize.
     * @param sampleRate the sampling rate used to collect {@code values}, in {@code (0, 1]}.
     * @param ts the timestamp of the point in seconds since Unix epoch.
     * @param tags the tags to attach to the point, see {@link DirectHttpClient} for the handling of
     *     special values.
     * @throws IllegalArgumentException if {@code sampleRate} is {@code NaN}, not positive, or
     *     greater than 1.
     * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
     */
    public void distribution(
            String name, double[] values, double sampleRate, long ts, List<String> tags) {
        sketchBuffer.build(values, sampleRate);
        distribution(name, sketchBuffer, ts, tags);
    }

    /**
     * Records a distribution point from a sketch the application built, for example by adding
     * observations to it with {@link Sketch#add} as they happen, or drained from a {@link
     * com.datadoghq.dogstatsd.SketchRecorder} fed by several threads.
     *
     * <p>The sketch is read before this method returns, so it can be cleared and reused right
     * after.
     *
     * @param name the metric name, to which the client prefix is prepended.
     * @param sketch the sketch to send.
     * @param ts the timestamp of the point in seconds since Unix epoch.
     * @param tags the tags to attach to the point, see {@link DirectHttpClient} for the handling of
     *     special values.
     * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
     */
    public void distribution(String name, Sketch sketch, long ts, List<String> tags) {
        withTags(sketchesBuilder.sketch(prefixed(name)), tags).addPoint(ts, sketch).close();
    }

    /**
     * Returns a batch recording metrics that all share the given tags.
     *
     * <p>The tags are processed once, when the batch is created, instead of on every metric: this
     * suits applications keeping a registry of metrics grouped by tags. The batch keeps a copy of
     * the tags, so later changes to {@code tags} do not affect it. It stays valid across {@link
     * #flush} calls and can be kept alongside the group it was created for.
     *
     * @param tags the tags to attach to every metric of the batch, see {@link DirectHttpClient} for
     *     the handling of special values.
     * @return a new batch.
     */
    public Batch batch(List<String> tags) {
        final List<String> copy = tags == null ? null : new ArrayList<>(tags);
        return new Batch(resolve(copy));
    }

    /**
     * Records metrics sharing the same tags. Obtained via {@link DirectHttpClient#batch}.
     *
     * <p>Produces the same payloads as the equivalent {@link DirectHttpClient} methods. Like the
     * client, it is not thread safe.
     */
    public final class Batch {
        private final ResolvedTags tags;

        private Batch(final ResolvedTags tags) {
            this.tags = tags;
        }

        /**
         * Records a gauge point, see {@link DirectHttpClient#gauge}.
         *
         * @param name the metric name, to which the client prefix is prepended.
         * @param value the gauge value.
         * @param ts the timestamp of the point in seconds since Unix epoch.
         * @return this batch.
         * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
         */
        public Batch gauge(String name, double value, long ts) {
            gaugePoint(tags.applyTo(seriesBuilder.gauge(prefixed(name))), value, ts);
            return this;
        }

        /**
         * Records a count point, see {@link DirectHttpClient#count}.
         *
         * @param name the metric name, to which the client prefix is prepended.
         * @param value the count accumulated over the interval starting at {@code ts}.
         * @param ts the timestamp of the point in seconds since Unix epoch.
         * @return this batch.
         * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
         */
        public Batch count(String name, double value, long ts) {
            countPoint(tags.applyTo(seriesBuilder.rate(prefixed(name))), value, ts);
            return this;
        }

        /**
         * Records a distribution point from observations, see {@link
         * DirectHttpClient#distribution(String, double[], double, long, List)}.
         *
         * @param name the metric name, to which the client prefix is prepended.
         * @param values the observations to summarize.
         * @param sampleRate the sampling rate used to collect {@code values}, in {@code (0, 1]}.
         * @param ts the timestamp of the point in seconds since Unix epoch.
         * @return this batch.
         * @throws IllegalArgumentException if {@code sampleRate} is {@code NaN}, not positive, or
         *     greater than 1.
         * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
         */
        public Batch distribution(String name, double[] values, double sampleRate, long ts) {
            sketchBuffer.build(values, sampleRate);
            return distribution(name, sketchBuffer, ts);
        }

        /**
         * Records a distribution point from a sketch, see {@link
         * DirectHttpClient#distribution(String, Sketch, long, List)}.
         *
         * @param name the metric name, to which the client prefix is prepended.
         * @param sketch the sketch to send.
         * @param ts the timestamp of the point in seconds since Unix epoch.
         * @return this batch.
         * @throws BufferOverflowException if the encoded metric exceeds the maximum payload size.
         */
        public Batch distribution(String name, Sketch sketch, long ts) {
            tags.applyTo(sketchesBuilder.sketch(prefixed(name))).addPoint(ts, sketch).close();
            return this;
        }
    }

    private static void gaugePoint(DirectScalar metric, double value, long ts) {
        metric.setInterval(defaultInterval).addPoint(ts, value).close();
    }

    private static void countPoint(DirectScalar metric, double value, long ts) {
        metric.setInterval(defaultInterval).addPoint(ts, value / defaultInterval).close();
    }

    /**
     * Applies the tags to the metric, see {@link #resolve}. Used for single metrics: unlike {@link
     * #resolve}, it does not allocate.
     */
    private <T extends Metric<T>> T withTags(final T metric, final List<String> tags) {
        final List<String> t = splitTags ? splitOnComma(tags) : tags;
        return metric.setTags(withoutHostTags(t))
                .setResources(hostResource(hostTag(t)))
                .setTagsCardinality(cardinality(cardinalityTag(t)));
    }

    private String prefixed(final String name) {
        return prefix.isEmpty() ? name : prefix + name;
    }

    /**
     * Splits comma-separated tags if enabled, then extracts the host tag into the host resource and
     * the cardinality tag into the tags cardinality. The cardinality tag itself is kept in the
     * tags.
     */
    private ResolvedTags resolve(final List<String> tags) {
        final List<String> t = splitTags ? splitOnComma(tags) : tags;
        return new ResolvedTags(
                withoutHostTags(t), hostResource(hostTag(t)), cardinality(cardinalityTag(t)));
    }

    /** Tags, resources and cardinality to apply to a metric, derived from the user tags. */
    private static final class ResolvedTags {
        final List<String> tags;
        final List<String> resources;
        final TagsCardinality cardinality;

        ResolvedTags(
                final List<String> tags,
                final List<String> resources,
                final TagsCardinality cardinality) {
            this.tags = tags;
            this.resources = resources;
            this.cardinality = cardinality;
        }

        <T extends Metric<T>> T applyTo(final T metric) {
            return metric.setTags(tags).setResources(resources).setTagsCardinality(cardinality);
        }
    }

    /**
     * Returns the tags with every tag containing a comma split into separate tags, dropping empty
     * pieces, or the tags themselves if none contains a comma.
     */
    static List<String> splitOnComma(final List<String> tags) {
        if (tags == null) {
            return null;
        }
        ArrayList<String> split = null;
        for (int i = 0; i < tags.size(); i++) {
            final String tag = tags.get(i);
            int end = tag.indexOf(',');
            if (end >= 0) {
                if (split == null) {
                    split = new ArrayList<>(tags.subList(0, i));
                }
                int start = 0;
                while (end >= 0) {
                    if (end > start) {
                        split.add(tag.substring(start, end));
                    }
                    start = end + 1;
                    end = tag.indexOf(',', start);
                }
                if (start < tag.length()) {
                    split.add(tag.substring(start));
                }
            } else if (split != null) {
                split.add(tag);
            }
        }
        return split == null ? tags : split;
    }

    /** Returns the value of the first host tag, or null if there is none. */
    static String hostTag(final List<String> tags) {
        return tagValue(tags, hostTagPrefix);
    }

    /** Returns the value of the first cardinality tag, or null if there is none. */
    static String cardinalityTag(final List<String> tags) {
        return tagValue(tags, cardinalityTagPrefix);
    }

    /** Returns the value of the first tag with the given prefix, or null if there is none. */
    private static String tagValue(final List<String> tags, final String prefix) {
        if (tags == null) {
            return null;
        }
        for (int i = 0; i < tags.size(); i++) {
            final String tag = tags.get(i);
            if (tag.startsWith(prefix)) {
                return tag.substring(prefix.length());
            }
        }
        return null;
    }

    /**
     * Returns the cardinality constant matching the value of a cardinality tag. Values the agent
     * does not recognize, including null, ask for the cardinality the agent is configured to use.
     */
    static TagsCardinality cardinality(final String value) {
        if (value == null) {
            return TagsCardinality.DEFAULT;
        }
        if (value.equalsIgnoreCase("none")) {
            return TagsCardinality.NONE;
        }
        if (value.equalsIgnoreCase("low")) {
            return TagsCardinality.LOW;
        }
        if (value.equalsIgnoreCase("orchestrator") || value.equalsIgnoreCase("orch")) {
            return TagsCardinality.ORCHESTRATOR;
        }
        if (value.equalsIgnoreCase("high")) {
            return TagsCardinality.HIGH;
        }
        return TagsCardinality.DEFAULT;
    }

    /** Returns the tags with every host tag removed, or the tags themselves if there was none. */
    static List<String> withoutHostTags(final List<String> tags) {
        if (tags == null) {
            return null;
        }
        ArrayList<String> rest = null;
        for (int i = 0; i < tags.size(); i++) {
            final String tag = tags.get(i);
            if (tag.startsWith(hostTagPrefix)) {
                if (rest == null) {
                    rest = new ArrayList<>(tags.subList(0, i));
                }
            } else if (rest != null) {
                rest.add(tag);
            }
        }
        return rest == null ? tags : rest;
    }

    /** Returns the host resource pair, or null if there is no host. */
    static List<String> hostResource(final String host) {
        return host == null ? null : Arrays.asList(hostResourceType, host);
    }

    /**
     * Completes any in-progress payloads and submits them to the forwarder.
     *
     * @throws BufferOverflowException if an encoded metric exceeds the maximum payload size.
     */
    public void flush() {
        seriesBuilder.close();
        sketchesBuilder.close();
    }
}
