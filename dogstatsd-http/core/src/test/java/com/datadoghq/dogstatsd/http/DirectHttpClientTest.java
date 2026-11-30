/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd.http;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

import com.datadoghq.dogstatsd.Sketch;
import com.datadoghq.dogstatsd.http.serializer.DirectPayloadBuilder;
import com.datadoghq.dogstatsd.http.serializer.PayloadConsumer;
import com.datadoghq.dogstatsd.http.serializer.TagsCardinality;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

public class DirectHttpClientTest {
    private static final URI seriesUri = URI.create("series");
    private static final URI sketchesUri = URI.create("sketches");

    static class TestForwarder implements DirectHttpClient.Forwarder {
        final ArrayList<URI> uris = new ArrayList<>();
        final ArrayList<byte[]> payloads = new ArrayList<>();

        @Override
        public void send(URI uri, byte[] payload) {
            uris.add(uri);
            payloads.add(payload);
        }
    }

    private static DirectPayloadBuilder builderInto(final List<byte[]> payloads) {
        return new DirectPayloadBuilder(
                new PayloadConsumer() {
                    @Override
                    public void handle(byte[] p) {
                        payloads.add(p);
                    }
                });
    }

    /** Asserts the client sent exactly one payload to uri, matching the only expected payload. */
    private static void assertSent(List<byte[]> expected, TestForwarder fwd, URI uri, String what) {
        assertEquals("expected payloads", 1, expected.size());
        assertEquals("payloads sent", Collections.singletonList(uri), fwd.uris);
        assertArrayEquals(what, expected.get(0), fwd.payloads.get(0));
    }

    @Test
    public void gaugeSendsHostTagAsResource() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).prefix("pfx").build();
        client.gauge("metric", 1.5, 100, Arrays.asList("a:b", "host:h1", "host:h2"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("pfx.metric")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", "h1"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge");
    }

    @Test
    public void countSendsHostTagAsResource() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.count("metric", 20, 100, Arrays.asList("host:h1", "a:b"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.rate("metric")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", "h1"))
                .setInterval(10)
                .addPoint(100, 2)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "count");
    }

    @Test
    public void distributionSendsHostTagAsResource() {
        double[] values = new double[] {1, 2, 2};

        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.distribution("metric", values, 1.0, 100, Arrays.asList("host:h1", "a:b"));
        client.flush();

        Sketch sketch = new Sketch();
        sketch.build(values, 1.0);

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.sketch("metric")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", "h1"))
                .addPoint(100, sketch)
                .close();
        b.close();

        assertSent(expected, fwd, sketchesUri, "distribution");
    }

    @Test
    public void batchMatchesPerMetricCalls() {
        List<String> tags = Arrays.asList("a:b,c:d", "host:h1", "dd.internal.card:high");
        double[] values = new double[] {1, 2, 2};
        Sketch sketch = new Sketch();
        sketch.add(5);
        sketch.add(6);

        TestForwarder expected = new TestForwarder();
        DirectHttpClient c1 = DirectHttpClient.builder(expected).prefix("pfx").build();
        c1.gauge("g", 1.5, 100, tags);
        c1.count("c", 20, 100, tags);
        c1.distribution("d", values, 1, 100, tags);
        c1.distribution("s", sketch, 100, tags);
        c1.gauge("other", 1, 100, Collections.singletonList("z:y"));
        c1.flush();

        TestForwarder actual = new TestForwarder();
        DirectHttpClient c2 = DirectHttpClient.builder(actual).prefix("pfx").build();
        c2.batch(tags)
                .gauge("g", 1.5, 100)
                .count("c", 20, 100)
                .distribution("d", values, 1, 100)
                .distribution("s", sketch, 100);
        c2.batch(Collections.singletonList("z:y")).gauge("other", 1, 100);
        c2.flush();

        assertEquals(expected.uris, actual.uris);
        for (int i = 0; i < expected.payloads.size(); i++) {
            assertArrayEquals("payload " + i, expected.payloads.get(i), actual.payloads.get(i));
        }
    }

    @Test
    public void batchWithoutTags() {
        TestForwarder expected = new TestForwarder();
        DirectHttpClient c1 = DirectHttpClient.builder(expected).build();
        c1.gauge("g", 1, 100, null);
        c1.flush();

        TestForwarder actual = new TestForwarder();
        DirectHttpClient c2 = DirectHttpClient.builder(actual).build();
        c2.batch(null).gauge("g", 1, 100);
        c2.flush();

        assertArrayEquals(expected.payloads.get(0), actual.payloads.get(0));
    }

    @Test
    public void batchCopiesTagsAndSurvivesFlush() {
        TestForwarder expected = new TestForwarder();
        DirectHttpClient c1 = DirectHttpClient.builder(expected).build();
        c1.gauge("g", 1, 100, Collections.singletonList("a:b"));
        c1.flush();
        c1.gauge("g", 2, 110, Collections.singletonList("a:b"));
        c1.flush();

        TestForwarder actual = new TestForwarder();
        DirectHttpClient c2 = DirectHttpClient.builder(actual).build();
        List<String> tags = new ArrayList<>(Collections.singletonList("a:b"));
        DirectHttpClient.Batch batch = c2.batch(tags);
        tags.set(0, "changed:tag");
        batch.gauge("g", 1, 100);
        c2.flush();
        batch.gauge("g", 2, 110);
        c2.flush();

        assertEquals(2, actual.payloads.size());
        assertArrayEquals(expected.payloads.get(0), actual.payloads.get(0));
        assertArrayEquals(expected.payloads.get(1), actual.payloads.get(1));
    }

    @Test
    public void distributionFromSketchMatchesDistributionFromValues() {
        double[] values = new double[] {1, 2, 2, 40, -3};
        List<String> tags = Arrays.asList("host:h1", "a:b", "dd.internal.card:low");

        TestForwarder fromValues = new TestForwarder();
        DirectHttpClient c1 = DirectHttpClient.builder(fromValues).build();
        c1.distribution("metric", values, 0.5, 100, tags);
        c1.flush();

        Sketch sketch = new Sketch();
        for (double v : values) {
            sketch.add(v, 2);
        }
        TestForwarder fromSketch = new TestForwarder();
        DirectHttpClient c2 = DirectHttpClient.builder(fromSketch).build();
        c2.distribution("metric", sketch, 100, tags);
        c2.flush();

        assertEquals(Collections.singletonList(sketchesUri), fromSketch.uris);
        assertArrayEquals(fromValues.payloads.get(0), fromSketch.payloads.get(0));
    }

    @Test
    public void distributionReadsTheSketchImmediately() {
        TestForwarder expected = new TestForwarder();
        DirectHttpClient c1 = DirectHttpClient.builder(expected).build();
        c1.distribution("metric", new double[] {1, 2}, 1, 100, null);
        c1.distribution("metric", new double[] {3}, 1, 110, null);
        c1.flush();

        TestForwarder actual = new TestForwarder();
        DirectHttpClient c2 = DirectHttpClient.builder(actual).build();
        Sketch sketch = new Sketch();
        sketch.add(1);
        sketch.add(2);
        c2.distribution("metric", sketch, 100, null);
        sketch.clear();
        sketch.add(3);
        c2.distribution("metric", sketch, 110, null);
        c2.flush();

        assertArrayEquals(expected.payloads.get(0), actual.payloads.get(0));
    }

    @Test
    public void noHostTagLeavesResourcesUnset() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge("metric", 1.5, 100, Arrays.asList("a:b", "hostname:h1"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Arrays.asList("a:b", "hostname:h1"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge without host tag");
    }

    @Test
    public void emptyHostTagSendsEmptyHostResource() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge("metric", 1.5, 100, Arrays.asList("a:b", "host:"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", ""))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge with empty host tag");

        // An empty host resource must still be encoded, unlike a metric with no resources at all.
        ArrayList<byte[]> noResources = new ArrayList<>();
        DirectPayloadBuilder nb = builderInto(noResources);
        nb.gauge("metric")
                .setTags(Collections.singletonList("a:b"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        nb.close();

        assertFalse(
                "empty host resource encodes the same as no resources",
                Arrays.equals(noResources.get(0), fwd.payloads.get(0)));
    }

    @Test
    public void hostTagPicksFirstValue() {
        assertNull(DirectHttpClient.hostTag(null));
        assertNull(DirectHttpClient.hostTag(Collections.<String>emptyList()));
        assertNull(DirectHttpClient.hostTag(Arrays.asList("a:b", "hostname:h1", "hos:t")));
        assertEquals("h1", DirectHttpClient.hostTag(Collections.singletonList("host:h1")));
        assertEquals("h1", DirectHttpClient.hostTag(Arrays.asList("a:b", "host:h1", "host:h2")));
        assertEquals("", DirectHttpClient.hostTag(Collections.singletonList("host:")));
    }

    @Test
    public void extractedTagsAreRemoved() {
        assertNull(DirectHttpClient.withoutExtractedTags(null));

        List<String> none = Arrays.asList("a:b", "hostname:h1", "dd.internal.cardx:low");
        assertSame(none, DirectHttpClient.withoutExtractedTags(none));

        assertEquals(
                Collections.<String>emptyList(),
                DirectHttpClient.withoutExtractedTags(Arrays.asList("host:h1", "host:")));
        assertEquals(
                Arrays.asList("a:b", "c:d"),
                DirectHttpClient.withoutExtractedTags(
                        Arrays.asList("a:b", "host:h1", "c:d", "host:h2")));
        assertEquals(
                Collections.<String>emptyList(),
                DirectHttpClient.withoutExtractedTags(
                        Arrays.asList("dd.internal.card:low", "dd.internal.card:")));
        assertEquals(
                Arrays.asList("a:b", "c:d"),
                DirectHttpClient.withoutExtractedTags(
                        Arrays.asList(
                                "dd.internal.card:low",
                                "a:b",
                                "host:h1",
                                "c:d",
                                "dd.internal.card:high")));
    }

    @Test
    public void splitOnCommaSplitsTags() {
        assertNull(DirectHttpClient.splitOnComma(null));

        List<String> noComma = Arrays.asList("a:b", "", "c:d");
        assertSame(noComma, DirectHttpClient.splitOnComma(noComma));

        assertEquals(
                Arrays.asList("a:b", "c:d", "e:f"),
                DirectHttpClient.splitOnComma(Arrays.asList("a:b,c:d", "e:f")));
        assertEquals(
                Arrays.asList("x", "", "a", "b", "y", "z"),
                DirectHttpClient.splitOnComma(Arrays.asList("x", "", "a,,b,", ",", ",y", "z")));
    }

    @Test
    public void commaSeparatedTagsAreSplit() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge("metric", 1.5, 100, Collections.singletonList("a:b,c:d"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Arrays.asList("a:b", "c:d"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge with comma-separated tags");
    }

    @Test
    public void hostAndCardinalityInsideCommaSeparatedTag() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.count(
                "metric", 20, 100, Collections.singletonList("a:b,host:h1,dd.internal.card:low"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.rate("metric")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", "h1"))
                .setTagsCardinality(TagsCardinality.LOW)
                .setInterval(10)
                .addPoint(100, 2)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "count with host and cardinality in a joined tag");
    }

    @Test
    public void splitTagsCanBeDisabled() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).splitTags(false).build();
        client.gauge("metric", 1.5, 100, Collections.singletonList("a:b,host:h1"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Collections.singletonList("a:b,host:h1"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge with splitting disabled");
    }

    @Test
    public void hostResourceIsATypeNamePair() {
        assertNull(DirectHttpClient.hostResource(null));
        assertEquals(Arrays.asList("host", "h1"), DirectHttpClient.hostResource("h1"));
        assertEquals(Arrays.asList("host", ""), DirectHttpClient.hostResource(""));
    }

    @Test
    public void noCardinalityTagLeavesCardinalityDefault() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge("metric", 1.5, 100, Collections.singletonList("a:b"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Collections.singletonList("a:b"))
                .setTagsCardinality(TagsCardinality.DEFAULT)
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge without cardinality");
    }

    @Test
    public void cardinalityTagIsSentAsCardinality() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge(
                "gauge",
                1.5,
                100,
                Arrays.asList("a:b", "dd.internal.card:high", "host:h1", "dd.internal.card:low"));
        client.count("count", 20, 100, Arrays.asList("dd.internal.card:none", "a:b"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("gauge")
                .setTags(Collections.singletonList("a:b"))
                .setResources(Arrays.asList("host", "h1"))
                .setTagsCardinality(TagsCardinality.HIGH)
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.rate("count")
                .setTags(Collections.singletonList("a:b"))
                .setTagsCardinality(TagsCardinality.NONE)
                .setInterval(10)
                .addPoint(100, 2)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge and count with cardinality tag");
    }

    @Test
    public void distributionSendsCardinalityTagAsCardinality() {
        double[] values = new double[] {1, 2, 2};

        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.distribution(
                "metric", values, 1.0, 100, Arrays.asList("dd.internal.card:orch", "a:b"));
        client.flush();

        Sketch sketch = new Sketch();
        sketch.build(values, 1.0);

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.sketch("metric")
                .setTags(Collections.singletonList("a:b"))
                .setTagsCardinality(TagsCardinality.ORCHESTRATOR)
                .addPoint(100, sketch)
                .close();
        b.close();

        assertSent(expected, fwd, sketchesUri, "distribution with cardinality tag");
    }

    @Test
    public void unknownCardinalityTagLeavesCardinalityDefault() {
        TestForwarder fwd = new TestForwarder();
        DirectHttpClient client = DirectHttpClient.builder(fwd).build();
        client.gauge("metric", 1.5, 100, Arrays.asList("a:b", "dd.internal.card:bogus"));
        client.flush();

        ArrayList<byte[]> expected = new ArrayList<>();
        DirectPayloadBuilder b = builderInto(expected);
        b.gauge("metric")
                .setTags(Collections.singletonList("a:b"))
                .setInterval(10)
                .addPoint(100, 1.5)
                .close();
        b.close();

        assertSent(expected, fwd, seriesUri, "gauge with unknown cardinality tag");
    }

    @Test
    public void cardinalityTagPicksFirstValue() {
        assertNull(DirectHttpClient.cardinalityTag(null));
        assertNull(DirectHttpClient.cardinalityTag(Collections.<String>emptyList()));
        assertNull(DirectHttpClient.cardinalityTag(Arrays.asList("a:b", "dd.internal.cardx:low")));
        assertEquals(
                "low",
                DirectHttpClient.cardinalityTag(
                        Arrays.asList("a:b", "dd.internal.card:low", "dd.internal.card:high")));
        assertEquals(
                "",
                DirectHttpClient.cardinalityTag(Collections.singletonList("dd.internal.card:")));
    }

    @Test
    public void cardinalityParsesTheValuesTheAgentAccepts() {
        assertEquals(TagsCardinality.DEFAULT, DirectHttpClient.cardinality(null));
        assertEquals(TagsCardinality.DEFAULT, DirectHttpClient.cardinality(""));
        assertEquals(TagsCardinality.DEFAULT, DirectHttpClient.cardinality("bogus"));
        assertEquals(TagsCardinality.NONE, DirectHttpClient.cardinality("none"));
        assertEquals(TagsCardinality.LOW, DirectHttpClient.cardinality("low"));
        assertEquals(TagsCardinality.ORCHESTRATOR, DirectHttpClient.cardinality("orch"));
        assertEquals(TagsCardinality.ORCHESTRATOR, DirectHttpClient.cardinality("orchestrator"));
        assertEquals(TagsCardinality.HIGH, DirectHttpClient.cardinality("high"));
        // The agent parses the value case-insensitively.
        assertEquals(TagsCardinality.HIGH, DirectHttpClient.cardinality("HIGH"));
    }
}
