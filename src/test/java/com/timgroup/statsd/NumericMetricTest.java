package com.timgroup.statsd;

import static org.junit.Assert.assertEquals;

import java.util.Collections;
import org.junit.Test;

public class NumericMetricTest {
    private static class CapturingClient extends NonBlockingStatsDClient {
        Message last;

        CapturingClient() {
            super(
                    new NonBlockingStatsDClientBuilder()
                            .withEnvironmentVariables(Collections.<String, String>emptyMap())
                            .hostname("localhost")
                            .port(8125)
                            .enableTelemetry(false)
                            .originDetectionEnabled(false)
                            .resolve());
        }

        @Override
        boolean sendMetric(Message message) {
            last = message;
            return true;
        }
    }

    @Test
    public void serializesAggregatedAndUnaggregatedValues() {
        CapturingClient client = new CapturingClient();
        try {
            client.histogram("size", Long.MAX_VALUE);
            assertEquals("size:9223372036854775807|h", render(client.last));
            client.histogram("delay", 42.125);
            assertEquals("delay:42.125|h", render(client.last));

            client.count("items", 1024L);
            Message count = client.last;
            client.count("items", 21L);
            count.aggregate(client.last);
            count.aggregate(client.last);
            assertEquals("items:1066|c", render(count));

            client.recordGaugeValue("load", 1.25);
            Message gauge = client.last;
            client.recordGaugeValue("load", 4.125);
            gauge.aggregate(client.last);
            assertEquals("load:4.125|g", render(gauge));

            client.recordGaugeValue("load", 9007199254740993L);
            gauge.aggregate(client.last);
            assertEquals("load:9007199254740993|g", render(gauge));
        } finally {
            client.stop();
        }
    }

    private String render(Message message) {
        StringBuilder builder = new StringBuilder();
        message.writeTo(builder, 1024);
        return builder.toString().trim();
    }
}
