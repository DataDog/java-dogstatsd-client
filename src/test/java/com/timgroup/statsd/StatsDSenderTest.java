package com.timgroup.statsd;

import static org.junit.Assert.assertEquals;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class StatsDSenderTest {
    @Test
    public void sendsFinalBufferWhenShutdownFollowsEmptyObservation() throws Exception {
        BufferPool pool = new BufferPool(1, 32, false);
        ByteBuffer last = pool.borrow();
        last.put((byte) 42);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FinalBatchQueue queue = new FinalBatchQueue(last);
        // Drive the worker loop synchronously to control the shutdown interleaving.
        StatsDSender sender =
                new StatsDSender(Channels.newChannel(out), null, pool, queue, 0, null);
        queue.sender = sender;
        sender.sendLoop();
        assertEquals(1, out.size());
    }

    private static final class FinalBatchQueue extends LinkedBlockingQueue<ByteBuffer> {
        private ByteBuffer last;
        private StatsDSender sender;

        FinalBatchQueue(ByteBuffer last) {
            this.last = last;
        }

        private void finishProducing() {
            if (last == null) {
                return;
            }
            add(last);
            last = null;
            try {
                sender.shutdown(true);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public boolean isEmpty() {
            boolean empty = super.isEmpty();
            finishProducing();
            return empty;
        }

        @Override
        public ByteBuffer poll(long timeout, TimeUnit unit) throws InterruptedException {
            finishProducing();
            return super.poll(timeout, unit);
        }
    }
}
