/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Thread-safe, lock-free version of {@link Bins}: any thread can increment while another drains.
 *
 * <p>Counters live in tables of lazily created pages, as in {@link Bins}. All threads share one
 * table until two of them update the same counter at the same time; from then on, each thread
 * increments a table picked by its id, one per CPU up to 16, so contended counters cost memory
 * instead of cache lines bouncing between cores. Draining takes each counter with {@code
 * getAndSet(0)}, so every increment is drained exactly once.
 *
 * <p>Independent of how values map to indexes, like {@link Bins}.
 */
final class AtomicBins {
    // Number of tables used once threads collide on a counter: one per CPU, up to 16.
    private static final int stripeCount =
            Math.min(16, Integer.highestOneBit(Runtime.getRuntime().availableProcessors() * 2 - 1));

    private final int pageCount;
    private final AtomicReferenceArray<AtomicLongArray> shared;
    private final AtomicReference<AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>>>
            stripes =
                    new AtomicReference<
                            AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>>>();

    AtomicBins(int indexCount) {
        pageCount = (indexCount + Bins.pageSize - 1) >>> Bins.pageBits;
        shared = new AtomicReferenceArray<>(pageCount);
    }

    /** Adds n, which must be positive, to the counter at index, saturating at Long.MAX_VALUE. */
    void increment(int index, long n) {
        final int p = index >>> Bins.pageBits;
        final int i = index & (Bins.pageSize - 1);
        AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>> tables = stripes.get();
        if (tables == null) {
            final AtomicLongArray page = page(shared, p);
            final long c = page.get(i);
            if (page.compareAndSet(i, c, Bins.satAdd(c, n))) {
                return;
            }
            // Another thread updated this counter at the same time: give threads their own tables.
            tables = useStripes();
        }
        final int t = (int) (Thread.currentThread().getId() & (stripeCount - 1));
        AtomicReferenceArray<AtomicLongArray> table = tables.get(t);
        if (table == null) {
            tables.compareAndSet(t, null, new AtomicReferenceArray<AtomicLongArray>(pageCount));
            table = tables.get(t);
        }
        final AtomicLongArray page = page(table, p);
        // Saturating, even for n == 1: a large increment may have saturated the counter already.
        while (true) {
            final long c = page.get(i);
            if (page.compareAndSet(i, c, Bins.satAdd(c, n))) {
                return;
            }
        }
    }

    /** Adds every counter of other, which must have the same index range. */
    void addAll(Bins other) {
        for (int w = 0; w < other.usedPages.length; w++) {
            for (long used = other.usedPages[w]; used != 0; used &= used - 1) {
                final int p = (w << 6) | Long.numberOfTrailingZeros(used);
                final long[] page = other.pages[p];
                for (int i = 0; i < Bins.pageSize; i++) {
                    if (page[i] != 0) {
                        increment((p << Bins.pageBits) | i, page[i]);
                    }
                }
            }
        }
    }

    /**
     * Moves every counter into dst, which must have the same index range, leaving them at zero.
     * Increments can continue concurrently: each one is drained exactly once.
     *
     * @param range receives the lowest and highest drained index, when the result is not zero.
     * @return the sum of the drained counters, saturating at Long.MAX_VALUE.
     */
    long drainTo(Bins dst, int[] range) {
        final long[] state = {0, Integer.MAX_VALUE, Integer.MIN_VALUE}; // total, lowest, highest
        drainTable(shared, dst, state);
        final AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>> tables = stripes.get();
        if (tables != null) {
            for (int t = 0; t < tables.length(); t++) {
                final AtomicReferenceArray<AtomicLongArray> table = tables.get(t);
                if (table != null) {
                    drainTable(table, dst, state);
                }
            }
        }
        range[0] = (int) state[1];
        range[1] = (int) state[2];
        return state[0];
    }

    private void drainTable(AtomicReferenceArray<AtomicLongArray> table, Bins dst, long[] state) {
        for (int p = 0; p < pageCount; p++) {
            final AtomicLongArray page = table.get(p);
            if (page == null) {
                continue;
            }
            for (int i = 0; i < Bins.pageSize; i++) {
                // Read first to avoid writing, and taking ownership of, untouched cache lines.
                if (page.get(i) == 0) {
                    continue;
                }
                final long c = page.getAndSet(i, 0);
                if (c == 0) {
                    continue;
                }
                final int index = (p << Bins.pageBits) | i;
                state[1] = Math.min(state[1], index);
                state[2] = Math.max(state[2], index);
                dst.incrementIndex(index, c);
                state[0] = Bins.satAdd(state[0], c);
            }
        }
    }

    /** Switches to per-thread tables, if not done yet. Package-private for tests. */
    AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>> useStripes() {
        stripes.compareAndSet(
                null, new AtomicReferenceArray<AtomicReferenceArray<AtomicLongArray>>(stripeCount));
        return stripes.get();
    }

    private static AtomicLongArray page(AtomicReferenceArray<AtomicLongArray> table, int p) {
        final AtomicLongArray page = table.get(p);
        if (page != null) {
            return page;
        }
        table.compareAndSet(p, null, new AtomicLongArray(Bins.pageSize));
        return table.get(p);
    }
}
