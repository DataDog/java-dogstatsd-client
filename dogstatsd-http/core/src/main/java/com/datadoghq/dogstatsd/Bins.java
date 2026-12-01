/* Unless explicitly stated otherwise all files in this repository are
 * licensed under the Apache 2.0 License.
 *
 * This product includes software developed at Datadog
 *  (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.
 */

package com.datadoghq.dogstatsd;

import java.util.Arrays;

/**
 * Saturating 64-bit counters indexed by bin index in {@code [0, indexCount)}, for one-thread use.
 *
 * <p>Counters are kept in pages of {@value #pageSize}, allocated as observations reach them, so
 * incrementing takes constant time. A bitmask of the pages holding non-zero counters lets clearing
 * and iterating only visit those.
 *
 * <p>Independent of how values map to indexes: {@link Sketch} extends it with DDSketch keys, and
 * other bucketed sketches, such as base-2 exponential histograms, can extend it with their own
 * mapping. Extending rather than holding a {@code Bins} keeps the counters one load away on the
 * recording path.
 */
class Bins {
    static final int pageBits = 8;
    static final int pageSize = 1 << pageBits;

    /** Receives the non-zero counters of {@link #forEachBin}, in increasing index order. */
    interface Visitor {
        void visit(int index, long count);
    }

    final int pageCount;
    long[][] pages;
    // Bit p is set when page p has non-zero counters.
    long[] usedPages;
    // Number of non-zero counters.
    int populated;

    Bins(int indexCount) {
        pageCount = (indexCount + pageSize - 1) >>> pageBits;
        pages = new long[pageCount][];
        usedPages = new long[(pageCount + 63) >>> 6];
    }

    /** Adds n, which must be positive, to the counter at index, saturating at Long.MAX_VALUE. */
    final void incrementIndex(int index, long n) {
        final int p = index >>> pageBits;
        long[] page = pages[p];
        if (page == null) {
            page = new long[pageSize];
            pages[p] = page;
        }
        final int i = index & (pageSize - 1);
        final long c = page[i];
        if (c == 0) {
            populated++;
            usedPages[p >>> 6] |= 1L << p;
        }
        page[i] = satAdd(c, n);
    }

    /** Feeds each non-zero counter to visitor, in increasing index order. */
    final void forEachBin(Visitor visitor) {
        for (int w = 0; w < usedPages.length; w++) {
            for (long used = usedPages[w]; used != 0; used &= used - 1) {
                final int p = (w << 6) | Long.numberOfTrailingZeros(used);
                final long[] page = pages[p];
                for (int i = 0; i < pageSize; i++) {
                    if (page[i] != 0) {
                        visitor.visit((p << pageBits) | i, page[i]);
                    }
                }
            }
        }
    }

    /**
     * Adds every counter of other, which must have the same index range, to this one. Reads each
     * counter before updating it, so adding bins to themselves works too.
     */
    final void addBins(Bins other) {
        for (int w = 0; w < other.usedPages.length; w++) {
            for (long used = other.usedPages[w]; used != 0; used &= used - 1) {
                final int p = (w << 6) | Long.numberOfTrailingZeros(used);
                final long[] page = other.pages[p];
                for (int i = 0; i < pageSize; i++) {
                    final long c = page[i];
                    if (c != 0) {
                        incrementIndex((p << pageBits) | i, c);
                    }
                }
            }
        }
    }

    /** Sets every counter to zero, keeping allocated pages. */
    final void clearBins() {
        if (populated == 0) {
            return;
        }
        for (int w = 0; w < usedPages.length; w++) {
            for (long used = usedPages[w]; used != 0; used &= used - 1) {
                Arrays.fill(pages[(w << 6) | Long.numberOfTrailingZeros(used)], 0);
            }
            usedPages[w] = 0;
        }
        populated = 0;
    }

    /** Exchanges counters with other, which must have the same index range, without copying. */
    final void swapBins(Bins other) {
        final long[][] otherPages = other.pages;
        final long[] otherUsedPages = other.usedPages;
        final int otherPopulated = other.populated;
        other.pages = pages;
        other.usedPages = usedPages;
        other.populated = populated;
        pages = otherPages;
        usedPages = otherUsedPages;
        populated = otherPopulated;
    }

    // a >= 0 && b >= 0
    static long satAdd(long a, long b) {
        long r = a + b;
        if (r < 0) {
            r = Long.MAX_VALUE;
        }
        return r;
    }
}
