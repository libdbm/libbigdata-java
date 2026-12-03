package com.libdbm.bigdata.format.parquet.internal.reader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The rows a page index keeps: which pages hold them, and ranges built in order.
 */
class RangesTests {

    @Test
    void testThePagesHoldingARangeAreFound() {
        // Pages of rows [0, 10), [10, 20), [20, 30), [30, 40); ranges [5, 6) and [30, 31).
        final var kept = new Ranges(new long[]{5, 30}, new long[]{6, 31});
        assertArrayEquals(new boolean[]{true, false, false, true}, kept.pages(new long[]{0, 10, 20, 30}, 40));
        // A range ending where a page starts does not reach it; one spanning pages reaches each.
        final var spanning = new Ranges(new long[]{8}, new long[]{25});
        assertArrayEquals(new boolean[]{true, true, true, false}, spanning.pages(new long[]{0, 10, 20, 30}, 40));
        assertArrayEquals(new boolean[]{false, false}, new Ranges(new long[]{0}, new long[]{10})
                .pages(new long[]{10, 20}, 30));
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    void testPagesAndRangesAreWalkedTogether() {
        // 100,000 pages of 20 rows, and a million single-row ranges, one every other row: a walk of each page over
        // every range would take 10^11 steps.
        final var firsts = LongStream.range(0, 100_000).map(page -> page * 20).toArray();
        final var starts = LongStream.range(0, 1_000_000).map(row -> row * 2).toArray();
        final var ends = LongStream.of(starts).map(row -> row + 1).toArray();
        final var held = new Ranges(starts, ends).pages(firsts, 2_000_000);
        assertEquals(100_000, held.length);
        for (final var each : held) {
            assertEquals(true, each);
        }
    }

    @Test
    void testABuilderJoinsRangesThatMeet() {
        final var builder = new Ranges.Builder();
        for (var row = 0L; row < 20; row += 2) {
            builder.add(row, row + 1);
        }
        builder.add(20, 30);
        builder.add(30, 35);
        builder.add(32, 33);
        final var built = builder.build();
        assertArrayEquals(LongStream.concat(LongStream.range(0, 10).map(i -> i * 2), LongStream.of(20)).toArray(),
                built.starts());
        assertArrayEquals(LongStream.concat(LongStream.range(0, 10).map(i -> i * 2 + 1), LongStream.of(35)).toArray(),
                built.ends());
    }
}
