package org.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.internal.Internals;

import java.lang.reflect.Array;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A slice of any column is a view of its parent's buffers: an integer, float, primitive, text or boolean column shares
 * its arrays from a start, a list column its list's sublist. Every operation on a view answers as on a copy of its
 * rows: starts at each bit of a byte and past it, empty, one-row and whole slices, and slices of slices.
 */
class ViewsTests {

    private static final int N = 300;

    /**
     * One column of each fixed-width type, with NULLs.
     */
    private static List<Column> columns() {
        final var random = new Random(17);
        final var day = Instant.parse("2024-03-01T00:00:00Z");
        final var longs = new ArrayList<Long>();
        final var doubles = new ArrayList<Double>();
        final var days = new ArrayList<Object>();
        final var stamps = new ArrayList<Object>();
        final var decimals = new ArrayList<Object>();
        final var times = new ArrayList<Object>();
        final var texts = new ArrayList<String>();
        final var flags = new ArrayList<Boolean>();
        final var lists = new ArrayList<Object>();
        final var words = List.of("", "a", "é", "😀", "abcdefghijk", "zz");
        for (var i = 0; i < N; i++) {
            final var empty = random.nextInt(5) == 0;
            longs.add(empty ? null : (long) random.nextInt(200) - 100);
            doubles.add(empty ? null : random.nextDouble() - 0.5);
            days.add(empty ? null : day.plus(Duration.ofDays(random.nextInt(100))));
            stamps.add(empty ? null : day.plusNanos(random.nextLong(1L << 40) * 1000));
            decimals.add(empty ? null : BigInteger.valueOf(random.nextInt(100_000)));
            times.add(empty ? null : Duration.ofSeconds(random.nextInt(86_400)));
            texts.add(empty ? null : words.get(random.nextInt(words.size())) + random.nextInt(9));
            flags.add(empty ? null : random.nextBoolean());
            lists.add(empty ? null : List.of((long) random.nextInt(9), (long) i));
        }
        final var out = new ArrayList<Column>();
        for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64)) {
            out.add(ok(IntegerColumn.of("i", type, longs)));
        }
        out.add(ok(IntegerColumn.of("n", DataType.INT64, longs.stream().map(v -> v == null ? 0L : v).toList(),
                false)));
        for (final var type : List.of(DataType.FLOAT32, DataType.FLOAT64)) {
            out.add(ok(FloatColumn.of("f", type, doubles)));
        }
        final var access = Internals.access();
        out.add(access.encode("d", DataType.DATE, days, true).orElseThrow());
        out.add(access.encode("t", DataType.TIMESTAMP, stamps, true).orElseThrow());
        out.add(access.encode("m", DataType.DECIMAL, decimals, true).orElseThrow());
        out.add(access.encode("c", DataType.TIME, times, true).orElseThrow());
        out.add(ok(StringColumn.of("s", texts)));
        out.add(ok(BoolColumn.of("b", flags)));
        out.add(ok(ListColumn.of("l", DataType.LIST, lists, true)));
        return out;
    }

    /**
     * Every observable of {@code column}, for comparing a view with a copy.
     */
    private static List<Object> observe(final Column column) {
        final var out = new ArrayList<Object>();
        out.add(column.size());
        out.add(column.nulls());
        out.add(column.nullable());
        out.add(column.type());
        out.add(column.values());
        final var nulls = new ArrayList<Boolean>();
        for (var i = 0; i < column.size(); i++) {
            nulls.add(column.isNull(i));
            out.add(column.value(i));
        }
        out.add(nulls);
        if (column instanceof IntegerColumn integers) {
            for (var i = 0; i < column.size(); i++) {
                out.add(integers.isNull(i) ? null : integers.toLong(i));
            }
        }
        if (column instanceof StringColumn text) {
            final var access = Internals.access();
            final var offsets = access.offsets(text);
            final var bytes = (byte[]) access.buffer(text);
            for (var i = 0; i < column.size(); i++) {
                out.add(text.toString(i));
                out.add(text.compare(i, text, column.size() - 1 - i));
                // The offsets of its own rows, into the bytes.
                out.add(text.isNull(i) ? null : new String(bytes, offsets[i], offsets[i + 1] - offsets[i],
                        StandardCharsets.UTF_8));
            }
            out.add(text.interned());
            out.add(access.codes(text).codes().length);
        }
        if (column instanceof BoolColumn flags) {
            for (var i = 0; i < column.size(); i++) {
                out.add(flags.isNull(i) ? null : flags.toBoolean(i));
            }
            out.add(Internals.access().range(flags) instanceof byte[] bits ? bits.length : -1);
        }
        out.add(column.stats());
        final var picks = new int[Math.min(column.size(), 5)];
        for (var i = 0; i < picks.length; i++) {
            picks[i] = column.size() - 1 - i * 2 % column.size();
        }
        out.add(column.filter(picks).values());
        out.add(column.withName("renamed").values());
        return out;
    }

    /**
     * A copy of rows {@code from} to {@code to} of {@code column}, built from its values, sharing nothing.
     */
    private static Column copy(final Column column, final int from, final int to) {
        final var picks = new int[to - from];
        for (var i = 0; i < picks.length; i++) {
            picks[i] = from + i;
        }
        return column.filter(picks);
    }

    @Test
    void testAViewAnswersAsACopyOfItsRows() {
        final var access = Internals.access();
        for (final var column : columns()) {
            for (final var from : new int[]{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 13, 64, 299, 300}) {
                for (final var to : new int[]{from, Math.min(N, from + 1), Math.min(N, from + 37), N}) {
                    final var view = column.slice(from, to);
                    if (!(column instanceof ListColumn)) {
                        assertSame(access.buffer(column), access.buffer(view), column.type() + " " + from);
                        assertEquals(from, access.start(view));
                    }
                    assertEquals(observe(copy(column, from, to)), observe(view), column.type() + " [" + from + ", "
                            + to + ")");
                    if (to - from > 4) {
                        // A slice of a slice: a view at the sum of the starts.
                        final var inner = view.slice(3, to - from - 1);
                        if (!(column instanceof ListColumn)) {
                            assertEquals(from + 3, access.start(inner));
                        }
                        assertEquals(observe(copy(column, from + 3, to - 1)), observe(inner),
                                column.type() + " [" + from + " + 3, " + (to - 1) + ")");
                    }
                }
            }
        }
    }

    @Test
    void testEveryViewOfAShortColumnAnswersAsACopy() {
        // Columns of 1 to 12 rows, whose views share their bitmap's every byte: no NULL of a row outside the view
        // may show in it.
        for (final var column : columns()) {
            for (var length = 1; length <= 12; length++) {
                final var small = copy(column, 0, length);
                for (var from = 0; from <= length; from++) {
                    for (var to = from; to <= length; to++) {
                        assertEquals(observe(copy(small, from, to)), observe(small.slice(from, to)),
                                column.type() + " of " + length + " [" + from + ", " + to + ")");
                    }
                }
            }
        }
    }

    @Test
    void testACopyHoldsOnlyItsRows() {
        final var access = Internals.access();
        for (final var column : columns()) {
            final var view = column.slice(5, 45);
            final var copy = view.copy();
            assertEquals(view.values(), copy.values(), column.type().toString());
            assertEquals(column.nullable(), copy.nullable(), column.type().toString());
            if (!(column instanceof ListColumn)) {
                // Buffers sized to its 40 rows: a text's bytes its own, a boolean's bits 5 bytes.
                assertEquals(0, access.start(copy), column.type().toString());
                final var buffer = access.buffer(copy);
                final var length = switch (copy) {
                    case StringColumn text -> ((byte[]) buffer).length - access.offsets(text)[40];
                    case BoolColumn ignored -> ((byte[]) buffer).length - 5;
                    default -> Array.getLength(buffer) - 40;
                };
                assertEquals(0, length, column.type().toString());
            }
        }
    }

    @Test
    void testAViewsMemoryIsItsRows() {
        for (final var column : columns()) {
            final var view = column.slice(5, 45);
            assertEquals(copy(column, 5, 45).memory(), view.memory(), column.type().toString());
        }
    }
}
