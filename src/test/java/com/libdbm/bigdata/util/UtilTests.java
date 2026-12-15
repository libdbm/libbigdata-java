package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the varint and zigzag codings, the line splitter and the parallel map.
 */
class UtilTests {

    private static byte[] encode(final long value) {
        final var out = new ByteArrayOutputStream();
        Varint.write(out, value);
        return out.toByteArray();
    }

    private static List<Result<Lines.Line, ErrorDetails>> split(final int max, final String... chunks) {
        try (final var lines = Lines.split(Stream.of(chunks), max, "record")) {
            return lines.toList();
        }
    }

    private static Lines.Line line(final String text, final String end) {
        return new Lines.Line(text, end);
    }

    @Test
    void testVarintsRoundTripEveryLongNegativesAsTenUnsignedBytes() {
        for (final var value : List.of(0L, 1L, 127L, 128L, 300L, 1L << 62, -1L, Long.MIN_VALUE)) {
            final var bytes = encode(value);
            assertEquals(new Varint.Read(value, bytes.length), Varint.read(bytes, 0, 10, "test").value());
        }
        assertEquals(10, encode(-1).length);
        assertEquals(2, encode(300).length);
    }

    @Test
    void testZigzagMapsSmallMagnitudesToSmallCodesAndBack() {
        for (final var value : List.of(0L, -1L, 1L, -2L, 1L << 62, Long.MIN_VALUE)) {
            assertEquals(value, Varint.unzigzag(Varint.zigzag(value)));
        }
        assertEquals(List.of(0L, 1L, 2L, 3L), Stream.of(0L, -1L, 1L, -2L).map(Varint::zigzag).toList());
    }

    @Test
    void testATruncatedOrOverlongVarintIsCorruptNamingIt() {
        final var truncated = Varint.read(new byte[]{(byte) 0x80}, 0, 10, "Thrift");
        assertEquals(Kind.CORRUPT, truncated.error().kind());
        assertTrue(truncated.error().message().contains("Thrift"));
        final var overlong = new byte[6];
        Arrays.fill(overlong, (byte) 0x80);
        assertEquals(Kind.CORRUPT, Varint.read(overlong, 0, 5, "RLE").error().kind());
    }

    @Test
    void testLinesSplitOnEveryTerminatorKeepingIt() {
        final var lines = split(100, "a\nb\r\nc\rd");
        assertEquals(List.of(Result.ok(line("a", "\n")), Result.ok(line("b", "\r\n")), Result.ok(line("c", "\r")),
                Result.ok(line("d", ""))), lines);
    }

    @Test
    void testACarriageReturnEndingAChunkWaitsForTheNext() {
        assertEquals(List.of(Result.ok(line("a", "\r\n")), Result.ok(line("b", "\n"))), split(100, "a\r", "\nb\n"));
        assertEquals(List.of(Result.ok(line("a", "\r")), Result.ok(line("b", ""))), split(100, "a\r", "b"));
        assertEquals(List.of(Result.ok(line("a", "\r"))), split(100, "a\r"));
        assertEquals(List.of(Result.ok(line("ab", "\n"))), split(100, "a", "b\n"));
        assertEquals(List.of(), split(100));
    }

    @Test
    void testALineOverTheCapEndsTheStreamWithOneError() {
        final var lines = split(3, "ab\n", "cdef", "gh\nij\n");
        assertEquals(2, lines.size());
        assertEquals(Result.ok(line("ab", "\n")), lines.getFirst());
        assertEquals(Kind.CORRUPT, lines.get(1).error().kind());
        assertEquals("record exceeds maxRecordBytes (3)", lines.get(1).error().message());
    }

    // A custom terminator splits alone, even across chunks; a line holding a \n is one line; a last terminator closes
    // the last line; and the cap holds for a line within one chunk and one in progress.
    @Test
    void testACustomTerminatorSplitsAcrossChunks() {
        final var expected = List.of(Result.ok(line("a\nb", "||")), Result.ok(line("", "||")),
                Result.ok(line("c", "||")));
        try (final var lines = Lines.split(Stream.of("a\nb|", "|||c|", "|"), 100, "record", "||")) {
            assertEquals(expected, lines.toList());
        }
        try (final var lines = Lines.split(Stream.of("ab;", "c"), 100, "record", ";")) {
            assertEquals(List.of(Result.ok(line("ab", ";")), Result.ok(line("c", ""))), lines.toList());
        }
        for (final var chunks : List.of(List.of("ab;cdef;g"), List.of("ab;cd", "ef", "g;"))) {
            try (final var lines = Lines.split(chunks.stream(), 3, "record", ";")) {
                final var found = lines.toList();
                assertEquals(2, found.size(), chunks.toString());
                assertEquals(Result.ok(line("ab", ";")), found.getFirst());
                assertEquals("record exceeds maxRecordBytes (3)", found.get(1).error().message());
            }
        }
    }

    @Test
    void testCappedLinesDropTheTerminators() {
        try (final var lines = Lines.capped(Stream.of("x\r\ny"), 10, "line")) {
            assertEquals(List.of(Result.ok("x"), Result.ok("y")), lines.toList());
        }
    }

    @Test
    void testParallelMapKeepsInputOrderAndBoundsConcurrency() {
        final var running = new AtomicInteger();
        final var peak = new AtomicInteger();
        final var items = new ArrayList<Integer>();
        for (var i = 0; i < 40; i++) {
            items.add(i);
        }
        final var out = Parallel.map(items, item -> {
            peak.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                Thread.sleep((40 - item) % 5);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            running.decrementAndGet();
            return Result.ok(item * 2);
        }, 4, null);
        assertEquals(items.stream().map(item -> item * 2).toList(), out.value());
        assertTrue(peak.get() <= 4, "peak " + peak.get());
        assertEquals(List.of(), Parallel.map(List.<Integer>of(), item -> Result.ok(item), 3, null).value());
    }

    @Test
    void testParallelMapStopsAtTheFirstErrorAndEachCanAbort() {
        final var started = new AtomicInteger();
        final var items = new ArrayList<Integer>();
        for (var i = 0; i < 100; i++) {
            items.add(i);
        }
        final var failed = Parallel.map(items, item -> {
            started.incrementAndGet();
            return item == 3 ? Result.fail(Kind.IO, "boom") : Result.ok(item);
        }, 1, null);
        assertEquals("boom", failed.error().message());
        assertEquals(4, started.get());
        final var total = new AtomicInteger();
        final var capped = Parallel.map(items, item -> Result.ok(item), 2,
                result -> total.addAndGet(result) > 10 ? Result.fail(Kind.LIMIT, "over") : Result.ok(null));
        assertEquals(Kind.LIMIT, capped.error().kind());
    }

    @Test
    void testParallelWorkersStopPullingItemsAfterAnError() {
        final var started = new AtomicInteger();
        final var items = new ArrayList<Integer>();
        for (var i = 0; i < 1000; i++) {
            items.add(i);
        }
        final var failed = Parallel.map(items, item -> {
            started.incrementAndGet();
            if (item == 0) {
                return Result.fail(Kind.IO, "first");
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            return Result.ok(item);
        }, 4, null);
        assertEquals("first", failed.error().message());
        // Without the stop, the three other workers would run all 1000 items.
        assertTrue(started.get() < 50, "started " + started.get());
    }
}
