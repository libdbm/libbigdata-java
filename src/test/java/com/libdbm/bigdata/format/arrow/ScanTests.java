package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The arrow format's registration and {@link ArrowScan}: the three extensions, the format found by its magic
 * whatever the extension, every core type read back through the scan's {@code read} and {@code batches} in both
 * formats, the scan's columns or the caller's projection reaching the reader, a filter that prunes nothing but must
 * name the file's columns, the caps, the limit and the block cap.
 */
class ScanTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids and names n0 to n999, in the file format, 100 rows a batch.
     */
    private Location file;

    /**
     * The same rows in the stream format.
     */
    private Location stream;

    /**
     * 1,000 ids and names n0 to n999.
     */
    static Table rows(final int count) {
        final var ids = LongStream.range(0, count).boxed().map(Object.class::cast).toList();
        final var names = LongStream.range(0, count).mapToObj(i -> (Object) ("n" + i)).toList();
        return ok(Table.of("t", List.of(ok(ListColumn.of("id", DataType.INT64, ids, false)),
                ok(ListColumn.of("name", DataType.STRING, names, false))),
                new Schema(List.of(
                        Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false)))));
    }

    static ArrowWriter writer(final boolean stream) {
        return new ArrowWriter(ArrowOptions.builder().stream(stream).rows(100).build());
    }

    private static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    /**
     * Three rows of every core type, the second all nulls, as {@code FileTests} writes them.
     */
    static Table types() {
        final var day = Instant.parse("2024-02-29T00:00:00Z");
        final var moment = Instant.parse("2024-02-29T12:34:56.789012Z");
        final var fields = List.of(Field.of("n", DataType.NULL, true), Field.of("b", DataType.BOOLEAN, true),
                Field.of("i8", DataType.INT8, true), Field.of("i16", DataType.INT16, true),
                Field.of("i32", DataType.INT32, true), Field.of("i64", DataType.INT64, true),
                Field.of("f32", DataType.FLOAT32, true), Field.of("f64", DataType.FLOAT64, true),
                Field.of("s", DataType.STRING, true), Field.of("bin", DataType.BINARY, true),
                Field.of("d", DataType.DATE, true), Field.of("ts", DataType.TIMESTAMP, true),
                Field.of("t", DataType.TIME, true), Field.decimal("dec", 10, 2),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64, true))),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, true),
                        Field.of("z", DataType.STRING, true))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                        List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64, true)))
                        .withNullable(false))));
        final var columns = List.of(column("n", DataType.NULL, null, null, null),
                column("b", DataType.BOOLEAN, true, null, false), column("i8", DataType.INT8, -128L, null, 127L),
                column("i16", DataType.INT16, -32768L, null, 32767L),
                column("i32", DataType.INT32, (long) Integer.MIN_VALUE, null, (long) Integer.MAX_VALUE),
                column("i64", DataType.INT64, Long.MIN_VALUE, null, Long.MAX_VALUE),
                column("f32", DataType.FLOAT32, 1.5, null, -0.25),
                column("f64", DataType.FLOAT64, Math.PI, null, -1e300),
                column("s", DataType.STRING, "héllo", null, ""),
                column("bin", DataType.BINARY, new byte[]{1, 2}, null, new byte[0]),
                column("d", DataType.DATE, day, null, Instant.EPOCH),
                column("ts", DataType.TIMESTAMP, moment, null, Instant.EPOCH),
                column("t", DataType.TIME, Duration.ofSeconds(3_661, 5_000), null, Duration.ZERO),
                column("dec", DataType.DECIMAL, BigInteger.valueOf(12_345), null, BigInteger.valueOf(-1)),
                column("l", DataType.LIST, List.of(1L, 2L), null, List.of()),
                column("st", DataType.STRUCT, map("a", 1L, "z", "x"), null, map("a", null, "z", "y")),
                column("m", DataType.MAP, map("k", 1L), null, map()));
        return ok(Table.of("t", columns, new Schema(fields)));
    }

    /**
     * Whether {@code actual} holds the types, values, precision and scale of {@link #types}.
     */
    static void same(final Table expected, final Table actual) {
        assertEquals(expected.size(), actual.size());
        assertEquals(expected.schema().names(), actual.schema().names());
        for (var i = 0; i < expected.schema().size(); i++) {
            final var field = expected.schema().get(i);
            assertEquals(field.type(), actual.schema().get(i).type(), field.name());
            final var want = expected.column(i).values();
            final var read = actual.column(i).values();
            if (field.type() == DataType.BINARY) {
                assertArrayEquals((byte[]) want.getFirst(), (byte[]) read.getFirst());
                assertNull(read.get(1));
                assertArrayEquals((byte[]) want.get(2), (byte[]) read.get(2));
            } else {
                assertEquals(want, read, field.name());
            }
        }
        assertEquals(10, actual.schema().field("dec").orElseThrow().precision());
        assertEquals(2, actual.schema().field("dec").orElseThrow().scale());
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    @BeforeEach
    void setup() {
        file = at("d.arrow");
        stream = at("d.arrows");
        ok(writer(false).write(LOCAL, file, rows(1000)));
        ok(writer(true).write(LOCAL, stream, rows(1000)));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private Location located(final String format) {
        return "stream".equals(format) ? stream : file;
    }

    @Test
    void testTheInstalledFormatsIncludeArrow() {
        final var installed = Formats.installed();
        assertTrue(installed.names().contains("arrow"), installed.names().toString());
        final var format = new ArrowFormat();
        assertEquals("arrow", format.name());
        assertEquals(Set.of("arrow", "feather", "arrows", "ipc"), format.extensions());
        assertEquals(false, ok(format.holds(LOCAL, Location.file(directory.toString()))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"x.arrow", "x.feather", "x.arrows", "x.ipc", "x.ARROW"})
    void testEachExtensionOpensAnArrowScanOfEitherFormat(final String name) {
        // The extension chooses the format; the magic chooses how the file is read.
        for (final var stream : List.of(false, true)) {
            final var location = at(name);
            ok(writer(stream).write(LOCAL, location, rows(250)));
            final var scan = ok(Formats.installed().open(LOCAL, location, Context.empty()));
            assertInstanceOf(ArrowScan.class, scan);
            assertEquals("Arrow file", scan.label());
            assertEquals(List.of("id", "name"), ok(scan.schema()).orElseThrow().names());
            final var table = ok(scan.read(ScanOptions.defaults()));
            assertEquals(250, table.size());
            assertEquals(249L, values(table, "id").getLast());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEveryCoreTypeReadsBackThroughTheScan(final boolean stream) {
        final var location = at(stream ? "types.arrows" : "types.arrow");
        final var table = types();
        ok(writer(stream).write(LOCAL, location, table));
        final var scan = ArrowScan.builder(LOCAL, location).build();
        assertEquals(table.schema().names(), ok(scan.schema()).orElseThrow().names());
        same(table, ok(scan.read(ScanOptions.defaults())));
        try (var batches = scan.batches(10, null, null)) {
            final var all = batches.map(batch -> ok(batch)).toList();
            assertEquals(1, all.size());
            assertEquals("arrow_batch", all.getFirst().name());
            same(table, all.getFirst());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"file", "stream"})
    void testBatchesAreSlicedToTheSize(final String format) {
        try (var batches = ArrowScan.builder(LOCAL, located(format)).build().batches(30, null, null)) {
            final var sizes = batches.map(batch -> ok(batch).size()).toList();
            assertEquals(1000, sizes.stream().mapToInt(Integer::intValue).sum());
            assertTrue(sizes.stream().allMatch(size -> size <= 30), sizes.toString());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"file", "stream"})
    void testTheScansColumnsAndTheCallersProjectionReachTheReader(final String format) {
        final var location = located(format);
        final var scan = ArrowScan.builder(LOCAL, location).columns(List.of("id")).build();
        assertEquals(List.of("id"), ok(scan.schema()).orElseThrow().names());
        assertEquals(List.of("id"), ok(scan.read(ScanOptions.defaults())).schema().names());
        try (var batches = scan.batches(1000, List.of("name"), null)) {
            assertEquals(List.of("name"), ok(batches.findFirst().orElseThrow()).schema().names());
        }
        assertEquals(List.of("name"), ok(scan.read(ScanOptions.builder().projection(List.of("name")).build()))
                .schema().names());
        failsWith(ArrowScan.builder(LOCAL, location).columns(List.of("ghost")).build().schema(), Kind.INVALID,
                "Unknown column(s) in projection: ghost");
    }

    @ParameterizedTest
    @ValueSource(strings = {"file", "stream"})
    void testAFilterPrunesNothing(final String format) {
        final var scan = ArrowScan.builder(LOCAL, located(format))
                .filter(RowFilter.compare("id", FilterOp.GE, 300L)).build();
        assertEquals(1000, ok(scan.read(ScanOptions.defaults())).size());
        try (var batches = scan.batches(300, null, RowFilter.compare("id", FilterOp.LT, 500L))) {
            assertEquals(1000, batches.mapToLong(batch -> ok(batch).size()).sum());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"file", "stream"})
    void testAFilterOnAColumnTheFileLacksIsInvalid(final String format) {
        final var location = located(format);
        final var ghost = RowFilter.compare("ghost", FilterOp.EQ, 1L);
        final var scan = ArrowScan.builder(LOCAL, location).filter(ghost).build();
        failsWith(scan.read(ScanOptions.defaults()), Kind.INVALID, "Unknown column(s) in filter: ghost");
        try (var batches = scan.batches(10, null, null)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
        // The pushed filter is checked too, its unknown columns sorted, as parquet's.
        final var both = RowFilter.and(List.of(RowFilter.compare("zed", FilterOp.EQ, 1L), ghost));
        try (var batches = ArrowScan.builder(LOCAL, location).build().batches(10, null, both)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost, zed");
        }
        // With a filter of its own, the scan checks the pushed one as well.
        final var own = ArrowScan.builder(LOCAL, location).filter(RowFilter.compare("id", FilterOp.GE, 1L)).build();
        try (var batches = own.batches(10, null, ghost)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
        failsWith(own.read(ScanOptions.builder().filter(ghost).build()), Kind.INVALID,
                "Unknown column(s) in filter: ghost");
        // A filtered column outside the projection is the file's, so it is known.
        assertEquals(List.of("name"), ok(ArrowScan.builder(LOCAL, location).columns(List.of("name"))
                .filter(RowFilter.compare("id", FilterOp.EQ, 1L)).build().read(ScanOptions.defaults()))
                .schema().names());
    }

    @ParameterizedTest
    @ValueSource(strings = {"file", "stream"})
    void testAReadWithALimitStopsAtIt(final String format) {
        final var table = ok(ArrowScan.builder(LOCAL, located(format)).build().read(ScanOptions.builder().limit(150)
                .projection(List.of("id")).build()));
        assertEquals(150, table.size());
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(149L, values(table, "id").getLast());
    }

    @Test
    void testTheReadCapsApply() {
        final var caps = ScanOptions.builder().maxRows(10L).build();
        failsWith(ArrowScan.builder(LOCAL, file).build().read(caps), Kind.LIMIT, "Arrow file exceeds maxRows=10");
        // A stream's message names an Arrow file too.
        failsWith(ArrowScan.builder(LOCAL, stream).build().read(caps), Kind.LIMIT, "Arrow file exceeds maxRows=10");
        final var none = ScanOptions.builder().maxRows(null).maxBytes(null).build();
        assertEquals(1000, ok(ArrowScan.builder(LOCAL, stream).build().read(none)).size());
    }

    @Test
    void testTheBlockCapRefusesALargeBatchBeforeItIsRead() {
        // A record batch over the block is LIMIT, with the reader's message.
        try (var batches = ArrowScan.builder(LOCAL, file).block(64L).build().batches(10, null, null)) {
            failsWith(batches.toList().getFirst(), Kind.LIMIT, "exceeds maxBytes=64");
        }
        try (var batches = ArrowScan.builder(LOCAL, stream).block(64L).build().batches(10, null, null)) {
            failsWith(batches.toList().getFirst(), Kind.LIMIT, "exceeds maxBytes=64");
        }
        // The default is the library's byte cap; null is no ceiling.
        for (final var location : List.of(file, stream)) {
            for (final var block : new Long[]{Limits.BYTES, null}) {
                try (var batches = ArrowScan.builder(LOCAL, location).block(block).build().batches(10, null,
                        null)) {
                    assertEquals(1000, batches.mapToLong(batch -> ok(batch).size()).sum());
                }
            }
        }
        // A read is the batches collected, so the block bounds it too.
        failsWith(ArrowScan.builder(LOCAL, file).block(64L).build().read(ScanOptions.defaults()), Kind.LIMIT,
                "exceeds maxBytes=64");
    }

    /**
     * A read of the scan is its batches collected: each record batch, whole, is refused past the scan's block before
     * it is read, and the bytes counted against the caller's cap are those of the columns read, so a projection of a
     * narrow column passes a cap the whole batch would not. In either format: 2,000 rows of a 500-character {@code a}
     * and an INT64 {@code b}.
     */
    @Test
    void testAReadCountsTheColumnsReadAndTheBlockBoundsTheWholeBatch() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 2000; i++) {
            rows.add(Map.of("a", "x".repeat(500), "b", i));
        }
        final var table = ok(Table.rows("t", rows));
        for (final var stream : List.of(false, true)) {
            final var location = at(stream ? "wide.arrows" : "wide.arrow");
            ok(new ArrowWriter(ArrowOptions.builder().stream(stream).build()).write(LOCAL, location, table));
            final var narrow = ok(ArrowScan.builder(LOCAL, location).build().read(ScanOptions.builder()
                    .maxBytes(100_000L).projection(List.of("b")).build()));
            assertEquals(2000, narrow.size());
            failsWith(ArrowScan.builder(LOCAL, location).build().read(ScanOptions.builder().maxBytes(100_000L)
                    .build()), Kind.LIMIT, "Arrow file exceeds maxBytes=100000");
            failsWith(ArrowScan.builder(LOCAL, location).block(100_000L).build().read(ScanOptions.builder()
                    .maxBytes(null).projection(List.of("b")).build()), Kind.LIMIT, "exceeds maxBytes=100000");
        }
    }

    @Test
    void testAMissingFileIsMissing() {
        final var missing = ArrowScan.builder(LOCAL, at("none.arrow")).build();
        failsWith(missing.schema(), Kind.MISSING);
        failsWith(missing.read(ScanOptions.defaults()), Kind.MISSING);
        try (var batches = missing.batches(10, null, null)) {
            failsWith(batches.findFirst().orElseThrow(), Kind.MISSING);
        }
    }
}
