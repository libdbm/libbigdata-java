package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.ColumnBounds;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.internal.Bounds;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnOrder;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Statistics and row-group pruning: pushdown, statistics of binary columns, and pruning in all-required nested files.
 * Statistics become bounds through {@link Bounds#of}, and a filtered read is
 * {@link DataFrame#read(Storage, Location, ParquetOptions, ScanOptions)} with the filter
 * and projection in {@link ScanOptions}. The tests read the pruning counter as deltas.
 */
class PruningTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private static byte[] bytes(final Path file) {
        try {
            return Files.readAllBytes(file);
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    private static void put(final Path file, final byte[] bytes) {
        try {
            Files.write(file, bytes);
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Table read(final Location location, final RowFilter filter, final List<String> columns) {
        return ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location,
                ScanOptions.builder().filter(filter).projection(columns).build()));
    }

    private static Table read(final Location location, final RowFilter filter) {
        return read(location, filter, null);
    }

    /**
     * A read of {@code location} with a filter and projection, executed.
     */
    private static Table frame(final Location location, final RowFilter filter, final List<String> columns) {
        return ok(ok(DataFrame.read(LOCAL, location, ParquetOptions.defaults(),
                ScanOptions.builder().filter(filter).projection(columns).build())).execute());
    }

    private static Table frame(final Location location, final RowFilter filter) {
        return frame(location, filter, null);
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    private static void write(final Location location, final Table table, final ParquetOptions options) {
        ok(new ParquetWriter(options).write(LOCAL, location, table));
    }

    private static ParquetOptions groups(final int rows) {
        return ParquetOptions.builder().rows(rows).build();
    }

    private static byte[] i64(final long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private static byte[] i32(final int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }

    private static byte[] f64(final double value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array();
    }

    /**
     * Statistics of the deprecated {@code min} and {@code max} only.
     */
    private static Statistics legacy(final byte[] min, final byte[] max) {
        return new Statistics(max, min, null, null, null, null);
    }

    /**
     * Statistics of {@code min_value} and {@code max_value}, with {@code nulls} nulls.
     */
    private static Statistics stats(final byte[] min, final byte[] max, final Long nulls) {
        return new Statistics(null, null, nulls, null, max, min);
    }

    /**
     * A row group of 100 rows covering [low, high] for {@code column}, with no nulls.
     */
    private static Map<String, ColumnBounds> range(final String column, final Object low, final Object high,
            final long nulls) {
        return Map.of(column, new ColumnBounds(low, high, nulls, null, 100, true));
    }

    /**
     * {@code id} (int32, 0 to n - 1) and a struct {@code s} of one int64 {@code a} equal to the id.
     */
    private static Table nested(final int count) {
        final var rows = new ArrayList<Object>();
        for (var i = 0L; i < count; i++) {
            rows.add(Written.map("a", i));
        }
        return Written.table(List.of(Written.longs("id", DataType.INT32, Written.range(count), false),
                ok(ListColumn.of("s", DataType.STRUCT, rows, false))), Field.of("id", DataType.INT32, false),
                Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, false)))
                        .withNullable(false));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Nested
    class Pushdown {

        /**
         * Two tests of {@code RowFilter} pruning logic that core's {@code StatsTests} does not cover in full.
         */
        @Nested
        class RowFilterPruningLogic {

            private final Map<String, ColumnBounds> g = range("x", 10L, 20L, 0);

            @Test
            void testEqKeepsOnlyWhenTheLiteralIsWithinMinMax() {
                assertTrue(RowFilter.compare("x", FilterOp.EQ, 15L).keep(g));
                assertTrue(RowFilter.compare("x", FilterOp.EQ, 10L).keep(g));
                assertTrue(RowFilter.compare("x", FilterOp.EQ, 20L).keep(g));
                assertFalse(RowFilter.compare("x", FilterOp.EQ, 5L).keep(g));
                assertFalse(RowFilter.compare("x", FilterOp.EQ, 25L).keep(g));
            }

            @Test
            void testNeSkipsOnlyAUniformNullFreeGroupEqualToTheLiteral() {
                final var uniform = range("x", 7L, 7L, 0);
                assertFalse(RowFilter.compare("x", FilterOp.NE, 7L).keep(uniform));
                assertTrue(RowFilter.compare("x", FilterOp.NE, 8L).keep(uniform));
                // Nulls present: no proof that every row equals the literal.
                assertTrue(RowFilter.compare("x", FilterOp.NE, 7L).keep(range("x", 7L, 7L, 3)));
                assertTrue(RowFilter.compare("x", FilterOp.NE, 15L).keep(g));
            }
        }

        @Nested
        class RowFilterBoundsFromDecoding {

            @Test
            void testDecodesInt64EncodedMinMaxThisLibraryAndSpecInt32() {
                final var bounds = Bounds.of(stats(i64(100), i64(200), 3L), DataType.INT32, 100, null);
                assertEquals(100L, bounds.min());
                assertEquals(200L, bounds.max());
                assertEquals(3L, bounds.nulls());
                assertTrue(bounds.stats());
                // 4 little-endian bytes, the format's width for int32, also decode.
                final var spec = Bounds.of(stats(i32(7), i32(9), null), DataType.INT32, 10, null);
                assertEquals(7L, spec.min());
                assertEquals(9L, spec.max());
            }

            @Test
            void testDecodesDoublesAndStringsAndBools() {
                final var doubles = Bounds.of(stats(f64(1.5), f64(9.5), null), DataType.FLOAT64, 10, null);
                assertEquals(1.5, doubles.min());
                assertEquals(9.5, doubles.max());
                final var strings = Bounds.of(stats("apple".getBytes(StandardCharsets.US_ASCII),
                        "pear".getBytes(StandardCharsets.US_ASCII), null), DataType.STRING, 10, null);
                assertEquals("apple", strings.min());
                assertEquals("pear", strings.max());
                final var bools = Bounds.of(stats(new byte[]{0}, new byte[]{1}, null), DataType.BOOLEAN, 10, null);
                assertEquals(false, bools.min());
                assertEquals(true, bools.max());
            }

            @Test
            void testNullStatisticsYieldHasStatsFalse() {
                assertFalse(Bounds.of(null, DataType.INT64, 100, null).stats());
            }

            @Test
            void testDeprecatedMinMaxAreUsedOnlyForSignedOrderTypes() {
                // Old writers (PARQUET-686) order the deprecated fields by signed bytes: {'a', 'é'} records min 'é'.
                final var text = Bounds.of(legacy("é".getBytes(StandardCharsets.UTF_8),
                        "a".getBytes(StandardCharsets.UTF_8)), DataType.STRING, 2, null);
                assertNull(text.min());
                assertTrue(RowFilter.compare("s", FilterOp.EQ, "a").keep(Map.of("s", text)));
                assertNull(Bounds.of(legacy(i64(-1), i64(5)), DataType.INT64, 2, 32).min());
                final var signed = Bounds.of(legacy(i64(3), i64(5)), DataType.INT64, 2, null);
                assertEquals(List.of(3L, 5L), Arrays.asList(signed.min(), signed.max()));
            }

            /**
             * An unsigned column's statistic reads back unsigned, so it cannot prune a group that matches.
             */
            @Test
            void testAnUnsignedStatisticIsReinterpreted() {
                final var bounds = Bounds.of(stats(i32(1), i32(-1), null), DataType.INT64, 2, 32);
                assertEquals(1L, bounds.min());
                assertEquals(4294967295L, bounds.max());
                assertTrue(RowFilter.compare("u", FilterOp.GT, 1L << 31).keep(Map.of("u", bounds)));
                // UINT64 reads as a decimal, whose statistics are not decoded.
                assertNull(Bounds.of(stats(i64(1), i64(-1), null), DataType.DECIMAL, 2, 64).max());
            }
        }

        /**
         * 1,000 sequential ids in 10 row groups of 100: group i covers [100i, 100i + 99].
         */
        @Nested
        class EndToEndRowGroupPruning {

            private Location path;

            @BeforeEach
            void setup() {
                path = at("d.parquet");
                write(path, Written.table(List.of(Written.longs("id", DataType.INT32, Written.range(1000), false),
                        ok(StringColumn.of("name", IntStream.range(0, 1000).mapToObj(i -> "n" + i).toList(),
                                false))),
                        Field.of("id", DataType.INT32, false),
                        Field.of("name", DataType.STRING, false)), groups(100));
            }

            @Test
            void testNoFilterReadsEveryRow() {
                assertEquals(1000, frame(path, null).size());
            }

            @Test
            void testSelectiveFilterPrunesLeadingGroupsExactOnBoundaries() {
                final var before = Counters.current().pruned.get();
                final var table = frame(path, RowFilter.compare("id", FilterOp.GE, 500L));
                // Groups 0 to 4 (ids 0 to 499) pruned; 5 to 9 kept whole.
                assertEquals(5, Counters.current().pruned.get() - before);
                assertEquals(500, table.size());
                assertEquals(500L, values(table, "id").getFirst());
                assertEquals(999L, values(table, "id").getLast());
            }

            @Test
            void testAColumnWithAnUnknownSortOrderIsNotPruned() {
                // The footer rewritten so each column declares a sort order this reader does not know.
                final var bytes = bytes(directory.resolve("d.parquet"));
                final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN)
                        .getInt();
                final var start = bytes.length - 8 - length;
                final var old = ok(Reader.footer(LOCAL, path));
                final var unknown = new ArrayList<ColumnOrder>();
                for (var i = 1; i < old.schema().size(); i++) {
                    unknown.add(new ColumnOrder(false));
                }
                final var metadata = new FileMetaData(old.version(), old.schema(), old.rows(), old.groups(),
                        old.metadata(), old.creator(), unknown);
                final var writer = new CompactWriter();
                metadata.write(writer);
                final var footer = writer.bytes();
                final var patched = ByteBuffer.allocate(start + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN)
                        .put(bytes, 0, start).put(footer).putInt(footer.length)
                        .put("PAR1".getBytes(StandardCharsets.US_ASCII)).array();
                put(directory.resolve("unknown_order.parquet"), patched);
                final var before = Counters.current().pruned.get();
                assertEquals(1000, frame(at("unknown_order.parquet"), RowFilter.compare("id", FilterOp.GE, 500L))
                        .size());
                assertEquals(0, Counters.current().pruned.get() - before);
            }

            @Test
            void testFilterMatchingNothingPrunesAllGroups() {
                final var before = Counters.current().pruned.get();
                assertEquals(0, frame(path, RowFilter.compare("id", FilterOp.GT, 100000L)).size());
                assertEquals(10, Counters.current().pruned.get() - before);
            }

            @Test
            void testRangeANDKeepsOnlyTheOverlappingGroups() {
                final var table = frame(path, RowFilter.and(List.of(RowFilter.compare("id", FilterOp.GE, 300L),
                        RowFilter.compare("id", FilterOp.LT, 500L))));
                // Groups 3 and 4.
                assertEquals(200, table.size());
                assertEquals(300L, values(table, "id").getFirst());
                assertEquals(499L, values(table, "id").getLast());
            }

            @Test
            void testANaNRowSurvivesPruningFor() {
                final var file = at("nan.parquet");
                write(file, Written.table(List.of(ok(FloatColumn.of("x", DataType.FLOAT64,
                        Arrays.asList(5.0, Double.NaN)))), Field.of("x", DataType.FLOAT64, true)),
                        ParquetOptions.defaults());
                // The filter only prunes groups: the group is kept whole.
                assertEquals(2, frame(file, RowFilter.compare("x", FilterOp.NE, 5L)).size());
            }

            @Test
            void testColumnProjectionReturnsOnlyTheRequestedColumns() {
                final var table = frame(path, null, List.of("id"));
                assertEquals(List.of("id"), table.schema().names());
                assertEquals(1000, table.size());
                assertEquals(0L, values(table, "id").getFirst());
            }

            @Test
            void testProjectionAndFilterCombine() {
                final var table = frame(path, RowFilter.compare("id", FilterOp.GE, 500L), List.of("id"));
                assertEquals(List.of("id"), table.schema().names());
                assertEquals(500, table.size());
                assertEquals(500L, values(table, "id").getFirst());
            }

            /**
             * Batches skip the groups a read skips, and the rest come back whole.
             */
            @Test
            void testBatchesPruneAsAReadDoes() {
                final var before = Counters.current().pruned.get();
                final var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, path, 64,
                        ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, 200L)).build())
                        .map(result -> ok(result)).toList();
                assertEquals(8, Counters.current().pruned.get() - before);
                assertEquals(200, batches.stream().mapToLong(Table::size).sum());
                assertEquals(199L, values(batches.getLast(), "id").getLast());
            }

            /**
             * A filtered column the file lacks is INVALID, as an unknown projected column is.
             */
            @Test
            void testAnUnknownFilteredColumnIsInvalid() {
                final var reader = new ParquetReader(ParquetOptions.defaults());
                final var scan = ScanOptions.builder().filter(RowFilter.compare("missing", FilterOp.GE, 500L))
                        .build();
                failsWith(reader.read(LOCAL, path, scan), Kind.INVALID, "Unknown column(s) in filter: missing");
                try (var batches = reader.batches(LOCAL, path, 64, scan)) {
                    final var results = batches.toList();
                    assertEquals(1, results.size());
                    failsWith(results.getFirst(), Kind.INVALID, "Unknown column(s) in filter: missing");
                }
            }

            /**
             * A filtered column outside the projection is judged by its own type, so a numeric literal prunes as it
             * does when the column is projected.
             */
            @Test
            void testAFilteredColumnOutsideTheProjectionPrunesByItsType() {
                final var before = Counters.current().pruned.get();
                final var table = read(path, RowFilter.compare("id", FilterOp.GE, 500L), List.of("name"));
                assertEquals(List.of("name"), table.schema().names());
                assertEquals(500, table.size());
                assertEquals(5, Counters.current().pruned.get() - before);
            }
        }
    }

    @Nested
    class PhaseAParquetStatsBinary {

        /**
         * The statistics of the first column of the first row group of the file at {@code location}.
         */
        private static Statistics statistics(final Location location) {
            return ok(Reader.footer(LOCAL, location)).groups().getFirst().columns().getFirst().metadata()
                    .statistics();
        }

        private static double number(final byte[] bytes) {
            return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getDouble();
        }

        private static Table floats(final Double... values) {
            return Written.table(List.of(ok(FloatColumn.of("f", DataType.FLOAT64, Arrays.asList(values)))),
                    Field.of("f", DataType.FLOAT64, true));
        }

        @Nested
        class ParquetFloatStatsIgnoreNaNButKeepInfinity {

            @Test
            void testANaNInANonFirstSlotDoesNotPoisonMinMax() {
                final var path = at("nan.parquet");
                write(path, floats(1.0, Double.NaN, 3.0, 2.0), ParquetOptions.defaults());
                final var stats = statistics(path);
                assertEquals(1.0, number(stats.minValue()));
                assertEquals(3.0, number(stats.maxValue()));
            }

            @Test
            void testInfinityParticipatesInMaxOnlyNaNIsExcluded() {
                // [NaN, +Infinity] is not all NaN: +Infinity is a value, so a `f >= x` filter must keep the group.
                final var path = at("inf.parquet");
                write(path, floats(Double.NaN, Double.POSITIVE_INFINITY), ParquetOptions.defaults());
                final var stats = statistics(path);
                assertEquals(Double.POSITIVE_INFINITY, number(stats.minValue()));
                assertEquals(Double.POSITIVE_INFINITY, number(stats.maxValue()));
            }

            @Test
            void testInfinityIsTheMin() {
                final var path = at("neginf.parquet");
                write(path, floats(1.0, Double.NEGATIVE_INFINITY, 2.0), ParquetOptions.defaults());
                assertEquals(Double.NEGATIVE_INFINITY, number(statistics(path).minValue()));
            }

            @Test
            void testAGenuinelyAllNaNColumnEmitsNoMinMax() {
                final var path = at("allnan.parquet");
                write(path, floats(Double.NaN, Double.NaN), ParquetOptions.defaults());
                final var stats = statistics(path);
                assertNull(stats.minValue());
                assertNull(stats.maxValue());
            }

            @Test
            void testARangeFilterDoesNotPruneARowGroupHoldingInfinity() {
                // Reading with a predicate above every finite value must still return the +Infinity row.
                final var path = at("prune.parquet");
                write(path, floats(1.0, 2.0, Double.POSITIVE_INFINITY), ParquetOptions.defaults());
                final var before = Counters.current().pruned.get();
                try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                    final var table = ok(engine.execute("SELECT f FROM '" + path.path() + "' WHERE f >= 1e308"));
                    assertEquals(List.of(Double.POSITIVE_INFINITY), values(table, "f"));
                }
                assertEquals(0, Counters.current().pruned.get() - before);
            }

            @Test
            void testTheNaNValueItselfStillRoundTrips() {
                final var path = at("rt.parquet");
                write(path, floats(1.0, Double.NaN, 3.0), ParquetOptions.defaults());
                final var back = values(read(path, null), "f");
                assertEquals(1.0, back.getFirst());
                assertTrue(((Double) back.get(1)).isNaN());
                assertEquals(3.0, back.get(2));
            }
        }

        @Nested
        class ParquetBinaryColumnIsNotStringified {

            @Test
            void testRawBytesRoundTrip() {
                final var path = at("bin.parquet");
                final var values = Arrays.<Object>asList(new byte[]{1, 2, 3}, new byte[]{(byte) 255, 0, (byte) 128},
                        null);
                write(path, Written.table(List.of(ok(ListColumn.of("b", DataType.BINARY, values, true))),
                        Field.of("b", DataType.BINARY, true)), ParquetOptions.defaults());
                final var back = values(read(path, null), "b");
                assertArrayEquals(new byte[]{1, 2, 3}, (byte[]) back.getFirst());
                assertArrayEquals(new byte[]{(byte) 255, 0, (byte) 128}, (byte[]) back.get(1));
                assertNull(back.get(2));
            }
        }
    }

    /**
     * Pruning in a file whose nesting is all required.
     */
    @Nested
    class AllRequiredNesting {

        @Test
        void testANestedReadPrunesRowGroupsByThePushedFilter() {
            // A nested column takes the reassembling path, which must prune as the flat one does.
            final var path = at("nested.parquet");
            write(path, nested(1000), groups(100));
            final var before = Counters.current().pruned.get();
            final var table = read(path, RowFilter.compare("id", FilterOp.GE, 500L));
            assertTrue(Counters.current().pruned.get() - before > 0);
            assertEquals(500L, values(table, "id").getFirst());
            assertEquals(999L, values(table, "id").getLast());
            assertEquals(500, table.size());
            assertEquals(500L, ((Map<?, ?>) values(table, "s").getFirst()).get("a"));
        }

        @Test
        void testANestedLeafFilterNeverMisPrunesResultStaysComplete() {
            final var path = at("nl.parquet");
            write(path, nested(1000), groups(100));
            final var table = read(path, RowFilter.compare("s.a", FilterOp.GE, 500L));
            final var matching = values(table, "s").stream()
                    .filter(value -> (Long) ((Map<?, ?>) value).get("a") >= 500).count();
            assertEquals(500, matching);
        }

        /**
         * Nested batches skip the groups a nested read skips, before the size check.
         */
        @Test
        void testNestedBatchesPruneAsANestedReadDoes() {
            final var path = at("batches.parquet");
            write(path, nested(1000), groups(100));
            final var before = Counters.current().pruned.get();
            final var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, path, 1000,
                    ScanOptions.builder().filter(RowFilter.compare("s.a", FilterOp.GE, 900L)).build())
                    .map(result -> ok(result)).toList();
            assertEquals(9, Counters.current().pruned.get() - before);
            assertEquals(100, batches.stream().mapToLong(Table::size).sum());
            assertEquals(900L, values(batches.getFirst(), "id").getFirst());
        }
    }

    /**
     * A list leaf's {@code null_count} counts null elements, not rows, so its statistics prune nothing: a group of
     * {@code [null, 7]} and {@code [null]} holds two nulls in two rows, which read as all NULL, and was skipped.
     */
    @Test
    void testAListLeafsStatisticsPruneNoGroup() {
        final var list = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT32, true)));
        final var one = new HashMap<String, Object>(Map.of("id", 1L));
        one.put("l", Arrays.asList(null, 7));
        final var two = new HashMap<String, Object>(Map.of("id", 2L));
        two.put("l", Arrays.asList((Object) null));
        final var table = ok(Table.rows("t", List.of(one, two), new Schema(List.of(Field.of("id", DataType.INT64,
                false), list))));
        final var storage = new MemoryStorage();
        final var location = ok(Location.parse("mem://pruning/lists.parquet"));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, table));
        final var options = ScanOptions.builder().filter(RowFilter.compare("l.list.element", FilterOp.EQ, 7)).build();
        final var reader = new ParquetReader(ParquetOptions.defaults());
        assertEquals(2, ok(reader.read(storage, location, options)).size());
        try (var batches = reader.batches(storage, location, 1, options)) {
            assertEquals(2, batches.mapToInt(batch -> ok(batch).size()).sum());
        }
    }
}
