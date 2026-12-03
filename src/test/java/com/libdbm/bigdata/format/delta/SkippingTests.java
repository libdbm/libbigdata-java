package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.BatchTests.batches;
import static com.libdbm.bigdata.format.delta.BatchTests.drain;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Data skipping ({@link Files#mayMatch}, {@link Files#prunable}) and the per-file reconciliation, in
 * {@link DeltaReader#batches} and {@link DeltaReader#read}. Row-group pruning on {@code spark4_row_groups}, with and
 * without its deletion vector; files skipped by partition values and stats, stats missing or unreadable, a decimal
 * bound in both forms and a decimal partition value judged, a stored {@code TIME} never judged; {@code c = 5} and
 * {@code c IS NULL} over a file lacking {@code c}; a filter on a column the table lacks; a column-mapped table's stats
 * and row groups by physical name.
 */
@Timeout(60)
class SkippingTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Schema IDS = schema(Field.of("id", DataType.INT64));

    private static ScanOptions filter(final RowFilter filter) {
        return ScanOptions.builder().filter(filter).build();
    }

    private static List<Long> ids(final List<Table> tables) {
        return tables.stream().flatMap(table -> table.column("id").value().orElseThrow().values().stream())
                .map(value -> (Long) value).sorted().toList();
    }

    private static String stats(final long rows, final Object min, final Object max, final long nulls) {
        return "{\"numRecords\":" + rows + ",\"minValues\":{\"id\":" + min + "},\"maxValues\":{\"id\":" + max
                + "},\"nullCount\":{\"id\":" + nulls + "}}";
    }

    /**
     * Three files with stats: ids 1 to 3, 4 and 5, and 6 (its stats as given).
     */
    private static MemoryStorage three(final String third) {
        final var storage = new MemoryStorage();
        parquet(storage, "a.parquet", table(IDS, List.of(row("id", 1L), row("id", 2L), row("id", 3L))));
        parquet(storage, "b.parquet", table(IDS, List.of(row("id", 4L), row("id", 5L))));
        parquet(storage, "c.parquet", table(IDS, List.of(row("id", 6L))));
        commit(storage, 0, metadata(IDS), add("a.parquet", Map.of(), stats(3, 1, 3, 0)),
                add("b.parquet", Map.of(), stats(2, 4, 5, 0)), add("c.parquet", Map.of(), third));
        return storage;
    }

    @Nested
    class RowGroups {

        @Test
        void testRowGroupsArePrunedInAFileWithoutADeletionVector() throws URISyntaxException {
            // spark4_row_groups: one file of five row groups of two rows; version 0 has no deletion vector.
            final var root = location(fixtures().resolve("spark4_row_groups"));
            final var reader = new DeltaReader(DeltaOptions.builder().version(0L).build());
            final var pruned = Counters.current().pruned.get();
            final var tables = reader.batches(LOCAL, root, 100, filter(RowFilter.compare("id", FilterOp.GE, 8L)))
                    .map(result -> ok(result)).toList();
            assertEquals(4, Counters.current().pruned.get() - pruned);
            assertEquals(List.of(8L, 9L), ids(tables));
            final var start = Counters.current().pruned.get();
            final var read = ok(reader.read(LOCAL, root, filter(RowFilter.compare("id", FilterOp.GE, 8L))));
            assertEquals(4, Counters.current().pruned.get() - start);
            assertEquals(List.of(8L, 9L), ids(List.of(read)));
        }

        @Test
        void testRowGroupsArePrunedInAFileWithADeletionVector() throws URISyntaxException {
            // At version 2 a deletion vector drops ids 5 to 9: each batch is read against its rows' places in the
            // file, so the row groups are pruned.
            final var root = location(fixtures().resolve("spark4_row_groups"));
            final var pruned = Counters.current().pruned.get();
            final var tables = batches(LOCAL, root, 3, filter(RowFilter.compare("id", FilterOp.LE, 1L)));
            assertEquals(4, Counters.current().pruned.get() - pruned);
            assertEquals(List.of(0L, 1L), ids(tables));
            final var start = Counters.current().pruned.get();
            assertEquals(List.of(0L, 1L), ids(List.of(ok(READER.read(LOCAL, root,
                    filter(RowFilter.compare("id", FilterOp.LE, 1L)))))));
            assertEquals(4, Counters.current().pruned.get() - start);
        }
    }

    @Nested
    class Skipping {

        @Test
        void testFilesAreSkippedByPartitionValues() throws URISyntaxException {
            final var root = location(fixtures().resolve("rs_checkpoint"));
            final var odd = filter(RowFilter.compare("part", FilterOp.EQ, "odd"));
            final var footers = Counters.current().footers.get();
            final var tables = batches(LOCAL, root, 100, odd);
            final var read = ok(READER.read(LOCAL, root, odd));
            for (final var table : List.of(read, ok(Table.concat(tables)))) {
                assertTrue(table.column("part").value().orElseThrow().values().stream().allMatch("odd"::equals));
                assertEquals(List.of(1L, 5L, 7L, 9L, 11L, 13L, 15L, 17L, 101L, 103L), ids(List.of(table)));
            }
            // The checkpoint and each of the ten odd files, twice; no even file is opened.
            final var opened = Counters.current().footers.get() - footers;
            assertTrue(opened <= 2 * (1 + 10), String.valueOf(opened));
        }

        @Test
        void testFilesAreSkippedByStats() {
            final var storage = three(stats(1, 6, 6, 0));
            final var greater = filter(RowFilter.compare("id", FilterOp.GT, 3L));
            assertEquals(List.of(4L, 5L, 6L), ids(batches(storage, ROOT, 100, greater)));
            assertEquals(List.of(4L, 5L, 6L), ids(List.of(ok(READER.read(storage, ROOT, greater)))));
            final var none = filter(RowFilter.compare("id", FilterOp.GT, 6L));
            assertTrue(drain(storage, ROOT, 100, none).isEmpty());
            assertEquals(0, ok(READER.read(storage, ROOT, none)).size());
            assertEquals(List.of(1L, 2L, 3L), ids(batches(storage, ROOT, 100, filter(RowFilter.compare("id",
                    FilterOp.LT, 4L)))));
        }

        @Test
        void testMissingOrUnreadableStatsKeepTheFile() {
            final var match = filter(RowFilter.compare("id", FilterOp.EQ, 6L));
            for (final var third : new String[]{null, "not json", "[1]", "{\"minValues\":{\"id\":9}}",
                    "{\"numRecords\":1}", "{\"numRecords\":\"1\",\"minValues\":{\"id\":9},\"maxValues\":{\"id\":9}}"}) {
                assertEquals(List.of(6L), ids(batches(three(third), ROOT, 100, match)), third);
            }
            // Bounds of the wrong type are no bounds.
            assertEquals(List.of(6L), ids(batches(three(stats(1, "\"9\"", "\"9\"", 0)), ROOT, 100, match)));
        }

        @Test
        void testADecimalBoundInBothFormsIsJudged() {
            final var schema = schema(Field.decimal("d", 10, 2));
            for (final var bound : List.of("12.50", "\"12.50\"")) {
                final var storage = new MemoryStorage();
                parquet(storage, "a.parquet", table(schema, List.of(row("d", new BigDecimal("12.50")))));
                final var stats = "{\"numRecords\":1,\"minValues\":{\"d\":" + bound + "},\"maxValues\":{\"d\":"
                        + bound + "},\"nullCount\":{\"d\":0}}";
                commit(storage, 0, metadata(schema), add("a.parquet", Map.of(), stats));
                final var add = new Add("a.parquet", Map.of(), 1, 0, true, stats, null);
                // Compared exactly with the filter's number.
                assertFalse(Files.mayMatch(add, RowFilter.compare("d", FilterOp.EQ, 100), schema), bound);
                assertTrue(Files.mayMatch(add, RowFilter.compare("d", FilterOp.EQ, 12.5), schema), bound);
                assertEquals(0, batches(storage, ROOT, 100, filter(RowFilter.compare("d", FilterOp.EQ, 100)))
                        .stream().mapToInt(Table::size).sum(), bound);
            }
        }

        @Test
        void testADecimalPartitionValueIsJudged() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.of("id", DataType.INT64), Field.decimal("d", 10, 2));
            parquet(storage, "a.parquet", table(IDS, List.of(row("id", 1L))));
            commit(storage, 0, metadata(schema, List.of("d"), Map.of()), add("a.parquet", Map.of("d", "12.50"),
                    null));
            // The value at the column's scale, compared exactly.
            assertEquals(List.of(), batches(storage, ROOT, 100, filter(RowFilter.compare("d", FilterOp.EQ, 100))));
            final var tables = batches(storage, ROOT, 100, filter(RowFilter.compare("d", FilterOp.EQ, 12.5)));
            assertEquals(List.of("12.50"), tables.getFirst().rows().stream().map(row -> String.valueOf(row.get("d")))
                    .toList());
        }

        @Test
        void testAFilterOnAStoredTimeIsNeverJudged() {
            final var storage = new MemoryStorage();
            final var stored = schema(Field.of("at", DataType.INT64).withMetadata(Map.of("extended.type", "time")));
            parquet(storage, "a.parquet", table(schema(Field.of("at", DataType.INT64)), List.of(row("at", 5L))));
            commit(storage, 0, metadata(stored), add("a.parquet", Map.of(), "{\"numRecords\":1,\"minValues\":"
                    + "{\"at\":5},\"maxValues\":{\"at\":5},\"nullCount\":{\"at\":0}}"));
            final var filter = RowFilter.compare("at", FilterOp.GT, 100L);
            assertNull(Files.prunable(filter, Schemas.fromJSON(Schemas.toJSON(stored))));
            assertEquals(1, batches(storage, ROOT, 100, filter(filter)).size());
            assertEquals(1, ok(READER.read(storage, ROOT, filter(filter))).size());
        }
    }

    @Nested
    class Reconciling {

        private static final Schema WIDE = schema(Field.of("id", DataType.INT64), Field.of("c", DataType.INT64));

        /**
         * {@code old.parquet} (ids 1 and 2) predates column {@code c}; {@code new.parquet} holds id 3, c 5.
         */
        private static MemoryStorage evolved(final boolean stats) {
            final var storage = new MemoryStorage();
            parquet(storage, "old.parquet", table(IDS, List.of(row("id", 1L), row("id", 2L))));
            parquet(storage, "new.parquet", table(WIDE, List.of(row("id", 3L, "c", 5L))));
            commit(storage, 0, metadata(WIDE), add("old.parquet", Map.of(), stats ? "{\"numRecords\":2,"
                    + "\"minValues\":{\"id\":1},\"maxValues\":{\"id\":2},\"nullCount\":{\"id\":0}}" : null),
                    add("new.parquet", Map.of(), stats ? "{\"numRecords\":1,\"minValues\":{\"id\":3,\"c\":5},"
                            + "\"maxValues\":{\"id\":3,\"c\":5},\"nullCount\":{\"id\":0,\"c\":0}}" : null));
            return storage;
        }

        @Test
        void testAComparisonSkipsAFileLackingItsColumn() {
            for (final var stats : List.of(true, false)) {
                final var storage = evolved(stats);
                final var equal = filter(RowFilter.compare("c", FilterOp.EQ, 5L));
                assertEquals(List.of(3L), ids(batches(storage, ROOT, 100, equal)));
                assertEquals(List.of(3L), ids(List.of(ok(READER.read(storage, ROOT, equal)))));
            }
        }

        @Test
        void testIsNullKeepsAFileLackingItsColumnAndReadsItUnfiltered() {
            // The kept file is read with no filter handed to Parquet, which refuses one on a column it lacks.
            final var storage = evolved(true);
            final var nulls = filter(RowFilter.nulls("c", true));
            assertEquals(List.of(1L, 2L), ids(batches(storage, ROOT, 100, nulls)));
            final var read = ok(READER.read(storage, ROOT, nulls));
            assertEquals(List.of(1L, 2L), ids(List.of(read)));
            assertEquals(Arrays.asList(null, null), read.column("c").value().orElseThrow().values());
            // Without stats the file holding c is kept, and its row group pruned by its own Parquet statistics.
            final var pruned = Counters.current().pruned.get();
            assertEquals(List.of(1L, 2L), ids(batches(evolved(false), ROOT, 100, nulls)));
            assertEquals(1, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testThreeValuedLogicJudgesTheMissingColumnWithTheOthers() {
            final var storage = evolved(false);
            // NULL = 5 is never true: OR keeps the old file by its id alone (read whole), AND skips it.
            assertEquals(List.of(1L, 2L, 3L), ids(batches(storage, ROOT, 100, filter(RowFilter.or(List.of(
                    RowFilter.compare("c", FilterOp.EQ, 5L), RowFilter.compare("id", FilterOp.EQ, 1L)))))));
            assertEquals(List.of(3L), ids(batches(storage, ROOT, 100, filter(RowFilter.and(List.of(
                    RowFilter.compare("c", FilterOp.EQ, 5L), RowFilter.compare("id", FilterOp.GE, 1L)))))));
            assertEquals(List.of(1L, 2L), ids(batches(storage, ROOT, 100, filter(RowFilter.and(List.of(
                    RowFilter.nulls("c", true), RowFilter.compare("id", FilterOp.LE, 2L)))))));
        }

        @Test
        void testAFilterOnAColumnTheTableLacksIsInvalid() {
            final var storage = evolved(true);
            final var unknown = filter(RowFilter.and(List.of(RowFilter.compare("z", FilterOp.EQ, 1L),
                    RowFilter.compare("y", FilterOp.EQ, 1L), RowFilter.compare("id", FilterOp.EQ, 1L))));
            final var message = "Unknown filter column(s) y, z in " + ROOT;
            failsWith(READER.read(storage, ROOT, unknown), Kind.INVALID, message);
            final var results = drain(storage, ROOT, 100, unknown);
            assertEquals(1, results.size());
            failsWith(results.getFirst(), Kind.INVALID, message);
            // A filter on a column outside the projection is judged against the whole table.
            final var projected = ScanOptions.builder().projection(List.of("id")).filter(RowFilter.compare("c",
                    FilterOp.EQ, 5L)).build();
            assertEquals(List.of(3L), ids(batches(storage, ROOT, 100, projected)));
            assertFalse(ok(READER.read(storage, ROOT, projected)).schema().names().contains("c"));
        }
    }

    @Nested
    class Mapping {

        @Test
        void testAColumnMappedTableIsSkippedAndPrunedByPhysicalName() {
            final var storage = new MemoryStorage();
            final var physical = schema(Field.of("col-a1", DataType.INT64));
            parquet(storage, "a.parquet", table(physical, List.of(row("col-a1", 1L), row("col-a1", 2L))));
            parquet(storage, "b.parquet", table(physical, List.of(row("col-a1", 3L))));
            final var schema = schema(Field.of("id", DataType.INT64).withMetadata(Map.of(Schemas.PHYSICAL,
                    "col-a1")), Field.of("part", DataType.STRING).withMetadata(Map.of(Schemas.PHYSICAL, "col-p2")));
            commit(storage, 0, protocol(2, 5, null, null), metadata(schema, List.of("part"), Map.of(Schemas.MODE,
                    "name")), add("a.parquet", Map.of("col-p2", "x"),
                            "{\"numRecords\":2,\"minValues\":{\"col-a1\":1},"
                                    + "\"maxValues\":{\"col-a1\":2},\"nullCount\":{\"col-a1\":0}}"),
                    add("b.parquet", Map.of("col-p2", "y"), null));
            final var footers = Counters.current().footers.get();
            // a.parquet is skipped by its stats; b.parquet is read with the filter on its physical column.
            assertEquals(List.of(3L), ids(batches(storage, ROOT, 100, filter(RowFilter.compare("id", FilterOp.GE,
                    3L)))));
            assertEquals(1, Counters.current().footers.get() - footers);
            assertEquals(List.of(3L), ids(batches(storage, ROOT, 100, filter(RowFilter.compare("part", FilterOp.EQ,
                    "y")))));
            assertEquals(List.of(3L), ids(List.of(ok(READER.read(storage, ROOT, filter(RowFilter.compare("id",
                    FilterOp.GE, 3L)))))));
        }
    }
}
