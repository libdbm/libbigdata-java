package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.iceberg.internal.Murmur;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Pruning;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Data skipping ({@link Pruning}, the filtered plan and the reconciliation of a filter with each file's columns) and
 * the bucket over a {@code uuid}, over hand-built manifests: each pruning path, missing and unreadable statistics, NaN
 * counts, the three reconciliation rules, and the {@code uuid} bucket's 16 bytes.
 */
class PruningTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    /**
     * id (long, 1), x (double, 2) and p (long, 3), partitioned by identity on p.
     */
    private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
            + "{\"id\":2,\"name\":\"x\",\"required\":false,\"type\":\"double\"},"
            + "{\"id\":3,\"name\":\"p\",\"required\":false,\"type\":\"long\"}";

    private static final String SPEC = "{\"name\":\"p\",\"transform\":\"identity\",\"source-id\":3,"
            + "\"field-id\":1000}";

    private static final List<Specs.Partition> PARTITIONED = List.of(new Specs.Partition("p", 3, 1000,
            new Transform.Identity(), DataType.INT64, null, null));

    private MemoryStorage storage;
    private Location root;
    private Handmade made;

    /**
     * The bound schema of {@link #FIELDS}, as a plan binds it.
     */
    private static Schema schema() {
        return Schemas.parse((Map<?, ?>) ok(JSON.parse("{\"fields\":[" + FIELDS + "]}", true)));
    }

    private static byte[] le(final long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private static byte[] le(final double value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array();
    }

    private static RowFilter compare(final String column, final FilterOp operation, final Object value) {
        return RowFilter.compare(column, operation, value);
    }

    /**
     * A data file entry with partition {@code p} and the id column's bounds, or none when they are null.
     */
    private static DataFile entry(final Location location, final long rows, final Long part, final byte[] lower,
            final byte[] upper, final Map<Integer, Long> nans) {
        final var partition = new LinkedHashMap<String, Object>();
        if (part != null) {
            partition.put("p", part);
        }
        return new DataFile(Plan.DATA, location.toString(), "PARQUET", partition, rows, 100, null, null,
                Map.of(1, 0L), nans, lower == null ? null : Map.of(1, lower),
                upper == null ? null : Map.of(1, upper), null, null, null, null, null, null, null, null);
    }

    private static Summary summary(final long low, final long high) {
        return new Summary(false, false, le(low), le(high));
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = ok(Location.parse("mem://test/t"));
        made = new Handmade(storage, root);
    }

    /**
     * A data file of rows of {@code ids}, its {@code p} the partition value {@code part}.
     */
    private Location data(final String name, final List<Long> ids, final long part) {
        final var parts = new ArrayList<Long>();
        final var xs = new ArrayList<Double>();
        ids.forEach(id -> {
            parts.add(part);
            xs.add((double) id);
        });
        return made.data(name, table(List.of(field("id", DataType.INT64, 1), field("x", DataType.FLOAT64, 2),
                field("p", DataType.INT64, 3)), List.of(ids, xs, parts)));
    }

    private List<Object> ids(final RowFilter filter) {
        final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, new ScanOptions(null, null, null,
                filter, null)));
        return table.rows().stream().map(row -> row.get("id")).toList();
    }

    /**
     * Two manifests, one per partition (p = 1 holds ids 1 and 2, p = 2 ids 3 and 4), with summaries.
     */
    private void partitioned(final boolean summaries) {
        final var one = made.manifest("m1.avro", PARTITIONED, List.of(Handmade.added(entry(data("a.parquet",
                List.of(1L, 2L), 1), 2, 1L, null, null, null))));
        final var two = made.manifest("m2.avro", PARTITIONED, List.of(Handmade.added(entry(data("b.parquet",
                List.of(3L, 4L), 2), 2, 2L, null, null, null))));
        made.commit(FIELDS, SPEC, "{}", made.list("snap-1.avro", List.of(
                Handmade.listed(one, Plan.DATA, 0, summaries ? List.of(summary(1, 1)) : null),
                Handmade.listed(two, Plan.DATA, 0, summaries ? List.of(summary(2, 2)) : null))));
    }

    @Test
    void testABucketOverAUuidHashesItsSixteenBytes() {
        final var text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        final var bytes = Conversions.bytes(UUID.fromString(text));
        assertEquals(16, bytes.length);
        assertEquals(1488055340, Murmur.hash(bytes));
        final var bucket = new Transform.Bucket(16);
        assertEquals((long) ((1488055340 & 0x7fffffff) % 16), bucket.apply(bytes, DataType.BINARY));
        assertNotEquals(Murmur.hash(bytes), Murmur.hash(text.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Dates and decimals, which {@code ColumnBounds} judges, are pruned by Iceberg, by their bounds and by an
     * identity partition, so one file of two is read.
     */
    @Test
    void testDateAndDecimalColumnsArePruned() {
        final var at = Instant.parse("2024-06-01T00:00:00Z");
        final var options = IcebergOptions.builder().partitions(List.of("n")).build();
        for (final var day : List.of(Instant.parse("2024-01-01T00:00:00Z"), at)) {
            final var rows = new ArrayList<Map<String, Object>>();
            rows.add(Map.of("d", day, "n", new Decimal(BigInteger.valueOf(day == at ? 250 : 150), 2)));
            final var schema = new Schema(List.of(Field.of("d", DataType.DATE), Field.decimal("n", 9, 2)));
            ok(new IcebergWriter(options).write(storage, root, ok(Table.rows("t", rows, schema))));
        }
        for (final var filter : List.of(compare("d", FilterOp.EQ, at),
                compare("n", FilterOp.EQ, new Decimal(BigInteger.valueOf(250), 2)))) {
            final var start = Counters.current().columns.get();
            final var read = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.builder().filter(filter)
                    .build()));
            // One file read, two columns: the other file's bounds or partition value rule it out.
            assertEquals(1, read.size(), filter.toString());
            assertEquals(2, Counters.current().columns.get() - start, filter.toString());
        }
    }

    @Nested
    class Manifests {

        @Test
        void testAPartitionFilterSkipsAManifestItsSummariesRuleOut() {
            partitioned(true);
            final var before = Counters.current().manifests.get();
            assertEquals(List.of(3L, 4L), ids(compare("p", FilterOp.EQ, 2L)));
            assertEquals(1, Counters.current().manifests.get() - before);
        }

        @Test
        void testAbsentSummariesKeepTheManifestAndTheFilesPartitionValuesSkipIt() {
            partitioned(false);
            final var before = Counters.current().manifests.get();
            assertEquals(List.of(3L, 4L), ids(compare("p", FilterOp.EQ, 2L)));
            assertEquals(2, Counters.current().manifests.get() - before);
        }

        @Test
        void testAFilterNothingCanMatchOpensNoManifest() {
            partitioned(true);
            final var before = Counters.current().manifests.get();
            assertEquals(List.of(), ids(compare("p", FilterOp.GT, 5L)));
            assertEquals(0, Counters.current().manifests.get() - before);
        }

        @Test
        void testADeleteManifestIsAlwaysOpened() {
            final var data = made.manifest("m1.avro", PARTITIONED, List.of(Handmade.added(entry(data("a.parquet",
                    List.of(1L), 1), 1, 1L, null, null, null))));
            final var deletes = made.manifest("m2.avro", PARTITIONED, List.of());
            made.commit(FIELDS, SPEC, "{}", made.list("snap-1.avro", List.of(
                    Handmade.listed(data, Plan.DATA, 0, List.of(summary(1, 1))),
                    Handmade.listed(deletes, Plan.POSITION, 0, List.of(summary(9, 9))))));
            final var before = Counters.current().manifests.get();
            assertEquals(List.of(1L), ids(compare("p", FilterOp.EQ, 1L)));
            assertEquals(2, Counters.current().manifests.get() - before);
        }

        @Test
        void testASummaryPrunesNotEqualOnlyWhenItRulesOutNaN() {
            final var schema = schema();
            final var fields = List.of(new Pruning.Part("x", "x", new Transform.Identity()));
            final var filter = compare("x", FilterOp.NE, 1.0);
            final var uniform = new Summary(false, false, le(1.0), le(1.0));
            assertFalse(Pruning.summaries(List.of(uniform), fields, filter, schema, Set.of(), Set.of()));
            final var unknown = new Summary(false, null, le(1.0), le(1.0));
            assertTrue(Pruning.summaries(List.of(unknown), fields, filter, schema, Set.of(), Set.of()));
            final var nan = new Summary(false, true, le(1.0), le(1.0));
            assertTrue(Pruning.summaries(List.of(nan), fields, filter, schema, Set.of(), Set.of()));
        }

        @Test
        void testASummaryWithNullsKeepsAnIsNullFilter() {
            final var schema = schema();
            final var fields = List.of(new Pruning.Part("p", "p", new Transform.Identity()));
            final var filter = RowFilter.nulls("p", true);
            assertTrue(Pruning.summaries(List.of(new Summary(true, false, le(1L), le(1L))), fields, filter, schema,
                    Set.of(), Set.of()));
            assertTrue(Pruning.summaries(null, fields, filter, schema, Set.of(), Set.of()));
            assertTrue(Pruning.summaries(List.of(summary(1, 1)), null, filter, schema, Set.of(), Set.of()));
        }
    }

    @Nested
    class Files {

        @Test
        void testColumnBoundsSkipAFileWhoseRangeCannotMatch() {
            final var low = data("a.parquet", List.of(1L, 2L), 0);
            final var high = data("b.parquet", List.of(8L, 9L), 0);
            made.commit(FIELDS, "{}", List.of(entry(low, 2, null, le(1L), le(2L), null),
                    entry(high, 2, null, le(8L), le(9L), null)));
            assertEquals(List.of(8L, 9L), ids(compare("id", FilterOp.GE, 5L)));
            assertEquals(List.of(1L, 2L, 8L, 9L), ids(null));
        }

        @Test
        void testMissingOrUnreadableBoundsKeepTheFile() {
            final var missing = data("a.parquet", List.of(1L), 0);
            final var unreadable = data("b.parquet", List.of(2L), 0);
            made.commit(FIELDS, "{}", List.of(entry(missing, 1, null, null, null, null),
                    entry(unreadable, 1, null, new byte[]{1, 2, 3}, new byte[]{1, 2, 3}, null)));
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            assertEquals(List.of(missing, unreadable), Planner.plan(storage, root, metadata, DEFAULTS,
                    compare("id", FilterOp.GE, 5L)).data().stream().map(Planner.File::path).toList());
        }

        @Test
        void testAnUnprunableFilterReadsEveryFile() {
            partitioned(true);
            assertEquals(List.of(1L, 2L, 3L, 4L), ids(compare("id", FilterOp.GE, 0L)));
        }

        @Test
        void testAFileIsSkippedByItsIdentityPartitionValue() {
            final var fields = List.of(new Pruning.Part("p", "p", new Transform.Identity()));
            final var file = entry(ok(Location.parse("mem://test/t/data/a.parquet")), 2, 7L, null, null, null);
            assertFalse(Pruning.file(file, fields, compare("p", FilterOp.EQ, 1L), schema(), Map.of(), Set.of(),
                    Set.of()));
            assertTrue(Pruning.file(file, fields, compare("p", FilterOp.EQ, 7L), schema(), Map.of(), Set.of(),
                    Set.of()));
            // A transform this library does not know bounds nothing.
            assertTrue(Pruning.file(file, List.of(new Pruning.Part("p", "p", null)), compare("p", FilterOp.EQ, 1L),
                    schema(), Map.of(), Set.of(), Set.of()));
        }

        @Test
        void testANaNCountKeepsAFileForNotEqual() {
            final var schema = schema();
            final var location = ok(Location.parse("mem://test/t/data/a.parquet"));
            final var filter = compare("x", FilterOp.NE, 1.0);
            final var bounded = new DataFile(Plan.DATA, location.toString(), "PARQUET", Map.of(), 2, 100, null,
                    null, Map.of(2, 0L), Map.of(2, 0L), Map.of(2, le(1.0)), Map.of(2, le(1.0)), null, null, null,
                    null, null, null, null, null);
            assertFalse(Pruning.file(bounded, List.of(), filter, schema, Map.of(), Set.of(), Set.of()));
            final var nan = new DataFile(Plan.DATA, location.toString(), "PARQUET", Map.of(), 2, 100, null, null,
                    Map.of(2, 0L), Map.of(2, 1L), Map.of(2, le(1.0)), Map.of(2, le(1.0)), null, null, null, null,
                    null, null, null, null);
            assertTrue(Pruning.file(nan, List.of(), filter, schema, Map.of(), Set.of(), Set.of()));
        }

        @Test
        void testABoundWrittenBeforeAWideningIsRead() {
            final var id = Field.of("id", DataType.INT64);
            assertEquals(5L, Pruning.decode(new byte[]{5, 0, 0, 0}, id, false, Set.of()));
            assertNull(Pruning.decode(null, id, false, Set.of()));
        }
    }

    // A bucket over an Iceberg uuid hashes its 16 bytes, as the Iceberg spec has it.

    @Nested
    class Reconciliation {

        @Test
        void testAFilterOnAColumnTheTableLacksIsInvalid() {
            partitioned(true);
            final var scan = new ScanOptions(null, null, null, RowFilter.and(List.of(compare("zz", FilterOp.EQ, 1L),
                    compare("aa", FilterOp.EQ, 1L), compare("id", FilterOp.EQ, 1L))), null);
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, scan), Kind.INVALID);
            assertEquals("Unknown filter column(s) aa, zz in " + root, error.message());
            try (var batches = new IcebergReader(DEFAULTS).batches(storage, root, 10, scan)) {
                final var all = batches.toList();
                assertEquals(1, all.size());
                failsWith(all.getFirst(), Kind.INVALID);
            }
        }

        /**
         * A table of one file lacking x (field id 2): written before x was added.
         */
        private void older() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("p", DataType.INT64, 3)), List.of(List.of(1L, 2L), List.of(0L, 0L))));
            made.commit(FIELDS, "{}", List.of(entry(data, 2, null, null, null, null)));
        }

        @Test
        void testAFileLackingAFilteredFieldIdIsJudgedWithItAllNull() {
            older();
            assertEquals(List.of(), ids(compare("x", FilterOp.EQ, 1.0)));
            assertEquals(List.of(), ids(compare("x", FilterOp.NE, 1.0)));
            assertEquals(List.of(1L, 2L), ids(RowFilter.nulls("x", true)));
            assertEquals(List.of(1L, 2L), ids(RowFilter.or(List.of(compare("x", FilterOp.EQ, 1.0),
                    compare("id", FilterOp.EQ, 1L)))));
        }

        @Test
        void testAFileHoldingAFilteredColumnUnderAnotherIdIsJudgedByIt() {
            // The file's x carries id 9, a dropped column: the table's x (id 2) is absent from it.
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("x", DataType.FLOAT64, 9)), List.of(List.of(1L), List.of(1.0))));
            made.commit(FIELDS, "{}", List.of(entry(data, 1, null, null, null, null)));
            assertEquals(List.of(), ids(compare("x", FilterOp.EQ, 1.0)));
        }

        /**
         * One file of ids 1 to 4 in row groups of two, with the given extra files.
         */
        private Location grouped() {
            return made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("x", DataType.FLOAT64, 2), field("p", DataType.INT64, 3)),
                    List.of(List.of(1L, 2L, 3L, 4L),
                            List.of(1.0, 2.0, 3.0, 4.0), List.of(0L, 0L, 0L, 0L))),
                    ParquetOptions.builder().rows(2).build());
        }

        private long pruned(final RowFilter filter) {
            final var before = Counters.current().pruned.get();
            ids(filter);
            return Counters.current().pruned.get() - before;
        }

        @Test
        void testRowGroupsArePrunedInAFileHoldingEveryFilteredColumn() {
            made.commit(FIELDS, "{}", List.of(entry(grouped(), 4, null, null, null, null)));
            assertEquals(1, pruned(compare("id", FilterOp.LE, 2L)));
            assertEquals(List.of(1L, 2L), ids(compare("id", FilterOp.LE, 2L)));
        }

        @Test
        void testRowGroupsAreNotPrunedInAFileLackingAFilteredColumn() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L, 2L, 3L, 4L))), ParquetOptions.builder().rows(2).build());
            made.commit(FIELDS, "{}", List.of(entry(data, 4, null, null, null, null)));
            final var filter = RowFilter.and(List.of(compare("id", FilterOp.LE, 2L), RowFilter.nulls("x", true)));
            assertEquals(0, pruned(filter));
            assertEquals(List.of(1L, 2L, 3L, 4L), ids(filter));
        }

        /**
         * A nested file is not pruned: 1,000 rows of an id and a list, in row groups of 100.
         */
        @Test
        void testANestedFileIsNotPruned() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.nested("tags", DataType.LIST,
                    List.of(Field.of("element", DataType.STRING)))));
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 1000; i++) {
                rows.add(Map.of("id", i, "tags", List.of("t" + i)));
            }
            ok(new IcebergWriter(IcebergOptions.builder().parquet(ParquetOptions.builder().rows(100).build())
                    .build()).write(storage, root, ok(Table.rows("t", rows, schema))));
            final var late = compare("id", FilterOp.GE, 950L);
            assertEquals(0, pruned(late));
            assertTrue(ids(late).contains(999L));
        }

        @Test
        void testRowGroupsAreNotPrunedInAFileADeleteAppliesTo() {
            final var data = grouped();
            final var deletes = made.data("d.parquet", table(List.of(field("file_path", DataType.STRING, 2147483546),
                    field("pos", DataType.INT64, 2147483545)), List.of(List.of(data.toString()), List.of(3L))));
            made.commit(FIELDS, "{}", List.of(entry(data, 4, null, null, null, null),
                    Handmade.file(Plan.POSITION, deletes, 1, Map.of(), "PARQUET", null)));
            assertEquals(0, pruned(compare("id", FilterOp.LE, 2L)));
            assertEquals(List.of(1L, 2L, 3L), ids(compare("id", FilterOp.LE, 2L)));
        }

        @Test
        void testRowGroupsArePrunedWhenThePositionDeleteNamesAnotherFile() {
            final var data = grouped();
            final var deletes = made.data("d.parquet", table(List.of(field("file_path", DataType.STRING, 2147483546),
                    field("pos", DataType.INT64, 2147483545)),
                    List.of(List.of("mem://test/t/data/other.parquet"),
                            List.of(0L))));
            final var other = new DataFile(Plan.POSITION, deletes.toString(), "PARQUET", Map.of(), 1, 100, null,
                    null, null, null, null, null, null, null, null, null, "mem://test/t/data/other.parquet", null,
                    null, null);
            final var manifest = made.manifest("m0.avro", List.of(), List.of(Handmade.added(entry(data, 4, null,
                    null, null, null))));
            final var positions = made.manifest("m1.avro", List.of(), true, List.of(Handmade.added(other)));
            made.commit(FIELDS, "", "{}", made.list("snap-1.avro", List.of(Handmade.listed(manifest, Plan.DATA, 0,
                    List.of()), Handmade.listed(positions, Plan.POSITION, 0, List.of()))));
            assertEquals(1, pruned(compare("id", FilterOp.LE, 2L)));
        }

        @Test
        void testRowGroupsArePrunedByFieldIdAcrossARename() {
            final var data = made.data("a.parquet", table(List.of(field("old", DataType.INT64, 1)),
                    List.of(List.of(1L, 2L, 3L, 4L))), ParquetOptions.builder().rows(2).build());
            made.commit(FIELDS, "{}", List.of(entry(data, 4, null, null, null, null)));
            assertEquals(1, pruned(compare("id", FilterOp.GE, 3L)));
            assertEquals(List.of(3L, 4L), ids(compare("id", FilterOp.GE, 3L)));
        }
    }

    /**
     * Each path of a filter's projection through a partition transform, of the bucket's pruning and of a partition
     * value's decoding, over hand-built entries; the runs through SQL are {@link LakePruningTests}.
     */
    @Nested
    class Transforms {

        /**
         * id (long, 1), ts (timestamp, 2), m (decimal(10, 2), 3), u (uuid, 4), n (timestamp_ns, 5).
         */
        private static final Schema TYPED = Schemas.parse((Map<?, ?>) ok(JSON.parse("{\"fields\":["
                + "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
                + "{\"id\":2,\"name\":\"ts\",\"required\":false,\"type\":\"timestamp\"},"
                + "{\"id\":3,\"name\":\"m\",\"required\":false,\"type\":\"decimal(10, 2)\"},"
                + "{\"id\":4,\"name\":\"u\",\"required\":false,\"type\":\"uuid\"},"
                + "{\"id\":5,\"name\":\"n\",\"required\":false,\"type\":\"timestamp_ns\"}]}", true)));

        private static final Instant DAY = Instant.parse("2024-01-02T00:00:00Z");

        /**
         * A data file of 2 rows with {@code partition} and no column statistics.
         */
        private static DataFile unbounded(final Map<String, Object> partition) {
            return bounded(partition, 0, null, null);
        }

        /**
         * A data file of 2 rows with {@code partition} and bounds {@code lower} and {@code upper} for field
         * {@code id}.
         */
        private static DataFile bounded(final Map<String, Object> partition, final int id, final byte[] lower,
                final byte[] upper) {
            return new DataFile(Plan.DATA, "mem://test/t/data/a.parquet", "PARQUET", partition, 2, 100, null, null,
                    null, null, lower == null ? null : Map.of(id, lower), upper == null ? null : Map.of(id, upper),
                    null, null, null, null, null, null, null, null);
        }

        private static boolean keeps(final DataFile file, final Pruning.Part part, final RowFilter filter) {
            return Pruning.file(file, List.of(part), filter, TYPED, Map.of(), Set.of(4), Set.of(5));
        }

        private static byte[] int32(final int value) {
            return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
        }

        @Test
        void testADayPartitionBoundsAFileWithoutBoundsOfItsOwn() {
            final var part = new Pruning.Part("ts_day", "ts", new Transform.Day());
            final var file = unbounded(Map.of("ts_day", DAY));
            assertFalse(keeps(file, part, compare("ts", FilterOp.GE, Instant.parse("2024-01-03T00:00:00Z"))));
            assertTrue(keeps(file, part, compare("ts", FilterOp.GE, Instant.parse("2024-01-02T23:59:59.999999Z"))));
            assertFalse(keeps(file, part, compare("ts", FilterOp.LT, DAY)));
            // A NULL partition value proves the column NULL.
            final var nulls = new LinkedHashMap<String, Object>();
            nulls.put("ts_day", null);
            assertFalse(keeps(unbounded(nulls), part, RowFilter.nulls("ts", false)));
        }

        /**
         * A {@code void} field's NULL bounds nothing of its column: every value of a void field is NULL.
         */
        @Test
        void testAVoidPartitionBoundsNothing() {
            final var nulls = new LinkedHashMap<String, Object>();
            nulls.put("ts_void", null);
            assertTrue(keeps(unbounded(nulls), new Pruning.Part("ts_void", "ts", new Transform.Null()),
                    RowFilter.nulls("ts", false)));
        }

        @Test
        void testABucketPrunesAnEqualityByItsHash() {
            final var bucket = new Transform.Bucket(16);
            final var part = new Pruning.Part("id_bucket", "id", bucket);
            var other = 6L;
            while (bucket.apply(other, DataType.INT64).equals(bucket.apply(5L, DataType.INT64))) {
                other++;
            }
            final var file = unbounded(Map.of("id_bucket", bucket.apply(5L, DataType.INT64)));
            assertTrue(keeps(file, part, compare("id", FilterOp.EQ, 5L)));
            assertFalse(keeps(file, part, compare("id", FilterOp.EQ, other)));
            assertTrue(keeps(file, part, RowFilter.or(List.of(compare("id", FilterOp.EQ, other),
                    compare("id", FilterOp.EQ, 5L)))));
            // No value is both: nothing can match.
            assertFalse(keeps(file, part, RowFilter.and(List.of(compare("id", FilterOp.EQ, other),
                    compare("id", FilterOp.EQ, 5L)))));
            // A range says nothing about a hash, nor does a value the column does not hold.
            assertTrue(keeps(file, part, compare("id", FilterOp.GE, other)));
            assertTrue(keeps(file, part, compare("id", FilterOp.EQ, "five")));
        }

        @Test
        void testABucketOverADecimalHashesAtTheColumnsScale() {
            final var bucket = new Transform.Bucket(16);
            final var part = new Pruning.Part("m_bucket", "m", bucket);
            final var file = unbounded(Map.of("m_bucket", bucket.apply(BigInteger.valueOf(250), DataType.DECIMAL)));
            assertTrue(keeps(file, part, compare("m", FilterOp.EQ, new Decimal(BigInteger.valueOf(25), 1))));
            assertTrue(keeps(file, part, compare("m", FilterOp.EQ, new Decimal(BigInteger.valueOf(2500), 3))));
            // Digits past the column's scale equal no row, so they name no bucket.
            assertFalse(keeps(file, part, compare("m", FilterOp.EQ, new Decimal(BigInteger.valueOf(2501), 3))));
        }

        @Test
        void testABucketOverAUUIDHashesItsSixteenBytes() {
            final var bucket = new Transform.Bucket(16);
            final var part = new Pruning.Part("u_bucket", "u", bucket);
            final var text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
            final var file = unbounded(
                    Map.of("u_bucket", bucket.apply(Conversions.bytes(UUID.fromString(text)), DataType.BINARY)));
            assertTrue(keeps(file, part, compare("u", FilterOp.EQ, text.toUpperCase(Locale.ROOT))));
            var other = "00000000-0000-0000-0000-000000000000";
            for (var i = 1; bucket.apply(Conversions.bytes(UUID.fromString(other)), DataType.BINARY)
                    .equals(bucket.apply(
                            Conversions.bytes(UUID.fromString(text)), DataType.BINARY)); i++) {
                other = String.format("%08d-0000-0000-0000-000000000000", i);
            }
            assertFalse(keeps(file, part, compare("u", FilterOp.EQ, other)));
            // Text that is no UUID names no bytes: the file is kept.
            assertTrue(keeps(file, part, compare("u", FilterOp.EQ, "not a uuid")));
        }

        @Test
        void testASummaryIsProjectedThroughItsTransform() {
            final var month = List.of(new Pruning.Part("ts_month", "ts", new Transform.Month()));
            // 2024-01 is month 648 since 1970-01.
            final var january = List.of(new Summary(false, false, int32(648), int32(648)));
            assertFalse(Pruning.summaries(january, month, compare("ts", FilterOp.LT, Instant.parse(
                    "2024-01-01T00:00:00Z")), TYPED, Set.of(), Set.of()));
            assertTrue(Pruning.summaries(january, month, compare("ts", FilterOp.GE, Instant.parse(
                    "2024-01-31T23:59:59.999999Z")), TYPED, Set.of(), Set.of()));
            assertFalse(Pruning.summaries(january, month, compare("ts", FilterOp.GE, Instant.parse(
                    "2024-02-01T00:00:00Z")), TYPED, Set.of(), Set.of()));
            // An identity summary of a decimal is its unscaled big-endian value.
            final var identity = List.of(new Pruning.Part("m", "m", new Transform.Identity()));
            final var amount = List.of(new Summary(false, false, new byte[]{0, (byte) 250}, new byte[]{1, 44}));
            assertTrue(Pruning.summaries(amount, identity, compare("m", FilterOp.EQ, new Decimal(BigInteger.valueOf(
                    300), 2)), TYPED, Set.of(), Set.of()));
            assertFalse(Pruning.summaries(amount, identity, compare("m", FilterOp.GT, new Decimal(BigInteger
                    .valueOf(300), 2)), TYPED, Set.of(), Set.of()));
        }

        @Test
        void testTruncateBoundsOnlyAnIntegerColumn() {
            final var integer = new Pruning.Part("id_trunc", "id", new Transform.Truncate(10));
            assertFalse(keeps(unbounded(Map.of("id_trunc", 10L)), integer, compare("id", FilterOp.GE, 20L)));
            assertTrue(keeps(unbounded(Map.of("id_trunc", 10L)), integer, compare("id", FilterOp.GE, 19L)));
            // A truncated decimal is no range of the column's values in this form: the file is kept.
            final var decimal = new Pruning.Part("m_trunc", "m", new Transform.Truncate(10));
            assertTrue(keeps(unbounded(Map.of("m_trunc", new Decimal(BigInteger.valueOf(250), 2))), decimal,
                    compare("m", FilterOp.GE, new Decimal(BigInteger.valueOf(900), 2))));
        }

        /**
         * A {@code timestamp_ns} bound counts nanoseconds and is truncated toward zero, as the reader truncates its
         * values: a value 1,500 ns before 1970 reads as 1 µs before, so its bounds must too; rounding the bound
         * down to 2 µs before would skip a file whose row matches.
         */
        @Test
        void testANanosecondBoundIsTruncatedAsItsValuesAre() {
            final var n = Field.of("n", DataType.TIMESTAMP).withId(5);
            assertEquals(Instant.parse("1970-01-01T00:00:00.000001Z"), Pruning.decode(le(1_500L), n, false,
                    Set.of(5)));
            assertEquals(Instant.parse("1969-12-31T23:59:59.999999Z"), Pruning.decode(le(-1_500L), n, false,
                    Set.of(5)));
            assertEquals(Instant.parse("1970-01-01T00:00:00.001500Z"), Pruning.decode(le(1_500L), n, false,
                    Set.of()));
            final var file = bounded(Map.of(), 5, le(-1_500L), le(-1_500L));
            assertTrue(Pruning.file(file, List.of(), compare("n", FilterOp.GE, Instant.parse(
                    "1969-12-31T23:59:59.999999Z")), TYPED, Map.of(), Set.of(), Set.of(5)));
        }

        @Test
        void testDateTimestampAndDecimalBoundsAreRead() {
            final var date = Field.of("d", DataType.DATE);
            assertEquals(DAY, Pruning.decode(int32(19724), date, false, Set.of()));
            assertEquals(DAY, Pruning.decode(le(1_704_153_600_000_000L), Field.of("ts", DataType.TIMESTAMP), false,
                    Set.of()));
            assertEquals(new Decimal(BigInteger.valueOf(-2), 2), Pruning.decode(new byte[]{(byte) 0xFE},
                    Field.decimal("m", 10, 2), false, Set.of()));
            assertNull(Pruning.decode(new byte[0], Field.decimal("m", 10, 2), false, Set.of()));
            assertNull(Pruning.decode(new byte[]{1, 2, 3}, date, false, Set.of()));
        }
    }
}
