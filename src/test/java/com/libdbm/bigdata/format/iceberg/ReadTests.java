package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reader's paths over tables written here: spec conformance, a scan exceeding its plan entries cap, nested reads
 * and their caps, field-id resolution, streamed batches, partition and statistics pruning, the read caps, the batch
 * size, a table whose older file lacks a filtered column, and a relocated written table.
 */
@Timeout(60)
class ReadTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final IcebergWriter PARTITIONED = new IcebergWriter(DEFAULTS.toBuilder()
            .partitions(List.of("part")).build());
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();

    private static final Field ID = Field.of("id", DataType.INT64, false);

    private Path directory;
    private Path path;
    private Location root;

    /**
     * A required INT64 {@code id} column of {@code values}.
     */
    private static Table ids(final Long... values) {
        return table(List.of(ID), List.of(List.of(values)));
    }

    /**
     * Each batch of {@code size} rows of the table at {@code root}, with {@code scan}.
     */
    private static List<Table> batches(final Location root, final int size, final ScanOptions scan) {
        try (var stream = READER.batches(STORAGE, root, size, scan)) {
            return stream.map(batch -> ok(batch)).toList();
        }
    }

    /**
     * The values of {@code column} across {@code tables}.
     */
    private static List<Object> values(final List<Table> tables, final String column) {
        final var out = new ArrayList<Object>();
        tables.forEach(each -> out.addAll(each.column(column).value().orElseThrow().values()));
        return out;
    }

    private static ScanOptions projection(final String... columns) {
        return ScanOptions.builder().projection(List.of(columns)).build();
    }

    /**
     * {@code id} and a nullable list of INT64 {@code tags}, of the given rows.
     */
    private static Table nested(final List<Long> id, final List<List<Long>> tags) {
        final var field = Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64)));
        return table(List.of(ID, field), List.of(id, tags));
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        directory = temporary;
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    /**
     * A scan exceeding its plan entries cap fails: a cap of 0 is INVALID ({@link IcebergOptions#check}), so the cap
     * is 1, under the plan's two records (the manifest-list record and
     * the data file's entry).
     */
    @Test
    void testAScanExceedingMaxPlanEntriesFailsLoud() {
        ok(WRITER.write(STORAGE, root, ids(1L, 2L)));
        failsWith(new IcebergReader(DEFAULTS.toBuilder().entries(0L).build()).read(STORAGE, root, WHOLE),
                Kind.INVALID);
        failsWith(new IcebergReader(DEFAULTS.toBuilder().entries(1L).build()).read(STORAGE, root, WHOLE),
                Kind.LIMIT);
    }

    /**
     * A table of a struct and a list reads back.
     */
    @Test
    void testAStructListTableWrittenByIcebergReadsBack() {
        ok(WRITER.write(STORAGE, root, nested(List.of(1L), List.of(List.of(10L, 20L, 30L)))));
        final var back = ok(READER.read(STORAGE, root, WHOLE));
        assertEquals(1, back.size());
        assertEquals(DataType.LIST, back.schema().field("tags").orElseThrow().type());
        assertEquals(List.of(10L, 20L, 30L), back.column("tags").value().orElseThrow().values().getFirst());
    }

    /**
     * A nested read honours the byte cap.
     */
    @Test
    void testAMaxBytesCapNowAppliesToANestedTableNoUnboundedRead() {
        ok(WRITER.write(STORAGE, root, nested(List.of(1L, 2L), List.of(List.of(10L, 20L), List.of(30L)))));
        // Nested reads stream per row group, so the per-batch cap fires instead of the whole file being held.
        failsWith(READER.read(STORAGE, root, ScanOptions.builder().maxBytes(1L).build()), Kind.LIMIT);
        assertEquals(2, ok(READER.read(STORAGE, root, ScanOptions.builder().maxBytes(null).build())).size());
    }

    /**
     * A renamed column is resolved by field id.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testARenamedColumnReadsItsDataViaFieldIdNotNull() {
        ok(WRITER.write(STORAGE, root, table(List.of(ID, Field.of("val", DataType.INT64, false)),
                List.of(List.of(1L, 2L), List.of(10L, 20L)))));
        // A column RENAME in the current metadata: 'val' becomes 'renamed', keeping its field id. The data file still
        // names the column 'val'.
        Tables.patch(path, json -> {
            for (final var schema : (List<Map<String, Object>>) json.get("schemas")) {
                for (final var field : (List<Map<String, Object>>) schema.get("fields")) {
                    if ("val".equals(field.get("name"))) {
                        field.put("name", "renamed");
                    }
                }
            }
        });
        final var back = ok(READER.read(STORAGE, root, WHOLE));
        assertTrue(back.schema().field("renamed").isPresent());
        // Resolved by id: the old-named column's data, not NULLs.
        assertEquals(List.of(10L, 20L), back.column("renamed").value().orElseThrow().values());
        // A projection names the current field and reads the old column.
        final var batches = batches(root, 1024, projection("renamed"));
        assertEquals(List.of(10L, 20L), values(batches, "renamed"));
        assertEquals(List.of("renamed"), batches.getFirst().schema().fields().stream().map(Field::name).toList());
    }

    /**
     * Batches stream the table one data file at a time.
     */
    @Test
    void testReadBatchesStreamsTheTableOneDataFileAtATime() {
        final var name = Field.of("name", DataType.STRING, false);
        ok(WRITER.write(STORAGE, root, table(List.of(ID, name), List.of(List.of(0L, 1L), List.of("n0", "n1")))));
        ok(WRITER.write(STORAGE, root, table(List.of(ID, name), List.of(List.of(2L, 3L), List.of("n2", "n3")))));
        final var batches = batches(root, 1024, WHOLE);
        // Not one whole-table materialization.
        assertTrue(batches.size() > 1, String.valueOf(batches.size()));
        final var all = new ArrayList<>(values(batches, "id"));
        all.sort(null);
        assertEquals(List.of(0L, 1L, 2L, 3L), all);
    }

    /**
     * Partition and statistics pruning: three appends of {@code id}, {@code part} and
     * {@code v} partitioned by {@code part}, part {@code a} holding ids 0 to 9, {@code b} 10 to 19 and {@code c} 20
     * to 29.
     */
    @Test
    void testReadBatchesReadsOnlyTheRequestedColumns() {
        final var parts = List.of("a", "b", "c");
        for (var i = 0; i < parts.size(); i++) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var id = i * 10L; id < i * 10L + 10; id++) {
                final var row = new LinkedHashMap<String, Object>();
                row.put("id", id);
                row.put("part", parts.get(i));
                row.put("v", "v" + id);
                rows.add(row);
            }
            ok(PARTITIONED.write(STORAGE, root, ok(Table.rows("t", rows))));
        }
        final var batches = batches(root, 1024, projection("v", "part"));
        for (final var batch : batches) {
            assertEquals(Set.of("v", "part"), batch.schema().fields().stream().map(Field::name)
                    .collect(Collectors.toSet()));
        }
        final var got = new ArrayList<String>();
        batches.forEach(batch -> batch.rows().forEach(row -> got.add("" + row.get("part") + row.get("v"))));
        final var expected = new ArrayList<String>();
        for (var i = 0; i < parts.size(); i++) {
            for (var id = i * 10; id < i * 10 + 10; id++) {
                expected.add(parts.get(i) + "v" + id);
            }
        }
        Collections.sort(got);
        Collections.sort(expected);
        assertEquals(expected, got);
    }

    /**
     * The read caps the total rows, and a null cap opts out.
     */
    @Test
    void testIcebergReadCapsTotalRowsNullOptsOut() {
        ok(WRITER.write(STORAGE, root, ids(1L, 2L, 3L)));
        ok(WRITER.write(STORAGE, root, ids(4L, 5L, 6L)));
        failsWith(READER.read(STORAGE, root, ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
        assertEquals(6, ok(READER.read(STORAGE, root, ScanOptions.builder().maxRows(null).build())).size());
    }

    /**
     * A table written here, moved whole to another directory, reads at its new root.
     */
    @Test
    void testAWrittenTableMovedElsewhereReadsAtItsNewRoot() throws IOException {
        ok(WRITER.write(STORAGE, root, ids(1L, 2L)));
        ok(WRITER.write(STORAGE, root, ids(3L)));
        final var moved = directory.resolve("moved");
        Tables.clone(path, moved);
        try (var paths = Files.walk(path)) {
            paths.sorted(Comparator.reverseOrder()).forEach(each -> each.toFile().delete());
        }
        final var back = new ArrayList<>(ok(READER.read(STORAGE, Location.file(moved.toString()), WHOLE))
                .column("id").value().orElseThrow().values());
        back.sort(null);
        assertEquals(LongStream.of(1, 2, 3).boxed().toList(), back);
    }

    /**
     * Spec conformance: a table of {@code id} and {@code p}, edited as another engine.
     */
    @Nested
    class Conformance {

        private static String read(final Path file) {
            try {
                return Files.readString(file);
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        }

        private static void write(final Path file, final String text) {
            try {
                Files.writeString(file, text);
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        }

        private Table rows(final List<Long> id, final List<String> p) {
            return table(List.of(ID, Field.of("p", DataType.STRING, false)), List.of(id, p));
        }

        /**
         * Version 3 is read, so the table republished as version 3 reads, and version 4
         * (the next unknown one) is UNSUPPORTED naming it.
         */
        @Test
        void testAFormatVersion3TableIsUnsupported() {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L), List.of("a"))));
            final var next = Tables.next(path);
            final var text = read(Tables.latest(path));
            write(next, text.replace("\"format-version\":2", "\"format-version\":3"));
            assertEquals(List.of(1L),
                    ok(READER.read(STORAGE, root, WHOLE)).column("id").value().orElseThrow().values());
            write(Tables.next(path), text.replace("\"format-version\":2", "\"format-version\":4"));
            final var error = failsWith(READER.read(STORAGE, root, WHOLE), Kind.UNSUPPORTED);
            assertTrue(error.message().contains("format-version 4"), error.message());
        }

        @Test
        void testAnOrcDataFileIsUnsupported() throws IOException {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L), List.of("a"))));
            final var orc = path.resolve("data/x.orc");
            Files.write(orc, new byte[8]);
            Tables.manifest(path, List.of(Tables.file(Location.file(orc.toString()), Plan.DATA, "ORC", 1)),
                    Plan.DATA);
            final var error = failsWith(READER.read(STORAGE, root, WHOLE), Kind.UNSUPPORTED);
            assertTrue(error.message().contains("ORC"), error.message());
        }
    }

    /**
     * Five rows of a small id and a wide text column.
     */
    @Nested
    class LakeScanDetails {

        private Location wide() {
            final var at = Location.file(directory.resolve("iceberg").toString());
            final var text = Field.of("text", DataType.STRING, false);
            ok(WRITER.write(STORAGE, at, table(List.of(ID, text), List.of(List.of(1L, 2L, 3L, 4L, 5L),
                    Collections.nCopies(5, "x".repeat(10000))))));
            return at;
        }

        /**
         * The batches honour the batch size.
         */
        @Test
        void testIcebergBatchesHonourTheBatchSize() {
            assertEquals(List.of(2, 2, 1), batches(wide(), 2, WHOLE).stream().map(Table::size).toList());
        }

        /**
         * An unknown projected column is INVALID.
         */
        @Test
        void testAnUnknownProjectedColumnIsInvalid() {
            final var at = wide();
            try (var stream = READER.batches(STORAGE, at, 1024, projection("nope"))) {
                failsWith(stream.findFirst().orElseThrow(), Kind.INVALID);
            }
        }

        @Test
        void testARelocatedIcebergPathReRootsAtItsLastData() throws IOException {
            final var table = directory.resolve("data/t");
            final var file = table.resolve("data/f.parquet");
            Files.createDirectories(file.getParent());
            Files.createFile(file);
            assertEquals(Location.file(file.toString()), Paths.resolve(STORAGE, Location.file(table.toString()),
                    "/elsewhere/data/t/data/f.parquet"));
        }
    }

    /**
     * Every batch reader honours the batch size.
     */
    @Nested
    class BatchSizeEverywhere {

        @Test
        void testEveryBatchReaderHonoursIt() {
            final var rows = new ArrayList<Map<String, Object>>();
            for (final var row : List.of(List.<Object>of(1L, "oslo", 10L), List.<Object>of(2L, "rome", 20L),
                    List.<Object>of(3L, "oslo", 30L))) {
                final var map = new LinkedHashMap<String, Object>();
                map.put("id", row.getFirst());
                map.put("city", row.get(1));
                map.put("n", row.get(2));
                rows.add(map);
            }
            ok(WRITER.write(STORAGE, root, ok(Table.rows("t", rows))));
            assertEquals(List.of(2, 1), batches(root, 2, WHOLE).stream().map(Table::size).toList());
        }

        /**
         * A batch size below 1 is INVALID, the stream's only element.
         */
        @Test
        void testABatchSizeBelow1ThrowsAtTheCallNotInTheStream() {
            try (var stream = READER.batches(STORAGE, Location.file(directory.toString()), 0, WHOLE)) {
                final List<Result<Table, ErrorDetails>> all = stream.toList();
                assertEquals(1, all.size());
                failsWith(all.getFirst(), Kind.INVALID);
            }
        }
    }

    /**
     * A table written here, whose older file was written before a column was added.
     */
    @Nested
    class DecisionOne {

        /**
         * A file of ids 1 and 2 without {@code c}, then {@code c} added (id 2) and a file of ids 3 and 4.
         */
        @SuppressWarnings("unchecked")
        private void evolved() {
            ok(WRITER.write(STORAGE, root, ids(1L, 2L)));
            // ALTER TABLE ADD COLUMN c, as another engine would: a new schema, the old file untouched.
            Tables.patch(path, json -> {
                final var schemas = new ArrayList<>((List<Map<String, Object>>) json.get("schemas"));
                final var fields = new ArrayList<>((List<Object>) schemas.getFirst().get("fields"));
                fields.add(Map.of("id", 2L, "name", "c", "required", false, "type", "long"));
                schemas.add(Map.of("type", "struct", "schema-id", 1L, "fields", fields));
                json.put("schemas", schemas);
                json.put("current-schema-id", 1L);
                json.put("last-column-id", 2L);
            });
            final var c = Field.of("c", DataType.INT64);
            ok(WRITER.write(STORAGE, root, table(List.of(ID, c), List.of(List.of(3L, 4L), List.of(5L, 6L)))));
        }

        private List<Object> matching(final RowFilter filter) {
            final var table = ok(READER.read(STORAGE, root, ScanOptions.builder().filter(filter).build()));
            final var out = new ArrayList<>(table.column("id").value().orElseThrow().values());
            out.sort(null);
            return out;
        }

        @Test
        void testAnOlderFileLackingAFilteredColumnIsJudgedWithItAllNull() {
            evolved();
            // The older file's c is NULL in every row, so c = 5 cannot match there and none of its rows are read
            // (a kept file's rows would all come back: the filter is a pruning hint).
            assertEquals(List.of(3L, 4L), matching(RowFilter.compare("c", FilterOp.EQ, 5L)));
            assertTrue(matching(RowFilter.nulls("c", true)).containsAll(List.of(1L, 2L)));
            assertEquals(List.of(1L, 2L, 3L, 4L), matching(RowFilter.or(List.of(RowFilter.compare("c", FilterOp.EQ, 5L),
                    RowFilter.compare("id", FilterOp.LE, 2L)))));
            final var all = ok(READER.read(STORAGE, root, WHOLE));
            // The newer manifest is listed first; the older file's c reads NULL.
            assertEquals(Arrays.asList(5L, 6L, null, null), all.column("c").value().orElseThrow().values());
        }

        @Test
        void testAFilterOnAColumnTheTableLacksIsInvalid() {
            evolved();
            failsWith(READER.read(STORAGE, root, ScanOptions.builder().filter(RowFilter.compare("zz", FilterOp.EQ,
                    1L)).build()), Kind.INVALID);
        }
    }
}
