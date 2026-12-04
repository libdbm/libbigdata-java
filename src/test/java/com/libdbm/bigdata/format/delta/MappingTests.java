package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;

import static com.libdbm.bigdata.format.delta.ReaderTests.READER;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The {@code columnMapping} (name mode) and {@code timestampNtz} reads. Over tables built at test time (Parquet files
 * with physical names written by the Parquet
 * writer, logs by hand), each column-mapped case under reader version 2 (the legacy form, the mode named by the table
 * property alone) and under (3, 7) listing {@code columnMapping}: a whole, projected and filtered read, a renamed
 * column, partition values keyed by physical name, a struct's physical child names; reader version 2 without a mode;
 * id mode; {@code timestamp_ntz} values, a partition value of one, and the feature missing.
 */
class MappingTests {

    private static final String LEGACY = "legacy";

    private static final String FEATURES = "features";
    /**
     * The data files' schema: the physical names, without the partition column.
     */
    private static final Schema PHYSICAL = schema(Field.of("col-a1", DataType.INT64),
            Field.of("col-b2", DataType.STRING), Field.nested("col-i6", DataType.STRUCT, List.of(
                    Field.of("col-x4", DataType.INT64), Field.of("col-y5", DataType.STRING))));
    private static final Map<String, String> NAME = Map.of(Schemas.MODE, "name", "delta.columnMapping.maxColumnId",
            "6");

    /**
     * The protocol of the form {@code form}: reader version 2, or (3, 7) listing {@code columnMapping}.
     */
    private static String form(final String form) {
        return form.equals(LEGACY) ? protocol(2, 5, null, null)
                : protocol(3, 7, List.of("columnMapping"), List.of("columnMapping"));
    }

    private static Field mapped(final Field field, final int id, final String physical) {
        return field.withMetadata(Map.of("delta.columnMapping.id", id, Schemas.PHYSICAL, physical));
    }

    /**
     * The logical schema: id, name, part (the partition column) and info, a struct of x and y.
     */
    private static Schema logical(final String name) {
        return schema(mapped(Field.of("id", DataType.INT64), 1, "col-a1"),
                mapped(Field.of(name, DataType.STRING), 2, "col-b2"),
                mapped(Field.of("part", DataType.STRING), 3, "col-p3"),
                mapped(Field.nested("info", DataType.STRUCT, List.of(mapped(Field.of("x", DataType.INT64), 4,
                        "col-x4"), mapped(Field.of("y", DataType.STRING), 5, "col-y5"))), 6, "col-i6"));
    }

    /**
     * A column-mapped table of {@code form}: ids 1 and 2 in part a, 3 in part b.
     */
    private static MemoryStorage mapped(final String form) {
        final var storage = new MemoryStorage();
        parquet(storage, "col-p3=a/one.parquet", table(PHYSICAL, List.of(
                row("col-a1", 1L, "col-b2", "n1", "col-i6", Map.of("col-x4", 10L, "col-y5", "p")),
                row("col-a1", 2L, "col-b2", "n2", "col-i6", Map.of("col-x4", 20L, "col-y5", "q")))));
        parquet(storage, "col-p3=b/two.parquet", table(PHYSICAL, List.of(
                row("col-a1", 3L, "col-b2", "n3", "col-i6", Map.of("col-x4", 30L, "col-y5", "r")))));
        commit(storage, 0, form(form), metadata(logical("name"), List.of("part"), NAME),
                add("col-p3=a/one.parquet", Map.of("col-p3", "a"), null),
                add("col-p3=b/two.parquet", Map.of("col-p3", "b"), null));
        return storage;
    }

    private static List<Map<String, Object>> sorted(final Table table) {
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows;
    }

    @Nested
    class ColumnMapping {

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAWholeReadHasTheLogicalNames(final String form) {
            final var table = read(mapped(form), ScanOptions.defaults());
            assertEquals(List.of("id", "name", "part", "info"), table.schema().names());
            assertEquals(List.of("x", "y"), table.schema().field("info").orElseThrow().children().stream()
                    .map(Field::name).toList());
            assertEquals(List.of(row("id", 1L, "name", "n1", "part", "a", "info", Map.of("x", 10L, "y", "p")),
                    row("id", 2L, "name", "n2", "part", "a", "info", Map.of("x", 20L, "y", "q")),
                    row("id", 3L, "name", "n3", "part", "b", "info", Map.of("x", 30L, "y", "r"))), sorted(table));
            assertEquals(table.schema().names(), ok(READER.schema(mapped(form), ROOT)).names());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAProjectedRead(final String form) {
            final var table = read(mapped(form), ScanOptions.builder().projection(List.of("name", "id")).build());
            assertEquals(List.of("id", "name"), table.schema().names());
            assertEquals(List.of(row("id", 1L, "name", "n1"), row("id", 2L, "name", "n2"), row("id", 3L,
                    "name", "n3")), sorted(table));
            final var parts = read(mapped(form), ScanOptions.builder().projection(List.of("part")).build());
            assertEquals(List.of("a", "a", "b"), parts.column("part").value().orElseThrow().values().stream().sorted()
                    .toList());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAFilteredRead(final String form) {
            // A filter names logical columns; the data files hold physical ones.
            final var filter = RowFilter.and(List.of(RowFilter.compare("id", FilterOp.GE, 2L),
                    RowFilter.compare("part", FilterOp.EQ, "b")));
            final var table = read(mapped(form), ScanOptions.builder().filter(filter).build());
            assertTrue(table.column("id").value().orElseThrow().values().contains(3L));
            final var projected = read(mapped(form), ScanOptions.builder().filter(filter)
                    .projection(List.of("name")).build());
            assertTrue(projected.column("name").value().orElseThrow().values().contains("n3"));
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testARenamedColumn(final String form) {
            final var storage = mapped(form);
            // A rename changes the logical name alone: the data files keep the physical one.
            commit(storage, 1, metadata(logical("label"), List.of("part"), NAME));
            final var renamed = read(storage, ScanOptions.defaults());
            assertEquals(List.of("id", "label", "part", "info"), renamed.schema().names());
            assertEquals(List.of("n1", "n2", "n3"), sorted(renamed).stream().map(row -> row.get("label")).toList());
            final var before = ok(new DeltaReader(DeltaOptions.builder().version(0L).build()).read(storage, ROOT,
                    ScanOptions.defaults()));
            assertEquals(List.of("n1", "n2", "n3"), sorted(before).stream().map(row -> row.get("name")).toList());
            failsWith(READER.read(storage, ROOT, ScanOptions.builder().projection(List.of("name")).build()),
                    Kind.INVALID, "Unknown column(s) name");
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAPartitionedColumnMappedTableReadsItsPartitionValuesByPhysicalName(final String form) {
            final var table = read(mapped(form), ScanOptions.defaults());
            assertEquals(List.of("a", "a", "b"), sorted(table).stream().map(row -> row.get("part")).toList());
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testIdModeIsUnsupported(final String form) {
            final var storage = new MemoryStorage();
            commit(storage, 0, form(form), metadata(logical("name"), List.of("part"), Map.of(Schemas.MODE, "id")),
                    add("gone.parquet"));
            failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED,
                    "Cannot read Delta table " + ROOT + ": unsupported column mapping mode \"id\"");
            failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, "column mapping mode");
        }

        @ParameterizedTest
        @ValueSource(strings = {LEGACY, FEATURES})
        void testAProjectedReadOfFlatFilesReadsThePhysicalColumns(final String form) {
            // Files without nested columns are read projected: the projection must name the physical columns.
            final var storage = new MemoryStorage();
            final var flat = schema(Field.of("col-a1", DataType.INT64), Field.of("col-b2", DataType.STRING));
            parquet(storage, "a.parquet", table(flat, List.of(row("col-a1", 1L, "col-b2", "n1"))));
            final var schema = schema(mapped(Field.of("id", DataType.INT64), 1, "col-a1"),
                    mapped(Field.of("name", DataType.STRING), 2, "col-b2"));
            commit(storage, 0, form(form), metadata(schema, List.of(), NAME), add("a.parquet"));
            assertEquals(List.of(row("name", "n1")), read(storage, ScanOptions.builder().projection(List.of("name"))
                    .build()).rows());
        }

        @Test
        void testReaderVersion2WithoutAModeReadsAsVersion1() {
            final var plain = schema(Field.of("id", DataType.INT64), Field.of("other", DataType.INT64));
            for (final var configuration : List.of(Map.<String, String>of(), Map.of(Schemas.MODE, "none"))) {
                final var storage = new MemoryStorage();
                parquet(storage, "a.parquet", table(plain, List.of(row("id", 1L, "other", 2L))));
                // The fields' physical names (each the other's name) are ignored without name mode.
                commit(storage, 0, protocol(2, 5, null, null), metadata(schema(mapped(Field.of("id",
                        DataType.INT64), 1, "other"), mapped(Field.of("other", DataType.INT64), 2, "id")), List.of(),
                        configuration), add("a.parquet"));
                assertEquals(List.of(row("id", 1L, "other", 2L)), read(storage, ScanOptions.defaults()).rows());
            }
        }

        /**
         * An older version takes the names it had, over the {@code spark_mapped}
         * fixture (Spark 4.1.1: commit 2 renames {@code name} to {@code label}, commit 3 {@code info.x} to
         * {@code ex}).
         */
        @Test
        void testAnOlderVersionTakesTheNamesItHad() throws URISyntaxException {
            final var table = FixtureTests.read(fixtures().resolve("spark_mapped"), 1L);
            assertEquals(List.of("id", "name", "info", "at", "part"), table.schema().names());
            assertEquals(List.of("x", "y"), List.copyOf(((Map<?, ?>) table.rows().getFirst().get("info")).keySet()));
            final var names = new ArrayList<>(table.column("name").value().orElseThrow().values().stream()
                    .map(String.class::cast).toList());
            names.sort(Comparator.naturalOrder());
            assertEquals(List.of("n1", "n2", "n3"), names);
        }

        /**
         * Writes are refused: a write and a DELETE on a copy of {@code spark_mapped}.
         */
        @Test
        void testWritesAreRefused(@TempDir final Path directory) throws IOException, URISyntaxException {
            final var root = FixtureTests.location(FixtureTests.copy("spark_mapped", directory.resolve("t")));
            failsWith(new DeltaWriter(DeltaOptions.defaults()).write(FixtureTests.LOCAL, root, ok(Table.rows("t",
                    List.of(Map.of("id", 5L))))), Kind.UNSUPPORTED);
            failsWith(
                    new DeltaMutations(FixtureTests.LOCAL, root, DeltaOptions.defaults())
                            .delete(rows -> BoolColumn.of("w", Collections.nCopies(rows.size(), true)), null),
                    Kind.UNSUPPORTED);
            assertEquals(4, ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, root,
                    ScanOptions.defaults())).size());
        }

        /**
         * SQL reads {@code spark_mapped} by the logical names.
         */
        @Test
        void testSQLReadsItByTheLogicalNames() throws URISyntaxException {
            final var path = fixtures().resolve("spark_mapped");
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(List.of(Map.of("id", 3L, "label", "n3"), Map.of("id", 4L, "label", "n4")),
                        ok(engine.execute("SELECT id, label FROM '" + path + "' WHERE part = 'b' ORDER BY id"))
                                .rows());
            }
        }
    }

    @Nested
    class TimestampNtz {

        private static final String NTZ = protocol(3, 7, List.of("timestampNtz"), List.of("timestampNtz"));

        /**
         * The schema of {@code streaming_v2.parquet}, its {@code ts} (not adjusted to UTC) as Delta logs it.
         */
        private static String ntz() {
            final var schema = schema(Field.of("id", DataType.INT64), Field.of("n", DataType.INT64),
                    Field.of("ts", DataType.TIMESTAMP), Field.of("s", DataType.STRING), Field.decimal("d", 21, 1),
                    Field.of("k", DataType.INT32));
            return metadata(schema).replace("\\\"timestamp\\\"", "\\\"timestamp_ntz\\\"");
        }

        /**
         * A table holding the Parquet fixture {@code streaming_v2.parquet}, whose {@code ts} is not UTC.
         */
        private static MemoryStorage fixture(final String protocol) throws IOException {
            final var storage = new MemoryStorage();
            try (InputStream input = Objects.requireNonNull(MappingTests.class.getResourceAsStream(
                    "/com/libdbm/bigdata/format/parquet/streaming_v2.parquet"))) {
                ok(storage.publish(ROOT.child("a.parquet").value(), input.readAllBytes()));
            }
            commit(storage, 0, protocol, ntz(), add("a.parquet"));
            return storage;
        }

        /**
         * An append to a {@code timestamp_ntz} table, a copy of delta-rs's {@code rs_ntz}, writes its rows'
         * {@code ts} as the table declares it, not adjusted to UTC, though the rows do not mark it; the table reads
         * back with them, its {@code ts} marked {@link ParquetWriter#LOCAL}.
         */
        @Test
        void testAnAppendKeepsTheColumnLocal(@TempDir final Path directory) throws IOException, URISyntaxException {
            final var root = FixtureTests.location(FixtureTests.copy("rs_ntz", directory.resolve("t")));
            final var before = ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, root,
                    ScanOptions.defaults()));
            final var at = Instant.parse("2024-01-01T00:00:00Z");
            ok(new DeltaWriter(DeltaOptions.defaults()).write(FixtureTests.LOCAL, root, ok(Table.rows("t",
                    List.of(Map.of("id", 3L, "ts", at)), new Schema(List.of(Field.of("id", DataType.INT64),
                            Field.of("ts", DataType.TIMESTAMP)))))));
            final var after = ok(new DeltaReader(DeltaOptions.defaults()).read(FixtureTests.LOCAL, root,
                    ScanOptions.defaults()));
            assertEquals(true, after.schema().field("ts").orElseThrow().metadata().get(ParquetWriter.LOCAL));
            assertEquals(before.size() + 1, after.size());
            assertTrue(after.rows().contains(Map.of("id", 3L, "ts", at)));
        }

        @Test
        void testTimestampNtzReadsAsTheWallClockTimeAtUTC() throws IOException {
            final var table = read(fixture(NTZ), ScanOptions.builder().projection(List.of("ts")).build());
            assertEquals(DataType.TIMESTAMP, table.schema().field("ts").orElseThrow().type());
            assertEquals(6000, table.size());
            assertEquals(List.of(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-01-01T00:00:37Z"),
                    Instant.parse("2020-01-01T00:01:14Z")),
                    table.column("ts").value().orElseThrow().values().subList(0, 3));
        }

        @Test
        void testTimestampNtzWithoutTheFeatureIsUnsupported() throws IOException {
            for (final var protocol : List.of(protocol(1, 2, null, null), protocol(3, 7, List.of("deletionVectors"),
                    List.of("deletionVectors")))) {
                final var storage = fixture(protocol);
                final var message = "Cannot read Delta table " + ROOT + ": column \"ts\" is timestamp_ntz, which "
                        + "needs the timestampNtz reader feature";
                failsWith(READER.read(storage, ROOT, ScanOptions.defaults()), Kind.UNSUPPORTED, message);
                failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, message);
            }
        }

        @Test
        void testANestedTimestampNtzNeedsTheFeature() {
            final var storage = new MemoryStorage();
            final var schema = schema(Field.nested("info", DataType.STRUCT, List.of(Field.of("at",
                    DataType.TIMESTAMP))), Field.nested("tags", DataType.LIST, List.of(
                            Field.of("element",
                                    DataType.TIMESTAMP))));
            commit(storage, 0, protocol(1, 2, null, null), metadata(schema).replace("\\\"timestamp\\\"",
                    "\\\"timestamp_ntz\\\""));
            failsWith(READER.schema(storage, ROOT), Kind.UNSUPPORTED, "column \"info.at\" is timestamp_ntz");
            assertEquals(List.of("info.at", "tags"), List.copyOf(Schemas.ntz(Schemas.toJSON(schema)
                    .replace("\"timestamp\"", "\"timestamp_ntz\""))));
        }

        @Test
        void testATimestampNtzPartitionValueIsTheWallClockTimeAtUTC() {
            final var zone = TimeZone.getDefault();
            // A zone away from UTC: neither a plain timestamp partition value nor a timestamp_ntz one is read in it.
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            try {
                final var storage = new MemoryStorage();
                final var data = schema(Field.of("id", DataType.INT64));
                parquet(storage, "a.parquet", table(data, List.of(row("id", 1L))));
                final var schema = schema(Field.of("id", DataType.INT64), Field.of("at", DataType.TIMESTAMP),
                        Field.of("zoned", DataType.TIMESTAMP));
                final var text = metadata(schema, List.of("at", "zoned"), Map.of()).replaceFirst(
                        "\\\\\"timestamp\\\\\"", "\\\\\"timestamp_ntz\\\\\"");
                commit(storage, 0, NTZ, text, add("a.parquet", Map.of("at", "2021-03-04 05:06:07", "zoned",
                        "2021-03-04 05:06:07"), null));
                final var row = read(storage, ScanOptions.defaults()).row(0);
                assertEquals(Instant.parse("2021-03-04T05:06:07Z"), row.get("at"));
                assertEquals(Instant.parse("2021-03-04T05:06:07Z"), row.get("zoned"));
            } finally {
                TimeZone.setDefault(zone);
            }
        }
    }
}
