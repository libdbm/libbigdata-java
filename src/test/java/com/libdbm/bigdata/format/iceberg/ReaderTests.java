package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Files;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.file;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergReader}'s {@code read}, {@code schema} and {@code metadata}, {@link Planner#plan} and {@link Files}:
 * the pyiceberg fixture, a missing path, and, over the fixtures and hand-built tables: the Spark fixture's plan, a
 * name-mapped file, widened columns, matching by id, the entries cap, a non-Parquet entry, DELETED entries, the caps,
 * and the failures. Then selecting a nested column by name, and the field id of each top-level field of a data file's
 * schema, a nested one included.
 */
class ReaderTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
            + "{\"id\":2,\"name\":\"name\",\"required\":false,\"type\":\"string\"}";

    private MemoryStorage storage;
    private Location root;
    private Handmade made;

    private static Location fixture(final String name) throws URISyntaxException {
        final var base = Path.of(Objects.requireNonNull(ReaderTests.class.getResource("README.md")).toURI())
                .getParent();
        return Location.file(base.resolve(name).toString());
    }

    /**
     * Each row's {@code id} to its {@code name}.
     */
    private static Map<Object, Object> names(final Table table) {
        final var out = new LinkedHashMap<Object, Object>();
        for (final var row : table.rows()) {
            out.put(row.get("id"), row.get("name"));
        }
        return out;
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = ok(Location.parse("mem://test/t"));
        made = new Handmade(storage, root);
    }

    private Table read(final IcebergOptions options) {
        return ok(new IcebergReader(options).read(storage, root, ScanOptions.defaults()));
    }

    /**
     * A table of ids 1 and 2 named a and b, its file carrying ids 1 and 2.
     */
    private void two() {
        final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                field("name", DataType.STRING, 2)), List.of(List.of(1L, 2L), List.of("a", "b"))));
        made.commit(FIELDS, "{}", List.of(file(data, 2)));
    }

    @Test
    void testAMissingPathIsKindMissingForEveryReader(@TempDir final Path directory) {
        final var none = Location.file(directory.resolve("none").toString());
        final var error = failsWith(new IcebergReader(DEFAULTS).read(new LocalStorage(), none,
                ScanOptions.defaults()), Kind.MISSING);
        assertEquals("Not an Iceberg table (no current metadata): " + none, error.message());
    }

    // The reader's boundaries report failures as Err

    @Nested
    class Fixtures {

        // The fixtures

        @Test
        void testReadsAPyicebergAuthoredTableCheckedInFixture() throws URISyntaxException {
            final var table = ok(new IcebergReader(DEFAULTS).read(new LocalStorage(), fixture("pyiceberg_written"),
                    ScanOptions.defaults()));
            assertEquals(Map.of(1L, "a", 2L, "b", 3L, "c", 4L, "d", 5L, "e"), names(table));
            assertEquals("iceberg", table.name());
        }

        @Test
        void testTheSparkFixturePlansItsDataAndPositionDeletes() throws URISyntaxException {
            final var local = new LocalStorage();
            final var root = fixture("spark_deletes");
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(local, root));
            final var plan = Planner.plan(local, root, metadata, DEFAULTS, null);
            assertEquals(6, plan.data().size());
            assertEquals(2, plan.positions().size());
            assertEquals(List.of(), plan.equalities());
            assertEquals(List.of("id", "name", "p"), plan.schema().names());
            // The plan holds the deletes unapplied; the rows of the data files are ids 0 to 11.
            assertEquals(12, plan.data().stream().mapToLong(file -> file.entry().file().records()).sum());
        }

        @Test
        void testTheFixturesSchemasCarryTheirFieldIds() throws URISyntaxException {
            final var schema = ok(new IcebergReader(DEFAULTS).schema(new LocalStorage(),
                    fixture("pyiceberg_written")));
            assertEquals(List.of("id", "name"), schema.names());
            assertEquals(1, schema.fields().getFirst().id());
            assertEquals(2, schema.get(1).id());
        }
    }

    @Nested
    class Reads {

        @Test
        void testAHandBuiltTableReads() {
            two();
            final var table = read(DEFAULTS);
            assertEquals(Map.of(1L, "a", 2L, "b"), names(table));
            assertEquals(List.of(DataType.INT64, DataType.STRING), table.schema().fields().stream().map(Field::type)
                    .toList());
        }

        @Test
        void testATableWithNoSnapshotIsAnEmptyTableOfItsSchema() {
            made.commit(FIELDS, "", "{}", null);
            final var table = read(DEFAULTS);
            assertEquals("iceberg", table.name());
            assertEquals(0, table.size());
            assertEquals(List.of("id", "name"), table.schema().names());
        }

        @Test
        void testColumnsMatchByFieldIdAcrossARename() {
            final var data = made.data("a.parquet", table(List.of(field("old", DataType.STRING, 2),
                    field("id", DataType.INT64, 1)), List.of(List.of("a"), List.of(7L))));
            made.commit(FIELDS, "{}", List.of(file(data, 1)));
            assertEquals(Map.of(7L, "a"), names(read(DEFAULTS)));
        }

        @Test
        void testAColumnWhoseIdTheFileLacksIsNull() {
            // The file's "name" column carries id 9: a dropped column, not the table's "name" (id 2).
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("name", DataType.STRING, 9)), List.of(List.of(1L), List.of("x"))));
            made.commit(FIELDS, "{}", List.of(file(data, 1)));
            final var rows = read(DEFAULTS).rows();
            assertEquals(1, rows.size());
            assertNull(rows.getFirst().get("name"));
        }

        @Test
        void testAFileWithoutIdsMatchesByName() {
            final var data = made.data("a.parquet", table(List.of(field("name", DataType.STRING, null),
                    field("id", DataType.INT64, null)), List.of(List.of("q"), List.of(3L))));
            made.commit(FIELDS, "{}", List.of(file(data, 1)));
            assertEquals(Map.of(3L, "q"), names(read(DEFAULTS)));
        }

        @Test
        void testAFileWithoutIdsReadsThroughTheNameMapping() {
            final var data = made.data("a.parquet", table(List.of(field("label", DataType.STRING, null),
                    field("id", DataType.INT64, null)), List.of(List.of("m"), List.of(4L))));
            made.commit(FIELDS, "{\"schema.name-mapping.default\":\"[{\\\"field-id\\\":1,\\\"names\\\":[\\\"id\\\"]},"
                    + "{\\\"field-id\\\":2,\\\"names\\\":[\\\"name\\\",\\\"label\\\"]}]\"}", List.of(file(data, 1)));
            assertEquals(Map.of(4L, "m"), names(read(DEFAULTS)));
        }

        @Test
        void testAColumnTheNameMappingDoesNotNameIsAbsent() {
            final var data = made.data("a.parquet", table(List.of(field("name", DataType.STRING, null),
                    field("id", DataType.INT64, null)), List.of(List.of("m"), List.of(4L))));
            made.commit(FIELDS, "{\"schema.name-mapping.default\":"
                    + "\"[{\\\"field-id\\\":1,\\\"names\\\":[\\\"id\\\"]}]\"}", List.of(file(data, 1)));
            final var row = read(DEFAULTS).rows().getFirst();
            assertEquals(4L, row.get("id"));
            assertNull(row.get("name"));
        }

        @Test
        void testANameMappingThatIsNotAListIsCorrupt() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, null)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{\"schema.name-mapping.default\":\"{}\"}", List.of(file(data, 1)));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("Iceberg schema.name-mapping.default is not a JSON list", error.message());
        }

        @Test
        void testAnIntColumnIsWidenedToALongField() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT32, 1),
                    field("name", DataType.STRING, 2)), List.of(List.of(5L), List.of("w"))));
            made.commit(FIELDS, "{}", List.of(file(data, 1)));
            final var table = read(DEFAULTS);
            assertEquals(DataType.INT64, table.column(0).type());
            assertEquals(Map.of(5L, "w"), names(table));
        }

        @Test
        void testAFloatColumnIsWidenedToADoubleField() {
            final var data = made.data("a.parquet", table(List.of(field("x", DataType.FLOAT32, 1)),
                    List.of(List.of(1.5))));
            made.commit("{\"id\":1,\"name\":\"x\",\"required\":false,\"type\":\"double\"}", "{}",
                    List.of(file(data, 1)));
            final var table = read(DEFAULTS);
            assertEquals(DataType.FLOAT64, table.column(0).type());
            assertEquals(1.5, table.rows().getFirst().get("x"));
        }

        /**
         * A promoted decimal column reads in its new type.
         */
        @Test
        void testADecimalColumnIsWidenedToADecimalOfMorePrecision() {
            final var field = Field.decimal("d", 5, 2).withId(1);
            final var values = List.of(BigInteger.valueOf(12345), BigInteger.valueOf(-99999));
            final var data = made.data("a.parquet", ok(Table.of("t", List.of(ok(Column.of(field, values))),
                    new Schema(List.of(field)))));
            made.commit("{\"id\":1,\"name\":\"d\",\"required\":false,\"type\":\"decimal(10,2)\"}", "{}",
                    List.of(file(data, 2)));
            final var table = read(DEFAULTS);
            assertEquals(10, table.schema().fields().getFirst().precision());
            assertEquals(2, table.schema().fields().getFirst().scale());
            assertEquals(values, table.column(0).values());
        }

        @Test
        void testAColumnOfATypeItsFieldCannotTakeIsCorrupt() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.STRING, 1)),
                    List.of(List.of("x"))));
            made.commit(FIELDS, "{}", List.of(file(data, 1)));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("An Iceberg data file " + data + " does not match its schema: Column id has type string but "
                    + "schema field declares int64", error.message());
        }

        @Test
        void testFilesAreReadInManifestOrderAndUnified() {
            final var first = made.data("a.parquet", table(List.of(field("id", DataType.INT32, 1)),
                    List.of(List.of(1L))));
            final var second = made.data("b.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("name", DataType.STRING, 2)), List.of(List.of(2L), List.of("b"))));
            made.commit(FIELDS, "{}", List.of(file(first, 1), file(second, 1)));
            final var table = read(DEFAULTS);
            assertEquals(Arrays.asList(1L, 2L), table.rows().stream().map(row -> row.get("id")).toList());
            assertEquals(Arrays.asList(null, "b"), table.rows().stream().map(row -> row.get("name")).toList());
        }

        @Test
        void testTheRowCapIsCheckedAfterEachBatch() {
            two();
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root,
                    new ScanOptions(1L, null, null, null, null)), Kind.LIMIT);
            assertTrue(error.message().startsWith("Iceberg result exceeds maxRows=1"), error.message());
            assertEquals(2, ok(new IcebergReader(DEFAULTS).read(storage, root,
                    new ScanOptions(null, null, null, null, null))).size());
        }

        @Test
        void testTheByteCapIsCheckedAfterEachBatch() {
            two();
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root,
                    new ScanOptions(null, 1L, null, null, null)), Kind.LIMIT);
            assertTrue(error.message().startsWith("Iceberg result exceeds maxBytes=1"), error.message());
        }
    }

    @Nested
    class Plans {

        @Test
        void testDeletedEntriesAreSkipped() {
            final var kept = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            final var gone = made.data("b.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(2L))));
            final var manifest = made.manifest("m0.avro", List.of(), List.of(Handmade.added(file(kept, 1)),
                    new Entry(Plan.DELETED, 1L, 1L, 1L, file(gone, 1))));
            made.commit(FIELDS, "", "{}", made.list("snap-1.avro",
                    List.of(Handmade.listed(manifest, Plan.DATA, 0, List.of()))));
            assertEquals(List.of(1L), read(DEFAULTS).rows().stream().map(row -> row.get("id")).toList());
        }

        @Test
        void testThePlanCapCountsEveryRecordNamingMaxPlanEntries() {
            two();
            // One manifest-list record and one entry: two records.
            ok(new IcebergReader(DEFAULTS.toBuilder().entries(2L).build()).read(storage, root,
                    ScanOptions.defaults()));
            final var error = failsWith(new IcebergReader(DEFAULTS.toBuilder().entries(1L).build()).read(storage,
                    root, ScanOptions.defaults()), Kind.LIMIT);
            assertEquals("Iceberg scan plan exceeds entries=1 manifest/data/delete records across the "
                    + "snapshot; the table needs compaction (or pass IcebergOptions.builder().entries(null) to "
                    + "allow it) in " + root,
                    error.message());
            ok(new IcebergReader(DEFAULTS.toBuilder().entries(null).build()).read(storage, root,
                    ScanOptions.defaults()));
        }

        @Test
        void testANonParquetDataFileIsUnsupportedNamingItsFormat() {
            final var data = made.data("a.orc", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{}", List.of(file(Plan.DATA, data, 1, Map.of(), "orc", null)));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.UNSUPPORTED);
            assertEquals("Iceberg data file " + data + " is ORC; only Parquet is supported", error.message());
        }

        @Test
        void testANonParquetDeleteFileIsUnsupportedNamingItsKind() {
            final var data = made.data("d.avro", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{}", List.of(file(Plan.EQUALITY, data, 1, Map.of(), "AVRO", List.of(1))));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.UNSUPPORTED);
            assertEquals("Iceberg equality-delete file " + data + " is AVRO; only Parquet is supported",
                    error.message());
        }

        @Test
        void testAnEqualityDeleteNamingNoFieldIdsIsCorrupt() {
            final var data = made.data("d.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{}", List.of(file(Plan.EQUALITY, data, 1, Map.of(), "PARQUET", List.of())));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("Iceberg equality-delete file " + data + " declares no equality_ids; it must name at least "
                    + "one field (corrupt delete file)", error.message());
        }

        @Test
        void testAnEqualityDeleteNamingAnUnknownFieldIdIsCorrupt() {
            final var data = made.data("d.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{}", List.of(file(Plan.EQUALITY, data, 1, Map.of(), "PARQUET", List.of(7))));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("Iceberg equality-delete file " + data + " references field id 7, which is not in the table "
                    + "schema (corrupt delete file)", error.message());
        }

        @Test
        void testThePlanHoldsEachKindOfFileWithItsPartitionKey() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            final var position = made.data("p.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            final var equality = made.data("e.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            made.commit(FIELDS, "{}", List.of(file(data, 1), file(Plan.POSITION, position, 1, Map.of(), "PARQUET",
                    null), file(Plan.EQUALITY, equality, 1, Map.of(), "parquet", List.of(1, 2))));
            final var plan = Planner.plan(storage, root, ok(new IcebergReader(DEFAULTS).metadata(storage, root)),
                    DEFAULTS, null);
            assertEquals(List.of(data), plan.data().stream().map(Planner.File::path).toList());
            assertEquals(List.of(position), plan.positions().stream().map(Planner.File::path).toList());
            assertEquals(1, plan.equalities().size());
            final var delete = plan.equalities().getFirst();
            assertEquals(List.of(1, 2), delete.ids());
            assertEquals(List.of("id", "name"), delete.columns());
            assertEquals(1, delete.sequence());
            assertEquals(Planner.part(0, Map.of()), delete.part());
            assertEquals(made.at("metadata/m0.avro"), plan.data().getFirst().manifest());
        }

        @Test
        void testAPartitionKeyIsOrderIndependentAndScopedBySpec() {
            final var first = new LinkedHashMap<String, Object>();
            first.put("a", 1L);
            first.put("b", "x");
            final var second = new LinkedHashMap<String, Object>();
            second.put("b", "x");
            second.put("a", 1L);
            assertEquals(Planner.part(1, first), Planner.part(1, second));
            assertFalse(Planner.part(1, first).equals(Planner.part(2, first)));
            assertEquals(Planner.part(1, Map.of()), Planner.part(2, Map.of()));
        }

        @Test
        void testEachOpenedManifestIsCounted() {
            two();
            final var before = Counters.current().manifests.get();
            read(DEFAULTS);
            assertEquals(1, Counters.current().manifests.get() - before);
        }

        @Test
        void testAVersionOneSnapshotsInlineManifestsRead() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1),
                    field("name", DataType.STRING, 2)), List.of(List.of(1L), List.of("v"))));
            final var manifest = made.manifest("m0.avro", List.of(), List.of(Handmade.added(file(data, 1))));
            made.metadata("{\"format-version\":1,\"location\":\"" + root + "\",\"last-updated-ms\":1,"
                    + "\"last-column-id\":2,\"schema\":{\"type\":\"struct\",\"fields\":[" + FIELDS + "]},"
                    + "\"partition-spec\":[],\"current-snapshot-id\":1,\"snapshots\":[{\"snapshot-id\":1,"
                    + "\"timestamp-ms\":1,\"manifests\":[\"" + manifest + "\"]}]}");
            assertEquals(Map.of(1L, "v"), names(read(DEFAULTS)));
        }

        @Test
        void testAManifestOutsideTheRootIsDenied() {
            final var data = made.data("a.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            final var outside = ok(Location.parse("mem://test/u/m0.avro"));
            Manifests.write(storage, outside, AvroOptions.defaults(), List.of(), false,
                    List.of(Handmade.added(file(data, 1))));
            made.commit(FIELDS, "", "{}", made.list("snap-1.avro", List.of(Handmade.listed(outside, Plan.DATA, 0,
                    List.of()))));
            failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()), Kind.DENIED);
        }
    }

    @Nested
    class Entries {

        @Test
        void testTheSchemaComesFromTheMetadataAlone() {
            made.commit(FIELDS, "", "{}", made.at("metadata/missing.avro"));
            final var schema = ok(new IcebergReader(DEFAULTS).schema(storage, root));
            assertEquals(List.of("id", "name"), schema.names());
            assertEquals(List.of(DataType.INT64, DataType.STRING), schema.fields().stream().map(Field::type).toList());
        }

        @Test
        void testTheMetadataIsTheCurrentFile() {
            two();
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            assertEquals(1, metadata.version());
            assertEquals(made.at("metadata/v1.metadata.json").toString(), metadata.file());
        }

        @Test
        void testEachEntryPointChecksTheOptionsFirst() {
            final var reader = new IcebergReader(DEFAULTS.toBuilder().entries(0L).build());
            failsWith(reader.read(storage, root, ScanOptions.defaults()), Kind.INVALID);
            failsWith(reader.schema(storage, root), Kind.INVALID);
            failsWith(reader.metadata(storage, root), Kind.INVALID);
        }

        @Test
        void testEachEntryPointIsMissingOnATableWithNoMetadata() {
            final var reader = new IcebergReader(DEFAULTS);
            failsWith(reader.read(storage, root, ScanOptions.defaults()), Kind.MISSING);
            failsWith(reader.schema(storage, root), Kind.MISSING);
            failsWith(reader.metadata(storage, root), Kind.MISSING);
        }

        @Test
        void testAnUnknownFormatVersionIsUnsupportedAtEachEntryPoint() {
            made.metadata("{\"format-version\":4,\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[]}]}");
            final var reader = new IcebergReader(DEFAULTS);
            final var error = failsWith(reader.read(storage, root, ScanOptions.defaults()), Kind.UNSUPPORTED);
            assertEquals("Iceberg format-version 4 is not supported (1, 2 and 3 are) in " + root, error.message());
            failsWith(reader.schema(storage, root), Kind.UNSUPPORTED);
            failsWith(reader.metadata(storage, root), Kind.UNSUPPORTED);
        }

        @Test
        void testAnUnknownSnapshotIsMissing() {
            two();
            failsWith(new IcebergReader(DEFAULTS.toBuilder().snapshot(99L).build()).read(storage, root,
                    ScanOptions.defaults()), Kind.MISSING);
        }
    }

    @Nested
    class Columns {

        @Test
        void testAFieldIsFoundByIdInAFileCarryingIds() {
            final var batch = table(List.of(field("old", DataType.STRING, 2)), List.of(List.of("a")));
            assertEquals("old", Files.field(batch, 2, "name").orElseThrow().name());
            assertTrue(Files.field(batch, 3, "old").isEmpty());
        }

        @Test
        void testAFieldIsFoundByNameInAFileWithoutIds() {
            final var batch = table(List.of(field("name", DataType.STRING, null)), List.of(List.of("a")));
            assertEquals("name", Files.field(batch, 2, "name").orElseThrow().name());
        }

        @Test
        void testTheColumnsReadAreThoseWantedOrTheFirst() {
            final var fields = List.of(field("a", DataType.INT64, 1), field("b", DataType.INT64, 2));
            assertEquals(List.of("b"), Files.columns(fields, Map.of(), Set.of(2), Set.of()));
            assertEquals(List.of("a"), Files.columns(fields, Map.of(), Set.of(5), Set.of()));
            final var bare = List.of(field("a", DataType.INT64, null), field("b", DataType.INT64, null));
            assertEquals(List.of("b"), Files.columns(bare, Map.of(), Set.of(), Set.of("b")));
            assertEquals(List.of("a"), Files.columns(bare, Map.of("a", 7), Set.of(7), Set.of("b")));
        }

        @Test
        void testTheLiveRowsCarryTheirFilePositions() {
            two();
            final var plan = Planner.plan(storage, root, ok(new IcebergReader(DEFAULTS).metadata(storage, root)),
                    DEFAULTS, null);
            try (var live = Files.live(storage, plan, Deletes.NONE, plan.data().getFirst(), null, null,
                    DEFAULTS.parquet(), 1)) {
                final var batches = live.toList();
                assertEquals(2, batches.size());
                assertArrayEquals(new long[]{0}, batches.getFirst().positions());
                assertArrayEquals(new long[]{1}, batches.get(1).positions());
            }
        }

        @Test
        void testAReadFailureIsMalformedWithTheParquetKind() {
            made.commit(FIELDS, "{}", List.of(file(made.at("data/none.parquet"), 1)));
            final var plan = Planner.plan(storage, root, ok(new IcebergReader(DEFAULTS).metadata(storage, root)),
                    DEFAULTS, null);
            assertThrows(Malformed.class, () -> {
                try (var live = Files.live(storage, plan, Deletes.NONE, plan.data().getFirst(), null, null,
                        DEFAULTS.parquet(), 10)) {
                    live.toList();
                }
            });
            failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()), Kind.MISSING);
        }
    }

    /**
     * Selecting a nested column by name.
     */
    @Nested
    class SelectingANestedColumnByName {

        private static Read read(final Location root, final List<String> columns) {
            final var counter = Counters.current().columns;
            final var before = counter.get();
            try (var batches = new IcebergReader(DEFAULTS).batches(new LocalStorage(), root, 10_000,
                    new ScanOptions(null, null, columns, null, null))) {
                final var tables = batches.map(result -> ok(result)).toList();
                return new Read(tables, counter.get() - before);
            }
        }

        /**
         * A table of an {@code id}, a list {@code tags} and a struct {@code s}, of two rows.
         */
        private static void write(final Location root) {
            final var fields = List.of(Field.of("id", DataType.INT64), Field.nested("tags", DataType.LIST,
                    List.of(Field.of("item", DataType.INT64))),
                    Field.nested("s", DataType.STRUCT, List.of(
                            Field.of("a", DataType.INT64), Field.of("b", DataType.STRING))));
            final var struct = new LinkedHashMap<String, Object>();
            struct.put("a", 1L);
            struct.put("b", "x");
            ok(new IcebergWriter(DEFAULTS).write(new LocalStorage(), root, table(fields, List.of(List.of(1L, 2L),
                    Arrays.asList(List.of(10L, 20L), null), Arrays.asList(struct, null)))));
        }

        @Test
        void testADataFilesSchemaCarriesEachTopLevelFieldsId(@TempDir final Path directory) throws IOException {
            final var root = Location.file(directory.resolve("t").toString());
            write(root);
            final var ids = ok(new IcebergReader(DEFAULTS).schema(new LocalStorage(), root)).fields().stream()
                    .map(Field::id).toList();
            assertEquals(3, ids.stream().filter(Objects::nonNull).count());
            // java.nio.file.Files, beside Iceberg's Files.
            try (var data = java.nio.file.Files.list(directory.resolve("t/data"))) {
                final var file = data.filter(path -> path.toString().endsWith(".parquet")).findFirst().orElseThrow();
                final var schema = ok(new ParquetReader(ParquetOptions.defaults()).schema(new LocalStorage(),
                        Location.file(file.toString()), ScanOptions.defaults()));
                assertEquals(ids, schema.fields().stream().map(Field::id).toList());
            }
        }

        @Test
        void testAnIcebergTablePrunesTheLeavesOfUnrequestedFields(@TempDir final Path directory) {
            final var root = Location.file(directory.resolve("t").toString());
            write(root);
            final var tags = read(root, List.of("tags"));
            assertEquals(1, tags.columns());
            assertEquals(Arrays.asList(List.of(10L, 20L), null), tags.batches().getFirst().column("tags")
                    .value().orElseThrow().values());
            assertEquals(1, tags.batches().size());
            final var s = read(root, List.of("id", "s"));
            assertEquals(3, s.columns());
            assertEquals(1, s.batches().size());
            assertEquals(List.of("{id=1, s={a=1, b=x}}", "{id=2, s=null}"), s.batches().getFirst().rows().stream()
                    .map(String::valueOf).toList());
        }

        /**
         * The batches of the table at {@code root} projected to {@code columns}, and the leaf chunks they read.
         */
        private record Read(List<Table> batches, long columns) {
        }
    }
}
