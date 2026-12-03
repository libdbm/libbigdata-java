package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Manifests} and {@link Plan}: these read the ten fixture manifests and manifest lists, read back a written
 * manifest and manifest list, check sequence-number inheritance, the version 1 forms, the carried-forward manifest
 * list, and each malformed record.
 */
class ManifestTests {

    private static final AvroOptions AVRO = AvroOptions.defaults();

    private MemoryStorage storage;
    private Location root;

    private static ErrorDetails fails(final Runnable body, final Kind kind) {
        final var error = assertThrows(Malformed.class, body::run).details();
        assertEquals(kind, error.kind(), error.message());
        return error;
    }

    private static DataFile file(final String path, final Map<String, Object> partition) {
        return new DataFile(Plan.DATA, path, "PARQUET", partition, 3, 900, Map.of(1, 40L), Map.of(1, 3L),
                Map.of(1, 0L), null, Map.of(1, new byte[]{1, 0, 0, 0}), Map.of(1, new byte[]{3, 0, 0, 0}), null,
                List.of(4L), null, null, null, null, null, null);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> json(final String text) {
        return (Map<String, Object>) JSON.parse(text, true).value();
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = Location.parse("mem://test/t").value();
    }

    private Location at(final String name) {
        return root.child("metadata/" + name).value();
    }

    private List<Manifest> list(final Location location) {
        try (var records = Manifests.list(storage, location, AVRO)) {
            return records.toList();
        }
    }

    private List<Entry> entries(final Storage source, final Location location, final long inherited) {
        try (var records = Manifests.entries(source, location, AVRO, inherited)) {
            return records.toList();
        }
    }

    @Nested
    class Fixtures {

        private final LocalStorage local = new LocalStorage();

        private Location fixture(final String path) throws URISyntaxException {
            final var base = Path.of(Objects.requireNonNull(ManifestTests.class.getResource("README.md")).toURI())
                    .getParent().getParent().resolve("avro/iceberg");
            return Location.file(base.resolve(path).toString());
        }

        private List<Manifest> list(final String path) throws URISyntaxException {
            try (var records = Manifests.list(local, fixture(path), AVRO)) {
                return records.toList();
            }
        }

        @Test
        void testThePyicebergManifestListsRead() throws URISyntaxException {
            final var both = list("pyiceberg_written/metadata/"
                    + "snap-1347770202070969767-0-01cf2fb4-c66f-49db-9766-ec10e23a6210.avro");
            assertEquals(2, both.size());
            final var first = both.getFirst();
            assertEquals("file:///tmp/ice/wh/ns/t/metadata/01cf2fb4-c66f-49db-9766-ec10e23a6210-m0.avro",
                    first.path());
            assertEquals(4261, first.length());
            assertEquals(0, first.spec());
            assertEquals(Plan.DATA, first.content());
            assertEquals(2, first.sequence());
            assertEquals(2, first.minimum());
            assertEquals(1347770202070969767L, first.snapshot());
            assertEquals(1, first.added());
            assertEquals(0, first.existing());
            assertEquals(0, first.deleted());
            assertEquals(2L, first.rows());
            assertEquals(0L, first.kept());
            assertEquals(0L, first.removed());
            assertEquals(List.of(), first.partitions());
            assertNull(first.key());
            assertNull(first.first());
            assertEquals(1, both.get(1).sequence());
            assertEquals(1, list("pyiceberg_written/metadata/"
                    + "snap-3583392388707010077-0-f5e707cd-de86-4ece-ad7a-aad1f7334a34.avro").size());
        }

        @Test
        void testThePyicebergManifestsRead() throws URISyntaxException {
            final var entries = entries(local, fixture("pyiceberg_written/metadata/"
                    + "01cf2fb4-c66f-49db-9766-ec10e23a6210-m0.avro"), 2);
            assertEquals(1, entries.size());
            final var entry = entries.getFirst();
            assertEquals(Plan.ADDED, entry.status());
            assertEquals(1347770202070969767L, entry.snapshot());
            assertEquals(2L, entry.sequence());
            assertEquals(2L, entry.files());
            final var file = entry.file();
            assertEquals(Plan.DATA, file.content());
            assertEquals("file:///tmp/ice/wh/ns/t/data/00000-0-01cf2fb4-c66f-49db-9766-ec10e23a6210.parquet",
                    file.path());
            assertEquals("PARQUET", file.format());
            assertEquals(Map.of(), file.partition());
            assertEquals(2, file.records());
            assertEquals(920, file.size());
            assertEquals(Map.of(1, 120L, 2, 80L), file.sizes());
            assertEquals(Map.of(1, 2L, 2, 2L), file.values());
            assertEquals(Map.of(1, 0L, 2, 0L), file.nulls());
            assertEquals(Map.of(), file.nans());
            assertArrayEquals(new byte[]{4, 0, 0, 0, 0, 0, 0, 0}, file.lower().get(1));
            assertArrayEquals(new byte[]{'d'}, file.lower().get(2));
            assertArrayEquals(new byte[]{5, 0, 0, 0, 0, 0, 0, 0}, file.upper().get(1));
            assertArrayEquals(new byte[]{'e'}, file.upper().get(2));
            assertEquals(List.of(4L), file.splits());
            assertNull(file.equality());
            assertNull(file.order());
            assertNull(file.referenced());
            assertEquals(3, entries(local, fixture("pyiceberg_written/metadata/"
                    + "f5e707cd-de86-4ece-ad7a-aad1f7334a34-m0.avro"), 1).getFirst().file().records());
        }

        @Test
        void testTheSparkManifestListsRead() throws URISyntaxException {
            final var three = list("spark_deletes/metadata/"
                    + "snap-1229529252821593211-1-bc6bb817-bbd0-47e1-aa49-236dfec35155.avro");
            assertEquals(List.of(Plan.DATA, Plan.DATA, Plan.POSITION), three.stream().map(Manifest::content)
                    .toList());
            assertEquals(List.of(2L, 1L, 3L), three.stream().map(Manifest::sequence).toList());
            final var summary = three.getLast().partitions().getFirst();
            assertFalse(summary.nulls());
            assertEquals(false, summary.nans());
            assertArrayEquals(new byte[]{1, 0, 0, 0, 0, 0, 0, 0}, summary.lower());
            assertArrayEquals(new byte[]{1, 0, 0, 0, 0, 0, 0, 0}, summary.upper());
            assertEquals(2, list("spark_deletes/metadata/"
                    + "snap-466974322543466644-1-49f2288f-47ee-42c1-905d-11a02c3cff4c.avro").size());
            assertEquals(1, list("spark_deletes/metadata/"
                    + "snap-6783476913561710261-1-7878c789-7a99-4ee6-8c32-c4aae06a6572.avro").size());
        }

        @Test
        void testTheSparkManifestsRead() throws URISyntaxException {
            for (final var name : List.of("49f2288f-47ee-42c1-905d-11a02c3cff4c-m0.avro",
                    "7878c789-7a99-4ee6-8c32-c4aae06a6572-m0.avro")) {
                final var entries = entries(local, fixture("spark_deletes/metadata/" + name), 1);
                assertEquals(3, entries.size());
                for (var index = 0; index < 3; index++) {
                    final var file = entries.get(index).file();
                    assertEquals(Map.of("p", (long) index), file.partition());
                    assertEquals(Long.class, file.partition().get("p").getClass());
                    assertEquals(0, file.order());
                    assertEquals(Map.of(1, 2L, 2, 2L, 3, 2L), file.values());
                }
            }
            final var deletes = entries(local, fixture("spark_deletes/metadata/"
                    + "bc6bb817-bbd0-47e1-aa49-236dfec35155-m0.avro"), 3);
            assertEquals(2, deletes.size());
            final var delete = deletes.getFirst();
            assertEquals(3L, delete.sequence());
            assertEquals(Plan.POSITION, delete.file().content());
            assertEquals(Map.of("p", 1L), delete.file().partition());
            assertNull(delete.file().values());
            assertNull(delete.file().nulls());
            assertNull(delete.file().nans());
            assertNull(delete.file().referenced());
            assertTrue(new String(delete.file().lower().get(2147483546)).endsWith(
                    "/data/p=1/00000-1-14e5bdb8-f10b-4752-9004-368f171488ab-0-00002.parquet"));
        }
    }

    @Nested
    class Schemas {

        @SuppressWarnings("unchecked")
        private static Map<String, Object> dataFile(final String schema) {
            return (Map<String, Object>) field(json(schema), "data_file").get("type");
        }

        private static Map<String, Object> field(final Map<String, Object> record, final String name) {
            return Metadata.objects(record, "fields", "t").stream().filter(field -> name.equals(field.get("name")))
                    .findFirst().orElseThrow();
        }

        @Test
        void testTheListSchemaCarriesItsFieldIds() {
            final var fields = Metadata.objects(json(Manifests.LIST), "fields", "t");
            assertEquals(List.of(500L, 501L, 502L, 517L, 515L, 516L, 503L, 504L, 505L, 506L, 512L, 513L, 514L,
                    507L, 519L), fields.stream().map(field -> field.get("field-id")).toList());
        }

        @Test
        void testAnUnpartitionedDataManifestUsesTheEntrySchema() {
            assertSame(Manifests.ENTRY, Manifests.schema(List.of(), false));
        }

        @Test
        void testAPartitionedManifestTypesItsPartitionRecord() {
            final var spec = List.of(new Specs.Partition("p", 1, 1000, Transform.parse("identity").orElseThrow(),
                    DataType.INT64, null, null));
            final var file = dataFile(Manifests.schema(spec, false));
            final var partition = field(file, "partition");
            @SuppressWarnings("unchecked")
            final var record = (Map<String, Object>) partition.get("type");
            assertEquals(JSON.write(Specs.fields(spec)), JSON.write(record.get("fields")));
            assertEquals(List.of(), Metadata.objects(file, "fields", "t").stream()
                    .filter(item -> "referenced_data_file".equals(item.get("name"))).toList());
        }

        @Test
        void testADeleteManifestReferencesItsDataFile() {
            final var referenced = field(dataFile(Manifests.schema(List.of(), true)), "referenced_data_file");
            assertEquals(143L, referenced.get("field-id"));
            assertEquals(List.of("null", "string"), referenced.get("type"));
        }
    }

    @Nested
    class Written {

        @Test
        void testAWrittenManifestListReadsBack() {
            final var summary = new Summary(true, null, new byte[]{1}, new byte[]{9});
            final var added = Manifests.added("mem://test/t/metadata/a-m0.avro", 4000, 77L, 5, 12, 2, 1,
                    List.of(summary));
            final var carried = new Manifest("mem://test/t/metadata/b-m0.avro", 3000, 0, Plan.POSITION, 4, 3, 66L,
                    0, 2, 1, 0L, 8L, 4L, null, new byte[]{7}, null);
            Manifests.write(storage, at("snap.avro"), AVRO, List.of(added, carried));
            final var read = list(at("snap.avro"));
            assertEquals(2, read.size());
            final var first = read.getFirst();
            assertEquals(List.of("mem://test/t/metadata/a-m0.avro", 4000L, 1, Plan.DATA, 5L, 5L, 77L, 2, 0, 0, 12L,
                    0L, 0L),
                    List.of(first.path(), first.length(), first.spec(), first.content(), first.sequence(),
                            first.minimum(), first.snapshot(), first.added(), first.existing(), first.deleted(),
                            first.rows(), first.kept(), first.removed()));
            final var back = first.partitions().getFirst();
            assertTrue(back.nulls());
            assertNull(back.nans());
            assertArrayEquals(new byte[]{1}, back.lower());
            assertArrayEquals(new byte[]{9}, back.upper());
            final var second = read.get(1);
            assertEquals(List.of(Plan.POSITION, 4L, 3L, 66L, 0, 2, 1, 0L, 8L, 4L), List.of(second.content(),
                    second.sequence(), second.minimum(), second.snapshot(), second.added(), second.existing(),
                    second.deleted(), second.rows(), second.kept(), second.removed()));
            assertNull(second.partitions());
            assertArrayEquals(new byte[]{7}, second.key());
        }

        @Test
        void testAWrittenManifestReadsBackInCoresForms() {
            final var spec = new ArrayList<Specs.Partition>();
            final var partition = new LinkedHashMap<String, Object>();
            final var identity = Transform.parse("identity").orElseThrow();
            final Object[][] values = {
                    {DataType.INT32, 7L}, {DataType.INT64, -3L}, {DataType.FLOAT32, 1.5}, {DataType.FLOAT64, 2.25},
                    {DataType.BOOLEAN, true}, {DataType.STRING, "x"},
                    {DataType.DATE, Instant.parse("2024-03-01T00:00:00Z")},
                    {DataType.TIME, Duration.ofMillis(3_600_001)},
                    {DataType.TIMESTAMP, Instant.parse("2024-03-01T10:20:30.123456Z")},
                    {DataType.DECIMAL, new Decimal(BigInteger.valueOf(12345), 2)}, {DataType.BINARY, null},
            };
            for (var index = 0; index < values.length; index++) {
                final var type = (DataType) values[index][0];
                final var name = "c" + index;
                spec.add(new Specs.Partition(name, index + 1, 1000 + index, identity, type,
                        type == DataType.DECIMAL ? 9 : null, type == DataType.DECIMAL ? 2 : null));
                partition.put(name, values[index][1]);
            }
            final var entry = new Entry(Plan.ADDED, 9L, null, null, file("mem://test/t/data/a.parquet", partition));
            Manifests.write(storage, at("m.avro"), AVRO, spec, false, List.of(entry));
            final var read = entries(storage, at("m.avro"), 4).getFirst();
            assertEquals(Plan.ADDED, read.status());
            assertEquals(9L, read.snapshot());
            assertEquals(4L, read.sequence());
            assertEquals(4L, read.files());
            final var back = read.file();
            assertEquals(new ArrayList<>(partition.keySet()), new ArrayList<>(back.partition().keySet()));
            for (final var name : partition.keySet()) {
                assertEquals(partition.get(name), back.partition().get(name), name);
            }
            assertEquals(Double.class, back.partition().get("c2").getClass());
            assertEquals("mem://test/t/data/a.parquet", back.path());
            assertEquals(3, back.records());
            assertEquals(900, back.size());
            assertEquals(Map.of(1, 40L), back.sizes());
            assertEquals(Map.of(1, 3L), back.values());
            assertEquals(Map.of(1, 0L), back.nulls());
            assertNull(back.nans());
            assertArrayEquals(new byte[]{1, 0, 0, 0}, back.lower().get(1));
            assertArrayEquals(new byte[]{3, 0, 0, 0}, back.upper().get(1));
            assertEquals(List.of(4L), back.splits());
        }

        @Test
        void testAPositionDeleteManifestKeepsItsReferencedFile() {
            final var delete = new DataFile(Plan.POSITION, "mem://test/t/data/d.parquet", "PARQUET", Map.of(), 2, 50,
                    null, null, null, null, null, null, null, null, null, null, "mem://test/t/data/a.parquet", null,
                    null, null);
            final var equality = new DataFile(Plan.EQUALITY, "mem://test/t/data/e.parquet", "PARQUET", Map.of(), 1,
                    40, null, null, null, null, null, null, null, null, List.of(1, 3), null, null, null, null, null);
            Manifests.write(storage, at("d.avro"), AVRO, List.of(), true, List.of(
                    new Entry(Plan.EXISTING, 5L, 2L, 1L, delete), new Entry(Plan.ADDED, 6L, null, null, equality)));
            final var read = entries(storage, at("d.avro"), 3);
            assertEquals("mem://test/t/data/a.parquet", read.getFirst().file().referenced());
            assertEquals(2L, read.getFirst().sequence());
            assertEquals(1L, read.getFirst().files());
            assertEquals(List.of(1, 3), read.get(1).file().equality());
            assertNull(read.get(1).file().referenced());
        }
    }

    @Nested
    class Sequences {

        private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"manifest_entry\",\"fields\":["
                + "{\"name\":\"status\",\"type\":\"int\"},"
                + "{\"name\":\"sequence_number\",\"type\":[\"null\",\"long\"]},"
                + "{\"name\":\"file_sequence_number\",\"type\":[\"null\",\"long\"]},"
                + "{\"name\":\"data_file\",\"type\":{\"type\":\"record\",\"name\":\"r2\",\"fields\":["
                + "{\"name\":\"file_path\",\"type\":\"string\"},{\"name\":\"file_format\",\"type\":\"string\"},"
                + "{\"name\":\"partition\",\"type\":{\"type\":\"record\",\"name\":\"r102\",\"fields\":[]}},"
                + "{\"name\":\"record_count\",\"type\":\"long\"},"
                + "{\"name\":\"file_size_in_bytes\",\"type\":\"long\"}]}}]}";

        private Entry read(final Long sequence, final Long files) {
            final var record = new LinkedHashMap<String, Object>();
            record.put("status", 1);
            record.put("sequence_number", sequence);
            record.put("file_sequence_number", files);
            record.put("data_file", Map.of("file_path", "a.parquet", "file_format", "PARQUET", "partition", Map.of(),
                    "record_count", 1L, "file_size_in_bytes", 10L));
            ok(new AvroWriter(AVRO).write(storage, at("s.avro"), SCHEMA, List.of(record)));
            return entries(storage, at("s.avro"), 8).getFirst();
        }

        @Test
        void testANullSequenceNumberInheritsTheManifests() {
            final var entry = read(null, null);
            assertEquals(8L, entry.sequence());
            assertEquals(8L, entry.files());
        }

        @Test
        void testAFileSequenceNumberAloneIsTheDataSequenceNumber() {
            final var entry = read(null, 3L);
            assertEquals(3L, entry.sequence());
            assertEquals(3L, entry.files());
        }

        @Test
        void testExplicitSequenceNumbersAreKept() {
            final var entry = read(2L, 1L);
            assertEquals(2L, entry.sequence());
            assertEquals(1L, entry.files());
        }

        @Test
        void testADataSequenceNumberAloneIsTheFileSequenceNumber() {
            final var entry = read(5L, null);
            assertEquals(5L, entry.sequence());
            assertEquals(5L, entry.files());
        }

        @Test
        void testAVersion1EntryHasNoContentAndInherits() {
            final var entry = read(null, null);
            assertEquals(Plan.DATA, entry.file().content());
            assertNull(entry.snapshot());
            assertNull(entry.file().sizes());
        }
    }

    @Nested
    class Version1 {

        @Test
        void testAVersion1ManifestListRead() {
            final var schema = "{\"type\":\"record\",\"name\":\"manifest_file\",\"fields\":["
                    + "{\"name\":\"manifest_path\",\"type\":\"string\"},"
                    + "{\"name\":\"manifest_length\",\"type\":\"long\"},"
                    + "{\"name\":\"partition_spec_id\",\"type\":\"int\"},"
                    + "{\"name\":\"added_snapshot_id\",\"type\":\"long\"},"
                    + "{\"name\":\"added_data_files_count\",\"type\":[\"null\",\"int\"]},"
                    + "{\"name\":\"existing_data_files_count\",\"type\":[\"null\",\"int\"]},"
                    + "{\"name\":\"deleted_data_files_count\",\"type\":[\"null\",\"int\"]}]}";
            final var record = new LinkedHashMap<String, Object>();
            record.put("manifest_path", "m.avro");
            record.put("manifest_length", 100L);
            record.put("partition_spec_id", 2);
            record.put("added_snapshot_id", 9L);
            record.put("added_data_files_count", 4);
            record.put("existing_data_files_count", 1);
            record.put("deleted_data_files_count", null);
            ok(new AvroWriter(AVRO).write(storage, at("v1.avro"), schema, List.of(record)));
            final var manifest = list(at("v1.avro")).getFirst();
            assertEquals(List.of(2, Plan.DATA, 0L, 0L, 9L, 4, 1), List.of(manifest.spec(), manifest.content(),
                    manifest.sequence(), manifest.minimum(), manifest.snapshot(), manifest.added(),
                    manifest.existing()));
            assertNull(manifest.deleted());
            assertNull(manifest.rows());
            assertNull(manifest.partitions());
        }

        @Test
        void testAVersion1SnapshotsInlineManifestsRead() {
            final var manifests = Manifests.inline(json("{\"manifests\":[\"a.avro\",\"b.avro\"]}"), "t");
            assertEquals(List.of("a.avro", "b.avro"), manifests.stream().map(Manifest::path).toList());
            assertEquals(List.of(0L, 0L), manifests.stream().map(Manifest::sequence).toList());
            assertEquals(List.of(0, 0), manifests.stream().map(Manifest::spec).toList());
            assertEquals(List.of(), Manifests.inline(json("{}"), "t"));
        }

        @Test
        void testMalformedInlineManifestsAreCorrupt() {
            fails(() -> Manifests.inline(json("{\"manifests\":\"a.avro\"}"), "t"), Kind.CORRUPT);
            fails(() -> Manifests.inline(json("{\"manifests\":[1]}"), "t"), Kind.CORRUPT);
        }
    }

    @Nested
    class Prior {

        private Map<String, Object> metadata(final String list) {
            return json("{\"current-snapshot-id\":5,\"snapshots\":[{\"snapshot-id\":5,\"manifest-list\":\"" + list
                    + "\"}]}");
        }

        @Test
        void testMetadataWithNoSnapshotCarriesNothing() {
            assertEquals(List.of(), Manifests.prior(storage, root, json("{\"snapshots\":[]}"), AVRO, false));
            assertEquals(List.of(), Manifests.prior(storage, root, json("{}"), AVRO, false));
        }

        @Test
        void testTheCurrentManifestListIsCarriedForward() {
            final var manifest = Manifests.added("mem://test/t/metadata/a-m0.avro", 10, 5L, 1, 3, 1, 0, null);
            Manifests.write(storage, at("snap-5.avro"), AVRO, List.of(manifest));
            final var prior = Manifests.prior(storage, root, metadata("mem://test/t/metadata/snap-5.avro"), AVRO,
                    false);
            assertEquals(List.of(manifest.path()), prior.stream().map(Manifest::path).toList());
        }

        @Test
        void testAMissingManifestListIsCorrupt() {
            final var error = fails(() -> Manifests.prior(storage, root,
                    metadata("mem://test/t/metadata/snap-5.avro"), AVRO, false), Kind.CORRUPT);
            assertEquals("Iceberg snapshot 5 references manifest list mem://test/t/metadata/snap-5.avro but that "
                    + "file is missing (corrupt metadata) in mem://test/t", error.message());
        }

        @Test
        void testAManifestListOutsideTheTableIsDenied() {
            fails(() -> Manifests.prior(storage, root, metadata("mem://test/other/snap-5.avro"), AVRO, false),
                    Kind.DENIED);
        }
    }

    @Nested
    class Malformations {

        private static final String FILE = "{\"type\":\"record\",\"name\":\"r2\",\"fields\":["
                + "{\"name\":\"file_path\",\"type\":\"string\"},{\"name\":\"file_format\",\"type\":\"string\"},"
                + "{\"name\":\"partition\",\"type\":{\"type\":\"record\",\"name\":\"r102\",\"fields\":[]}},"
                + "{\"name\":\"record_count\",\"type\":\"long\"},{\"name\":\"file_size_in_bytes\",\"type\":\"long\"}";

        private ErrorDetails entry(final String extra, final Map<String, Object> fields, final String status) {
            final var schema = "{\"type\":\"record\",\"name\":\"manifest_entry\",\"fields\":[" + status
                    + "{\"name\":\"data_file\",\"type\":" + FILE + extra + "]}}]}";
            final var file = new LinkedHashMap<String, Object>(Map.of("file_path", "a.parquet", "file_format",
                    "PARQUET", "partition", Map.of(), "record_count", 1L, "file_size_in_bytes", 10L));
            file.putAll(fields);
            final var record = new LinkedHashMap<String, Object>();
            record.put("status", 1);
            record.put("data_file", file);
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(record)));
            return fails(() -> entries(storage, at("bad.avro"), 1), Kind.CORRUPT);
        }

        private ErrorDetails entry(final String extra, final Map<String, Object> fields) {
            return entry(extra, fields, "{\"name\":\"status\",\"type\":\"int\"},");
        }

        @Test
        void testAnEntryWithoutAStatusIsCorrupt() {
            final var error = entry("", Map.of(), "");
            assertEquals("Iceberg manifest mem://test/t/metadata/bad.avro has a malformed record (field \"status\")",
                    error.message());
        }

        @Test
        void testAStringStatusIsCorrupt() {
            final var schema = "{\"type\":\"record\",\"name\":\"e\",\"fields\":[{\"name\":\"status\","
                    + "\"type\":\"string\"},{\"name\":\"data_file\",\"type\":" + FILE + "]}}]}";
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(Map.of("status", "added",
                    "data_file", Map.of("file_path", "a", "file_format", "PARQUET", "partition", Map.of(),
                            "record_count", 1L, "file_size_in_bytes", 1L)))));
            fails(() -> entries(storage, at("bad.avro"), 1), Kind.CORRUPT);
        }

        @Test
        void testADataFileThatIsNoRecordIsCorrupt() {
            final var schema = "{\"type\":\"record\",\"name\":\"e\",\"fields\":[{\"name\":\"status\","
                    + "\"type\":\"int\"},{\"name\":\"data_file\",\"type\":\"string\"}]}";
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(Map.of("status", 1,
                    "data_file", "a.parquet"))));
            final var error = fails(() -> entries(storage, at("bad.avro"), 1), Kind.CORRUPT);
            assertTrue(error.message().endsWith("(field \"data_file\")"), error.message());
        }

        @Test
        void testAnEqualityIdPastAnIntIsCorrupt() {
            entry(",{\"name\":\"equality_ids\",\"type\":{\"type\":\"array\",\"items\":\"long\"}}",
                    Map.of("equality_ids", List.of(1L << 40)));
        }

        @Test
        void testACountWithoutAKeyIsCorrupt() {
            entry(",{\"name\":\"value_counts\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"record\","
                    + "\"name\":\"kv\",\"fields\":[{\"name\":\"value\",\"type\":\"long\"}]}}}",
                    Map.of("value_counts", List.of(Map.of("value", 1L))));
        }

        @Test
        void testABoundThatIsNoBytesIsCorrupt() {
            entry(",{\"name\":\"lower_bounds\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"record\","
                    + "\"name\":\"kv\",\"fields\":[{\"name\":\"key\",\"type\":\"int\"},{\"name\":\"value\","
                    + "\"type\":\"string\"}]}}}", Map.of("lower_bounds", List.of(Map.of("key", 1, "value", "x"))));
        }

        @Test
        void testAReferencedFileThatIsNoStringIsCorrupt() {
            entry(",{\"name\":\"referenced_data_file\",\"type\":\"long\"}", Map.of("referenced_data_file", 3L));
        }

        @Test
        void testAPartitionThatIsNoRecordIsCorrupt() {
            final var schema = "{\"type\":\"record\",\"name\":\"e\",\"fields\":[{\"name\":\"status\","
                    + "\"type\":\"int\"},{\"name\":\"data_file\",\"type\":{\"type\":\"record\",\"name\":\"r2\","
                    + "\"fields\":[{\"name\":\"file_path\",\"type\":\"string\"},{\"name\":\"file_format\","
                    + "\"type\":\"string\"},{\"name\":\"partition\",\"type\":\"string\"},{\"name\":\"record_count\","
                    + "\"type\":\"long\"},{\"name\":\"file_size_in_bytes\",\"type\":\"long\"}]}}]}";
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(Map.of("status", 1,
                    "data_file", Map.of("file_path", "a", "file_format", "PARQUET", "partition", "p=1",
                            "record_count", 1L, "file_size_in_bytes", 1L)))));
            fails(() -> entries(storage, at("bad.avro"), 1), Kind.CORRUPT);
        }

        @Test
        void testAListRecordWithoutAPathIsCorrupt() {
            final var schema = "{\"type\":\"record\",\"name\":\"m\",\"fields\":[{\"name\":\"manifest_length\","
                    + "\"type\":\"long\"}]}";
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(Map.of("manifest_length", 1L))));
            final var error = fails(() -> list(at("bad.avro")), Kind.CORRUPT);
            assertEquals("Iceberg manifest list mem://test/t/metadata/bad.avro has a malformed record (field "
                    + "\"manifest_path\")", error.message());
        }

        @Test
        void testASummaryWithoutContainsNullIsCorrupt() {
            final var schema = "{\"type\":\"record\",\"name\":\"m\",\"fields\":[{\"name\":\"manifest_path\","
                    + "\"type\":\"string\"},{\"name\":\"manifest_length\",\"type\":\"long\"},"
                    + "{\"name\":\"added_snapshot_id\",\"type\":\"long\"},{\"name\":\"partitions\",\"type\":"
                    + "{\"type\":\"array\",\"items\":{\"type\":\"record\",\"name\":\"s\",\"fields\":["
                    + "{\"name\":\"lower_bound\",\"type\":\"bytes\"}]}}}]}";
            ok(new AvroWriter(AVRO).write(storage, at("bad.avro"), schema, List.of(Map.of("manifest_path", "m",
                    "manifest_length", 1L, "added_snapshot_id", 1L, "partitions",
                    List.of(Map.of("lower_bound", new byte[]{1}))))));
            fails(() -> list(at("bad.avro")), Kind.CORRUPT);
        }

        @Test
        void testAMissingManifestIsMissing() {
            fails(() -> entries(storage, at("absent.avro"), 1), Kind.MISSING);
        }

        @Test
        void testATruncatedManifestIsCorrupt() {
            Manifests.write(storage, at("m.avro"), AVRO, List.of(), false, List.of(new Entry(Plan.ADDED, 1L, null,
                    null, file("a.parquet", Map.of()))));
            try (var input = ok(storage.open(at("m.avro")))) {
                ok(storage.publish(at("cut.avro"), ok(input.read(0, (int) input.length() - 8))));
            }
            fails(() -> entries(storage, at("cut.avro"), 1), Kind.CORRUPT);
        }
    }
}
