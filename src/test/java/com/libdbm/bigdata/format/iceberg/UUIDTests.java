package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Pruning;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An Iceberg {@code uuid} column, which core reads as UUID, in the form the Iceberg spec stores it, a 16-byte fixed.
 * A read takes that form (with or without the UUID logical type) and the STRING form a reference writer writes, as
 * UUIDs; every write of a {@code uuid} column (an append, the streamed write, a mutation's rewrite) stores it as
 * Parquet's UUID logical type over a 16-byte fixed, with 16-byte bounds; a UUID append and a STRING append of UUID
 * text to a {@code uuid} column are accepted; and the 16-byte bounds prune against a filter by a UUID or its text.
 */
@Timeout(120)
class UUIDTests {

    private static final String TEXT = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
    private static final String OTHER = "00000000-0000-0000-0000-000000000002";
    private static final Field ID = Field.of("id", DataType.INT64, false);
    private static final Field U = Field.of("u", DataType.STRING);

    private static UUID uuid(final String text) {
        return UUID.fromString(text);
    }

    /**
     * The 16 bytes of the UUID {@code text}, most significant first.
     */
    static byte[] bytes(final String text) {
        final var value = UUID.fromString(text);
        return ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    /**
     * Declares the second column of the local table at {@code path} {@code uuid}, as another engine declares it.
     */
    static void declare(final Path path) {
        Tables.patch(path, metadata -> {
            @SuppressWarnings("unchecked")
            final var schemas = (List<Map<String, Object>>) metadata.get("schemas");
            @SuppressWarnings("unchecked")
            final var fields = (List<Map<String, Object>>) schemas.getFirst().get("fields");
            fields.get(1).put("type", "uuid");
        });
    }

    /**
     * The UUID text of {@code id}, as the interop tests write it: {@code 00000000-0000-0000-0000-<id>}.
     */
    static String text(final long id) {
        return "00000000-0000-0000-0000-%012d".formatted(id);
    }

    /**
     * The table the interop tests read, at {@code path}: created by this library ({@code id} 1 to 3, {@code u} each
     * id's {@link #text}), {@code u} declared {@code uuid}, {@code id} 4 appended, and {@code id} 2 deleted
     * copy-on-write, which rewrites the created file; every data file then stores {@code u} as 16 bytes. It holds
     * ids 1, 3 and 4. With {@code identity}, the table is partitioned by identity on {@code u} once declared, so
     * the append and the rewrite write {@code u}'s partition values as 16 bytes too.
     *
     * @param path     the table's root
     * @param identity whether to partition by identity on {@code u}
     * @return the root
     */
    static Location lifecycle(final Path path, final boolean identity) {
        final var root = Location.file(path.toString());
        DeleteTests.write(root, table(List.of(ID, U), List.of(List.of(1L, 2L, 3L), List.of(text(1), text(2),
                text(3)))));
        declare(path);
        if (identity) {
            Tables.respec(path, List.of(List.of("u", "identity", "u")));
        }
        DeleteTests.write(root, table(List.of(ID, U), List.of(List.of(4L), List.of(text(4)))));
        ok(DeleteTests.mutations(root).delete(DeleteTests.ids(id -> id == 2), null));
        return root;
    }

    /**
     * The partition value {@code u} of each entry of the manifest at {@code location}, as its Avro record holds it.
     */
    static List<Object> partitions(final Storage storage, final Location location) {
        try (var records = new AvroReader(AvroOptions.defaults()).records(storage, location)) {
            return records.<Object>map(record -> ((Map<?, ?>) ((Map<?, ?>) ok(record).get("data_file"))
                    .get("partition")).get("u")).toList();
        }
    }

    /**
     * Asserts {@code element} is the column {@code u} stored as Parquet's UUID logical type over 16 bytes.
     */
    private static void stored(final SchemaElement element) {
        assertEquals("u", element.name());
        assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
        assertEquals(16, element.length());
        assertEquals(Tag.UUID, element.logical());
    }

    private static RowFilter compare(final FilterOp operation, final String value) {
        return RowFilter.compare("u", operation, value);
    }

    @Test
    void testTheInteropTableStoresEveryUUIDAsSixteenBytes(@TempDir final Path directory) {
        final var root = lifecycle(directory.resolve("t"), false);
        final var files = DeleteTests.plan(root).data();
        assertEquals(2, files.size());
        files.forEach(file -> stored(ok(Footer.read(DeleteTests.STORAGE, file.path())).schema().getLast()));
        final var read = new LinkedHashMap<Object, Object>();
        DeleteTests.read(root).rows().forEach(row -> read.put(row.get("id"), row.get("u")));
        assertEquals(Map.of(1L, uuid(text(1)), 3L, uuid(text(3)), 4L, uuid(text(4))), read);
    }

    /**
     * Reads, over hand-built tables whose {@code u} (field id 2) is declared {@code uuid}.
     */
    @Nested
    class Read {

        private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
                + "{\"id\":2,\"name\":\"u\",\"required\":false,\"type\":\"uuid\"}";

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));
        private final Handmade made = new Handmade(storage, root);

        /**
         * A data file of ids and their {@code u} values, {@code u} written as {@code field}.
         */
        private DataFile file(final String name, final Field field, final List<Long> ids, final List<?> values) {
            final var location = made.data(name, table(List.of(Handmade.field("id", DataType.INT64, 1),
                    field.withId(2)), List.of(ids, values)));
            return Handmade.file(location, ids.size());
        }

        private Map<Object, Object> read() {
            final var out = new LinkedHashMap<Object, Object>();
            ok(new IcebergReader(IcebergOptions.defaults()).read(storage, root, ScanOptions.defaults())).rows()
                    .forEach(row -> out.put(row.get("id"), row.get("u")));
            return out;
        }

        @Test
        void testEachFormOfAUUIDColumnReadsAsAUUID() {
            final var fixed = file("a.parquet", U.withMetadata(Map.of(ParquetWriter.UUID, true)), List.of(1L, 2L),
                    Arrays.asList(TEXT.toUpperCase(), null));
            // Sixteen bytes with no UUID logical type, as pyiceberg writes a uuid.
            final var plain = file("b.parquet", Field.of("u", DataType.BINARY), List.of(3L), List.of(bytes(OTHER)));
            // The STRING form a reference writer writes.
            final var text = file("c.parquet", U, List.of(4L), List.of(TEXT));
            made.commit(FIELDS, "{}", List.of(fixed, plain, text));
            final var expected = new LinkedHashMap<Object, Object>();
            expected.put(1L, uuid(TEXT));
            expected.put(2L, null);
            expected.put(3L, uuid(OTHER));
            expected.put(4L, uuid(TEXT));
            assertEquals(expected, read());
            assertEquals(DataType.UUID, ok(new IcebergReader(IcebergOptions.defaults()).schema(storage, root))
                    .field("u").orElseThrow().type());
        }

        @Test
        void testAUUIDColumnOfTextThatIsNotAUUIDIsCorrupt() {
            final var text = file("b.parquet", U, List.of(2L), List.of("nope"));
            made.commit(FIELDS, "{}", List.of(text));
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT, "holds \"nope\" in uuid column \"u\", which is not a UUID");
        }

        @Test
        void testAUUIDColumnOfAnotherLengthIsCorrupt() {
            final var file = file("a.parquet", Field.of("u", DataType.BINARY), List.of(1L),
                    List.of(Arrays.copyOf(bytes(TEXT), 15)));
            made.commit(FIELDS, "{}", List.of(file));
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT, "holds a uuid of 15 bytes in column \"u\", where a uuid is 16");
        }

        @Test
        void testANestedUUIDReadsAsAUUID() {
            final var marked = Map.<String, Object>of(ParquetWriter.UUID, true);
            final var list = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.STRING)
                    .withMetadata(marked).withId(4))).withId(3);
            final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.of("v", DataType.STRING)
                    .withMetadata(marked).withId(6))).withId(5);
            final var location = made.data("a.parquet", table(List.of(Handmade.field("id", DataType.INT64, 1),
                    list, struct), List.of(List.of(1L), List.of(List.of(TEXT, OTHER)), List.of(Map.of("v", TEXT)))));
            made.commit("{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},{\"id\":3,\"name\":\"l\","
                    + "\"required\":false,\"type\":{\"type\":\"list\",\"element-id\":4,\"element-required\":false,"
                    + "\"element\":\"uuid\"}},{\"id\":5,\"name\":\"s\",\"required\":false,\"type\":{\"type\":"
                    + "\"struct\",\"fields\":[{\"id\":6,\"name\":\"v\",\"required\":false,\"type\":\"uuid\"}]}}",
                    "{}", List.of(Handmade.file(location, 1)));
            final var row = ok(new IcebergReader(IcebergOptions.defaults()).read(storage, root,
                    ScanOptions.defaults())).row(0);
            assertEquals(List.of(uuid(TEXT), uuid(OTHER)), row.get("l"));
            assertEquals(Map.of("v", uuid(TEXT)), row.get("s"));
        }

        /**
         * An identity partition value over a {@code uuid} column is written as the Iceberg spec's 16-byte
         * {@code fixed}, and reads as a UUID in that form and in the text form a manifest may hold; either prunes
         * a filter by its text.
         */
        @Test
        void testAUUIDIdentityPartitionValueReadsInEitherForm() {
            final var a = made.data("a.parquet", table(List.of(Handmade.field("id", DataType.INT64, 1), U.withId(2)),
                    List.of(List.of(1L), List.of(TEXT))));
            final var b = made.data("b.parquet", table(List.of(Handmade.field("id", DataType.INT64, 1), U.withId(2)),
                    List.of(List.of(2L), List.of(OTHER))));
            final var identity = new Transform.Identity();
            final var text = made.manifest("m0.avro", List.of(new Specs.Partition("u", 2, 1000, identity,
                    DataType.STRING, null, null)), List.of(
                            Handmade.added(Handmade.file(Plan.DATA, a, 1, Map.of("u",
                                    TEXT), "PARQUET", null))));
            final var fixed = made.manifest("m1.avro", List.of(new Specs.Partition("u", 2, 1000, identity,
                    DataType.STRING, null, null, true, false)), List.of(
                            Handmade.added(Handmade.file(Plan.DATA, b, 1,
                                    Map.of("u", uuid(OTHER)), "PARQUET", null))));
            made.commit(FIELDS, "{\"name\":\"u\",\"transform\":\"identity\",\"source-id\":2,\"field-id\":1000}", "{}",
                    made.list("snap-1.avro", List.of(Handmade.listed(text, Plan.DATA, 0, null), Handmade.listed(fixed,
                            Plan.DATA, 0, null))));
            // The manifest's fixed of the uuid logical type reads as the UUID.
            assertEquals(uuid(OTHER), partitions(storage, fixed).getFirst());
            assertEquals(List.of(TEXT), partitions(storage, text));
            final var metadata = ok(new IcebergReader(IcebergOptions.defaults()).metadata(storage, root));
            final var scan = Planner.plan(storage, root, metadata, IcebergOptions.defaults(), null);
            assertEquals(List.of(uuid(TEXT), uuid(OTHER)), scan.data().stream().map(file -> file.entry().file()
                    .partition().get("u")).toList());
            for (final var value : List.of(TEXT, OTHER)) {
                final var planned = Planner.plan(storage, root, metadata, IcebergOptions.defaults(), compare(
                        FilterOp.EQ, value)).data();
                assertEquals(List.of(uuid(value)),
                        planned.stream().map(file -> file.entry().file().partition().get("u"))
                                .toList());
            }
        }

        /**
         * A STRING-form file's bound of a UUID's text, truncated to 16 code points as string bounds are, is 16 bytes,
         * which are read as that text, not as a uuid's bytes: the UUID it starts, zeros after. One whose incremented
         * last character is not hexadecimal is no bound.
         */
        @Test
        void testATruncatedTextBoundOfAUUIDReadsAsTheUUIDItStarts() {
            final var u = Field.of("u", DataType.UUID).withId(2);
            final var prefix = TEXT.substring(0, 16);
            final var padded = uuid("f79c3e09-677c-4b00-0000-000000000000");
            assertEquals(padded, Pruning.decode(prefix.getBytes(StandardCharsets.UTF_8), u, true, Set.of()));
            assertEquals(padded, Pruning.decode(prefix.toUpperCase(Locale.ROOT).getBytes(StandardCharsets.UTF_8), u,
                    true, Set.of()));
            assertNull(Pruning.decode("f79c3e09-677c-4g".getBytes(StandardCharsets.UTF_8), u, true, Set.of()));
            assertEquals(uuid(TEXT), Pruning.decode(bytes(TEXT), u, true, Set.of()));
            assertEquals(uuid(TEXT), Pruning.decode(TEXT.getBytes(StandardCharsets.UTF_8), u, true, Set.of()));
        }

        /**
         * A uuid's 16-byte bounds, and a STRING-form file's text bounds, are decoded to UUIDs, ordered as their
         * bytes unsigned, so they prune a filter by a UUID's text exactly.
         */
        @Test
        void testUUIDBoundsPruneAgainstAStringFilter() {
            final var schema = Schemas.parse(Map.of("fields", List.of(Map.of("id", 1L, "name", "id", "required",
                    false, "type", "long"), Map.of("id", 2L, "name", "u", "required", false, "type", "uuid"))));
            final var uuids = Set.of(2);
            final var low = "10000000-0000-0000-0000-000000000000";
            final var high = "a0000000-0000-0000-0000-000000000000";
            final var u = Field.of("u", DataType.UUID);
            assertEquals(uuid(low), Pruning.decode(bytes(low), u, true, Set.of()));
            assertEquals(uuid(low), Pruning.decode(low.getBytes(StandardCharsets.UTF_8), u, true, Set.of()));
            final var none = Set.<Integer>of();
            for (final var bounds : List.of(List.of(bytes(low), bytes(high)), List.of(low.getBytes(
                    StandardCharsets.UTF_8), high.getBytes(StandardCharsets.UTF_8)))) {
                final var file = new DataFile(Plan.DATA, "mem://test/t/data/a.parquet", "PARQUET", Map.of(), 2, 100,
                        null, null, Map.of(2, 0L), null, Map.of(2, bounds.getFirst()), Map.of(2, bounds.getLast()),
                        null, null, null, null, null, null, null, null);
                assertTrue(Pruning.file(file, List.of(), compare(FilterOp.EQ, high), schema, Map.of(), uuids, none));
                assertFalse(Pruning.file(file, List.of(), compare(FilterOp.EQ, TEXT), schema, Map.of(), uuids, none));
                assertTrue(Pruning.file(file, List.of(), compare(FilterOp.EQ, low), schema, Map.of(), uuids, none));
                assertFalse(Pruning.file(file, List.of(), compare(FilterOp.EQ, OTHER), schema, Map.of(), uuids, none));
                assertFalse(Pruning.file(file, List.of(), compare(FilterOp.GT, "b0000000-0000-0000-0000-000000000000"),
                        schema, Map.of(), uuids, none));
                assertTrue(Pruning.file(file, List.of(), compare(FilterOp.LT, "20000000-0000-0000-0000-000000000000"),
                        schema, Map.of(), uuids, none));
                // Text that is not a UUID compares with nothing, so prunes nothing.
                assertTrue(Pruning.file(file, List.of(), compare(FilterOp.GT, "b"), schema, Map.of(), uuids, none));
            }
        }
    }

    /**
     * Writes, through a table this library creates and another engine then declares {@code u} a {@code uuid}.
     */
    @Nested
    class Write {

        private Path path;
        private Location root;

        private static Table rows(final List<Long> ids, final List<String> values) {
            return table(List.of(ID, U), List.of(ids, values));
        }

        @BeforeEach
        void setup(@TempDir final Path directory) {
            path = directory.resolve("t");
            root = Location.file(path.toString());
            // Created by this library, so in the STRING form; then declared uuid, as another engine declares it.
            DeleteTests.write(root, table(List.of(ID, U), List.of(List.of(1L), List.of(TEXT))));
            declare(path);
        }

        private Map<Object, Object> read() {
            final var out = new LinkedHashMap<Object, Object>();
            DeleteTests.read(root).rows().forEach(row -> out.put(row.get("id"), row.get("u")));
            return out;
        }

        private Set<String> files() {
            final var out = new HashSet<String>();
            DeleteTests.plan(root).data().forEach(file -> out.add(file.path().toString()));
            return out;
        }

        /**
         * The {@code u} element of each data file the table holds that {@code before} does not.
         */
        private List<SchemaElement> added(final Set<String> before) {
            return DeleteTests.plan(root).data().stream().filter(file -> !before.contains(file.path().toString()))
                    .map(file -> ok(Footer.read(DeleteTests.STORAGE, file.path())).schema().getLast()).toList();
        }

        @Test
        void testAnAppendToAUUIDColumnIsStoredAsSixteenBytes() {
            final var before = files();
            assertEquals(1L, DeleteTests.write(root, rows(List.of(2L, 3L, 4L), Arrays.asList(OTHER, TEXT
                    .toUpperCase(), null))));
            final var elements = added(before);
            assertEquals(1, elements.size());
            stored(elements.getFirst());
            // The bounds are the 16 bytes, ordered as unsigned bytes.
            final var added = DeleteTests.plan(root).data().stream().filter(entry -> !before.contains(entry.path()
                    .toString())).findFirst().orElseThrow().entry().file().path();
            final var file = DeleteTests.written(root).stream().filter(entry -> entry.path().equals(added))
                    .findFirst().orElseThrow();
            assertArrayEquals(bytes(OTHER), file.lower().get(2));
            assertArrayEquals(bytes(TEXT), file.upper().get(2));
            final var expected = new LinkedHashMap<Object, Object>();
            expected.put(1L, uuid(TEXT));
            expected.put(2L, uuid(OTHER));
            expected.put(3L, uuid(TEXT));
            expected.put(4L, null);
            assertEquals(expected, read());
            // The table still declares uuid.
            @SuppressWarnings("unchecked")
            final var fields = (List<Map<String, Object>>) ((Map<String, Object>) ((List<?>) DeleteTests
                    .metadata(path).get("schemas")).getFirst()).get("fields");
            assertEquals("uuid", fields.getLast().get("type"));
        }

        @Test
        void testAUUIDAppendToAUUIDColumnIsStoredAsSixteenBytes() {
            final var before = files();
            final var data = new byte[32];
            System.arraycopy(bytes(OTHER), 0, data, 0, 16);
            System.arraycopy(bytes(TEXT), 0, data, 16, 16);
            final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(2L, 3L),
                    false)), ok(FixedColumn.uuids("u", data, null))), new Schema(List.of(ID,
                            Field.of("u",
                                    DataType.UUID)))));
            assertEquals(1L, DeleteTests.write(root, table));
            stored(added(before).getFirst());
            assertEquals(Map.of(1L, uuid(TEXT), 2L, uuid(OTHER), 3L, uuid(TEXT)), read());
        }

        @Test
        void testAStreamedAppendToAUUIDColumnIsStoredAsSixteenBytes() {
            final var before = files();
            final Stream<Result<Table, ErrorDetails>> batches = Stream.of(Result.ok(rows(
                    List.of(2L), List.of(OTHER))));
            ok(new IcebergWriter(DeleteTests.DEFAULTS).write(DeleteTests.STORAGE, root, new Schema(List.of(ID, U)),
                    batches));
            stored(added(before).getFirst());
            assertEquals(Map.of(1L, uuid(TEXT), 2L, uuid(OTHER)), read());
        }

        @Test
        void testAMutationRewritesAUUIDColumnAsSixteenBytes() {
            DeleteTests.write(root, rows(List.of(2L, 3L), List.of(OTHER, TEXT)));
            final var before = files();
            ok(DeleteTests.mutations(root).delete(DeleteTests.ids(id -> id == 2), null));
            final var elements = added(before);
            assertFalse(elements.isEmpty());
            elements.forEach(UUIDTests::stored);
            assertEquals(Map.of(1L, uuid(TEXT), 3L, uuid(TEXT)), read());
            // An update rewrites the column too, its values UUIDs as the column holds them; text is INVALID.
            ok(DeleteTests.mutations(root).update(DeleteTests.ids(id -> id == 3), Map.of("u", chunk -> Columns.values(
                    "u", DataType.UUID, Collections.nCopies(chunk.size(), uuid(OTHER)))), null));
            assertEquals(Map.of(1L, uuid(TEXT), 3L, uuid(OTHER)), read());
            failsWith(DeleteTests.mutations(root).update(DeleteTests.ids(id -> id == 3), Map.of("u",
                    DeleteTests.text("u", (chunk, i) -> TEXT)), null), Kind.INVALID);
        }

        /**
         * An identity partition over a {@code uuid} column: an append writes each value in the manifest as its 16
         * bytes (one UUID in two cases one partition), the manifest list's summary bounds as 16 bytes, and the
         * values read back, prune and survive a rewrite as UUIDs.
         */
        @Test
        void testAUUIDIdentityPartitionIsWrittenAsSixteenBytes() {
            Tables.respec(path, List.of(List.of("u", "identity", "u")));
            DeleteTests.write(root, rows(List.of(2L, 3L, 4L), List.of(OTHER, TEXT.toUpperCase(), TEXT)));
            final var scan = DeleteTests.plan(root);
            final var added = scan.data().stream().filter(file -> file.spec() == 1).toList();
            assertEquals(List.of(uuid(OTHER), uuid(TEXT)), added.stream().map(file -> file.entry().file().partition()
                    .get("u")).toList());
            assertEquals(List.of(uuid(OTHER), uuid(TEXT)),
                    partitions(DeleteTests.STORAGE, added.getFirst().manifest()));
            final var list = (String) ((Map<?, ?>) ((List<?>) DeleteTests.metadata(path).get("snapshots"))
                    .getLast()).get("manifest-list");
            final Plan.Summary summary;
            try (var records = Manifests.list(DeleteTests.STORAGE, ok(Location.parse(list)), AvroOptions.defaults())) {
                summary = records.filter(record -> record.spec() == 1).findFirst().orElseThrow().partitions()
                        .getFirst();
            }
            assertArrayEquals(bytes(OTHER), summary.lower());
            assertArrayEquals(bytes(TEXT), summary.upper());
            final var metadata = ok(new IcebergReader(DeleteTests.DEFAULTS).metadata(DeleteTests.STORAGE, root));
            assertEquals(1, Planner.plan(DeleteTests.STORAGE, root, metadata, DeleteTests.DEFAULTS, compare(
                    FilterOp.EQ, OTHER)).data().size());
            assertEquals(0, Planner.plan(DeleteTests.STORAGE, root, metadata, DeleteTests.DEFAULTS, compare(
                    FilterOp.EQ, text(9))).data().size());
            ok(DeleteTests.mutations(root).delete(DeleteTests.ids(id -> id == 3), null));
            final var expected = new LinkedHashMap<Object, Object>();
            expected.put(1L, uuid(TEXT));
            expected.put(2L, uuid(OTHER));
            expected.put(4L, uuid(TEXT));
            assertEquals(expected, read());
        }

        /**
         * Equality deletes over a {@code uuid} column compare in one form: a 16-byte key (Spark's) removes a row
         * stored as text, a text key (in another case) a row stored as 16 bytes, and a NULL key a NULL row.
         */
        @Test
        void testAnEqualityDeleteMatchesAUUIDInEitherForm() {
            DeleteTests.write(root, rows(List.of(2L, 3L, 4L), Arrays.asList(OTHER, text(3), null)));
            Tables.equality(path, Field.of("u", DataType.BINARY), List.of(bytes(TEXT)));
            Tables.equality(path, U, Arrays.asList(OTHER.toUpperCase(), null));
            assertEquals(Map.of(3L, uuid(text(3))), read());
        }

        @Test
        void testAnAppendOfAValueThatIsNotAUUIDIsInvalid() {
            final var before = files();
            failsWith(new IcebergWriter(DeleteTests.DEFAULTS).write(DeleteTests.STORAGE, root, rows(List.of(2L),
                    List.of("nope"))), Kind.INVALID, "column u holds \"nope\", which is not a UUID");
            assertEquals(before, files());
        }

        @Test
        void testAFilterOnAUUIDColumnPrunesByItsSixteenByteBounds() {
            DeleteTests.write(root, rows(List.of(2L), List.of(OTHER)));
            final var metadata = ok(new IcebergReader(DeleteTests.DEFAULTS).metadata(DeleteTests.STORAGE, root));
            for (final var value : List.of(OTHER, TEXT)) {
                final var filter = compare(FilterOp.EQ, value);
                assertEquals(1, Planner.plan(DeleteTests.STORAGE, root, metadata, DeleteTests.DEFAULTS, filter)
                        .data().size(), value);
                final var read = ok(new IcebergReader(DeleteTests.DEFAULTS).read(DeleteTests.STORAGE, root,
                        new ScanOptions(null, null, null, filter, null)));
                assertEquals(List.of(uuid(value)),
                        read.column("u").value().orElseThrow().values().stream().distinct().toList());
            }
            assertEquals(0, Planner.plan(DeleteTests.STORAGE, root, metadata, DeleteTests.DEFAULTS, compare(
                    FilterOp.EQ, "00000000-0000-0000-0000-000000000001")).data().size());
        }
    }
}
