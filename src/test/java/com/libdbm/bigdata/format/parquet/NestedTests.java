package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.reader.Columns;
import com.libdbm.bigdata.format.parquet.internal.reader.Cursor;
import com.libdbm.bigdata.format.parquet.internal.reader.Dremel;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.reader.Pages;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nested reading and writing: all-required nesting, nested and deeply nested files, the nested cap, batch sizes of
 * nested reads, the nested preflight, assembly and caps, nested types and the shred checks. A file a test writes
 * first is written by {@link ParquetWriter} ({@link Written#nested}); {@code WriterTests} compares the bytes with the
 * reference writer's output for the same tables. Values are compared in the oracle's text form, which keeps the order
 * of a map's keys.
 */
class NestedTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final String DATA = "parquet-testing/data/";

    private static final String WRITTEN = "written/nested/";
    private static final Map<String, Location> FILES = new HashMap<>();
    private static final LocalStorage LOCAL = new LocalStorage();
    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());
    @TempDir
    static Path directory;

    /**
     * The file {@code name}: under {@link #WRITTEN}, the table the test writes, written here; else the fixture.
     */
    private static Location file(final String name) {
        if (!name.startsWith(WRITTEN)) {
            return Chunks.fixture(name);
        }
        return FILES.computeIfAbsent(name, key -> Written.write(directory, Written.nested().stream()
                .filter(file -> file.name().equals(key.substring(WRITTEN.length()))).findFirst().orElseThrow()));
    }

    private static Result<Table, ErrorDetails> read(final String name, final ScanOptions scan) {
        return READER.read(LOCAL, file(name), scan);
    }

    private static Table read(final String name) {
        return ok(read(name, ScanOptions.defaults()));
    }

    private static List<Table> batches(final String name, final int size) {
        try (var batches = READER.batches(LOCAL, file(name), size, ScanOptions.defaults())) {
            return batches.map(batch -> ok(batch)).toList();
        }
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    private static Field field(final Table table, final String name) {
        return table.schema().field(name).orElseThrow();
    }

    /**
     * Asserts {@code actual} holds the values {@code expected} lists, in order, maps' keys included.
     */
    private static void same(final List<?> expected, final List<Object> actual) {
        assertEquals(ColumnTests.Fixtures.text(expected), ColumnTests.Fixtures.text(actual));
    }

    /**
     * A struct or map of {@code pairs} (key, value, ...), in order, nulls allowed.
     */
    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static List<Object> list(final Object... values) {
        return Arrays.asList(values);
    }

    /**
     * A write of {@code table} to {@code name} under the temporary directory.
     */
    private static Result<Void, ErrorDetails> write(final String name, final Table table) {
        return new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(directory.resolve(name)
                .toString()), table);
    }

    /**
     * Asserts nothing was published at {@code name} and no temporary file is left.
     */
    private static void nothing(final String name) {
        assertFalse(Files.exists(directory.resolve(name)));
        try (var files = Files.list(directory)) {
            assertEquals(List.of(), files.filter(path -> path.toString().endsWith(".tmp")).toList());
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    private static Table one(final Field field, final List<?> values) {
        return Written.nested(List.of(field), List.of(values), true);
    }

    /**
     * The precision and scale of the leaf under each of {@code fields}, a struct's first member or a list's item.
     */
    private static List<List<Integer>> decimals(final List<Field> fields) {
        return fields.stream().map(field -> field.children().getFirst())
                .map(leaf -> Arrays.asList(leaf.precision(), leaf.scale())).toList();
    }

    /**
     * A nested read's table gives a nested decimal the precision and scale its {@code schema()} gives it, so
     * its values are typed as DECIMAL(p, s) as SQL types them.
     */
    @Test
    void testANestedReadKeepsADecimalsPrecisionAndScale() {
        final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.decimal("d", 9, 2)));
        final var list = Field.nested("l", DataType.LIST, List.of(Field.decimal("item", 18, 3)));
        final var table = Written.nested(List.of(struct, list),
                List.of(Written.list(Written.map("d", BigInteger.valueOf(12345)), Written.map("d", null)),
                        Written.list(Written.list(BigInteger.ONE), Written.list())),
                true);
        final var location = Written.write(directory, new Written.Case("decimals.parquet", table,
                ParquetOptions.defaults()));
        final var expected = List.of(List.of(9, 2), List.of(18, 3));
        assertEquals(expected, decimals(ok(READER.schema(LOCAL, location, ScanOptions.defaults())).fields()));
        assertEquals(expected, decimals(ok(READER.read(LOCAL, location, ScanOptions.defaults())).schema().fields()));
        try (var batches = READER.batches(LOCAL, location, 1, ScanOptions.defaults())) {
            batches.forEach(batch -> assertEquals(expected, decimals(ok(batch).schema().fields())));
        }
    }

    @Nested
    class AllRequiredNesting {

        @Test
        void testARequiredStructOfARequiredLeafRoundTrips() {
            final var expected = new ArrayList<Object>();
            for (var i = 1L; i <= 8; i++) {
                expected.add(map("a", i));
            }
            same(expected, values(read(WRITTEN + "required_struct.parquet"), "s"));
        }

        @Test
        void testARequiredListOfRequiredElementsRoundTrips() {
            same(list(list(1L, 2L), list(3L), list(4L, 5L, 6L)),
                    values(read(WRITTEN + "required_list.parquet"), "l"));
        }
    }

    @Nested
    class NestedReads {

        @Test
        void testLISTColumnsReadBackAsListColumnsOfTheirElements() {
            final var table = read(DATA + "list_columns.parquet");
            final var field = field(table, "int64_list");
            assertEquals(DataType.LIST, field.type());
            assertEquals(1, field.children().size());
            assertEquals(DataType.INT64, field.children().getFirst().type());
            final var first = values(table, "int64_list").getFirst();
            assertInstanceOf(List.class, first);
            assertEquals(List.of(1L, 2L, 3L), first);
        }

        @Test
        void testReadBatchesReassemblesANestedSchemaSameShapeAsReadBoundedPerRowGroup() {
            final var batches = batches(DATA + "list_columns.parquet", 10_000);
            assertFalse(batches.isEmpty());
            // Every batch carries the reassembled schema, as the read does, not the flat leaves.
            for (final var batch : batches) {
                assertEquals(DataType.LIST, field(batch, "int64_list").type());
            }
            final var whole = read(DATA + "list_columns.parquet");
            assertEquals(whole.size(), batches.stream().mapToInt(Table::size).sum());
        }

        @Test
        void testSTRUCTColumnsReadBackAsStructMapColumns() {
            final var table = read(DATA + "nested_structs.rust.parquet");
            final var field = field(table, "roll_num");
            assertEquals(DataType.STRUCT, field.type());
            assertTrue(field.children().stream().map(Field::name).toList().contains("min"));
            final var first = values(table, "roll_num").getFirst();
            assertTrue(assertInstanceOf(Map.class, first).containsKey("min"));
        }

        @Test
        void testADeeplyNestedMapOfMapFileStillReadsWithoutCrashing() {
            assertTrue(read(DATA + "nested_maps.snappy.parquet").size() > 0);
        }

        @Nested
        class WriteReadRoundTrip {

            @Test
            void testListStructMapOfScalarsRoundTrip() {
                final var table = read(WRITTEN + "scalars.parquet");
                same(list(list(1L, 2L, 3L), list(4L), list(), list(5L, 6L)), values(table, "l"));
                same(list(map("a", 1L, "b", "x"), map("a", 2L, "b", "y"), map("a", 3L, "b", null),
                        map("a", 4L, "b", "z")), values(table, "s"));
                same(list(map("k1", 1L, "k2", 2L), map(), map("z", 9L), map("p", 7L)), values(table, "m"));
            }
        }
    }

    @Nested
    class DeepNested {

        @Test
        void testListListIntRoundTripsInclEmptyNull() {
            same(list(list(list(1L, 2L), list(3L)), list(list()), null, list(list(4L), list(5L, 6L))),
                    values(read(WRITTEN + "list_list.parquet"), "ll"));
        }

        @Test
        void testStructXIntTagsListIntRoundTrips() {
            same(list(map("x", 1L, "tags", list(1L, 2L)), map("x", 2L, "tags", list())),
                    values(read(WRITTEN + "struct_list.parquet"), "s"));
        }

        @Test
        void testListStructAIntBStringRoundTrips() {
            same(list(list(map("a", 1L, "b", "x"), map("a", 2L, "b", null)), list()),
                    values(read(WRITTEN + "list_struct.parquet"), "ls"));
        }

        @Test
        void testMapStringStructAIntRoundTrips() {
            same(list(map("k1", map("a", 1L), "k2", map("a", 2L)), map()),
                    values(read(WRITTEN + "map_struct.parquet"), "m"));
        }
    }

    @Nested
    class NestedCap {

        @Test
        void testATinyMaxBytesFailsLoudOnANestedRead() {
            failsWith(read(WRITTEN + "tags500.parquet", ScanOptions.builder().maxBytes(1L).build()), Kind.LIMIT,
                    "maxBytes");
        }

        @Test
        void testTheSameNestedFileReadsFineUnderTheDefaultCap() {
            final var table = read(WRITTEN + "tags500.parquet");
            assertEquals(List.of(0L, 1L, 2L), values(table, "tags").getFirst());
            assertEquals(500, table.size());
        }
    }

    @Nested
    class NestedParquetReadBatchesHonorsSize3 {

        @Test
        void testANestedColumnStreamsInMultipleBoundedBatches() {
            final var batches = batches(WRITTEN + "tags5.parquet", 2);
            // Five rows in windows of two: three batches, each carrying the list.
            assertTrue(batches.size() > 1);
            for (final var batch : batches) {
                assertEquals(DataType.LIST, field(batch, "tags").type());
                assertTrue(batch.size() <= 2);
            }
            assertEquals(5, batches.stream().mapToInt(Table::size).sum());
            assertEquals(List.of(0L, 1L), values(batches.getFirst(), "tags").getFirst());
        }
    }

    @Nested
    class NestedParquetPreflight4c {

        @Test
        void testAnOverCapNestedReadThrows() {
            failsWith(read(WRITTEN + "pairs.parquet", ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
            assertEquals(3, ok(read(WRITTEN + "pairs.parquet", ScanOptions.builder().maxRows(null).build())).size());
        }
    }

    @Nested
    class NestedAssemblyAndCaps {

        @Test
        void testANestedReadOverMaxBytesIsALimit() {
            failsWith(read("delta/rs_nested/part-00000-f0bbe1b2-5536-49db-9966-992905254677-c000.snappy.parquet",
                    ScanOptions.builder().maxBytes(10L).build()), Kind.LIMIT, "maxBytes=10");
        }

        @Test
        void testARecordThatStartsMidListIsCorrupt() {
            failsWith(Malformed.capture(() -> Columns.assemble(List.of(1L), new int[]{1}, new int[]{1}, 1, false)),
                    Kind.CORRUPT, "continues a record that never started");
            assertEquals(List.of(List.of(1L, 2L), List.of(3L)),
                    Columns.assemble(List.of(1L, 2L, 3L), new int[]{0, 1, 0}, new int[]{1, 1, 1}, 1, false));
        }
    }

    @Nested
    class ParquetNestedTypes {

        private static List<Object> first(final String name) {
            return read(DATA + name).column(0).values();
        }

        @Test
        void testRepeatedPrimitiveAssemblesIntoPerRowLists() {
            final var values = first("repeated_primitive_no_list.parquet");
            assertEquals(4, values.size());
            assertEquals(List.of(0L, 1L, 2L, 3L), values.getFirst());
        }

        @Test
        void testListColumn() {
            assertFalse(first("list_columns.parquet").isEmpty());
        }

        @Test
        void testNestedMapColumn() {
            assertFalse(first("nested_maps.snappy.parquet").isEmpty());
        }
    }

    /**
     * The schema of a nested file, and the forms each read path takes.
     */
    @Nested
    class Forms {

        /**
         * A V1 page of a repeated INT32 leaf: every value present, with {@code repetitions} as its levels.
         */
        private static byte[] page(final int[] repetitions, final int... values) {
            final var definitions = new int[values.length];
            Arrays.fill(definitions, 1);
            final var levels = RLE.encode(repetitions, 1);
            final var defined = RLE.encode(definitions, 1);
            final var payload = Chunks.concat(Chunks.int32s(levels.length), levels, Chunks.int32s(defined.length),
                    defined, Chunks.int32s(values));
            return Chunks.concat(Chunks.serialize(new PageHeader(PageType.DATA_PAGE, payload.length, payload.length,
                    null, new DataPageHeader(values.length, Encoding.PLAIN, Encoding.RLE, Encoding.RLE, null), null,
                    null)), payload);
        }

        private static List<SchemaElement> schema(final String name) {
            return ok(Footer.read(LOCAL, Chunks.fixture(name))).schema();
        }

        @Test
        void testANestedSchemaIsTheReassembledFieldsItsReadsCarry() {
            final var location = Chunks.fixture(DATA + "nested_structs.rust.parquet");
            final var schema = ok(READER.schema(LOCAL, location, ScanOptions.defaults()));
            final var table = read(DATA + "nested_structs.rust.parquet");
            assertEquals(table.schema().fields().stream().map(Field::name).toList(),
                    schema.fields().stream().map(Field::name).toList());
            assertEquals(DataType.STRUCT, schema.field("roll_num").orElseThrow().type());
            assertFalse(schema.field("roll_num").orElseThrow().children().isEmpty());
        }

        @Test
        void testAProjectedRepeatedLeafReadsAsAListARow() {
            final var scan = ScanOptions.builder().projection(List.of("int64_list")).build();
            final var table = ok(read(DATA + "list_columns.parquet", scan));
            assertEquals(DataType.LIST, table.column(0).type());
            same(list(list(1L, 2L, 3L), list(null, 1L), list(4L)), table.column(0).values());
            try (var batches = READER.batches(LOCAL, Chunks.fixture(DATA + "list_columns.parquet"), 1, scan)) {
                final var parts = batches.map(batch -> ok(batch).column(0).values().getFirst()).toList();
                same(list(list(1L, 2L, 3L), list(null, 1L), list(4L)), new ArrayList<>(parts));
            }
        }

        @Test
        void testANestedReadCountsEveryLeafOfEachRowGroup() {
            final var location = Chunks.fixture(DATA + "nested_structs.rust.parquet");
            final var footer = ok(Footer.read(LOCAL, location));
            final var leaves = footer.schema().stream().filter(element -> element.type() != null).count();
            final var before = Counters.current().columns.get();
            read(DATA + "nested_structs.rust.parquet");
            assertEquals(before + leaves * footer.groups().size(), Counters.current().columns.get());
            try (var batches = READER.batches(LOCAL, location, 1, ScanOptions.defaults())) {
                assertEquals(1, batches.mapToInt(batch -> ok(batch).size()).sum());
            }
            assertEquals(before + 2 * leaves * footer.groups().size(), Counters.current().columns.get());
        }

        @Test
        void testARepeatedCursorHandsOutOnlyCompleteRecords() {
            // Records [1, 2], [3, 4] and [5]; the second spans the two pages.
            final var chunk = Chunks.concat(page(new int[]{0, 1, 0}, 1, 2, 3), page(new int[]{1, 0}, 4, 5));
            final var element = SchemaElement.builder().type(ParquetType.INT32).repetition(Repetition.REPEATED)
                    .name("x").build();
            final var metadata = new ColumnMetaData(ParquetType.INT32, List.of(Encoding.PLAIN), List.of("x"),
                    CompressionCodec.UNCOMPRESSED, 5, chunk.length, chunk.length, null, 0, null, null, null, null,
                    null, null);
            final var storage = new MemoryStorage();
            final var location = Location.parse("mem://test/repeated.parquet").value();
            ok(storage.publish(location, chunk));
            try (var input = ok(storage.open(location))) {
                final var cursor = Cursor.of(input, metadata, element, new Levels(1, 1), "x",
                        ParquetOptions.defaults());
                cursor.fill(1);
                // The record the first page leaves open is not ready until the next one starts.
                assertEquals(1, cursor.ready());
                same(list(list(1L, 2L)), cursor.take(1).values());
                cursor.fill(10);
                assertEquals(2, cursor.ready());
                same(list(list(3L, 4L), list(5L)), cursor.take(2).values());
            }
        }

        @Test
        void testEveryGroupOrRepeatedFieldIsAssembled() {
            assertTrue(Dremel.nested(schema(DATA + "nested_structs.rust.parquet")));
            assertTrue(Dremel.nested(schema(DATA + "list_columns.parquet")));
            assertTrue(Dremel.nested(schema(DATA + "old_list_structure.parquet")));
            assertTrue(Dremel.nested(schema(DATA + "repeated_no_annotation.parquet")));
            assertTrue(Dremel.nested(schema(DATA + "repeated_primitive_no_list.parquet")));
            // A repeated leaf alone, with no group anywhere, is still a list a row.
            assertTrue(Dremel.nested(List.of(SchemaElement.builder().name("schema").children(1).build(),
                    SchemaElement.builder().name("x").type(ParquetType.INT32).repetition(Repetition.REPEATED)
                            .build())));
            assertFalse(Dremel.nested(schema("iris.parquet")));
        }
    }

    /**
     * Legacy nested shapes: the Parquet backward-compatibility rules for LIST and MAP
     * (LogicalTypes.md). Expected values are what DuckDB reads.
     */
    @Nested
    class LegacyNestedShapes {

        /**
         * A field's name and type, and its children's, in angle brackets.
         */
        private static String shape(final Field field) {
            final var head = field.name() + ":" + field.type().label();
            return field.children().isEmpty() ? head
                    : head + "<" + String.join(",", field.children().stream().map(LegacyNestedShapes::shape)
                            .toList()) + ">";
        }

        @Test
        void testOldListStructureParquetReadsAListOfLists() {
            final var table = read(DATA + "old_list_structure.parquet");
            same(list(list(list(1L, 2L), list(3L, 4L))), values(table, "a"));
            assertEquals(List.of("a:list<array:list<array:int32>>"),
                    table.schema().fields().stream().map(LegacyNestedShapes::shape).toList());
        }

        @Test
        void testRepeatedNoAnnotationParquetKeepsItsNULLRows() {
            final var table = read(DATA + "repeated_no_annotation.parquet");
            same(list(map("id", 1L, "phoneNumbers", null), map("id", 2L, "phoneNumbers", null),
                    map("id", 3L, "phoneNumbers", map("phone", list())),
                    map("id", 4L, "phoneNumbers", map("phone", list(map("number", 5555555555L, "kind", null)))),
                    map("id", 5L, "phoneNumbers", map("phone", list(map("number", 1111111111L, "kind", "home")))),
                    map("id", 6L, "phoneNumbers", map("phone", list(map("number", 1111111111L, "kind", "home"),
                            map("number", 2222222222L, "kind", null),
                            map("number", 3333333333L, "kind", "mobile"))))),
                    new ArrayList<>(table.rows()));
            assertEquals(List.of("id:int32",
                    "phoneNumbers:struct<phone:list<phone:struct<number:int64,kind:string>>>"),
                    table.schema().fields().stream().map(LegacyNestedShapes::shape).toList());
        }

        @Test
        void testRepeatedPrimitiveNoListParquetTypesItsColumnsAsLists() {
            final var table = read(DATA + "repeated_primitive_no_list.parquet");
            assertEquals(List.of("Int32_list:list<Int32_list:int32>", "String_list:list<String_list:string>",
                    "group_of_lists:struct<Int32_list_in_group:list<Int32_list_in_group:int32>,"
                            + "String_list_in_group:list<String_list_in_group:string>>"),
                    table.schema().fields().stream().map(LegacyNestedShapes::shape).toList());
            same(list(list(0L, 1L, 2L, 3L), list(), list(4L), list(5L, 6L, 7L, 8L)), values(table, "Int32_list"));
            same(list(list("foo", "zero", "one", "two"), list("three"), list("four"),
                    list("five", "six", "seven", "eight")), values(table, "String_list"));
            same(list(map("Int32_list_in_group", list(), "String_list_in_group", list("three"))),
                    list(values(table, "group_of_lists").get(1)));
        }

        @Test
        void testReadAndReadBatchesAgreeOnEveryParquetTestingFixture() throws IOException {
            final List<String> files;
            try (var listed = Files.list(Chunks.root().resolve(DATA))) {
                files = listed.map(path -> path.getFileName().toString()).filter(name -> name.endsWith(".parquet"))
                        .sorted().toList();
            }
            final var uncapped = ScanOptions.builder().maxRows(null).maxBytes(null).build();
            for (final var name : files) {
                final var whole = read(DATA + name, uncapped);
                final List<Result<Table, ErrorDetails>> batches;
                try (var stream = READER.batches(LOCAL, file(DATA + name), 3, ScanOptions.defaults())) {
                    batches = stream.toList();
                }
                if (!whole.ok()) {
                    assertTrue(batches.stream().anyMatch(batch -> !batch.ok()), name);
                    continue;
                }
                final var tables = batches.stream().map(batch -> ok(batch)).toList();
                // As text, so a NaN equals itself.
                final var rows = new ArrayList<Object>();
                for (final var table : tables) {
                    rows.addAll(table.rows());
                }
                same(new ArrayList<>(whole.value().rows()), rows);
                final var shapes = whole.value().schema().fields().stream().map(LegacyNestedShapes::shape).toList();
                for (final var table : tables) {
                    assertEquals(shapes, table.schema().fields().stream().map(LegacyNestedShapes::shape).toList(),
                            name);
                }
            }
        }

        @Nested
        class AssemblyRules {

            private static SchemaElement element(final String name, final ParquetType type,
                    final Repetition repetition, final ConvertedType converted, final Integer children) {
                return SchemaElement.builder().name(name).type(type).repetition(repetition).converted(converted)
                        .children(children).build();
            }

            private static SchemaElement root() {
                return element("root", null, Repetition.REQUIRED, null, 1);
            }

            private static SchemaElement list(final String name) {
                return element(name, null, Repetition.OPTIONAL, ConvertedType.LIST, 1);
            }

            private static SchemaElement repeated(final String name, final int children) {
                return element(name, null, Repetition.REPEATED, null, children);
            }

            private static SchemaElement text(final String name, final Repetition repetition) {
                return element(name, ParquetType.BYTE_ARRAY, repetition, ConvertedType.UTF8, null);
            }

            /**
             * Three records: two elements, a NULL list and an empty list.
             */
            private static Dremel.Raw leaf(final List<Object> values, final int definition, final DataType type) {
                return new Dremel.Raw(values, new int[]{0, 1, 0, 0},
                        new int[]{definition, definition, 0, 1}, definition, 1, type);
            }

            private static List<Object> assemble(final List<SchemaElement> schema,
                    final Map<String, Dremel.Raw> leaves) {
                return dremel(schema, leaves).run().columns().getFirst().values();
            }

            /**
             * An assembler of {@code leaves} given by dotted path, each keyed as the reader keys it.
             */
            private static Dremel dremel(final List<SchemaElement> schema, final Map<String, Dremel.Raw> leaves) {
                final var keyed = new HashMap<String, Dremel.Raw>();
                leaves.forEach((path, raw) -> keyed.put(Tree.key(List.of(path.split("\\."))), raw));
                return new Dremel(schema, keyed);
            }

            @Test
            void testARepeatedPrimitiveInAListIsItsElement() {
                same(NestedTests.list(NestedTests.list(1L, 2L), null, NestedTests.list()), assemble(
                        List.of(root(), list("l"), element("element", ParquetType.INT32, Repetition.REPEATED,
                                null, null)),
                        Map.of("l.element", leaf(Arrays.asList(1L, 2L, null, null), 2, DataType.INT32))));
            }

            @Test
            void testARepeatedGroupOfSeveralFieldsIsTheElement() {
                final var schema = List.of(root(), list("l"), repeated("element", 2), text("str",
                        Repetition.REQUIRED), element("num", ParquetType.INT32, Repetition.REQUIRED, null, null));
                final var leaves = Map.of(
                        "l.element.str", leaf(Arrays.asList("a", "b", null, null), 2, DataType.STRING),
                        "l.element.num", leaf(Arrays.asList(1L, 2L, null, null), 2, DataType.INT32));
                same(NestedTests.list(NestedTests.list(map("str", "a", "num", 1L), map("str", "b", "num", 2L)),
                        null, NestedTests.list()), assemble(schema, leaves));
                final var field = dremel(schema, leaves).run().fields().getFirst();
                assertEquals("l:list<element:struct<str:string,num:int32>>", shape(field));
            }

            @ParameterizedTest
            @ValueSource(strings = {"array", "l_tuple"})
            void testAOneFieldGroupNamedIsTheElement(final String name) {
                same(NestedTests.list(NestedTests.list(map("str", "a"), map("str", "b")), null, NestedTests.list()),
                        assemble(List.of(root(), list("l"), repeated(name, 1), text("str", Repetition.REQUIRED)),
                                Map.of("l." + name + ".str", leaf(Arrays.asList("a", "b", null, null), 2,
                                        DataType.STRING))));
            }

            /**
             * A one-field group whose field is repeated is itself the element, a struct holding a list.
             */
            @Test
            void testAOneFieldGroupOfARepeatedFieldIsTheElement() {
                final var schema = List.of(root(), list("l"), repeated("element", 1), element("x", ParquetType.INT32,
                        Repetition.REPEATED, null, null));
                final var leaves = Map.of("l.element.x", new Dremel.Raw(Arrays.asList(1L, 2L, null, null),
                        new int[]{0, 2, 0, 0}, new int[]{3, 3, 0, 1}, 3, 2, DataType.INT32));
                same(NestedTests.list(NestedTests.list(map("x", NestedTests.list(1L, 2L))), null, NestedTests.list()),
                        assemble(schema, leaves));
                assertEquals("l:list<element:struct<x:list<x:int32>>>",
                        shape(dremel(schema, leaves).run().fields().getFirst()));
            }

            @Test
            void testAMapWithOnlyKeysIsAListOfItsKeys() {
                same(NestedTests.list(NestedTests.list(1L, 2L), null, NestedTests.list()), assemble(
                        List.of(root(), element("m", null, Repetition.OPTIONAL, ConvertedType.MAP, 1),
                                repeated("key_value", 1), element("key", ParquetType.INT32, Repetition.REQUIRED,
                                        null, null)),
                        Map.of("m.key_value.key", leaf(Arrays.asList(1L, 2L, null, null), 2, DataType.INT32))));
            }

            @Test
            void testAListWithoutARepeatedFieldIsCorrupt() {
                final var schema = List.of(root(), list("l"), element("element", ParquetType.INT32,
                        Repetition.REQUIRED, null, null));
                final var leaves = Map.of("l.element", new Dremel.Raw(List.of(1L), new int[]{0}, new int[]{1}, 1,
                        0, DataType.INT32));
                failsWith(Malformed.capture(() -> dremel(schema, leaves).run()), Kind.CORRUPT,
                        "Parquet LIST or MAP \"l\" must hold one repeated field");
            }

            @Test
            void testARecordThatStartsMidListIsCorrupt() {
                final var schema = List.of(root(), element("l", ParquetType.INT32, Repetition.REPEATED, null, null));
                final var leaves = Map.of("l", new Dremel.Raw(List.of(1L), new int[]{1}, new int[]{1}, 1, 1,
                        DataType.INT32));
                failsWith(Malformed.capture(() -> dremel(schema, leaves).run()), Kind.CORRUPT,
                        "Parquet column \"l\" starts with repetition level 1: a record that never started "
                                + "(corrupt levels)");
            }

            /**
             * A MAP's entries hold a key and a value, or only a key; more is CORRUPT.
             */
            @Test
            void testAMapOfThreeFieldsIsCorrupt() {
                final var schema = List.of(root(), element("m", null, Repetition.OPTIONAL, ConvertedType.MAP, 1),
                        repeated("key_value", 3), element("key", ParquetType.INT32, Repetition.REQUIRED, null, null),
                        element("a", ParquetType.INT32, Repetition.OPTIONAL, null, null),
                        element("b", ParquetType.INT32, Repetition.OPTIONAL, null, null));
                final var leaves = new HashMap<String, Dremel.Raw>();
                for (final var name : List.of("key", "a", "b")) {
                    leaves.put("m.key_value." + name, leaf(Arrays.asList(1L, 2L, null, null), 2, DataType.INT32));
                }
                failsWith(Malformed.capture(() -> dremel(schema, leaves).run()), Kind.CORRUPT,
                        "Parquet MAP \"m\" has 3 fields per entry");
            }

            @Test
            void testAnyOtherOneFieldGroupHoldsTheElement() {
                final var values = new Dremel.Raw(Arrays.asList("a", null, null, null), new int[]{0, 1, 0, 0},
                        new int[]{3, 2, 0, 1}, 3, 1, DataType.STRING);
                same(NestedTests.list(NestedTests.list("a", null), null, NestedTests.list()), assemble(
                        List.of(root(), list("l"), repeated("element", 1), text("str", Repetition.OPTIONAL)),
                        Map.of("l.element.str", values)));
            }
        }
    }

    /**
     * Selecting a nested column by name: a projection names top-level fields, and a nested one
     * is read through the full read's assembly from only the leaves under it. Expected values are what DuckDB reads.
     */
    @Nested
    class SelectingANestedColumnByName {

        private static final String NESTED = "delta/rs_nested/part-00000-f0bbe1b2-5536-49db-9966-992905254677-c000.snappy.parquet";

        private static String shape(final Field field) {
            return LegacyNestedShapes.shape(field);
        }

        private static List<Map<String, Object>> sql(final String query) {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                return ok(engine.execute(query)).rows();
            }
        }

        private static String path(final String name) {
            return Chunks.root().resolve(name).toString();
        }

        static Stream<Arguments> projections() {
            return Stream.of(
                    Arguments.of(DATA + "nested_lists.snappy.parquet", List.of("a"), 1),
                    Arguments.of(DATA + "nested_maps.snappy.parquet", List.of("b", "a"), 4),
                    Arguments.of(DATA + "repeated_primitive_no_list.parquet", List.of("Int32_list"), 1),
                    Arguments.of(DATA + "repeated_no_annotation.parquet", List.of("phoneNumbers"), 2),
                    Arguments.of(NESTED, List.of("info"), 2),
                    Arguments.of(NESTED, List.of("props", "id"), 3));
        }

        @Test
        void testSELECTANestedList() {
            same(list(map("a", list(list(list("a", "b"), list("c")), list(null, list("d")))),
                    map("a", list(list(list("a", "b"), list("c", "d")), list(null, list("e")))),
                    map("a", list(list(list("a", "b"), list("c", "d"), list("e")), list(null, list("f"))))),
                    new ArrayList<>(sql("SELECT a FROM '" + path(DATA + "nested_lists.snappy.parquet") + "'")));
        }

        @Test
        void testSELECTAStructAloneAndBesideAFlatColumn() {
            same(list(map("info", map("a", 1L, "b", "x")), map("info", null), map("info", map("a", 3L, "b", null))),
                    new ArrayList<>(sql("SELECT info FROM '" + path(NESTED) + "' ORDER BY id")));
            same(list(map("id", 1L, "info", map("a", 1L, "b", "x")), map("id", 2L, "info", null),
                    map("id", 3L, "info", map("a", 3L, "b", null))),
                    new ArrayList<>(sql("SELECT id, info FROM '" + path(NESTED) + "' ORDER BY id")));
        }

        @Test
        void testSELECTAMap() {
            same(list(map("props", map("k1", 1.5)), map("props", null), map("props", map())),
                    new ArrayList<>(sql("SELECT props FROM '" + path(NESTED) + "' ORDER BY id")));
            same(list(map("a", map(1L, true, 2L, false)), map("b", map(1L, true)), map("c", null), map("d", map()),
                    map("e", map(1L, true)), map("f", map(3L, true, 4L, false, 5L, true))),
                    sql("SELECT b, a FROM '" + path(DATA + "nested_maps.snappy.parquet") + "'").stream()
                            .map(row -> row.get("a")).toList());
        }

        @Test
        void testSELECTALegacyRepeatedPrimitive() {
            same(list(map("Int32_list", list(0L, 1L, 2L, 3L)), map("Int32_list", list()),
                    map("Int32_list", list(4L)), map("Int32_list", list(5L, 6L, 7L, 8L))),
                    new ArrayList<>(sql("SELECT Int32_list FROM '" + path(DATA
                            + "repeated_primitive_no_list.parquet") + "'")));
        }

        /**
         * Each projection, with the leaf columns it reads: the same rows, types and schema as an unprojected read.
         */
        @ParameterizedTest
        @MethodSource("projections")
        void testPathColumns(final String name, final List<String> columns, final int leaves) {
            final var whole = read(name);
            final var kept = whole.schema().fields().stream().filter(field -> columns.contains(field.name()))
                    .toList();
            final var rows = new ArrayList<Object>();
            for (final var row : whole.rows()) {
                final var out = new LinkedHashMap<String, Object>();
                for (final var field : kept) {
                    out.put(field.name(), row.get(field.name()));
                }
                rows.add(out);
            }
            final var shapes = kept.stream().map(SelectingANestedColumnByName::shape).toList();
            final var scan = ScanOptions.builder().projection(columns).build();
            var before = Counters.current().columns.get();
            final var table = ok(read(name, scan));
            assertEquals(leaves, Counters.current().columns.get() - before, "leaves read");
            same(rows, new ArrayList<>(table.rows()));
            assertEquals(shapes, table.schema().fields().stream().map(SelectingANestedColumnByName::shape).toList());
            before = Counters.current().columns.get();
            final List<Table> batches;
            try (var stream = READER.batches(LOCAL, file(name), 2, scan)) {
                batches = stream.map(batch -> ok(batch)).toList();
            }
            assertEquals(leaves, Counters.current().columns.get() - before, "leaves streamed");
            final var streamed = new ArrayList<Object>();
            for (final var batch : batches) {
                streamed.addAll(batch.rows());
                assertEquals(shapes, batch.schema().fields().stream().map(SelectingANestedColumnByName::shape)
                        .toList());
            }
            same(rows, streamed);
            final var schema = ok(READER.schema(LOCAL, file(name), scan));
            assertEquals(shapes, schema.fields().stream().map(SelectingANestedColumnByName::shape).toList());
        }

        @Test
        void testAnUnknownNameIsInvalid() {
            failsWith(read(NESTED, ScanOptions.builder().projection(List.of("info.a")).build()), Kind.INVALID,
                    "info.a");
        }
    }

    @Nested
    class NestedShredGuard {

        @Test
        void testMapWithoutAKeyValueStructChildIsInvalid() {
            // The common mistake: the key and value directly, with no struct around them.
            final var bad = Field.nested("m", DataType.MAP, List.of(Field.of("key", DataType.STRING, false),
                    Field.of("value", DataType.INT64))).withNullable(false);
            final var column = ok(ListColumn.of("m", DataType.MAP, List.of(map("a", 1L)), false));
            failsWith(write("guard.parquet", ok(Table.of("t", List.of(column), new Schema(List.of(bad))))),
                    Kind.INVALID,
                    "Parquet cannot write column \"m\": a MAP has one entries STRUCT of a key and a value");
            nothing("guard.parquet");
        }

        /**
         * The shredder's own guard, for a list of two children, which the schema takes.
         */
        @Test
        void testAListWithTwoChildrenIsInvalid() {
            final var bad = Field.nested("l", DataType.LIST, List.of(Field.of("a", DataType.INT64),
                    Field.of("b", DataType.INT64)));
            failsWith(write("two.parquet", one(bad, List.of(list(1L)))), Kind.INVALID,
                    "Parquet cannot write column \"l\": a LIST has one element field, and it has 2");
            nothing("two.parquet");
        }
    }

    /**
     * The shredder's other failures, each INVALID with nothing published.
     */
    @Nested
    class ShredFailures {

        @Test
        void testANullInARequiredNestedLeafIsInvalid() {
            final var field = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, false)));
            // Refused by the table itself (core's Columns.validate walks nested children), so no writer sees it.
            failsWith(Table.of("t", List.of(ok(ListColumn.of("s", DataType.STRUCT, List.of(map("a", null)), true))),
                    new Schema(List.of(field))), Kind.INVALID,
                    "Column s contains nulls but schema field s.a is declared non-nullable");
        }

        @Test
        void testAMapKeyIsRequiredWhateverItsField() {
            final var field = Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                    List.of(Field.of("key", DataType.STRING), Field.of("value", DataType.INT64)))));
            failsWith(write("key.parquet", one(field, List.of(map(null, 1L)))), Kind.INVALID,
                    "Parquet cannot write column \"m.key\": a MAP key is NOT NULL, and row 0 holds a NULL key");
            nothing("key.parquet");
        }

        @Test
        void testAValueOfTheWrongClassIsInvalid() {
            failsWith(write("class.parquet", one(Written.tags("l"), List.of("text"))), Kind.INVALID,
                    "Parquet cannot write column \"l\": it is LIST, and row 0 holds 'text'");
            final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64)));
            failsWith(write("class.parquet", one(struct, List.of(list(1L)))), Kind.INVALID,
                    "Parquet cannot write column \"s\": it is STRUCT, and row 0 holds");
            failsWith(write("class.parquet", one(Written.tags("l"), List.of(list("x")))), Kind.INVALID,
                    "Parquet cannot write column \"l.element\": it is");
            nothing("class.parquet");
        }

        @Test
        void testAnINT32LeafOutOfRangeIsInvalid() {
            final var field = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT32)));
            failsWith(write("wide.parquet", one(field, List.of(list(1L << 40)))), Kind.INVALID);
            nothing("wide.parquet");
        }
    }

    /**
     * What the nested writer writes, read back by this reader.
     */
    @Nested
    class Writes {

        /**
         * Every nested table written here reads back as the rows written, but the empty one: a nested file with no
         * row groups reads as an empty table.
         */
        @Test
        void testEveryNestedTableRoundTrips() {
            for (final var file : Written.nesteds()) {
                final var location = Written.write(directory, file);
                if (file.name().equals("empty.parquet")) {
                    // No row group: an empty table of the file's fields, as the read collects no batch.
                    final var empty = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
                    assertEquals(0, empty.size());
                    assertEquals(List.of("tags", "m"), empty.schema().names());
                    continue;
                }
                final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
                assertEquals(file.table().size(), back.size(), file.name());
                for (final var field : file.table().schema().fields()) {
                    same(file.table().column(field.name()).value().orElseThrow().values(), values(back, field.name()));
                }
            }
        }

        @Test
        void testAStreamedNestedFileReadsBackItsBatches() {
            final var location = Location.file(directory.resolve("stream.parquet").toString());
            final var sink = ok(new ParquetWriter(ParquetOptions.builder().rows(4).build()).open(LOCAL, location,
                    Written.NESTED));
            final var expected = new ArrayList<Object>();
            for (final var base : List.of(0L, 100L, 200L)) {
                final var batch = Written.nestedStream(base);
                expected.addAll(batch.column("tags").value().orElseThrow().values());
                ok(sink.write(batch));
            }
            ok(sink.close());
            final var back = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            same(expected, values(back, "tags"));
            assertEquals(3, ok(Footer.read(LOCAL, location)).groups().size());
        }

        /**
         * The schema written: a 3-level LIST, a MAP of required keys, field ids off the synthetic levels.
         */
        @Test
        void testTheSchemaElementsOfNestedFields() {
            final var location = Written.write(directory, Written.nesteds().stream()
                    .filter(file -> file.name().equals("types.parquet")).findFirst().orElseThrow());
            final var elements = ok(Footer.read(LOCAL, location)).schema();
            final var names = elements.stream().map(SchemaElement::name).toList();
            assertEquals(List.of("schema", "k", "b", "i8", "i16", "i32", "f32", "f64", "s", "bin", "d", "ts", "t",
                    "d9", "d18", "d38", "w", "list", "element", "m", "key_value", "key", "value", "list", "element"),
                    names);
            final var list = elements.get(names.indexOf("list"));
            assertEquals(Repetition.REPEATED, list.repetition());
            assertNull(list.id());
            assertEquals(5, elements.get(names.indexOf("w")).id());
            assertEquals(6, elements.get(names.indexOf("element")).id());
            final var key = elements.get(names.indexOf("key"));
            assertEquals(Repetition.REQUIRED, key.repetition());
            assertEquals(8, key.id());
            assertEquals(Repetition.REPEATED, elements.get(names.indexOf("key_value")).repetition());
            assertEquals(3, elements.get(names.indexOf("k")).id());
        }

        /**
         * The leaves of a nested column carry their dotted paths, and pages end where a record starts.
         */
        @Test
        void testPagesOfARepeatedLeafEndOnARecordBoundary() {
            final var location = Written.write(directory, Written.nesteds().stream()
                    .filter(file -> file.name().equals("big.parquet")).findFirst().orElseThrow());
            final var chunk = ok(Footer.read(LOCAL, location)).groups().getFirst().columns().getFirst().metadata();
            assertEquals(List.of("flags", "list", "element"), chunk.path());
            assertEquals(140_000, chunk.values());
            // 131,072 values end mid-record (18,724 records and four values); the page runs to the next record.
            final var counts = new ArrayList<Integer>();
            try (var input = ok(LOCAL.open(location))) {
                final var pages = new Pages(input, chunk.dataOffset(), chunk.compressed(), chunk.codec(), true,
                        ParquetOptions.defaults().page());
                for (var page = pages.next(); page != null; page = pages.next()) {
                    counts.add(page.header().data().values());
                }
            }
            assertEquals(List.of(131_075, 8_925), counts);
        }
    }
}
