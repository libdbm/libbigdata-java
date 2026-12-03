package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Schemas}: nested schemas, field-id preservation, the decimal schema mapping, every type both ways against
 * the reference schema JSON, nesting at depth, the version 3 types, each malformed form,
 * {@code reuse} and {@code same}, and both fixtures' schemas.
 */
class SchemaTests {

    /**
     * The reference schema JSON for {@link #every()}, but for {@code timestamptz}.
     */
    private static final String EVERY = "{\"type\":\"struct\",\"schema-id\":3,\"fields\":["
            + "{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"},"
            + "{\"id\":2,\"name\":\"tags\",\"required\":false,\"type\":{\"type\":\"list\",\"element-id\":3,"
            + "\"element-required\":false,\"element\":\"long\"}},"
            + "{\"id\":4,\"name\":\"m\",\"required\":false,\"type\":{\"type\":\"map\",\"key-id\":5,\"key\":\"string\","
            + "\"value-id\":6,\"value-required\":false,\"value\":\"int\"}},"
            + "{\"id\":7,\"name\":\"info\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":["
            + "{\"id\":8,\"name\":\"a\",\"required\":false,\"type\":\"long\"},"
            + "{\"id\":9,\"name\":\"b\",\"required\":false,\"type\":\"string\"}]}},"
            + "{\"id\":10,\"name\":\"d\",\"required\":false,\"type\":\"decimal(38,0)\"},"
            + "{\"id\":11,\"name\":\"t\",\"required\":false,\"type\":\"timestamptz\"},"
            + "{\"id\":12,\"name\":\"n\",\"required\":false,\"type\":\"string\"}]}";

    private static Schema every() {
        return new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64))),
                Field.nested("m", DataType.MAP, List.of(new Field("key_value", DataType.STRUCT, false, Map.of(), null,
                        List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT8)), null,
                        null, null))),
                Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                        Field.of("b", DataType.STRING))),
                Field.of("d", DataType.DECIMAL), Field.of("t", DataType.TIMESTAMP), Field.of("n", DataType.NULL)));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> json(final String text) {
        return (Map<String, Object>) ok(JSON.parse(text, true));
    }

    private static Result<Schema, ErrorDetails> parsed(final String fields) {
        return Malformed.capture(() -> Schemas.parse(json("{\"type\":\"struct\",\"fields\":" + fields + "}")));
    }

    private static Result<Schema, ErrorDetails> typed(final String type) {
        return parsed("[{\"id\":1,\"name\":\"c\",\"required\":false,\"type\":" + type + "}]");
    }

    @Test
    void testEveryTypeIsWritten() {
        final var built = Schemas.build(every(), 3, Map.of(), 0);
        assertEquals(EVERY, JSON.write(built.json()));
        final var ids = new ArrayList<String>();
        for (final var field : built.schema().fields()) {
            ids.add(field.name() + ":" + field.id() + field.children().stream().map(child -> child.name() + ":"
                    + child.id() + child.children().stream().map(inner -> inner.name() + ":" + inner.id()).toList())
                    .toList());
        }
        // The id-stamped schema: depth first, the key_value struct with no id.
        assertEquals(List.of("id:1[]", "tags:2[item:3[]]", "m:4[key_value:null[key:5, value:6]]",
                "info:7[a:8[], b:9[]]", "d:10[]", "t:11[]", "n:12[]"), ids);
        assertEquals("{id=1, tags=2, tags.element=3, m=4, m.key=5, m.value=6, info=7, info.a=8, info.b=9, d=10, "
                + "t=11, n=12}", Schemas.ids(built.json()).toString());
    }

    @Test
    void testEveryPrimitiveNameIsWritten() {
        final var expected = Map.ofEntries(Map.entry(DataType.BOOLEAN, "boolean"), Map.entry(DataType.INT8, "int"),
                Map.entry(DataType.INT16, "int"), Map.entry(DataType.INT32, "int"), Map.entry(DataType.INT64, "long"),
                Map.entry(DataType.FLOAT32, "float"), Map.entry(DataType.FLOAT64, "double"),
                Map.entry(DataType.STRING, "string"), Map.entry(DataType.BINARY, "binary"),
                Map.entry(DataType.DATE, "date"), Map.entry(DataType.TIMESTAMP, "timestamptz"),
                Map.entry(DataType.TIME, "time"), Map.entry(DataType.DECIMAL, "decimal(38,0)"),
                Map.entry(DataType.NULL, "string"));
        expected.forEach((type, name) -> assertEquals(name, Schemas.name(type, null, null), type.label()));
        assertEquals("decimal(9,2)", Schemas.name(DataType.DECIMAL, 9, 2));
    }

    @Test
    void testEveryPrimitiveIsRead() {
        final var expected = new LinkedHashMap<String, DataType>();
        expected.put("\"boolean\"", DataType.BOOLEAN);
        expected.put("\"int\"", DataType.INT32);
        expected.put("\"long\"", DataType.INT64);
        expected.put("\"float\"", DataType.FLOAT32);
        expected.put("\"double\"", DataType.FLOAT64);
        expected.put("\"date\"", DataType.DATE);
        expected.put("\"time\"", DataType.TIME);
        expected.put("\"timestamp\"", DataType.TIMESTAMP);
        expected.put("\"timestamptz\"", DataType.TIMESTAMP);
        expected.put("\"timestamp_ns\"", DataType.TIMESTAMP);
        expected.put("\"timestamptz_ns\"", DataType.TIMESTAMP);
        expected.put("\"string\"", DataType.STRING);
        expected.put("\"uuid\"", DataType.UUID);
        expected.put("\"binary\"", DataType.BINARY);
        expected.put("\"fixed[16]\"", DataType.BINARY);
        expected.forEach((type, core) -> assertEquals(core, ok(typed(type)).fields().getFirst().type(), type));
        final var decimal = ok(typed("\"decimal(10, 2)\"")).fields().getFirst();
        assertEquals(DataType.DECIMAL, decimal.type());
        assertEquals(10, decimal.precision());
        assertEquals(2, decimal.scale());
    }

    @Test
    void testRequiredIsTheInverseOfNullableAndIdsAreCarried() {
        final var schema = ok(parsed("[{\"id\":4,\"name\":\"a\",\"required\":true,\"type\":\"int\"},"
                + "{\"id\":5,\"name\":\"b\",\"type\":\"int\"},"
                + "{\"id\":6,\"name\":\"l\",\"required\":true,\"type\":{\"type\":\"list\",\"element-id\":7,"
                + "\"element-required\":true,\"element\":\"string\"}},"
                + "{\"id\":8,\"name\":\"m\",\"required\":false,\"type\":{\"type\":\"map\",\"key-id\":9,"
                + "\"key\":\"string\",\"value-id\":10,\"value-required\":true,\"value\":\"long\"}}]"));
        final var fields = schema.fields();
        assertFalse(fields.getFirst().nullable());
        assertTrue(fields.get(1).nullable());
        assertEquals(4, fields.getFirst().id());
        final var element = fields.get(2).children().getFirst();
        assertEquals("element", element.name());
        assertFalse(element.nullable());
        assertEquals(7, element.id());
        final var entry = fields.get(3).children().getFirst();
        assertEquals("key_value", entry.name());
        assertNull(entry.id());
        assertFalse(entry.nullable());
        assertEquals("key", entry.children().getFirst().name());
        assertFalse(entry.children().getFirst().nullable());
        assertEquals(9, entry.children().getFirst().id());
        assertEquals("value", entry.children().get(1).name());
        assertFalse(entry.children().get(1).nullable());
        assertEquals(10, entry.children().get(1).id());
    }

    @Test
    void testNestingAtDepthRoundTrips() {
        // A list of maps from a string to a struct holding a list of decimals.
        final var decimals = Field.nested("ds", DataType.LIST, List.of(Field.decimal("element", 9, 3)));
        final var value = Field.nested("value", DataType.STRUCT, List.of(decimals, Field.of("x", DataType.TIME,
                false)));
        final var entry = new Field("key_value", DataType.STRUCT, false, Map.of(), null,
                List.of(Field.of("key", DataType.STRING, false), value), null, null, null);
        final var schema = new Schema(List.of(Field.nested("deep", DataType.LIST, List.of(
                Field.nested("element", DataType.MAP, List.of(entry)))), Field.of("after", DataType.INT32)));
        final var built = Schemas.build(schema, 0, Map.of(), 0);
        assertEquals("{deep=1, deep.element=2, deep.element.key=3, deep.element.value=4, deep.element.value.ds=5, "
                + "deep.element.value.ds.element=6, deep.element.value.x=7, after=8}",
                Schemas.ids(built.json()).toString());
        final var back = Schemas.parse(built.json());
        final var map = back.fields().getFirst().children().getFirst();
        assertEquals(DataType.MAP, map.type());
        final var inner = map.children().getFirst().children().get(1);
        assertEquals(DataType.STRUCT, inner.type());
        assertEquals(4, inner.id());
        final var decimal = inner.children().getFirst().children().getFirst();
        assertEquals(DataType.DECIMAL, decimal.type());
        assertEquals(9, decimal.precision());
        assertEquals(3, decimal.scale());
        assertEquals(6, decimal.id());
        assertFalse(inner.children().get(1).nullable());
        assertEquals(DataType.TIME, inner.children().get(1).type());
        assertEquals(JSON.write(built.json()), JSON.write(Schemas.build(back, 0, Schemas.ids(built.json()), 8)
                .json()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"variant", "geometry", "geography", "unknown", "interval", "geometry(srid:4326)"})
    void testAVersion3OrUnknownTypeIsUnsupportedNamingTheColumn(final String type) {
        failsWith(parsed("[{\"id\":1,\"name\":\"s\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":"
                + "[{\"id\":2,\"name\":\"v\",\"required\":false,\"type\":\"" + type + "\"}]}}]"), Kind.UNSUPPORTED,
                "Unsupported Iceberg type \"" + type + "\" for column \"s.v\"");
    }

    /**
     * A decimal or fixed without its parameters is malformed metadata.
     */
    @ParameterizedTest
    @ValueSource(strings = {"decimal", "decimal(10)", "decimal(10,", "fixed", "fixed[x]", "fixed[]"})
    void testAMalformedDecimalOrFixedIsCorruptNamingTheColumn(final String type) {
        failsWith(parsed("[{\"id\":1,\"name\":\"s\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":"
                + "[{\"id\":2,\"name\":\"v\",\"required\":false,\"type\":\"" + type + "\"}]}}]"), Kind.CORRUPT,
                "Malformed Iceberg type \"" + type + "\" for column \"s.v\"");
    }

    @Test
    void testUnsupportedPathsNameListElementsAndMapValues() {
        failsWith(typed("{\"type\":\"list\",\"element-id\":2,\"element\":\"variant\"}"), Kind.UNSUPPORTED,
                "Unsupported Iceberg type \"variant\" for column \"c.element\"");
        failsWith(typed("{\"type\":\"map\",\"key-id\":2,\"key\":\"string\",\"value-id\":3,\"value\":\"unknown\"}"),
                Kind.UNSUPPORTED, "Unsupported Iceberg type \"unknown\" for column \"c.value\"");
        failsWith(typed("{\"type\":\"map\",\"key-id\":2,\"key\":\"geography\",\"value-id\":3,\"value\":\"int\"}"),
                Kind.UNSUPPORTED, "Unsupported Iceberg type \"geography\" for column \"c.key\"");
    }

    @Test
    void testEachMalformedFormIsCorrupt() {
        failsWith(typed("{\"type\":\"array\"}"), Kind.CORRUPT,
                "Malformed Iceberg type {\"type\":\"array\"} for column \"c\"");
        failsWith(typed("7"), Kind.CORRUPT, "Malformed Iceberg type 7 for column \"c\"");
        failsWith(typed("null"), Kind.CORRUPT, "Malformed Iceberg type null for column \"c\"");
        failsWith(typed("\"decimal(39,0)\""), Kind.CORRUPT, "Invalid decimal(39,0)");
        failsWith(parsed("{}"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"fields\" is not a list in the table schema");
        failsWith(parsed("[3]"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"fields\" holds 3, not an object, in the table schema");
        failsWith(parsed("[{\"id\":1,\"name\":2,\"type\":\"int\"}]"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"name\" is not text in the table schema");
        failsWith(parsed("[{\"id\":\"1\",\"name\":\"a\",\"type\":\"int\"}]"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"id\" is not an integer in the table schema");
        failsWith(parsed("[{\"id\":4294967296,\"name\":\"a\",\"type\":\"int\"}]"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"id\" is not a 32-bit integer in the table schema");
        failsWith(parsed("[{\"id\":1,\"name\":\"a\",\"required\":\"yes\",\"type\":\"int\"}]"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"required\" is not a boolean in the table schema");
        failsWith(typed("{\"type\":\"list\",\"element-id\":2,\"element-required\":1,\"element\":\"int\"}"),
                Kind.CORRUPT, "Malformed Iceberg metadata: \"element-required\" is not a boolean in the table schema");
        failsWith(typed("{\"type\":\"struct\",\"fields\":\"x\"}"), Kind.CORRUPT,
                "Malformed Iceberg metadata: \"fields\" is not a list in the table schema");
        failsWith(parsed("[{\"id\":1,\"name\":\"a\",\"type\":\"int\"},{\"id\":1,\"name\":\"b\",\"type\":\"int\"}]"),
                Kind.CORRUPT, "Malformed Iceberg schema: duplicate field id 1 (at \"b\")");
        failsWith(typed("{\"type\":\"list\",\"element-id\":1,\"element\":\"int\"}"), Kind.CORRUPT,
                "Malformed Iceberg schema: duplicate field id 1 (at \"c.element\")");
        failsWith(parsed("[{\"id\":1,\"name\":\"a\",\"type\":\"int\"},{\"id\":2,\"name\":\"a\",\"type\":\"int\"}]"),
                Kind.CORRUPT, "Malformed Iceberg schema: Duplicate field name: a");
        failsWith(Malformed.capture(() -> Schemas.ids(json("{\"fields\":[{\"name\":\"a\",\"type\":\"int\"}]}"))),
                Kind.CORRUPT, "Malformed Iceberg metadata: \"id\" is absent in the table schema");
    }

    @Test
    void testReuseKeepsTheIdsOfUnchangedColumnsAndRenumbersChangedOnes() {
        final var current = Schemas.build(every(), 0, Map.of(), 0).json();
        final var incoming = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.STRING))),
                Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                        Field.of("b", DataType.STRING))),
                Field.of("z", DataType.STRING)));
        final var reuse = Schemas.reuse(current, incoming);
        // tags changed its element type, so its ids go; m was dropped, so its ids stay unused.
        assertEquals("{id=1, m=4, m.key=5, m.value=6, info=7, info.a=8, info.b=9, d=10, t=11, n=12}",
                reuse.toString());
        assertEquals("{\"type\":\"struct\",\"schema-id\":1,\"fields\":["
                + "{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"},"
                + "{\"id\":13,\"name\":\"tags\",\"required\":false,\"type\":{\"type\":\"list\",\"element-id\":14,"
                + "\"element-required\":false,\"element\":\"string\"}},"
                + "{\"id\":7,\"name\":\"info\",\"required\":false,\"type\":{\"type\":\"struct\",\"fields\":["
                + "{\"id\":8,\"name\":\"a\",\"required\":false,\"type\":\"long\"},"
                + "{\"id\":9,\"name\":\"b\",\"required\":false,\"type\":\"string\"}]}},"
                + "{\"id\":15,\"name\":\"z\",\"required\":false,\"type\":\"string\"}]}",
                JSON.write(Schemas.build(incoming, 1, reuse, 12).json()));
    }

    @Test
    void testReuseComparesTypesWhateverTheirKeyOrder() {
        final var current = json("{\"type\":\"struct\",\"fields\":[{\"id\":5,\"name\":\"l\",\"required\":false,"
                + "\"type\":{\"element\":\"long\",\"element-required\":false,\"element-id\":6,\"type\":\"list\"}}]}");
        final var incoming = new Schema(List.of(Field.nested("l", DataType.LIST,
                List.of(Field.of("element", DataType.INT64)))));
        assertEquals("{l=5, l.element=6}", Schemas.reuse(current, incoming).toString());
    }

    @Test
    void testSameComparesStructureNotIdsOrNullability() {
        final var committed = Schemas.build(every(), 0, Map.of(), 0).json();
        assertTrue(Schemas.same(committed, Set.of(), every()));
        // Nullability at any depth is decided by the rows.
        final var loose = new Schema(every().fields().stream().map(field -> field.withNullable(true)).toList());
        assertTrue(Schemas.same(committed, Set.of(), loose));
        // Ids and key order are not structure.
        final var foreign = json("{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"type\":\"long\","
                + "\"required\":false,\"name\":\"id\",\"id\":21},{\"id\":30,\"name\":\"tags\",\"required\":true,"
                + "\"type\":{\"element\":\"long\",\"element-required\":true,\"element-id\":99,\"type\":\"list\"}}]}");
        assertTrue(Schemas.same(foreign, Set.of(), new Schema(every().fields().subList(0, 2))));
        // INT8 and INT16 write as int.
        final var narrow = json("{\"fields\":[{\"id\":1,\"name\":\"a\",\"required\":false,\"type\":\"int\"}]}");
        assertTrue(Schemas.same(narrow, Set.of(), new Schema(List.of(Field.of("a", DataType.INT8)))));
    }

    @Test
    void testSameRefusesADifferentStructure() {
        final var committed = Schemas.build(every(), 0, Map.of(), 0).json();
        final var fields = every().fields();
        assertFalse(Schemas.same(committed, Set.of(), new Schema(fields.subList(0, 6))));
        assertFalse(Schemas.same(committed, Set.of(), new Schema(List.of(fields.get(1), fields.getFirst(),
                fields.get(2), fields.get(3), fields.get(4), fields.get(5), fields.get(6)))));
        final var renamed = new ArrayList<>(fields);
        renamed.set(3, Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                Field.of("c", DataType.STRING))));
        assertFalse(Schemas.same(committed, Set.of(), new Schema(renamed)));
        final var retyped = new ArrayList<>(fields);
        retyped.set(1, Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT32))));
        assertFalse(Schemas.same(committed, Set.of(), new Schema(retyped)));
        final var rescaled = new ArrayList<>(fields);
        rescaled.set(4, Field.decimal("d", 38, 1));
        assertFalse(Schemas.same(committed, Set.of(), new Schema(rescaled)));
        final var flattened = new ArrayList<>(fields);
        flattened.set(2, Field.of("m", DataType.STRING));
        assertFalse(Schemas.same(committed, Set.of(), new Schema(flattened)));
        // The Iceberg type is compared parsed: a fixed takes BINARY, a zoneless timestamp TIMESTAMP (WriterTests),
        // and a uuid STRING, the form core holds it in (UUIDTests).
        for (final var type : List.of("uuid", "fixed[16]")) {
            final var table = json("{\"fields\":[{\"id\":1,\"name\":\"a\",\"required\":false,\"type\":\"" + type
                    + "\"}]}");
            final var core = Schemas.parse(table).fields().getFirst().type();
            assertTrue(Schemas.same(table, Set.of(), new Schema(List.of(Field.of("a", core)))), type);
        }
        failsWith(Malformed.capture(() -> Schemas.same(json("{\"fields\":[{\"id\":1,\"name\":\"a\",\"type\":"
                + "\"variant\"}]}"), Set.of(), every())), Kind.UNSUPPORTED,
                "Unsupported Iceberg type \"variant\" for column \"a\"");
    }

    @Test
    void testBothFixturesSchemasParse() throws IOException {
        for (final var name : List.of("pyiceberg_written/metadata/00002-8dde982a-9ed0-4db0-9ca2-f9515bb62f64."
                + "metadata.json", "spark_deletes/metadata/v4.metadata.json")) {
            final String text;
            try (InputStream input = SchemaTests.class.getResourceAsStream(name)) {
                text = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            }
            final var schemas = (List<?>) json(text).get("schemas");
            final var schema = Schemas.parse((Map<?, ?>) schemas.getFirst());
            final var expected = name.startsWith("spark")
                    ? List.of("id:int64:1", "name:string:2", "p:int64:3") : List.of("id:int64:1", "name:string:2");
            assertEquals(expected, schema.fields().stream().map(field -> field.name() + ":" + field.type() + ":"
                    + field.id()).toList(), name);
            assertTrue(schema.fields().stream().allMatch(Field::nullable));
            assertTrue(Schemas.same((Map<?, ?>) schemas.getFirst(), Set.of(), schema));
        }
    }

    @Nested
    class NestedSchema {

        private final Schema schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64))),
                Field.nested("info", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                        Field.of("b", DataType.STRING)))));

        @Test
        void testBuildEmitsNestedTypeObjectsWithFieldIds() {
            final var built = Schemas.build(schema, 0, Map.of(), 0);
            final var fields = (List<?>) built.json().get("fields");
            assertEquals("long", ((Map<?, ?>) fields.getFirst()).get("type"));
            final var tags = (Map<?, ?>) ((Map<?, ?>) fields.get(1)).get("type");
            assertEquals("list", tags.get("type"));
            assertTrue(tags.containsKey("element-id"));
            assertEquals("struct", ((Map<?, ?>) ((Map<?, ?>) fields.get(2)).get("type")).get("type"));
            // The data-file id-schema carries matching nested ids.
            assertEquals(((Map<?, ?>) fields.get(1)).get("id"), built.schema().fields().get(1).id());
            assertNotNull(built.schema().fields().get(1).children().getFirst().id());
        }

        @Test
        void testFromJsonRoundTripsTheNestedShape() {
            final var back = Schemas.parse(Schemas.toJSON(schema));
            assertEquals(DataType.LIST, back.fields().get(1).type());
            assertEquals(DataType.INT64, back.fields().get(1).children().getFirst().type());
            assertEquals(DataType.STRUCT, back.fields().get(2).type());
            assertEquals(List.of("a", "b"), back.fields().get(2).children().stream().map(Field::name).toList());
        }
    }

    @Nested
    class FieldIdPreservation {

        @Test
        void testBuildReusesExistingIdsAndAssignsFreshOnesForNewFields() {
            final var schema = new Schema(List.of(Field.of("a", DataType.INT64), Field.of("b", DataType.STRING),
                    Field.of("c", DataType.INT64)));
            final var built = Schemas.build(schema, 0, Map.of("a", 10, "b", 20), 0);
            final var ids = new LinkedHashMap<String, Integer>();
            built.schema().fields().forEach(field -> ids.put(field.name(), field.id()));
            assertEquals(10, ids.get("a"));
            assertEquals(20, ids.get("b"));
            // max(existing)+1, no collision
            assertEquals(21, ids.get("c"));
        }

        @Test
        void testIdMapRoundTripsTheIdsBuildAssigned() {
            final var schema = new Schema(List.of(Field.of("x", DataType.INT64)));
            final var json = Schemas.build(schema, 0, Map.of("x", 7), 0).json();
            assertEquals(7, Schemas.ids(json).get("x"));
        }
    }

    @Nested
    class DecimalSchemaMapping {

        @Test
        void testIcebergSchemaEmitsParsesDecimalPS() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.decimal("amt", 12, 4)));
            final var json = Schemas.toJSON(schema);
            assertEquals("decimal(12,4)", ((Map<?, ?>) ((List<?>) json.get("fields")).get(1)).get("type"));
            final var field = Schemas.parse(json).fields().get(1);
            assertEquals(DataType.DECIMAL, field.type());
            assertEquals(12, field.precision());
            assertEquals(4, field.scale());
        }
    }
}
