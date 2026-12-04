package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Schemas}: field metadata surviving a schema round trip, the decimal schema mapping, every type both ways
 * against the reference output, nesting at depth, the aliases, {@code sameStructure} and {@code carry}, each
 * unsupported type refused, each malformed form, and every fixture's {@code schemaString}.
 */
class SchemaTests {

    /**
     * The reference schema JSON of {@link #every()}.
     */
    private static final String EVERY = "{\"type\":\"struct\",\"fields\":["
            + "{\"name\":\"int8\",\"type\":\"byte\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"int16\",\"type\":\"short\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"int32\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"int64\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}},"
            + "{\"name\":\"float32\",\"type\":\"float\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"float64\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"boolean\",\"type\":\"boolean\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"string\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"binary\",\"type\":\"binary\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"date\",\"type\":\"date\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"timestamp\",\"type\":\"timestamp\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"d\",\"type\":\"decimal(12,4)\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"dd\",\"type\":\"decimal(38,0)\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"s\",\"type\":{\"type\":\"struct\",\"fields\":["
            + "{\"name\":\"a\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}},"
            + "{\"name\":\"l\",\"type\":{\"type\":\"array\",\"elementType\":\"string\",\"containsNull\":false},"
            + "\"nullable\":true,\"metadata\":{}}]},\"nullable\":true,\"metadata\":{\"comment\":\"x\",\"n\":1}},"
            + "{\"name\":\"m\",\"type\":{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":{\"type\":\"array\","
            + "\"elementType\":\"decimal(5,2)\",\"containsNull\":true},\"valueContainsNull\":true},\"nullable\":false,"
            + "\"metadata\":{}}]}";

    private static final String A = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":true,\"metadata\":{\"comment\":\"k\"}},{\"name\":\"v\",\"type\":\"string\","
            + "\"nullable\":true,\"metadata\":{}}]}";

    private static final String B = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,"
            + "\"metadata\":{}},{\"name\":\"w\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}";

    private static final String C = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":false,\"metadata\":{}},{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,"
            + "\"metadata\":{\"x\":\"y\"}}]}";

    private static final String D = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":true},{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}";

    private static Schema every() {
        final var metadata = new LinkedHashMap<String, Object>();
        metadata.put("comment", "x");
        metadata.put("n", 1L);
        final var fields = new ArrayList<Field>();
        for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64,
                DataType.FLOAT32, DataType.FLOAT64, DataType.BOOLEAN, DataType.STRING, DataType.BINARY, DataType.DATE,
                DataType.TIMESTAMP)) {
            fields.add(Field.of(type.name().toLowerCase(), type, type != DataType.INT64));
        }
        fields.add(Field.decimal("d", 12, 4));
        fields.add(Field.of("dd", DataType.DECIMAL));
        fields.add(Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT32, false),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.STRING, false)))))
                .withMetadata(metadata));
        fields.add(Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING, false),
                Field.nested("value", DataType.LIST, List.of(Field.decimal("element", 5, 2)))))
                .withNullable(false))).withNullable(false));
        return new Schema(fields);
    }

    /**
     * A field as the reference printed it: {@code name:type[!][(p,s)][metadata][<children>]}.
     */
    private static String show(final Field field) {
        final var metadata = field.metadata().isEmpty() ? "" : new TreeMap<>(field.metadata()).entrySet().stream()
                .map(entry -> entry.getKey() + ": " + entry.getValue()).collect(Collectors.joining(", ", "{", "}"));
        final var children = field.children().isEmpty() ? ""
                : field.children().stream().map(SchemaTests::show).collect(Collectors.joining(",", "<", ">"));
        return field.name() + ":" + field.type().name().toLowerCase() + (field.nullable() ? "" : "!")
                + (field.precision() == null ? "" : "(" + field.precision() + "," + field.scale() + ")") + metadata
                + children;
    }

    private static String show(final Schema schema) {
        return schema.fields().stream().map(SchemaTests::show).collect(Collectors.joining(" "));
    }

    private static Schema parse(final String text) {
        return ok(Malformed.capture(() -> Schemas.fromJSON(text)));
    }

    private static String single(final String type) {
        return "{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":" + type + "}]}";
    }

    @Nested
    class TablePropertiesFieldMetadata {

        @Test
        void testSurvivesASchemaRoundTrip() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false)
                    .withMetadata(Map.of("comment", "the key"))));
            final var back = parse(Schemas.toJSON(schema));
            assertEquals(Map.of("comment", "the key"), back.fields().getFirst().metadata());
        }
    }

    @Nested
    class DecimalSchemaMapping {

        @Test
        void testDeltaSchemaStringEmitsParsesDecimalPS() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.decimal("amt", 12, 4)));
            final var json = Schemas.toJSON(schema);
            assertTrue(json.contains("\"decimal(12,4)\""));
            final var field = parse(json).fields().get(1);
            assertEquals(DataType.DECIMAL, field.type());
            assertEquals(12, field.precision());
            assertEquals(4, field.scale());
        }
    }

    @Nested
    class Mapping {

        @Test
        void testEveryTypeIsWritten() {
            assertEquals(EVERY, Schemas.toJSON(every()));
        }

        @Test
        void testEveryTypeIsRead() {
            assertEquals("int8:int8 int16:int16 int32:int32 int64:int64! float32:float32 float64:float64 "
                    + "boolean:boolean string:string binary:binary date:date timestamp:timestamp "
                    + "d:decimal(12,4) dd:decimal(38,0) s:struct{comment: x, n: 1}<a:int32!,"
                    + "l:list<element:string!>> m:map!<key_value:struct!<key:string!,value:list<element:"
                    + "decimal(5,2)>>>", show(parse(EVERY)));
        }

        @Test
        void testTheAliases() {
            final var text = "{\"type\":\"struct\",\"fields\":[{\"name\":\"a\",\"type\":\"tinyint\"},{\"name\":\"b\","
                    + "\"type\":\"smallint\",\"nullable\":false},{\"name\":\"c\",\"type\":\"int\"},{\"name\":\"d\","
                    + "\"type\":\"bigint\"},{\"name\":\"e\",\"type\":\"timestamp_ntz\"},{\"name\":\"f\",\"type\":"
                    + "\"decimal\"},{\"name\":\"g\",\"type\":\"decimal(38, 18)\"},{\"name\":\"h\",\"type\":{\"type\":"
                    + "\"array\",\"elementType\":\"long\"}},{\"name\":\"i\",\"type\":{\"type\":\"map\",\"keyType\":"
                    + "\"string\",\"valueType\":\"date\",\"valueContainsNull\":false}}]}";
            assertEquals("a:int8 b:int16! c:int32 d:int64 e:timestamp{parquet.local: true} f:decimal(38,0) "
                    + "g:decimal(38,18) "
                    + "h:list<element:int64> i:map<key_value:struct!<key:string!,value:date!>>", show(parse(text)));
        }

        @Test
        void testNestedAtDepth() {
            var type = "\"long\"";
            for (var i = 0; i < 20; i++) {
                type = i % 3 == 0 ? "{\"type\":\"array\",\"elementType\":" + type + ",\"containsNull\":false}"
                        : i % 3 == 1 ? "{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":" + type + "}"
                                : "{\"type\":\"struct\",\"fields\":[{\"name\":\"f\",\"type\":" + type + "}]}";
            }
            final var text = single(type);
            final var schema = parse(text);
            // Written back and read again, the structure is unchanged.
            assertTrue(Schemas.sameStructure(Schemas.toJSON(schema), Schemas.toJSON(parse(Schemas.toJSON(schema)))));
            var field = schema.fields().getFirst();
            var depth = 0;
            while (!field.children().isEmpty()) {
                field = field.type() == DataType.MAP ? field.children().getFirst().children().get(1)
                        : field.children().getFirst();
                depth++;
            }
            assertEquals(DataType.INT64, field.type());
            assertEquals(20, depth);
        }

        @Test
        void testTypeNames() {
            assertEquals("decimal(38,0)", Schemas.typeName(DataType.DECIMAL, null, null));
            assertEquals("decimal(7,0)", Schemas.typeName(DataType.DECIMAL, 7, null));
            // A type Delta has no name for is refused.
            failsWith(Malformed.capture(() -> Schemas.typeName(DataType.NULL, null, null)), Kind.UNSUPPORTED,
                    "Delta has no type for a null column");
            failsWith(Malformed.capture(() -> Schemas.typeName(DataType.TIME, null, null)), Kind.UNSUPPORTED,
                    "Delta has no type for a time column");
        }
    }

    @Nested
    class Structure {

        @Test
        void testSameStructureIgnoresMetadata() {
            // Nullability is decided by the rows (Commits.check), so it is not structure.
            assertTrue(Schemas.sameStructure(A, C));
            assertTrue(Schemas.sameStructure(C, A));
            assertTrue(Schemas.sameStructure(A, D));
            assertTrue(Schemas.sameStructure(A, A.replace("\"comment\":\"k\"", "\"comment\":\"other\"")));
            assertFalse(Schemas.sameStructure(A, B));
        }

        @Test
        void testCarry() {
            assertEquals("{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,"
                    + "\"metadata\":{\"comment\":\"k\"}},{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,"
                    + "\"metadata\":{}},{\"name\":\"w\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}",
                    Schemas.carry(A, B));
            // A changed column keeps its own (absent) metadata, and a column with its own keeps it.
            assertEquals(C, Schemas.carry(A, C));
            // A field with no metadata member gains it at the end.
            assertEquals("{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,"
                    + "\"metadata\":{\"comment\":\"k\"}},{\"name\":\"v\",\"type\":\"string\",\"nullable\":true,"
                    + "\"metadata\":{}}]}", Schemas.carry(A, D));
        }

        @Test
        void testMalformedStructure() {
            failsWith(Malformed.capture(() -> Schemas.sameStructure(A, "{")), Kind.CORRUPT);
            failsWith(Malformed.capture(() -> Schemas.carry("[]", A)), Kind.CORRUPT,
                    "Malformed Delta schema: the schema is not a JSON object");
            failsWith(Malformed.capture(() -> Schemas.carry(A, "{\"fields\":[1]}")), Kind.CORRUPT,
                    "Malformed Delta schema: a field is not a JSON object (got 1)");
        }
    }

    @Nested
    class Failures {

        @Test
        void testAnUnknownObjectTypeIsCorrupt() {
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("{\"type\":\"udt\"}"))), Kind.CORRUPT,
                    "Unknown Delta type {\"type\":\"udt\"}");
        }

        @Test
        void testAnUnknownPrimitiveIsUnsupported() {
            // Each type this library cannot read is UNSUPPORTED, naming the column.
            for (final var name : List.of("variant", "void", "interval", "interval day to second", "char(3)",
                    "varchar(5)", "timestamp_ltz", "geometry", "String")) {
                failsWith(Malformed.capture(() -> Schemas.fromJSON(single("\"" + name + "\""))), Kind.UNSUPPORTED,
                        "Unsupported Delta type \"" + name + "\" for column \"x\"");
            }
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"type\":\"struct\",\"fields\":[{\"name\":\"s\","
                    + "\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"t\",\"type\":{\"type\":\"array\","
                    + "\"elementType\":\"void\"}}]}}]}")), Kind.UNSUPPORTED, "for column \"s.t.element\"");
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("{\"type\":\"map\",\"keyType\":\"variant\","
                    + "\"valueType\":\"long\"}"))), Kind.UNSUPPORTED, "for column \"x.key\"");
        }

        @Test
        void testAnInvalidDecimalIsCorrupt() {
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("\"decimal(39,2)\""))), Kind.CORRUPT,
                    "Invalid decimal(39,2)");
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("\"decimal(5,6)\""))), Kind.CORRUPT,
                    "Invalid decimal(5,6)");
        }

        @Test
        void testAMalformedSchemaIsCorrupt() {
            // A type that is neither a name nor an object is CORRUPT, as is a field with no type.
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("7"))), Kind.CORRUPT, "Unknown Delta type 7");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"type\":\"struct\",\"fields\":[{\"name\":\"x\"}]}")),
                    Kind.CORRUPT, "Unknown Delta type null");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("not json")), Kind.CORRUPT);
            failsWith(Malformed.capture(() -> Schemas.fromJSON("[]")), Kind.CORRUPT,
                    "Malformed Delta schema: the schema is not a JSON object (got [])");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{}")), Kind.CORRUPT,
                    "Malformed Delta schema: \"fields\" is not a list (got null)");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"fields\":[{\"name\":1}]}")), Kind.CORRUPT,
                    "Malformed Delta schema: a field's \"name\" is not a string (got 1)");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"fields\":[{\"name\":\"x\",\"type\":\"long\","
                    + "\"nullable\":\"yes\"}]}")), Kind.CORRUPT, "\"nullable\" is not a boolean (got \"yes\")");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"fields\":[{\"name\":\"x\",\"type\":\"long\","
                    + "\"metadata\":[]}]}")), Kind.CORRUPT, "the metadata of field \"x\" is not a JSON object");
            failsWith(Malformed.capture(() -> Schemas.fromJSON(single("{\"type\":\"struct\",\"fields\":3}"))),
                    Kind.CORRUPT, "\"fields\" is not a list (got 3)");
            failsWith(Malformed.capture(() -> Schemas.fromJSON("{\"fields\":[{\"name\":\"x\",\"type\":\"long\"},"
                    + "{\"name\":\"x\",\"type\":\"long\"}]}")), Kind.CORRUPT, "Duplicate field name: x");
        }
    }

    @Nested
    class Fixtures {

        /**
         * Every {@code schemaString} of a table's JSON commits, or, with none, of its Parquet checkpoints.
         */
        private static List<String> schemas(final Path table) throws IOException {
            final var schemas = new ArrayList<String>();
            try (var logs = Files.list(table.resolve("_delta_log"))) {
                for (final var log : logs.sorted().toList()) {
                    final var name = log.getFileName().toString();
                    if (name.matches("\\d{20}\\.json")) {
                        for (final var line : Files.readAllLines(log)) {
                            if (ok(Malformed.capture(() -> Actions.parse(line)))
                                    .orElse(null) instanceof Metadata metadata) {
                                schemas.add(metadata.schema());
                            }
                        }
                    } else if (schemas.isEmpty() && name.endsWith(".checkpoint.parquet")) {
                        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(new LocalStorage(),
                                Location.file(log.toString()), ScanOptions.defaults()));
                        final var column = read.column("metaData").value().orElseThrow();
                        for (var row = 0; row < column.size(); row++) {
                            if (column.value(row) instanceof Map<?, ?> metadata
                                    && metadata.get("schemaString") instanceof String text) {
                                schemas.add(text);
                            }
                        }
                    }
                }
            }
            return schemas;
        }

        @Test
        void testEveryFixtureSchemaStringParses() throws IOException, URISyntaxException {
            final var base = Path.of(Objects.requireNonNull(SchemaTests.class.getResource("README.md")).toURI())
                    .getParent();
            final var expected = new TreeMap<String, String>(Map.of(
                    "libbigdata_written", "id:int64! name:string!",
                    "spark_written", "id:int64 name:string",
                    "spark4_written", "id:int64 name:string",
                    "spark4_row_groups", "id:int64 name:string",
                    "rs_checkpoint", "id:int64 name:string part:string",
                    "rs_multipart", "id:int64 name:string part:string",
                    "rs_cleaned", "id:int64 name:string",
                    "rs_nested", "id:int64 info:struct<a:int32,b:string> tags:list<element:int64> "
                            + "props:map<key_value:struct!<key:string!,value:float64>>"));
            final var found = new TreeMap<String, String>();
            for (final var table : expected.keySet()) {
                for (final var text : schemas(base.resolve(table))) {
                    final var shown = show(parse(text));
                    // The last schema of a table is its current one.
                    found.put(table, shown);
                }
            }
            assertEquals(expected, found);
        }
    }
}
