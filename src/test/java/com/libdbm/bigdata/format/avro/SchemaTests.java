package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.avro.internal.Definition;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Type.Array;
import com.libdbm.bigdata.format.avro.internal.Type.Enumeration;
import com.libdbm.bigdata.format.avro.internal.Type.Fixed;
import com.libdbm.bigdata.format.avro.internal.Type.Mapping;
import com.libdbm.bigdata.format.avro.internal.Type.Member;
import com.libdbm.bigdata.format.avro.internal.Type.Primitive;
import com.libdbm.bigdata.format.avro.internal.Type.Reference;
import com.libdbm.bigdata.format.avro.internal.Type.Struct;
import com.libdbm.bigdata.format.avro.internal.Type.Union;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The schema parser: nesting, named types and namespaces.
 */
class SchemaTests {

    private static Definition parse(final String json) {
        return ok(Parser.parse(json));
    }

    private static void corrupt(final String json, final String message) {
        failsWith(Parser.parse(json), Kind.CORRUPT, message);
    }

    @Nested
    class CollectionCardinality {

        @Nested
        class SchemaNesting {

            private static String nested(final int depth) {
                return "{\"type\":\"array\",\"items\":".repeat(depth) + "\"null\"" + "}".repeat(depth);
            }

            @Test
            void testASchemaNestedPastTheDepthLimitThrows() {
                corrupt(nested(200), "Avro schema nesting exceeds depth 100");
            }

            @Test
            void testAVeryDeeplyNestedSchemaThrowsNotStackOverflow() {
                // util.JSON stops first, at its own depth cap: CORRUPT with its message.
                final var error = failsWith(Parser.parse(nested(100000)), Kind.CORRUPT);
                assertTrue(error.message().startsWith("Nesting deeper than 512"), error.message());
            }

            @Test
            void testASchemaWithinTheLimitParses() {
                assertInstanceOf(Array.class, parse(nested(50)).root());
            }
        }
    }

    @Nested
    class NamedTypesAndCodecs {

        @Test
        void testNamedTypesResolveByFullNameAcrossNamespaces() {
            final var schema = parse("""
                    {"type": "record", "name": "Outer", "namespace": "a", "fields": [
                      {"name": "x", "type": {"type": "record", "name": "Item",
                        "fields": [{"name": "v", "type": "int"}]}},
                      {"name": "y", "type": {"type": "record", "name": "Item", "namespace": "b",
                        "fields": [{"name": "s", "type": "string"}]}},
                      {"name": "z", "type": "Item"},
                      {"name": "w", "type": "b.Item"},
                      {"name": "e", "type": {"type": "enum", "name": "Color", "namespace": "c",
                        "symbols": ["RED"]}},
                      {"name": "f", "type": "c.Color"}
                    ]}""");
            final var inner = new Struct("a.Item", List.of(new Member("v", new Primitive("int"))));
            final var other = new Struct("b.Item", List.of(new Member("s", new Primitive("string"))));
            final var color = new Enumeration(List.of("RED"));
            final var outer = new Struct("a.Outer", List.of(new Member("x", inner), new Member("y", other),
                    new Member("z", new Reference("a.Item")), new Member("w", new Reference("b.Item")),
                    new Member("e", color), new Member("f", new Reference("c.Color"))));
            assertEquals(outer, schema.root());
            assertEquals(List.of("a.Outer", "a.Item", "b.Item", "c.Color"), List.copyOf(schema.named().keySet()));
            assertEquals(inner, schema.named().get("a.Item"));
            assertEquals(other, schema.named().get("b.Item"));
            assertEquals(color, schema.named().get("c.Color"));
            assertEquals(outer, schema.named().get("a.Outer"));
        }
    }

    @Nested
    class Types {

        @Test
        void testEachPrimitiveParses() {
            for (final var name : List.of("null", "boolean", "int", "long", "float", "double", "bytes", "string")) {
                assertEquals(new Primitive(name), parse("\"" + name + "\"").root());
                assertEquals(new Primitive(name), parse("{\"type\":\"" + name + "\"}").root());
            }
        }

        @Test
        void testARecordKeepsItsFieldsInOrder() {
            final var schema = parse("""
                    {"type":"record","name":"r","fields":[
                      {"name":"b","type":"long"},{"name":"a","type":["null","string"]}]}""");
            final var record = new Struct("r", List.of(new Member("b", new Primitive("long")),
                    new Member("a", new Union(List.of(new Primitive("null"), new Primitive("string"))))));
            assertEquals(record, schema.root());
            assertEquals(record, schema.named().get("r"));
        }

        @Test
        void testArraysMapsAndUnionsNest() {
            assertEquals(new Array(new Mapping(new Union(List.of(new Primitive("int"), new Primitive("null"))))),
                    parse("{\"type\":\"array\",\"items\":{\"type\":\"map\",\"values\":[\"int\",\"null\"]}}").root());
        }

        @Test
        void testAnEnumKeepsItsSymbols() {
            final var schema = parse("{\"type\":\"enum\",\"name\":\"Suit\",\"symbols\":[\"S\",\"H\",\"D\",\"C\"]}");
            assertEquals(new Enumeration(List.of("S", "H", "D", "C")), schema.root());
            assertEquals(List.of("Suit"), List.copyOf(schema.named().keySet()));
        }

        @Test
        void testAFixedKeepsItsSizeAndLogicalType() {
            assertEquals(new Fixed(16, null, null, null),
                    parse("{\"type\":\"fixed\",\"name\":\"id\",\"size\":16}").root());
            assertEquals(new Fixed(8, "decimal", 18L, 4L), parse("""
                    {"type":"fixed","name":"d","size":8,"logicalType":"decimal","precision":18,"scale":4}""")
                    .root());
        }

        @Test
        void testAnUnresolvableReferenceIsCorrupt() {
            // It is refused when parsed, not when decoded.
            corrupt("\"Nope\"", "Avro schema: unknown type \"Nope\"");
            corrupt("{\"type\":\"Nope\"}", "Avro schema: unknown type \"Nope\"");
        }

        @Test
        void testARecordReferencesItselfByFullName() {
            final var schema = parse("""
                    {"type":"record","name":"Node","namespace":"n","fields":[
                      {"name":"next","type":["null","Node"]}]}""");
            final var record = assertInstanceOf(Struct.class, schema.root());
            assertEquals(new Union(List.of(new Primitive("null"), new Reference("n.Node"))),
                    record.fields().getFirst().type());
            assertEquals(record, schema.named().get("n.Node"));
        }

        @Test
        void testTheParsedSchemaIsImmutable() {
            final var schema = parse("""
                    {"type":"record","name":"r","fields":[{"name":"a","type":"int"}]}""");
            assertThrows(UnsupportedOperationException.class, () -> schema.named().clear());
            final var record = assertInstanceOf(Struct.class, schema.root());
            assertThrows(UnsupportedOperationException.class, () -> record.fields().clear());
        }
    }

    @Nested
    class LogicalTypes {

        @Test
        void testAPrimitiveKeepsItsLogicalType() {
            for (final var pair : List.of(List.of("int", "date"), List.of("long", "timestamp-millis"),
                    List.of("long", "timestamp-micros"), List.of("long", "local-timestamp-millis"),
                    List.of("long", "local-timestamp-micros"), List.of("int", "time-millis"),
                    List.of("long", "time-micros"), List.of("string", "uuid"), List.of("long", "unknown"))) {
                final var json = "{\"type\":\"" + pair.getFirst() + "\",\"logicalType\":\"" + pair.getLast() + "\"}";
                assertEquals(new Primitive(pair.getFirst(), pair.getLast(), null, null), parse(json).root());
            }
        }

        @Test
        void testABytesDecimalKeepsItsPrecisionAndScale() {
            assertEquals(new Primitive("bytes", "decimal", 10L, 2L),
                    parse("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2}").root());
        }

        @Test
        void testADecimalWithNoScaleKeepsNone() {
            assertEquals(new Primitive("bytes", "decimal", 76L, null),
                    parse("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":76}").root());
        }

        @Test
        void testAnotherLogicalTypeKeepsItsPrecisionUnchecked() {
            assertEquals(new Primitive("long", "x", 0L, 99L),
                    parse("{\"type\":\"long\",\"logicalType\":\"x\",\"precision\":0,\"scale\":99}").root());
        }

        @Test
        void testALogicalTypeOnANameThatIsNoPrimitiveIsIgnored() {
            // The logical type does not save an unknown type name, which is refused.
            corrupt("{\"type\":\"Foo\",\"logicalType\":\"x\"}", "Avro schema: unknown type \"Foo\"");
        }

        @Test
        void testALogicalTypeOnAPhysicalTypeItDoesNotAnnotateIsIgnored() {
            // Each logical type keeps only its own physical type, as the Avro
            // specification has it; on another, the physical type is read.
            for (final var pair : List.of(List.of("string", "date"), List.of("long", "date"),
                    List.of("long", "time-millis"), List.of("int", "time-micros"), List.of("int", "timestamp-micros"),
                    List.of("double", "timestamp-millis"), List.of("int", "local-timestamp-micros"),
                    List.of("long", "decimal"), List.of("bytes", "uuid"))) {
                final var json = "{\"type\":\"" + pair.getFirst() + "\",\"logicalType\":\"" + pair.getLast() + "\"}";
                assertEquals(new Primitive(pair.getFirst()), parse(json).root(), json);
            }
            assertEquals(new Fixed(2, null, null, null),
                    parse("{\"type\":\"fixed\",\"name\":\"f\",\"size\":2,\"logicalType\":\"date\"}").root());
            // A uuid annotates a fixed of 16 bytes only.
            assertEquals(new Fixed(16, "uuid", null, null), parse("""
                    {"type":"fixed","name":"u","size":16,"logicalType":"uuid","precision":3}""").root());
            assertEquals(new Fixed(8, null, null, null), parse("""
                    {"type":"fixed","name":"u","size":8,"logicalType":"uuid"}""").root());
        }
    }

    @Nested
    class Namespaces {

        @Test
        void testADottedNameIsAlreadyFull() {
            final var schema = parse("{\"type\":\"enum\",\"name\":\"x.E\",\"namespace\":\"y\",\"symbols\":[]}");
            assertEquals(List.of("x.E"), List.copyOf(schema.named().keySet()));
        }

        @Test
        void testAnEmptyNamespaceIsNone() {
            final var schema = parse("{\"type\":\"fixed\",\"name\":\"F\",\"namespace\":\"\",\"size\":1}");
            assertEquals(List.of("F"), List.copyOf(schema.named().keySet()));
        }

        @Test
        void testFieldsLiveInTheRecordsNamespace() {
            final var schema = parse("""
                    {"type":"record","name":"p.Outer","namespace":"q","fields":[
                      {"name":"a","type":{"type":"enum","name":"E","symbols":["A"]}},
                      {"name":"b","type":"E"}]}""");
            assertEquals(List.of("p.Outer", "p.E"), List.copyOf(schema.named().keySet()));
            final var record = assertInstanceOf(Struct.class, schema.root());
            assertEquals(new Reference("p.E"), record.fields().getLast().type());
        }

        @Test
        void testAShortReferenceFallsBackToTheNameAsWritten() {
            final var schema = parse("""
                    {"type":"record","name":"Outer","fields":[
                      {"name":"a","type":{"type":"enum","name":"E","symbols":["A"]}},
                      {"name":"b","type":{"type":"record","name":"Inner","namespace":"n","fields":[
                        {"name":"c","type":"E"}]}}]}""");
            final var inner = assertInstanceOf(Struct.class, schema.named().get("n.Inner"));
            assertEquals(new Reference("E"), inner.fields().getFirst().type());
        }

        @Test
        void testANestedTypeOfTheSameFullNameIsCorrupt() {
            corrupt("""
                    {"type":"record","name":"R","fields":[
                      {"name":"a","type":{"type":"enum","name":"R","symbols":["A"]}}]}""",
                    "Avro schema defines the named type R twice");
        }

        @Test
        void testEachNamedTypeDefinedTwiceIsCorrupt() {
            // Records, enums and fixeds, by full name; one name in two namespaces is two.
            corrupt("""
                    {"type":"record","name":"r","fields":[
                      {"name":"a","type":{"type":"fixed","name":"F","namespace":"n","size":1}},
                      {"name":"b","type":{"type":"fixed","name":"n.F","size":2}}]}""",
                    "Avro schema defines the named type n.F twice");
            corrupt("""
                    {"type":"record","name":"r","fields":[
                      {"name":"a","type":{"type":"enum","name":"E","symbols":["A"]}},
                      {"name":"b","type":{"type":"enum","name":"E","symbols":["B"]}}]}""",
                    "Avro schema defines the named type E twice");
            final var schema = parse("""
                    {"type":"record","name":"r","fields":[
                      {"name":"a","type":{"type":"enum","name":"E","namespace":"x","symbols":["A"]}},
                      {"name":"b","type":{"type":"enum","name":"E","namespace":"y","symbols":["B"]}}]}""");
            assertEquals(List.of("r", "x.E", "y.E"), List.copyOf(schema.named().keySet()));
        }
    }

    @Nested
    class BadShapes {

        @Test
        void testAnUnexpectedJSONValueIsCorrupt() {
            corrupt("5", "Avro schema: unexpected integer");
            corrupt("true", "Avro schema: unexpected boolean");
            corrupt("null", "Avro schema: unexpected null");
            corrupt("1.5", "Avro schema: unexpected number");
            corrupt("[1]", "Avro schema: unexpected integer");
            corrupt("{}", "Avro schema: unexpected null");
            corrupt("{\"type\":5}", "Avro schema: unexpected integer");
            corrupt("{\"type\":{\"a\":1}}", "Avro schema: unexpected null");
            corrupt("{\"type\":\"array\"}", "Avro schema: unexpected null");
            corrupt("{\"type\":\"map\"}", "Avro schema: unexpected null");
        }

        @Test
        void testABadRecordIsCorrupt() {
            corrupt("{\"type\":\"record\",\"fields\":[]}", "Avro schema: \"name\" is null, expected string");
            corrupt("{\"type\":\"record\",\"name\":1,\"fields\":[]}",
                    "Avro schema: \"name\" is integer, expected string");
            corrupt("{\"type\":\"record\",\"name\":\"r\"}", "Avro schema: \"fields\" is null, expected array");
            corrupt("{\"type\":\"record\",\"name\":\"r\",\"fields\":{}}",
                    "Avro schema: \"fields\" is object, expected array");
            corrupt("{\"type\":\"record\",\"name\":\"r\",\"fields\":[1]}",
                    "Avro schema: a field is integer, expected object");
            corrupt("{\"type\":\"record\",\"name\":\"r\",\"fields\":[[]]}",
                    "Avro schema: a field is array, expected object");
            corrupt("{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"type\":\"int\"}]}",
                    "Avro schema: \"name\" is null, expected string");
            corrupt("{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\"}]}",
                    "Avro schema: unexpected null");
        }

        @Test
        void testABadEnumIsCorrupt() {
            corrupt("{\"type\":\"enum\",\"name\":\"e\"}", "Avro schema: \"symbols\" is null, expected array");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":\"x\"}",
                    "Avro schema: \"symbols\" is string, expected array");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[1]}", "Avro schema: enum symbol 1");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[null]}", "Avro schema: enum symbol null");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[{\"a\":1}]}", "Avro schema: enum symbol {a: 1}");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[[1,\"x\"]]}", "Avro schema: enum symbol [1, x]");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[1.5]}", "Avro schema: enum symbol 1.5");
            corrupt("{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[1e400]}", "Avro schema: enum symbol Infinity");
            corrupt("{\"type\":\"enum\",\"symbols\":[]}", "Avro schema: \"name\" is null, expected string");
        }

        @Test
        void testABadFixedIsCorrupt() {
            corrupt("{\"type\":\"fixed\",\"name\":\"f\"}", "Avro schema: \"size\" is null, expected integer");
            corrupt("{\"type\":\"fixed\",\"name\":\"f\",\"size\":1.5}",
                    "Avro schema: \"size\" is number, expected integer");
            corrupt("{\"type\":\"fixed\",\"name\":\"f\",\"size\":\"4\"}",
                    "Avro schema: \"size\" is string, expected integer");
            corrupt("{\"type\":\"fixed\",\"size\":4}", "Avro schema: \"name\" is null, expected string");
            corrupt("{\"type\":\"fixed\",\"name\":\"f\",\"size\":4,\"logicalType\":true}",
                    "Avro schema: \"logicalType\" is boolean, expected string or null");
        }

        @Test
        void testABadNamespaceOrLogicalTypeIsCorrupt() {
            corrupt("{\"type\":\"int\",\"namespace\":3}",
                    "Avro schema: \"namespace\" is integer, expected string or null");
            corrupt("{\"type\":\"int\",\"logicalType\":5}",
                    "Avro schema: \"logicalType\" is integer, expected string or null");
            corrupt("{\"type\":\"long\",\"logicalType\":\"x\",\"precision\":\"a\"}",
                    "Avro schema: \"precision\" is string, expected integer or null");
            corrupt("{\"type\":\"long\",\"logicalType\":\"x\",\"scale\":\"a\"}",
                    "Avro schema: \"scale\" is string, expected integer or null");
        }

        @Test
        void testMalformedJSONIsCorrupt() {
            failsWith(Parser.parse("{\"type\":"), Kind.CORRUPT);
        }
    }

    @Nested
    class DecimalChecks {

        @Test
        void testADecimalOutOfRangeIsCorrupt() {
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\"}", "Invalid decimal(0,0)");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":11}",
                    "Invalid decimal(10,11)");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":77}", "Invalid decimal(77,0)");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":-1}",
                    "Invalid decimal(10,-1)");
            corrupt("{\"type\":\"fixed\",\"name\":\"f\",\"size\":8,\"logicalType\":\"decimal\",\"precision\":0}",
                    "Invalid decimal(0,0)");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":9223372036854775807}",
                    "Invalid decimal(9223372036854775807,0)");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":4294967306}",
                    "Invalid decimal(4294967306,0)");
        }

        @Test
        void testADecimalOfTheWrongTypeIsCorrupt() {
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":\"10\"}",
                    "Avro schema: \"precision\" is string, expected integer or null");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10,\"scale\":true}",
                    "Avro schema: \"scale\" is boolean, expected integer or null");
            corrupt("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":10.0}",
                    "Avro schema: \"precision\" is number, expected integer or null");
        }

        @Test
        void testADecimalAtTheBoundsParses() {
            assertEquals(new Primitive("bytes", "decimal", 1L, 1L),
                    parse("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":1,\"scale\":1}").root());
            assertEquals(new Primitive("bytes", "decimal", 76L, 0L),
                    parse("{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":76,\"scale\":0}").root());
        }
    }
}
