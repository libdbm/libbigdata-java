package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.schema.Leaf;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.IntType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The schema mapping, tree, levels and layout: field ids and the schema layout built once per file, with the
 * converter's round trips checked against the output of a reference schema converter for the same
 * schema.
 */
class SchemaTests {

    private static Field field(final String name, final DataType type, final boolean nullable) {
        return Field.of(name, type, nullable);
    }

    /**
     * One of every scalar type, and a list, a map and a struct.
     */
    private static Schema every() {
        return new Schema(List.of(field("b", DataType.BOOLEAN, false), Field.of("i8", DataType.INT8),
                Field.of("i16", DataType.INT16), Field.of("i32", DataType.INT32).withId(3),
                Field.of("i64", DataType.INT64), Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64),
                Field.of("s", DataType.STRING), Field.of("bin", DataType.BINARY), Field.of("d", DataType.DATE),
                Field.of("ts", DataType.TIMESTAMP), Field.of("t", DataType.TIME), Field.decimal("d1", 5, 2),
                Field.decimal("d2", 15, 3), Field.decimal("d3", 30, 4), Field.of("dn", DataType.DECIMAL),
                Field.nested("l", DataType.LIST, List.of(Field.of("item", DataType.INT64))).withId(10),
                Field.nested("m", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT,
                        List.of(Field.of("k", DataType.STRING), Field.of("v", DataType.FLOAT64))))),
                Field.nested("st", DataType.STRUCT, List.of(field("a", DataType.INT32, false),
                        Field.of("b", DataType.STRING))).withNullable(false)));
    }

    private static String text(final LogicalType logical) {
        return switch (logical) {
            case null -> "null";
            case Tag tag -> tag.name();
            case TimestampType(var utc, var unit) -> "TS(" + utc + "," + unit + ")";
            case TimeType(var utc, var unit) -> "TIME(" + utc + "," + unit + ")";
            case DecimalType(var scale, var precision) -> "DEC(" + precision + "," + scale + ")";
            case IntType(var width, var signed) -> "INT(" + width + "," + signed + ")";
        };
    }

    private static String text(final SchemaElement element) {
        return String.join("|", element.name(), String.valueOf(element.type()), String.valueOf(element.length()),
                String.valueOf(element.repetition()), String.valueOf(element.children()),
                String.valueOf(element.converted()), String.valueOf(element.scale()),
                String.valueOf(element.precision()), String.valueOf(element.id()), text(element.logical()));
    }

    private static String text(final Leaf leaf) {
        return String.join("|", Tree.name(leaf.name()), leaf.type().label(), String.valueOf(leaf.nullable()),
                String.valueOf(leaf.precision()), String.valueOf(leaf.scale()), String.valueOf(leaf.id()));
    }

    @Nested
    class Converting {

        @Test
        void testEveryTypeWritesItsElements() {
            final var expected = List.of("schema|null|null|null|19|null|null|null|null|null",
                    "b|BOOLEAN|null|REQUIRED|null|null|null|null|null|null",
                    "i8|INT32|null|OPTIONAL|null|INT8|null|null|null|null",
                    "i16|INT32|null|OPTIONAL|null|INT16|null|null|null|null",
                    "i32|INT32|null|OPTIONAL|null|null|null|null|3|null",
                    "i64|INT64|null|OPTIONAL|null|null|null|null|null|null",
                    "f32|FLOAT|null|OPTIONAL|null|null|null|null|null|null",
                    "f64|DOUBLE|null|OPTIONAL|null|null|null|null|null|null",
                    "s|BYTE_ARRAY|null|OPTIONAL|null|UTF8|null|null|null|STRING",
                    "bin|BYTE_ARRAY|null|OPTIONAL|null|null|null|null|null|null",
                    "d|INT32|null|OPTIONAL|null|DATE|null|null|null|DATE",
                    "ts|INT64|null|OPTIONAL|null|TIMESTAMP_MICROS|null|null|null|TS(true,MICROS)",
                    "t|INT64|null|OPTIONAL|null|TIME_MICROS|null|null|null|TIME(false,MICROS)",
                    "d1|INT32|null|OPTIONAL|null|DECIMAL|2|5|null|DEC(5,2)",
                    "d2|INT64|null|OPTIONAL|null|DECIMAL|3|15|null|DEC(15,3)",
                    "d3|FIXED_LEN_BYTE_ARRAY|13|OPTIONAL|null|DECIMAL|4|30|null|DEC(30,4)",
                    "dn|FIXED_LEN_BYTE_ARRAY|16|OPTIONAL|null|DECIMAL|0|38|null|DEC(38,0)",
                    "l|null|null|OPTIONAL|1|LIST|null|null|10|null",
                    "list|null|null|REPEATED|1|null|null|null|null|null",
                    "element|INT64|null|OPTIONAL|null|null|null|null|null|null",
                    "m|null|null|OPTIONAL|1|MAP|null|null|null|null",
                    "key_value|null|null|REPEATED|2|null|null|null|null|null",
                    "key|BYTE_ARRAY|null|REQUIRED|null|UTF8|null|null|null|STRING",
                    "value|DOUBLE|null|OPTIONAL|null|null|null|null|null|null",
                    "st|null|null|REQUIRED|2|null|null|null|null|null",
                    "a|INT32|null|REQUIRED|null|null|null|null|null|null",
                    "b|BYTE_ARRAY|null|OPTIONAL|null|UTF8|null|null|null|STRING");
            assertEquals(expected, Converter.elements(every()).stream().map(SchemaTests::text).toList());
        }

        @Test
        void testEveryTypeReadsBack() {
            final var expected = List.of("b|boolean|false|null|null|null", "i8|int8|true|null|null|null",
                    "i16|int16|true|null|null|null", "i32|int32|true|null|null|3", "i64|int64|true|null|null|null",
                    "f32|float32|true|null|null|null", "f64|float64|true|null|null|null",
                    "s|string|true|null|null|null", "bin|binary|true|null|null|null", "d|date|true|null|null|null",
                    "ts|timestamp|true|null|null|null", "t|time|true|null|null|null", "d1|decimal|true|5|2|null",
                    "d2|decimal|true|15|3|null", "d3|decimal|true|30|4|null", "dn|decimal|true|38|0|null",
                    "l.list.element|int64|true|null|null|null", "m.key_value.key|string|true|null|null|null",
                    "m.key_value.value|float64|true|null|null|null", "st.a|int32|true|null|null|null",
                    "st.b|string|true|null|null|null");
            assertEquals(expected, Converter.leaves(Converter.elements(every())).stream().map(SchemaTests::text)
                    .toList());
        }

        @Test
        void testTheElementsSurviveTheThriftRoundTrip() {
            for (final var element : Converter.elements(every())) {
                final var writer = new CompactWriter();
                element.write(writer);
                assertEquals(element, SchemaElement.read(new CompactReader(writer.bytes())));
            }
        }

        @Test
        void testAnnotationsMap() {
            final var base = SchemaElement.builder().name("x").repetition(Repetition.OPTIONAL);
            assertEquals(DataType.TIMESTAMP, Converter.type(base.type(ParquetType.INT96).build()));
            assertEquals(DataType.BINARY, Converter.type(base.type(ParquetType.FIXED_LEN_BYTE_ARRAY).build()));
            assertEquals(DataType.STRING, Converter.type(base.type(ParquetType.BYTE_ARRAY)
                    .converted(ConvertedType.JSON).build()));
            assertEquals(DataType.STRING, Converter.type(base.converted(null).logical(Tag.ENUM).build()));
            assertEquals(DataType.TIMESTAMP, Converter.type(base.type(ParquetType.INT64).logical(null)
                    .converted(ConvertedType.TIMESTAMP_MILLIS).build()));
            assertEquals(DataType.TIME, Converter.type(base.type(ParquetType.INT32)
                    .converted(ConvertedType.TIME_MILLIS).build()));
            assertEquals(DataType.INT8, Converter.type(base.converted(null).logical(new IntType(8, true)).build()));
            assertEquals(DataType.INT32, Converter.type(base.logical(new IntType(null, true)).build()));
            assertEquals(DataType.BINARY, Converter.type(base.type(ParquetType.BYTE_ARRAY).logical(Tag.UUID)
                    .build()));
            assertEquals(DataType.DATE, Converter.type(base.type(ParquetType.INT32).logical(Tag.DATE).build()));
        }

        @Test
        void testATimestampLeafHasNoFractionalPrecision() {
            // No unit sets a fractional-seconds precision on the leaf.
            final var root = SchemaElement.builder().name("schema").children(1).build();
            final var millis = SchemaElement.builder().name("t").type(ParquetType.INT64).repetition(Repetition.OPTIONAL)
                    .converted(ConvertedType.TIMESTAMP_MILLIS).build();
            assertNull(Converter.leaves(List.of(root, millis)).getFirst().precision());
            final List<Integer> digits = new ArrayList<>();
            for (final var unit : List.of(TimeUnit.MILLIS, TimeUnit.MICROS, TimeUnit.NANOS)) {
                digits.add(Converter.leaves(List.of(root, SchemaElement.builder().name("t").type(ParquetType.INT64)
                        .repetition(Repetition.OPTIONAL).logical(new TimestampType(true, unit)).build())).getFirst()
                        .precision());
            }
            assertEquals(Arrays.asList(null, null, null), digits);
            assertNull(Converter.leaves(List.of(root, SchemaElement.builder().name("t").type(ParquetType.INT96)
                    .repetition(Repetition.OPTIONAL).build())).getFirst().precision());
        }

        @Test
        void testUnsignedIntegersWidenAndUint64IsADecimal() {
            final var base = SchemaElement.builder().name("u").type(ParquetType.INT32);
            assertEquals(new Converter.Unsigned(8, DataType.INT16, null, null),
                    Converter.unsigned(base.converted(ConvertedType.UINT8).build()));
            assertEquals(DataType.INT32, Converter.type(base.converted(ConvertedType.UINT16).build()));
            assertEquals(DataType.INT64, Converter.type(base.converted(null).logical(new IntType(32, false)).build()));
            final var big = base.type(ParquetType.INT64).logical(new IntType(64, false)).build();
            assertEquals(new Converter.Unsigned(64, DataType.DECIMAL, 20, 0), Converter.unsigned(big));
            assertEquals(new Leaf("u", DataType.DECIMAL, true, 20, 0, null, false),
                    Converter.leaves(List.of(SchemaElement.builder().name("schema").children(1).build(), big))
                            .getFirst());
            assertNull(Converter.unsigned(base.logical(new IntType(64, true)).build()));
        }

        @Test
        void testReinterpretReadsTheUnsignedValue() {
            assertEquals(255L, Converter.reinterpret(-1, 8));
            assertEquals(65535L, Converter.reinterpret(-1, 16));
            assertEquals(4_294_967_295L, Converter.reinterpret(-1, 32));
            assertEquals(5L, Converter.reinterpret(5, 32));
            assertEquals(new BigInteger("18446744073709551615"), Converter.reinterpret(-1, 64));
            assertEquals(BigInteger.valueOf(Long.MAX_VALUE), Converter.reinterpret(Long.MAX_VALUE, 64));
        }

        @Test
        void testADecimalOutOfRangeIsCorrupt() {
            final var root = SchemaElement.builder().name("schema").children(1).build();
            final var leaf = SchemaElement.builder().name("v").type(ParquetType.INT32)
                    .converted(ConvertedType.DECIMAL);
            failsWith(Malformed.capture(() -> Converter.leaves(List.of(root, leaf.precision(5).scale(6).build()))),
                    Kind.CORRUPT, "Invalid decimal(5,6)");
            failsWith(Malformed.capture(() -> Converter.leaves(List.of(root, leaf.precision(77).scale(0).build()))),
                    Kind.CORRUPT, "Invalid decimal(77,0)");
            failsWith(Malformed.capture(() -> Converter.leaves(List.of(root,
                    leaf.precision(null).scale(null).logical(new DecimalType(1, 0)).build()))), Kind.CORRUPT,
                    "Invalid decimal(0,1)");
        }
    }

    @Nested
    class FieldIds {

        @Test
        void testScalarElementCarriesFieldIdWhenFieldIdIsSet() {
            final var element = Converter.scalar(field("x", DataType.INT64, false).withId(7));
            assertEquals(7, element.id());
        }

        @Test
        void testScalarElementLeavesFieldIdNullWhenFieldIdIsUnset() {
            final var element = Converter.scalar(field("x", DataType.INT64, false));
            assertNull(element.id());
        }

        /**
         * A Field compares every attribute, its id included.
         */
        @Test
        void testFieldIdIsPartOfEquality() {
            final var a = Field.of("x", DataType.INT64);
            final var b = a.withId(9);
            assertNotEquals(a, b);
            assertTrue(a.encodes(b));
        }
    }

    @Nested
    class SchemaLayoutBuiltOncePerFile {

        // root { a; s { b; l* }; c* { e } }
        private static final List<SchemaElement> SCHEMA = List.of(
                element("root", null, Repetition.OPTIONAL, 3),
                element("a", ParquetType.INT32, Repetition.OPTIONAL, null),
                element("s", null, Repetition.OPTIONAL, 2),
                element("b", ParquetType.INT64, Repetition.REQUIRED, null),
                element("l", ParquetType.INT32, Repetition.REPEATED, null),
                element("c", null, Repetition.REPEATED, 1),
                element("e", ParquetType.DOUBLE, Repetition.OPTIONAL, null));

        private static SchemaElement element(final String name, final ParquetType type, final Repetition repetition,
                final Integer children) {
            return SchemaElement.builder().name(name).type(type).repetition(repetition).children(children).build();
        }

        @Test
        void testEveryNodeHasItsMaximumLevels() {
            final var layout = Layout.of(SCHEMA);
            // index: (max definition, max repetition)
            final var expected = Map.of(1, new Levels(1, 0), 2, new Levels(1, 0), 3, new Levels(1, 0), 4,
                    new Levels(2, 1), 5, new Levels(1, 1), 6, new Levels(2, 1));
            for (final var entry : expected.entrySet()) {
                final var levels = layout.levels(entry.getKey());
                assertEquals(entry.getValue().definition(), levels.definition(), () -> "" + entry.getKey());
                assertEquals(entry.getValue().repetition(), levels.repetition(), () -> "" + entry.getKey());
            }
        }

        @Test
        void testPathsAreTheLeavesInDocumentOrder() {
            assertEquals(Tree.paths(SCHEMA), Layout.of(SCHEMA).paths());
            // A top-level leaf by its name, a nested one by its escaped segments.
            assertEquals(List.of("a", Tree.key(List.of("s", "b")), Tree.key(List.of("s", "l")),
                    Tree.key(List.of("c", "e"))), Layout.of(SCHEMA).paths());
        }

        @Test
        void testEachColumnHasItsLevels() {
            final var layout = Layout.of(SCHEMA);
            assertEquals(new Levels(1, 0), layout.levels(1));
            assertEquals(new Levels(1, 0), layout.levels(3));
            assertEquals(new Levels(2, 1), layout.levels(4));
            assertEquals(Map.of(1, new Levels(1, 0), 2, new Levels(1, 0), 3, new Levels(1, 0), 4, new Levels(2, 1),
                    5, new Levels(1, 1), 6, new Levels(2, 1)), layout.levels());
        }

        @Test
        void testAMissingIndexIsNotANode() {
            assertThrows(IllegalArgumentException.class, () -> Layout.of(SCHEMA).levels(9));
            assertThrows(IllegalArgumentException.class, () -> Layout.of(SCHEMA).levels(0));
            assertThrows(IllegalArgumentException.class, () -> Tree.levels(SCHEMA, 9));
            assertThrows(IllegalArgumentException.class, () -> Tree.build(List.of()));
        }
    }
}
