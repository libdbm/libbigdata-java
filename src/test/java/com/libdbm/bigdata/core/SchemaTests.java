package com.libdbm.bigdata.core;

import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Schema}, type inference from rows, and decimal fields.
 */
class SchemaTests {

    private static Map<String, Object> row(final Object... pairs) {
        final var out = new HashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], pairs[i + 1]);
        }
        return out;
    }

    private static Schema schema(final Field... fields) {
        return new Schema(List.of(fields));
    }

    private static Field struct(final String name, final Field... members) {
        return Field.nested(name, DataType.STRUCT, List.of(members));
    }

    private static Result<Table, ErrorDetails> build(final DataType type, final Object... values) {
        final var rows = Arrays.stream(values).map(value -> row("a", value)).toList();
        return Table.rows("t", rows, schema(Field.of("a", type)));
    }

    private static Table decimals(final int scale, final long... unscaled) {
        final var values = Arrays.stream(unscaled).mapToObj(BigInteger::valueOf).toList();
        return Table.of("t", List.of(ListColumn.of("v", DataType.DECIMAL, values, false).value()),
                schema(Field.decimal("v", 10, scale).withNullable(false))).value();
    }

    @Test
    void testStructsWithDifferentMembersAreIncompatible() {
        final var a = Field.of("a", DataType.INT32);
        assertFalse(schema(struct("s", a, Field.of("b", DataType.STRING)))
                .compatible(schema(struct("s", a, Field.of("c", DataType.FLOAT64)))));
        assertTrue(schema(struct("s", a, Field.of("b", DataType.STRING)))
                .compatible(schema(struct("s", a, Field.of("b", DataType.STRING)))));
    }

    @Test
    void testDecimalScaleMismatchIsIncompatibleButPrecisionAloneIsFine() {
        assertFalse(schema(Field.decimal("d", 18, 2)).compatible(schema(Field.decimal("d", 18, 3))));
        assertTrue(schema(Field.decimal("d", 18, 2)).compatible(schema(Field.decimal("d", 20, 2))));
        assertTrue(schema(Field.of("x", DataType.INT32)).compatible(schema(Field.of("x", DataType.INT64))));
    }

    @Test
    void testEncodesIsExact() {
        assertFalse(schema(Field.of("x", DataType.INT32)).encodes(schema(Field.of("x", DataType.INT64))));
        assertFalse(schema(Field.decimal("d", 18, 2)).encodes(schema(Field.decimal("d", 20, 2))));
        assertTrue(schema(Field.decimal("d", 18, 2)).encodes(schema(Field.decimal("d", 18, 2))));
    }

    @Test
    void testCoreTypeInvariants() {
        final var ints = IntegerColumn.of("x", DataType.INT64, List.of(1L, 2L), false).value();
        assertEquals(Kind.INVALID, Table.of("t", List.of(ints), schema(Field.of("x", DataType.NULL))).error().kind());
        final var a = IntegerColumn.of("a", DataType.INT64, List.of(1L), false).value();
        final var b = IntegerColumn.of("b", DataType.INT64, List.of(2L), false).value();
        assertEquals(Kind.INVALID, Column.concat(List.of(a, b)).error().kind());
        final var strings = ListColumn.of("x", DataType.STRING, List.of("a"), false).value();
        assertEquals(Kind.INVALID, Column.concat(List.of(ints, strings)).error().kind());
        final var more = ListColumn.of("x", DataType.STRING, List.of("b", "c"), false).value();
        assertEquals(List.of("a", "b", "c"), Column.concat(List.of(strings, more)).value().values());
    }

    @Test
    void testSchemaFieldsAndFieldChildrenAreUnmodifiable() {
        final var fields = new ArrayList<Field>(List.of(Field.of("a", DataType.INT64)));
        final var built = new Schema(fields);
        assertThrows(UnsupportedOperationException.class, () -> built.fields().add(Field.of("b", DataType.INT64)));
        fields.add(Field.of("b", DataType.INT64));
        assertEquals(1, built.size());
        final var list = Field.nested("l", DataType.LIST, List.of(Field.of("item", DataType.INT64)));
        assertThrows(UnsupportedOperationException.class, () -> list.children().add(Field.of("x", DataType.INT64)));
    }

    @Test
    void testInferKeepsFieldsAppearingOnlyBeyondTheSample() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 150; i++) {
            final var record = row("a", (long) i);
            if (i >= 120) {
                record.put("late", (long) i);
                record.put("lateNull", null);
            }
            rows.add(record);
        }
        final var inferred = Schema.infer(rows, false, 100);
        assertTrue(inferred.names().containsAll(List.of("a", "late", "lateNull")));
        assertFalse(inferred.field("a").orElseThrow().nullable());
        assertTrue(inferred.field("late").orElseThrow().nullable());
    }

    @Test
    void testALargeIntegerMixedWithAFloatInfersAnExactDecimal() {
        final var big = 9007199254740993L; // 2^53 + 1, not exactly a float64
        final var rows = List.of(row("v", big), row("v", 0.5));
        final var inferred = Schema.infer(rows, true, 2);
        final var field = inferred.fields().getFirst();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(1, field.scale());
        final var table = Table.rows("t", rows, inferred).value();
        assertEquals(List.of(BigInteger.valueOf(big).multiply(BigInteger.TEN), BigInteger.valueOf(5)),
                table.column("v").value().orElseThrow().values());
        assertEquals(table.column("v").value().orElseThrow().values(), Table.rows("t", rows).value().column("v")
                .value().orElseThrow().values());
    }

    @Test
    void testPureIntegerAndPureFloatColumnsAreUnaffected() {
        assertEquals(DataType.INT64, Schema.infer(List.of(row("a", 1L), row("a", 2L))).fields().getFirst().type());
        assertEquals(DataType.FLOAT64, Schema.infer(List.of(row("b", 1.5), row("b", 2.5))).fields().getFirst().type());
    }

    @Test
    void testValuesBelowOneInferAValidDecimal() {
        final var field = Schema.infer(List.of(row("x", 0L), row("x", 0.05))).fields().getFirst();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertTrue(field.precision() >= field.scale());
    }

    @Test
    void testAnIntegerMixedWithANonFiniteDoubleStaysFloat64() {
        assertEquals(DataType.FLOAT64, Schema.infer(List.of(row("x", 1L), row("x", Double.POSITIVE_INFINITY)))
                .fields().getFirst().type());
    }

    @Test
    void testADecimalColumnMixingUnscaledAndRawNumbersBuilds() {
        final var table = Table.rows("t", List.of(row("x", BigInteger.valueOf(15)), row("x", 2L)),
                schema(Field.decimal("x", 10, 1))).value();
        assertEquals(List.of(BigInteger.valueOf(15), BigInteger.valueOf(20)),
                table.column("x").value().orElseThrow().values());
    }

    @Test
    void testAnExplicitSchemaRejectsValuesOfTheWrongType() {
        assertEquals(Kind.INVALID, build(DataType.STRING, 9L).error().kind());
        assertEquals(Kind.INVALID, build(DataType.STRING, true).error().kind());
        assertEquals(Kind.INVALID, build(DataType.INT64, "oops").error().kind());
        assertEquals(Kind.INVALID, build(DataType.BOOLEAN, "true").error().kind());
        final var message = build(DataType.STRING, 9L).error().message();
        assertTrue(message.contains("a") && message.contains("string"), message);
        assertEquals(Arrays.asList(null, "x"),
                build(DataType.STRING, null, "x").value().column("a").value().orElseThrow()
                        .values());
        assertEquals(List.of(10.0, 10.5), build(DataType.FLOAT64, 10L, 10.5).value().column("a").value().orElseThrow()
                .values());
    }

    @Test
    void testDecimalValues() {
        assertEquals("1.50", new Decimal(BigInteger.valueOf(150), 2).toString());
        assertEquals("-0.99", new Decimal(BigInteger.valueOf(-99), 2).toString());
        assertEquals("7", new Decimal(BigInteger.valueOf(7), 0).toString());
        assertEquals("0.0005", new Decimal(BigInteger.valueOf(5), 4).toString());
        assertTrue(new Decimal(BigInteger.valueOf(150), 2).compareTo(new Decimal(BigInteger.valueOf(151), 2)) < 0);
        assertTrue(new Decimal(BigInteger.TWO, 0).compareTo(new Decimal(BigInteger.valueOf(150), 2)) > 0);
        assertEquals(new Decimal(BigInteger.ZERO, 4), new Decimal(BigInteger.ZERO, 0));
        assertEquals(new Decimal(BigInteger.valueOf(15), 1), Decimal.of(1.50));
        assertEquals(new Decimal(BigInteger.valueOf(1005), 3), Decimal.of(1.005));
        assertEquals(new Decimal(BigInteger.valueOf(7), 0), Decimal.of(7L));
        assertEquals(1.5, new Decimal(BigInteger.valueOf(150), 2).toDouble());
        assertEquals(6.0, new Decimal(BigInteger.valueOf(6), 0).toDouble());
        final var big = new Decimal(new BigInteger("9007199254740993"), 0);
        assertEquals("9007199254740993", big.toString());
        assertEquals(DataType.DECIMAL.type(), BigInteger.class);
    }

    @Test
    void testTableRowsRenderADecimalColumnAndRoundTrip() {
        final var table = decimals(2, 150, 250);
        assertEquals(List.of("1.50", "2.50"), table.rows().stream().map(r -> r.get("v").toString()).toList());
        // A column carries no scale, so its values stay raw.
        assertEquals(List.of(BigInteger.valueOf(150), BigInteger.valueOf(250)),
                table.column("v").value().orElseThrow().values());
        final var back = Table.rows("t", table.rows(), table.schema()).value();
        assertEquals(List.of(BigInteger.valueOf(150), BigInteger.valueOf(250)),
                back.column("v").value().orElseThrow().values());
    }

    @Test
    void testADecimalOfAnotherScaleRescalesIntoTheColumn() {
        final var field = schema(Field.decimal("v", 10, 2));
        final var table = Table.rows("t", List.of(row("v", new Decimal(BigInteger.valueOf(15), 1)),
                row("v", new Decimal(BigInteger.valueOf(150), 2))), field).value();
        assertEquals(List.of(BigInteger.valueOf(150), BigInteger.valueOf(150)),
                table.column("v").value().orElseThrow().values());
        assertEquals(Kind.INVALID, Table.rows("t", List.of(row("v", new Decimal(BigInteger.valueOf(1005), 3))), field)
                .error().kind());
        final var whole = Table.rows("t", List.of(row("v", new Decimal(BigInteger.valueOf(700), 2))),
                schema(Field.decimal("v", 10, 0))).value();
        assertEquals(List.of(BigInteger.valueOf(7)), whole.column("v").value().orElseThrow().values());
    }

    @Test
    void testDecimalStatisticsScaleByTheField() {
        final var table = Table.of("t", List.of(ListColumn.of("d", DataType.DECIMAL, Arrays.asList(
                BigInteger.valueOf(150), BigInteger.valueOf(-25), null, BigInteger.valueOf(150))).value()),
                schema(Field.decimal("d", 10, 2))).value();
        final var stats = table.stats().get("d").orElseThrow();
        assertEquals(-0.25, stats.min());
        assertEquals(1.5, stats.max());
        assertEquals(1, stats.nulls());
        assertEquals(2, stats.distinct());
        assertEquals(0.9166, stats.mean(), 1e-3);
        assertTrue(table.column(0).stats().isEmpty());
    }

    @Test
    void testAppendingDecimalsOfDifferentScaleIsRejected() {
        assertEquals(Kind.INVALID, decimals(2, 100).append(decimals(4, 100)).error().kind());
        assertEquals(2, decimals(2, 100).append(decimals(2, 100)).value().size());
    }

    @Test
    void testConcatEqualsRepeatedAppend() {
        final var parts = List.of(Table.rows("t", List.of(row("n", 1L), row("n", 2L))).value(),
                Table.rows("t", List.of(row("n", 3L))).value(), Table.rows("t", List.of(row("n", 4L), row("n", 5L),
                        row("n", 6L))).value());
        final var concat = Table.concat(parts).value();
        var append = parts.getFirst();
        for (final var part : parts.subList(1, parts.size())) {
            append = append.append(part).value();
        }
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), concat.column("n").value().orElseThrow().values());
        assertEquals(append.column("n").value().orElseThrow().values(),
                concat.column("n").value().orElseThrow().values());
        assertEquals(List.of(9L), Table.concat(List.of(Table.rows("t", List.of(row("n", 9L))).value())).value()
                .column("n").value().orElseThrow().values());
    }

    @Test
    void testDescribeHonorsThePreviewRows() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 10; i++) {
            rows.add(row("n", (long) i));
        }
        final var table = Table.rows("t", rows).value();
        assertTrue(table.describe(3).contains("Preview (first 3 rows)"));
        assertTrue(table.describe(3).contains("... 7 more rows"));
        assertTrue(table.toString().contains("Preview (first 5 rows)"));
    }

    /**
     * {@code deduplicate}, which file readers rename repeated columns by.
     */
    @Test
    void testRepeatedNamesAreRenamedAsDuckDBRenamesThem() {
        assertEquals(List.of("a", "a_1", "a_2"), Schema.deduplicate(List.of("a", "a", "a")));
        // Ignoring case, and counting on past a name already taken.
        assertEquals(List.of("a", "a_1", "a_1_1", "A_2"), Schema.deduplicate(List.of("a", "a", "a_1", "A")));
        assertEquals(List.of("x", "y"), Schema.deduplicate(List.of("x", "y")));
    }

    @Test
    void testABoxedStringColumnReportsItsPayload() {
        final var column = ListColumn.of("s", DataType.STRING, List.of("hello world", "another value"), false).value();
        assertTrue(column.memory() > 2 * 8);
    }

    /**
     * A field's equality is over every attribute.
     */
    @Test
    void testFieldComparesEveryAttribute() {
        final var decimal = Field.decimal("d", 10, 2);
        for (final var other : List.of(decimal.withDecimal(10, 4), decimal.withDecimal(12, 2),
                decimal.withQualifier("q"), decimal.withId(3), decimal.withMetadata(Map.of("k", "v")),
                decimal.withNullable(false))) {
            assertNotEquals(decimal, other, other.toString());
        }
        assertEquals(decimal, decimal.withName("d"));
        assertEquals(decimal.hashCode(), decimal.withName("d").hashCode());
        // The encoding ignores nullability and id.
        assertTrue(decimal.encodes(decimal.withNullable(false).withId(3)));
        assertFalse(decimal.encodes(decimal.withDecimal(10, 4)));
    }

    /**
     * A schema of every type and attribute reads back equal through JSON text, the qualifier included.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testEveryTypeAndAttributeRoundTrips() {
        final var fields = new ArrayList<Field>();
        for (final var type : List.of(DataType.BOOLEAN, DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64,
                DataType.FLOAT32, DataType.FLOAT64, DataType.STRING, DataType.BINARY, DataType.DATE,
                DataType.TIMESTAMP, DataType.TIME, DataType.NULL)) {
            fields.add(Field.of(type.label(), type));
        }
        fields.add(new Field("amount", DataType.DECIMAL, false, Map.of("doc", "money", "tags", List.of("a", "b")),
                "o", List.of(), 12, 2, 7));
        fields.add(Field.nested("items", DataType.LIST, List.of(Field.of("element", DataType.INT64).withId(8))));
        final var pair = Field.nested("key_value", DataType.STRUCT, List.of(Field.of("key", DataType.STRING, false),
                Field.of("value", DataType.STRING))).withNullable(false);
        fields.add(struct("point", Field.of("x", DataType.FLOAT64),
                Field.nested("tags", DataType.MAP, List.of(pair))));
        final var schema = new Schema(fields, Map.of("source", "test"));
        final var text = JSON.write(schema.json());
        final var back = Schema.parse((Map<String, Object>) JSON.parse(text).value()).value();
        assertEquals(schema, back);
        assertEquals(schema.metadata(), back.metadata());
        for (var i = 0; i < schema.size(); i++) {
            assertEquals(schema.fields().get(i), back.fields().get(i), schema.fields().get(i).name());
        }
    }

    /**
     * The type inferred for a column of lists.
     */
    @Nested
    class ListInference {

        private static Field list(final Table table, final String name) {
            return table.schema().field(name).orElseThrow();
        }

        @Test
        void testListsOfDifferentElementTypesAreOneListColumn() {
            final var table = Table.rows("t", List.of(row("l", List.of(1L, 2L)), row("l", List.of("a")))).value();
            assertEquals(DataType.LIST, list(table, "l").type());
            assertEquals(DataType.STRING, list(table, "l").children().getFirst().type());
            assertEquals(1, list(table, "l").children().size());
            assertEquals(List.of(List.of(1L, 2L), List.of("a")), table.column("l").value().orElseThrow().values());
        }

        @Test
        void testAListOfIntegersIsAListNotBinary() {
            final var table = Table.rows("t", List.of(row("l", List.of(1L, 2L)), row("l", List.of(3L)))).value();
            assertEquals(DataType.LIST, list(table, "l").type());
            assertEquals(DataType.INT64, list(table, "l").children().getFirst().type());
            // Bytes are binary.
            final var bytes = Table.rows("t", List.of(row("b", new byte[]{1, 2}))).value();
            assertEquals(DataType.BINARY, list(bytes, "b").type());
        }

        @Test
        void testElementsWidenAsAColumnDoesNestedListsToo() {
            final var table = Table.rows("t", List.of(
                    row("l", List.of(1L, 2.5), "n", List.of(List.of(1L), List.of(2L, 3L))),
                    row("l", null, "n", null))).value();
            assertEquals(DataType.DECIMAL, list(table, "l").children().getFirst().type());
            final var inner = list(table, "n").children().getFirst();
            assertEquals(DataType.LIST, inner.type());
            assertEquals(DataType.INT64, inner.children().getFirst().type());
        }
    }
}
