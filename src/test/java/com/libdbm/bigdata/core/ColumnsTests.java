package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Columns}, which builds columns from values and aligns them to fields.
 */
class ColumnsTests {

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

    @Test
    void testAFloatFieldOverIntegerDataCoerces() {
        final var columns = Columns.rows(List.of(row("price", 10), row("price", 10.5), row("price", null)),
                schema(Field.of("price", DataType.FLOAT64)), true).value();
        assertEquals(Arrays.asList(10.0, 10.5, null), columns.getFirst().values());
    }

    @Test
    void testAFloat32FieldYieldsAFloat32Column() {
        final var columns = Columns.rows(List.of(row("x", 1), row("x", 2)),
                schema(Field.of("x", DataType.FLOAT32, false)), true).value();
        assertEquals(DataType.FLOAT32, columns.getFirst().type());
    }

    @Test
    void testStrictRowsRejectAnUnknownKey() {
        final var result = Columns.rows(List.of(row("id", 1L, "nmae", "typo")),
                schema(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING)), true);
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Row has field \"nmae\" not in the schema (id, name); explicit-schema construction is strict",
                result.error().message());
    }

    @Test
    void testStrictRowsRejectAValueOfTheWrongType() {
        final var result = Columns.rows(List.of(row("id", "one")), schema(Field.of("id", DataType.INT64)), true);
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("Column \"id\" is int64 but the value one is a String", result.error().message());
    }

    @Test
    void testNonStrictStringFieldStringifiesMixedValues() {
        final var columns = Columns.rows(List.of(row("v", 1L), row("v", "a")), schema(Field.of("v", DataType.STRING)),
                false).value();
        assertInstanceOf(StringColumn.class, columns.getFirst());
        assertEquals(List.of("1", "a"), columns.getFirst().values());
    }

    @Test
    void testIntegerFieldsAcceptAnyIntegralBox() {
        final var column = Columns.of(Field.of("n", DataType.INT32), Arrays.asList(1, 2L, (short) 3, null)).value();
        assertInstanceOf(IntegerColumn.class, column);
        assertEquals(Arrays.asList(1L, 2L, 3L, null), column.values());
    }

    @Test
    void testDecimalFieldScalesRawNumbersAndDecimals() {
        final var field = Field.decimal("d", 10, 2);
        final var column = Columns.of(field, Arrays.asList(1L, 0.5, new Decimal(BigInteger.valueOf(15), 1),
                BigInteger.valueOf(7), null)).value();
        assertEquals(Arrays.asList(BigInteger.valueOf(100), BigInteger.valueOf(50), BigInteger.valueOf(150),
                BigInteger.valueOf(7), null), column.values());
        // 1.50 normalizes to 1.5, which fits scale 1.
        final var narrow = Columns.of(Field.decimal("d", 10, 1), List.of(new Decimal(BigInteger.valueOf(150), 2)));
        assertEquals(List.of(BigInteger.valueOf(15)), narrow.value().values());
    }

    @Test
    void testDecimalFieldTakesABigDecimalExactly() {
        // A BigDecimal keeps its fraction, rescaled to the field's scale.
        final var column = Columns.of(Field.decimal("d", 10, 2), Arrays.asList(new BigDecimal("12.5"),
                new BigDecimal("-0.07"), new BigDecimal("1E+3"), null)).value();
        assertEquals(Arrays.asList(BigInteger.valueOf(1250), BigInteger.valueOf(-7), BigInteger.valueOf(100000), null),
                column.values());
        final var wide = Columns.of(Field.decimal("d", 10, 1), List.of(new BigDecimal("1.25")));
        assertEquals(Kind.INVALID, wide.error().kind());
        assertEquals("Column \"d\" has scale 1 but the value 1.25 needs 2 (storing it would drop digits)",
                wide.error().message());
    }

    @Test
    void testDecimalFieldRejectsAValueThatNeedsMoreScale() {
        final var decimal = Columns.of(Field.decimal("d", 10, 1), List.of(new Decimal(BigInteger.valueOf(125), 2)));
        assertEquals(Kind.INVALID, decimal.error().kind());
        assertEquals("Column \"d\" has scale 1 but the value 1.25 needs 2 (storing it would drop digits)",
                decimal.error().message());
        assertEquals(Kind.INVALID, Columns.of(Field.decimal("d", 10, 1), List.of(0.25)).error().kind());
    }

    @Test
    void testTheColumnFactoryBuildsAColumnAtItsFieldsTypeAndScale() {
        final var integers = Column.of(Field.of("n", DataType.INT16, false), List.of(1, 2L)).value();
        assertInstanceOf(IntegerColumn.class, integers);
        assertEquals(DataType.INT16, integers.type());
        assertEquals(List.of(1L, 2L), integers.values());
        final var decimals = Column.of(Field.decimal("d", 10, 2), Arrays.asList(new BigDecimal("1.5"),
                new Decimal(BigInteger.valueOf(25), 1), null)).value();
        assertEquals(Arrays.asList(BigInteger.valueOf(150), BigInteger.valueOf(250), null), decimals.values());
        assertEquals(Kind.INVALID, Column.of(Field.decimal("d", 10, 1), List.of(0.25)).error().kind());
    }

    @Test
    void testBooleanAndOtherFieldsBuildTheirColumns() {
        assertInstanceOf(BoolColumn.class, Columns.of(Field.of("b", DataType.BOOLEAN), List.of(true)).value());
        final var times = Columns.of(Field.of("t", DataType.TIMESTAMP), List.of(Instant.EPOCH)).value();
        assertInstanceOf(PrimitiveColumn.class, times);
        final var spans = Columns.of(Field.of("i", DataType.INTERVAL), List.of(new Interval(1, 0, 0))).value();
        assertInstanceOf(ListColumn.class, spans);
    }

    @Test
    void testValuesBuildTypedColumnsOnlyWhenEveryValueMatches() {
        assertInstanceOf(IntegerColumn.class, Columns.values("n", DataType.INT64, Arrays.asList(1L, null)).value());
        final var mixed = Columns.values("n", DataType.INT64, List.of(1L, "x")).value();
        assertInstanceOf(ListColumn.class, mixed);
        assertTrue(Columns.values("n", DataType.INT64, Arrays.asList(1L, null)).value().nullable());
        assertEquals(Kind.INVALID, Columns.values("n", DataType.INT8, List.of(300L)).error().kind());
    }

    @Test
    void testValidateChecksCountNamesLengthsTypesAndNulls() {
        final var schema = schema(Field.of("a", DataType.INT64, false));
        final var good = IntegerColumn.of("a", DataType.INT64, List.of(1L)).value();
        assertTrue(Columns.validate(List.of(good), schema).ok());
        assertEquals("Column count (0) does not match schema field count (1)",
                Columns.validate(List.of(), schema).error().message());
        assertEquals("Column name b does not match schema field a",
                Columns.validate(List.of(good.withName("b")), schema).error().message());
        assertEquals("Column a has type string but schema field declares int64",
                Columns.validate(List.of(StringColumn.of("a", List.of("x")).value()), schema).error().message());
        assertEquals("Column a contains nulls but schema field a is declared non-nullable",
                Columns.validate(
                        List.of(IntegerColumn.of("a", DataType.INT64, Collections.singletonList((Long) null)).value()),
                        schema).error().message());
        // An all-null column fits any field.
        final var nulls = ListColumn.of("a", DataType.NULL, List.of()).value();
        assertTrue(Columns.validate(List.of(nulls), schema(Field.of("a", DataType.INT64))).ok());
    }

    @Test
    void testPromotedReconcilesFieldTypes() {
        final var base = schema(Field.of("a", DataType.INT32), Field.of("b", DataType.STRING));
        final var promoted = Columns.promoted(base, List.of(IntegerColumn.of("a", DataType.INT64, List.of(1L)).value(),
                StringColumn.of("b", List.of("x")).value()));
        assertEquals(DataType.INT64, promoted.fields().getFirst().type());
        assertEquals(DataType.STRING, promoted.get(1).type());
    }

    /**
     * {@code unify} aligns a column to its field: one table's int32 column under an int64 field is widened, and a
     * decimal at scale 2 under a scale-3 field rescaled.
     */
    @Test
    void testUnifyAlignsANarrowerIntegerAndDecimalScale() {
        final var ints = Table.rows("t", List.of(Map.of("v", 1)), schema(Field.of("v", DataType.INT32))).value();
        final var wide = Columns.unify("u", List.of(ints), schema(Field.of("v", DataType.INT64))).value();
        assertEquals(DataType.INT64, wide.column(0).type());
        assertEquals(1L, wide.column(0).value(0));
        final var cents = Table.rows("t", List.of(Map.of("d", new Decimal(BigInteger.valueOf(150), 2))),
                schema(Field.decimal("d", 10, 2))).value();
        final var mills = Columns.unify("u", List.of(cents), schema(Field.decimal("d", 11, 3))).value();
        assertEquals("1.500", mills.rows().getFirst().get("d").toString());
    }

    /**
     * The decimal union of two fields takes the wider scale and the wider integer part.
     */
    @Test
    void testDecimalUnionTakesTheWiderScaleAndIntegerPart() {
        final var union = Columns.decimal(Field.decimal("d", 5, 2), Field.decimal("d", 10, 0));
        assertEquals(List.of(12, 2), List.of(union.precision(), union.scale()));
        assertEquals(38, Columns.decimal(Field.decimal("d", 38, 0), Field.decimal("d", 38, 10)).precision());
        final var unknown = Columns.decimal(Field.decimal("d", 5, 2), Field.of("d", DataType.DECIMAL).withDecimal(null,
                4));
        assertEquals(Arrays.asList(null, 4), Arrays.asList(unknown.precision(), unknown.scale()));
    }
}
