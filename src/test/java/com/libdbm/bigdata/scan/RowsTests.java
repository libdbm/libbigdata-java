package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.internal.Rows;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Tests {@link Rows} against the outputs of reference row mutation helpers, captured by running them.
 */
class RowsTests {

    private static final Field S = Field.of("s", DataType.STRING);
    private static final Field I = Field.of("i", DataType.INT64);
    private static final Field F = Field.of("f", DataType.FLOAT64);
    private static final Field D = Field.of("d", DataType.DECIMAL).withDecimal(10, 2);
    private static final Field T = Field.of("t", DataType.TIMESTAMP);

    private static Table chunk(final List<Field> fields, final List<List<Object>> columns) {
        final var built = new ArrayList<Column>();
        for (var i = 0; i < fields.size(); i++) {
            built.add(Columns.of(fields.get(i), columns.get(i)).value());
        }
        return Table.of("rows", built, new Schema(fields)).value();
    }

    private static List<Object> list(final Object... values) {
        return Arrays.asList(values);
    }

    private static BigInteger big(final long value) {
        return BigInteger.valueOf(value);
    }

    /**
     * The rows every reference capture used.
     */
    private static Table rows() {
        return chunk(List.of(S, I, F, D, T), List.of(
                list("！", "😀", null, "a"),
                list(5L, -3L, null, 9L),
                list(2.5, Double.NaN, null, -1.0),
                list(big(125), big(-5), null, big(100)),
                list(Instant.parse("2024-01-01T00:00:00Z"), Instant.parse("2023-01-01T00:00:00Z"), null,
                        Instant.parse("2025-01-01T00:00:00Z"))));
    }

    private static RowFilter between(final String column, final Object low, final Object high) {
        return RowFilter.and(List.of(RowFilter.compare(column, FilterOp.GE, low),
                RowFilter.compare(column, FilterOp.LE, high)));
    }

    @Test
    void testValuesAreLogicalWithDecimalsAtTheirFieldsScale() {
        final var rows = rows();
        assertEquals(list(new Decimal(big(125), 2), new Decimal(big(-5), 2), null, new Decimal(big(100), 2)),
                Rows.values(rows, "d"));
        assertEquals("1.00", Rows.values(rows, "d").get(3).toString());
        assertEquals(list(5L, -3L, null, 9L), Rows.values(rows, "i"));
    }

    @Test
    void testRangeOrdersStringsByCodePoint() {
        // U+1F600 is above U+FF01 by code point, though below it by UTF-16 unit.
        assertEquals(Optional.of(between("s", "a", "😀")), Rows.range(rows(), List.of("s"), rows().schema()));
    }

    @Test
    void testRangeSkipsNullsAndNaN() {
        final var rows = rows();
        assertEquals(Optional.of(between("i", -3L, 9L)), Rows.range(rows, List.of("i"), rows.schema()));
        assertEquals(Optional.of(between("f", -1.0, 2.5)), Rows.range(rows, List.of("f"), rows.schema()));
    }

    @Test
    void testRangeLeavesOutDecimalsAndUnjudgedTypes() {
        final var rows = rows();
        assertEquals(Optional.empty(), Rows.range(rows, List.of("d"), rows.schema()));
        assertEquals(Optional.empty(), Rows.range(rows, List.of("t"), rows.schema()));
    }

    @Test
    void testRangeJoinsEveryKeyColumn() {
        final var rows = rows();
        final var both = RowFilter.and(List.of(RowFilter.compare("s", FilterOp.GE, "a"),
                RowFilter.compare("s", FilterOp.LE, "😀"), RowFilter.compare("i", FilterOp.GE, -3L),
                RowFilter.compare("i", FilterOp.LE, 9L)));
        assertEquals(Optional.of(both), Rows.range(rows, List.of("s", "i"), rows.schema()));
    }

    @Test
    void testRangeComparesMixedNumbers() {
        final var rows = rows();
        final var target = new Schema(List.of(Field.of("i", DataType.FLOAT64)));
        assertEquals(Optional.of(between("i", -3L, 9L)), Rows.range(rows, List.of("i"), target));
        final var mixed = chunk(List.of(F), List.of(list(1.0, 9007199254740993.0, -0.0)));
        final var integers = new Schema(List.of(Field.of("f", DataType.INT64)));
        assertEquals(Optional.of(between("f", -0.0, 9007199254740992.0)), Rows.range(mixed, List.of("f"), integers));
    }

    @Test
    void testRangeComparesLargeIntegersExactly() {
        // 2^53 + 1 and 2^53 are equal as doubles.
        final var rows = chunk(List.of(I), List.of(list(9007199254740993L, 9007199254740992L)));
        assertEquals(Optional.of(between("i", 9007199254740992L, 9007199254740993L)),
                Rows.range(rows, List.of("i"), rows.schema()));
    }

    @Test
    void testRangeOfOnlyNullsIsEmpty() {
        final var rows = chunk(List.of(I), List.of(list(null, null)));
        assertEquals(Optional.empty(), Rows.range(rows, List.of("i"), rows.schema()));
    }

    @Test
    void testKeysAreByValueWithNullWhereAPartIsNull() {
        final var keys = Rows.keys(rows(), List.of("i", "d"));
        assertEquals(4, keys.size());
        assertEquals(List.of(5L, new Decimal(big(125), 2)), keys.getFirst().parts());
        assertEquals(List.of(-3L, new Decimal(big(-5), 2)), keys.get(1).parts());
        assertNull(keys.get(2));
        assertEquals("1.00", keys.get(3).parts().get(1).toString());
    }

    @Test
    void testDecimalKeysAreEqualAtAnyScale() {
        final var one = chunk(List.of(Field.of("d", DataType.DECIMAL).withDecimal(10, 1)), List.of(list(big(15))));
        final var two = chunk(List.of(Field.of("d", DataType.DECIMAL).withDecimal(10, 2)), List.of(list(big(150))));
        assertEquals(Rows.keys(one, List.of("d")).getFirst(), Rows.keys(two, List.of("d")).getFirst());
    }

    @Test
    void testPickKeepsTheRowsInOrder() {
        final var picked = Rows.pick(rows(), new int[]{3, 0});
        assertEquals(2, picked.size());
        assertEquals(list("a", "！"), List.of(picked.column("s").value().orElseThrow().value(0),
                picked.column("s").value().orElseThrow().value(1)));
    }

    @Test
    void testAssignSetsOnlyThePickedRows() {
        final var rows = rows();
        final var seen = new ArrayList<Integer>();
        final Mutations.Setter setter = chosen -> {
            seen.add(chosen.size());
            return Columns.of(I, list(100L, 200L));
        };
        final var assigned = Rows.assign(rows, new int[]{0, 2}, Map.of("i", setter)).value();
        final var i = assigned.column("i").value().orElseThrow();
        assertEquals(list(100L, -3L, 200L, 9L), list(i.value(0), i.value(1), i.value(2), i.value(3)));
        final var s = assigned.column("s").value().orElseThrow();
        assertEquals(list("！", "😀", null, "a"), list(s.value(0), s.value(1), s.value(2), s.value(3)));
        assertEquals(List.of(2), seen);
        assertEquals(rows.schema(), assigned.schema());
    }

    @Test
    void testAssignWithNoPicksChangesNothing() {
        final Mutations.Setter never = chosen -> {
            throw new AssertionError("a setter is not called for no rows");
        };
        final var assigned = Rows.assign(rows(), new int[0], Map.of("i", never)).value();
        assertEquals(5L, assigned.column("i").value().orElseThrow().value(0));
    }

    @Test
    void testAssignReturnsASettersError() {
        final Mutations.Setter failing = chosen -> Result.fail(Kind.INVALID, "bad expression");
        assertEquals("bad expression", Rows.assign(rows(), new int[]{1}, Map.of("i", failing)).error().message());
    }

    @Test
    void testASetterGivingTheWrongCountIsInvalid() {
        final Mutations.Setter wrong = chosen -> Columns.of(I, list(1L, 2L, 3L));
        final var error = Rows.assign(rows(), new int[]{0, 1}, Map.of("i", wrong)).error();
        assertEquals(Kind.INVALID, error.kind());
        assertEquals("The setter of i gave 3 values for 2 rows", error.message());
    }

    @Test
    void testConformGivesTheTargetsColumnsTypesAndScales() {
        final var target = new Schema(List.of(D.withDecimal(12, 3), Field.of("x", DataType.INT64), S));
        final var source = chunk(List.of(S, D), List.of(list("a", "b"), list(big(125), null)));
        final var conformed = Rows.conform(source, target).value();
        assertEquals(List.of("d", "x", "s"), conformed.schema().fields().stream().map(Field::name).toList());
        final var d = conformed.column("d").value().orElseThrow();
        assertEquals(list(big(1250), null), list(d.value(0), d.value(1)));
        final var x = conformed.column("x").value().orElseThrow();
        assertEquals(list(null, null), list(x.value(0), x.value(1)));
        final var s = conformed.column("s").value().orElseThrow();
        assertEquals(list("a", "b"), list(s.value(0), s.value(1)));
    }

    @Test
    void testConformRejectsASourceColumnTheTargetLacks() {
        final var target = new Schema(List.of(S));
        final var error = Rows.conform(chunk(List.of(Field.of("z", DataType.INT64)), List.of(list(1L))), target)
                .error();
        assertEquals(Kind.INVALID, error.kind());
        assertEquals("MERGE inserts column \"z\", which the target lacks", error.message());
    }

    /**
     * A failure the library's own code throws in a callback, as an SQL predicate does, is an answer: it keeps its
     * kind. Any other exception is unexpected, and INVALID.
     */
    @Test
    void testAGuardedCallbackKeepsTheKindOfAThrownFailure() {
        final var limit = new ErrorDetails(Kind.LIMIT, "too many");
        assertEquals(limit, Rows.guard(() -> {
            throw new Malformed(limit);
        }).error());
        assertEquals(Kind.INVALID, Rows.guard(() -> {
            throw new IllegalStateException("broken");
        }).error().kind());
    }
}
