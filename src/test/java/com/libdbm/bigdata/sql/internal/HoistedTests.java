package com.libdbm.bigdata.sql.internal;

import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * The comparison of an integer or float column with a literal, by loops with the operator hoisted out, and AND, OR
 * and NOT a byte at a time, give what the row kernels give: the
 * order of NaN (equal to itself, above every number), -0.0 equal to 0.0, a null UNKNOWN, and three-valued logic.
 */
class HoistedTests {

    private static final List<BinaryOperator> COMPARISONS = List.of(BinaryOperator.EQUAL, BinaryOperator.UNEQUAL,
            BinaryOperator.LESS, BinaryOperator.LESSEQUAL, BinaryOperator.GREATER, BinaryOperator.GREATEREQUAL);

    /**
     * A row's three values: 0 FALSE, 1 TRUE, 2 UNKNOWN.
     */
    private static List<Integer> states(final BoolMask mask) {
        final var out = new ArrayList<Integer>();
        for (var i = 0; i < mask.length(); i++) {
            out.add(mask.isNull(i) ? 2 : mask.isTrue(i) ? 1 : 0);
        }
        return out;
    }

    /**
     * The order of a double: NaN equal to NaN and above every number, -0.0 equal to 0.0.
     */
    private static int order(final double a, final double b) {
        if (Double.isNaN(a) || Double.isNaN(b)) {
            return Boolean.compare(Double.isNaN(a), Double.isNaN(b));
        }
        return a == b ? 0 : a < b ? -1 : 1;
    }

    private static boolean holds(final int order, final BinaryOperator operator) {
        return switch (operator) {
            case EQUAL -> order == 0;
            case UNEQUAL -> order != 0;
            case LESS -> order < 0;
            case LESSEQUAL -> order <= 0;
            case GREATER -> order > 0;
            default -> order >= 0;
        };
    }

    /**
     * Set row {@code index} of {@code mask} to {@code state}: 0 FALSE, 1 TRUE, 2 UNKNOWN.
     */
    private static void set(final BoolMask mask, final int index, final int state) {
        if (state == 1) {
            mask.set(index);
        } else if (state == 2) {
            mask.nullify(index);
        }
    }

    @Test
    void testIntegerComparisonsWithALiteralAgreeWithTheRowOrder() {
        final var random = new Random(3);
        final var values = new ArrayList<Long>();
        for (var i = 0; i < 1000; i++) {
            values.add(random.nextInt(9) == 0 ? null : (long) random.nextInt(21) - 10);
        }
        final var column = ok(IntegerColumn.of("x", DataType.INT64, values));
        for (final var operator : COMPARISONS) {
            for (final long literal : new long[]{-11, -3, 0, 4, 10, 11}) {
                final var expected = new ArrayList<Integer>();
                for (final var value : values) {
                    expected.add(value == null ? 2 : holds(Long.compare(value, literal), operator) ? 1 : 0);
                }
                assertEquals(expected, states(ok(Kernels.compare(column, operator, literal, 0, 0))),
                        "x " + operator + " " + literal);
            }
        }
    }

    @Test
    void testFloatComparisonsWithALiteralKeepTheOrderOfNaN() {
        final var random = new Random(5);
        final double[] pool = {Double.NaN, -0.0, 0.0, -1.5, 2.5, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY};
        final var values = new ArrayList<Double>();
        for (var i = 0; i < 1000; i++) {
            values.add(random.nextInt(9) == 0 ? null : pool[random.nextInt(pool.length)]);
        }
        final var column = ok(FloatColumn.of("v", DataType.FLOAT64, values));
        for (final var operator : COMPARISONS) {
            for (final double literal : new double[]{0.0, -0.0, 2.5, -2.0, Double.POSITIVE_INFINITY, Double.NaN}) {
                final var expected = new ArrayList<Integer>();
                for (final var value : values) {
                    expected.add(value == null ? 2 : holds(order(value, literal), operator) ? 1 : 0);
                }
                assertEquals(expected, states(ok(Kernels.compare(column, operator, literal, 0, 0))),
                        "v " + operator + " " + literal);
            }
        }
    }

    @Test
    void testLogicFollowsTheThreeValuedTablesAtEveryLength() {
        for (final var length : new int[]{1, 7, 8, 9, 17, 64}) {
            final var a = new BoolMask(length);
            final var b = new BoolMask(length);
            for (var i = 0; i < length; i++) {
                set(a, i, i % 3);
                set(b, i, i / 3 % 3);
            }
            final var and = new ArrayList<Integer>();
            final var or = new ArrayList<Integer>();
            final var not = new ArrayList<Integer>();
            for (var i = 0; i < length; i++) {
                final var x = i % 3;
                final var y = i / 3 % 3;
                and.add(x == 0 || y == 0 ? 0 : x == 1 && y == 1 ? 1 : 2);
                or.add(x == 1 || y == 1 ? 1 : x == 2 || y == 2 ? 2 : 0);
                not.add(x == 2 ? 2 : 1 - x);
            }
            assertEquals(and, states(Kernels.and(a, b)), "AND at " + length);
            assertEquals(or, states(Kernels.or(a, b)), "OR at " + length);
            assertEquals(not, states(Kernels.not(a)), "NOT at " + length);
        }
    }
}
