package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;

import static com.libdbm.bigdata.core.DataType.INT64;
import static com.libdbm.bigdata.sql.internal.Fixtures.all;
import static com.libdbm.bigdata.sql.internal.Fixtures.bools;
import static com.libdbm.bigdata.sql.internal.Fixtures.decimals;
import static com.libdbm.bigdata.sql.internal.Fixtures.doubles;
import static com.libdbm.bigdata.sql.internal.Fixtures.ints;
import static com.libdbm.bigdata.sql.internal.Fixtures.mask;
import static com.libdbm.bigdata.sql.internal.Fixtures.strings;
import static com.libdbm.bigdata.sql.internal.Fixtures.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Kernels}. The expected values are what reference kernels return for the same inputs,
 * captured by running them.
 */
class KernelsTests {

    private static final long MAX = Long.MAX_VALUE;
    private static final long MIN = Long.MIN_VALUE;
    private static final List<BinaryOperator> ARITHMETIC = List.of(BinaryOperator.PLUS, BinaryOperator.MINUS,
            BinaryOperator.TIMES, BinaryOperator.DIVIDE, BinaryOperator.MODULO);

    private static String arithmetic(final Column a, final Object b) {
        final var out = new StringBuilder();
        for (final var operator : ARITHMETIC) {
            out.append(text(Kernels.arithmetic(a, operator, b, "r", 0, 0, null, INT64))).append('\n');
        }
        return out.toString();
    }

    private static Set<Object> set(final Object... values) {
        return new HashSet<>(Arrays.asList(values));
    }

    private static Boolean and(final Boolean x, final Boolean y) {
        return Boolean.FALSE.equals(x) || Boolean.FALSE.equals(y) ? Boolean.FALSE : x == null || y == null ? null
                : Boolean.TRUE;
    }

    private static Boolean or(final Boolean x, final Boolean y) {
        return Boolean.TRUE.equals(x) || Boolean.TRUE.equals(y) ? Boolean.TRUE : x == null || y == null ? null
                : Boolean.FALSE;
    }

    // The masks against a per-row reference: random masks of lengths across the 64-row word boundary.

    private static Boolean value(final BoolMask mask, final int row) {
        return mask.isNull(row) ? null : mask.isTrue(row);
    }

    @Test
    void testCompareOrdersBooleansBytesAndStrings() {
        assertEquals(List.of(-1, 0, 1), List.of(Kernels.compare(false, true), Kernels.compare(true, true),
                Kernels.compare(true, false)));
        assertEquals(List.of(-1, 254, 0), List.of(Kernels.compare(new byte[]{1, 2}, new byte[]{1, 2, 3}),
                Kernels.compare(new byte[]{(byte) 255}, new byte[]{1, 2}),
                Kernels.compare(new byte[]{1, 2}, new byte[]{1, 2})));
        assertEquals(List.of(-1, 1), List.of(Kernels.compare("a", "b"), Kernels.compare("b", "a")));
    }

    @Test
    void testThreeValuedLogic() {
        final var a = mask("TTTFFFNNN");
        final var b = mask("TFNTFNTFN");
        assertEquals("TFNFFFNFN", text(Kernels.and(a, b)));
        assertEquals("TTTTFNTNN", text(Kernels.or(a, b)));
        assertEquals("FFFTTTNNN", text(Kernels.not(a)));
    }

    @Test
    void testANDORAndSelectedMatchRowByRow() {
        final var random = new Random(17);
        for (final var n : List.of(0, 1, 7, 9, 13, 64, 101)) {
            for (var round = 0; round < 20; round++) {
                final var a = new StringBuilder();
                final var b = new StringBuilder();
                for (var i = 0; i < n; i++) {
                    a.append("NTF".charAt(random.nextInt(3)));
                    b.append("NTF".charAt(random.nextInt(3)));
                }
                final var x = mask(a.toString());
                final var y = mask(b.toString());
                final var conjunction = Kernels.and(x, y);
                final var disjunction = Kernels.or(x, y);
                final var selected = new ArrayList<Integer>();
                for (var i = 0; i < n; i++) {
                    assertEquals(and(value(x, i), value(y, i)), value(conjunction, i), "AND n=" + n + " @" + i);
                    assertEquals(or(value(x, i), value(y, i)), value(disjunction, i), "OR n=" + n + " @" + i);
                    if (Boolean.TRUE.equals(value(x, i))) {
                        selected.add(i);
                    }
                }
                assertEquals(n, conjunction.length());
                assertEquals(n, disjunction.length());
                assertArrayEquals(selected.stream().mapToInt(Integer::intValue).toArray(), x.selected(),
                        "selected n=" + n);
            }
        }
    }

    @Test
    void testIntegersAgainstScalars() {
        final var column = ints(1L, 2L, 3L, null, -5L);
        assertEquals("FTFNF TFTNT TFFNT TTFNT FFTNF FTTNF",
                all(operator -> Kernels.compare(column, operator, 2L, 0, 0)));
        assertEquals("FFFNF TTTNT TTFNT TTFNT FFTNF FFTNF",
                all(operator -> Kernels.compare(column, operator, 2.5, 0, 0)));
        assertEquals("NNNNN", text(Kernels.compare(column, BinaryOperator.EQUAL, null, 0, 0)));
    }

    @Test
    void testIntegerColumns() {
        final var a = ints(1L, 2L, 3L, null, -5L);
        final var b = ints(3L, 2L, 1L, 4L, null);
        assertEquals("FTFNN TFTNN TFFNN TTFNN FFTNN FTTNN", all(operator -> Kernels.compare(a, operator, b, 0, 0)));
    }

    @Test
    void testIntegerAbove2To53AgainstDoubleComparesAsDouble() {
        final var column = ints(9007199254740993L);
        assertEquals("T F F T F T", all(operator -> Kernels.compare(column, operator, 9007199254740992.0, 0, 0)));
        assertEquals("T F F T F T",
                all(operator -> Kernels.compare(column, operator, doubles(9007199254740992.0), 0, 0)));
    }

    @Test
    void testOrderedComparisonOfDifferentTypesFails() {
        final var column = ints(1L, 2L, 3L, null, -5L);
        final var message = "ERR Cannot order-compare INTEGER with VARCHAR";
        assertEquals(String.join(" ", "FFFNF", "TTTNT", message, message, message, message),
                all(operator -> Kernels.compare(column, operator, "x", 0, 0)));
        assertEquals(Kind.INVALID, Kernels.compare(column, BinaryOperator.LESS, "x", 0, 0).error().kind());
    }

    // NaN equals NaN and is above every other number.
    @Test
    void testDoubles() {
        final var a = doubles(1.5, 2.0, Double.NaN, null, -0.0);
        final var b = doubles(1.5, 3.0, 1.0, 1.0, 0.0);
        assertEquals("FTFNF TFTNT TFFNT TTFNT FFTNF FTTNF", all(operator -> Kernels.compare(a, operator, 2L, 0, 0)));
        assertEquals("FFFNT TTTNF FFFNF FFFNT TTTNF TTTNT", all(operator -> Kernels.compare(a, operator, 0.0, 0, 0)));
        assertEquals("TFFNT FTTNF FTFNF TTFNT FFTNF TFTNT", all(operator -> Kernels.compare(a, operator, b, 0, 0)));
        assertEquals("FFFNT TTTNF TTFNF TTFNT FFTNF FFTNT",
                all(operator -> Kernels.compare(ints(1L, 2L, 3L, null, 0L), operator, b, 0, 0)));
    }

    @Test
    void testDecimalAgainstScalarsComparesExactly() {
        final var column = decimals(100L, 150L, -25L, null);
        assertEquals("FTFN TFTN TFTN TTTN FFFN FTFN", all(operator -> Kernels.compare(column, operator, 1.5, 2, 0)));
        assertEquals("TFFN FTTN FFTN TFTN FTFN TTFN", all(operator -> Kernels.compare(column, operator, 1L, 2, 0)));
        assertEquals("FFFN TTTN TFTN TFTN FTFN FTFN",
                all(operator -> Kernels.compare(column, operator, 1.005, 2, 0)));
    }

    @Test
    void testDecimalColumnsAlignToTheWiderScale() {
        final var a = decimals(100L, 150L, -25L, null);
        final var b = decimals(10000L, 15001L, -2500L, 5L);
        assertEquals("TFTN FTFN FTFN TTTN FFFN TFTN", all(operator -> Kernels.compare(a, operator, b, 2, 4)));
    }

    @Test
    void testDecimalAgainstIntegerAbove2To53ComparesExactly() {
        final var decimal = decimals(9007199254740993L, 9007199254740993L);
        final var integer = ints(9007199254740993L, 9007199254740992L);
        assertEquals("TF FT FF TF FT TT", all(operator -> Kernels.compare(decimal, operator, integer, 0, 0)));
        assertEquals("TF FT FT TT FF TF", all(operator -> Kernels.compare(integer, operator, decimal, 0, 0)));
        // The integer is lifted to the decimal's scale: 2 equals 2.00.
        assertEquals("FTTN TFFN FFFN FTTN TFFN TTTN", all(operator -> Kernels.compare(
                decimals(150L, 200L, -100L, null), operator, ints(1L, 2L, -1L, 3L), 2, 0)));
        assertEquals("FTTN TFFN TFFN TTTN FFFN FTTN", all(operator -> Kernels.compare(
                ints(1L, 3L, -1L, 3L), operator, decimals(150L, 300L, -100L, null), 0, 2)));
    }

    @Test
    void testDecimalAgainstFloatComparesAsDouble() {
        final var decimal = decimals(15L, 25L, null);
        final var floats = doubles(1.5, 2.0, 1.0);
        assertEquals("TFN FTN FFN TFN FTN TTN", all(operator -> Kernels.compare(decimal, operator, floats, 1, 0)));
        assertEquals("TFN FTN FTN TTN FFN TFN", all(operator -> Kernels.compare(floats, operator, decimal, 0, 1)));
    }

    @Test
    void testStrings() {
        final var a = strings("apple", "banana", null, "Cherry", "");
        final var b = strings("apple", "apple", "x", "cherry", "😀");
        assertEquals("FTNFF TFNTT TFNTF TTNTF FFNFT FTNFT",
                all(operator -> Kernels.compare(a, operator, "banana", 0, 0)));
        // U+E000 sorts before an astral character, in code point order.
        assertEquals("FFNFF TTNTT TTNTT TTNTT FFNFF FFNFF",
                all(operator -> Kernels.compare(a, operator, "😀", 0, 0)));
        assertEquals("TFNFF FTNTT FFNTT TFNTT FTNFF TTNFF", all(operator -> Kernels.compare(a, operator, b, 0, 0)));
    }

    @Test
    void testBooleans() {
        final var a = bools(true, false, null, true);
        assertEquals("TFNT FTNF FTNF TTNT FFNF TFNT", all(operator -> Kernels.compare(a, operator, true, 0, 0)));
        assertEquals("FTNT TFNF FFNF FTNT TFNF TTNT",
                all(operator -> Kernels.compare(a, operator, bools(false, false, true, true), 0, 0)));
    }

    @Test
    void testBinaryComparesByItsBytes() {
        // Standard SQL compares binary by its bytes, unsigned, a shorter prefix first, as ORDER BY, MIN and MAX do.
        final var column = ListColumn.of("x", DataType.BINARY,
                Arrays.asList(new byte[]{1, 2}, new byte[]{1, 2, 3}, new byte[]{(byte) 255}, null)).value();
        assertEquals("TFFN FTTN FFFN TFFN FTTN TTTN",
                all(operator -> Kernels.compare(column, operator, new byte[]{1, 2}, 0, 0)));
        assertEquals("TTTN FFFN FFFN TTTN FFFN TTTN", all(operator -> Kernels.compare(column, operator, column, 0, 0)));
    }

    @Test
    void testAnIntegerAndADoubleCompareExactly() {
        // 2^53 + 1 is no double; the exact comparison still orders it after 2^53.
        assertTrue(Kernels.compare(9007199254740993L, 9007199254740992.0) > 0);
        assertTrue(Kernels.compare(9007199254740992.0, 9007199254740993L) < 0);
        assertEquals(0, Kernels.compare(3L, 3.0));
        assertTrue(Kernels.compare(1L, Double.NaN) < 0);
    }

    @Test
    void testAGatherWithoutNullsIsNotNullable() {
        // A nullable source with no null gathers to a column with no bitmap; a source with a null, or a
        // padding index, keeps one.
        final var clean = IntegerColumn.of("n", DataType.INT64, Arrays.asList(1L, 2L, 3L), true).value();
        assertTrue(clean.nullable());
        assertFalse(Kernels.gather(clean, new int[]{0, 2}).nullable());
        assertTrue(Kernels.gather(clean, new int[]{0, -1}).nullable());
        final var holed = IntegerColumn.of("n", DataType.INT64, Arrays.asList(1L, null, 3L), true).value();
        assertTrue(Kernels.gather(holed, new int[]{0, 2}).nullable());
    }

    @Test
    void testArithmeticResultTypes() {
        assertEquals(DataType.INT64, Kernels.type(DataType.INT64, DataType.INT64, BinaryOperator.PLUS));
        assertEquals(DataType.FLOAT64, Kernels.type(DataType.INT32, DataType.FLOAT32, BinaryOperator.PLUS));
        assertEquals(DataType.FLOAT64, Kernels.type(DataType.INT64, DataType.INT64, BinaryOperator.DIVIDE));
        assertEquals(DataType.DECIMAL, Kernels.type(DataType.DECIMAL, DataType.INT64, BinaryOperator.TIMES));
        assertEquals(DataType.FLOAT64, Kernels.type(DataType.DECIMAL, DataType.FLOAT64, BinaryOperator.PLUS));
        assertEquals(DataType.FLOAT64, Kernels.type(DataType.DECIMAL, DataType.DECIMAL, BinaryOperator.DIVIDE));
        assertEquals(DataType.INT64, Kernels.type(DataType.INT8, DataType.INT16, BinaryOperator.MODULO));
    }

    @Test
    void testIntegerArithmetic() {
        final var a = ints(7L, -7L, 7L, -7L, null, 0L);
        assertEquals("""
                int64[10,-4,4,-7,null,5]
                int64[4,-10,10,-7,null,-5]
                int64[21,-21,-21,0,null,0]
                ERR division by zero
                ERR division by zero
                """, arithmetic(a, ints(3L, 3L, -3L, 0L, 1L, 5L)));
        assertEquals("""
                int64[9,-5,9,-5,null,2]
                int64[5,-9,5,-9,null,-2]
                int64[14,-14,14,-14,null,0]
                float64[3.5,-3.5,3.5,-3.5,null,0.0]
                int64[1,-1,1,-1,null,0]
                """, arithmetic(a, 2L));
        assertEquals("""
                int64[7,-7,7,-7,null,0]
                int64[7,-7,7,-7,null,0]
                int64[0,0,0,0,null,0]
                ERR division by zero
                ERR division by zero
                """, arithmetic(a, 0L));
        assertEquals("""
                float64[8.5,-5.5,8.5,-5.5,null,1.5]
                float64[5.5,-8.5,5.5,-8.5,null,-1.5]
                float64[10.5,-10.5,10.5,-10.5,null,0.0]
                float64[4.666666666666667,-4.666666666666667,4.666666666666667,-4.666666666666667,null,0.0]
                float64[1.0,-1.0,1.0,-1.0,null,0.0]
                """, arithmetic(a, 1.5));
        assertEquals("""
                int64[null,null,null,null,null,null]
                int64[null,null,null,null,null,null]
                int64[null,null,null,null,null,null]
                float64[null,null,null,null,null,null]
                int64[null,null,null,null,null,null]
                """, arithmetic(a, null));
    }

    @Test
    void testIntegerOverflowFails() {
        final var tail = " exceeds the signed 64-bit range (cast an operand to a wider/decimal type)";
        assertEquals("ERR integer overflow in \"total\": 9223372036854775807 + 1" + tail,
                text(Kernels.arithmetic(ints(1L, MAX), BinaryOperator.PLUS, 1L, "total", 0, 0, null, INT64)));
        assertEquals("ERR integer overflow in \"total\": -9223372036854775808 - 1" + tail,
                text(Kernels.arithmetic(ints(MIN), BinaryOperator.MINUS, 1L, "total", 0, 0, null, INT64)));
        assertEquals("ERR integer overflow in \"p\": 4611686018427387904 * 2" + tail,
                text(Kernels.arithmetic(ints(4611686018427387904L), BinaryOperator.TIMES, 2L, "p", 0, 0, null, INT64)));
        assertEquals("ERR integer overflow in \"p\": -9223372036854775808 * -1" + tail,
                text(Kernels.arithmetic(ints(MIN), BinaryOperator.TIMES, -1L, "p", 0, 0, null, INT64)));
        assertEquals("ERR integer overflow in \"p\": -1 * -9223372036854775808" + tail,
                text(Kernels.arithmetic(ints(-1L), BinaryOperator.TIMES, MIN, "p", 0, 0, null, INT64)));
        assertEquals(Kind.INVALID, Kernels.arithmetic(ints(MAX), BinaryOperator.PLUS, 1L, "p", 0, 0, null, INT64)
                .error().kind());
        assertEquals("int64[9223372036854775806]",
                text(Kernels.arithmetic(ints(MAX), BinaryOperator.MINUS, 1L, "p", 0, 0, null, INT64)));
        assertEquals("int64[-9223372036854775808]", text(Kernels.arithmetic(ints(-4611686018427387904L),
                BinaryOperator.TIMES, 2L, "p", 0, 0, null, INT64)));
        assertEquals("int64[0]",
                text(Kernels.arithmetic(ints(MIN), BinaryOperator.MODULO, -1L, "p", 0, 0, null, INT64)));
    }

    @Test
    void testFloatArithmetic() {
        final var a = doubles(1.5, null, 7.5, -7.5, 2.0);
        final var b = doubles(2.0, 1.0, 2.0, 2.0, 0.0);
        assertEquals("""
                float64[3.5,null,9.5,-5.5,2.0]
                float64[-0.5,null,5.5,-9.5,2.0]
                float64[3.0,null,15.0,-15.0,0.0]
                ERR division by zero
                ERR division by zero
                """, arithmetic(a, b));
        assertEquals("""
                float64[2.5,null,8.5,-6.5,3.0]
                float64[0.5,null,6.5,-8.5,1.0]
                float64[1.5,null,7.5,-7.5,2.0]
                float64[1.5,null,7.5,-7.5,2.0]
                float64[0.5,null,0.5,-0.5,0.0]
                """, arithmetic(a, 1L));
        assertEquals("""
                float64[3.0,3.0,5.0,null,5.0]
                float64[-1.0,1.0,1.0,null,5.0]
                float64[2.0,2.0,6.0,null,0.0]
                ERR division by zero
                ERR division by zero
                """, arithmetic(ints(1L, 2L, 3L, null, 5L), b));
    }

    @Test
    void testDecimalArithmeticAtTheResultScale() {
        final var a = decimals(150L, 225L, -705L, null);
        final var b = decimals(5L, 10L, 20L, 1L);
        assertEquals("decimal[big:200,big:325,big:-505,null]",
                text(Kernels.arithmetic(a, BinaryOperator.PLUS, b, "r", 2, 1, 2, INT64)));
        assertEquals("decimal[big:100,big:125,big:-905,null]",
                text(Kernels.arithmetic(a, BinaryOperator.MINUS, b, "r", 2, 1, 2, INT64)));
        assertEquals("decimal[big:750,big:2250,big:-14100,null]",
                text(Kernels.arithmetic(a, BinaryOperator.TIMES, b, "r", 2, 1, 3, INT64)));
        assertEquals("decimal[big:0,big:25,big:-105,null]",
                text(Kernels.arithmetic(a, BinaryOperator.MODULO, b, "r", 2, 1, 2, INT64)));
        assertEquals("float64[3.0,2.25,-3.525,null]",
                text(Kernels.arithmetic(a, BinaryOperator.DIVIDE, b, "r", 2, 1, null, INT64)));
        assertEquals("ERR division by zero",
                text(Kernels.arithmetic(a, BinaryOperator.DIVIDE, decimals(0L, 0L, 1L, 1L), "r", 2, 1, null, INT64)));
        assertEquals("ERR division by zero",
                text(Kernels.arithmetic(a, BinaryOperator.MODULO, decimals(0L, 3L, 0L, 1L), "r", 2, 0, 2, INT64)));
        assertEquals("decimal[big:250,big:325,big:-605,null]",
                text(Kernels.arithmetic(a, BinaryOperator.PLUS, 1L, "r", 2, 0, 2, INT64)));
        assertEquals("float64[3.0,3.75,-5.55,null]",
                text(Kernels.arithmetic(a, BinaryOperator.PLUS, 1.5, "r", 2, 0, null, INT64)));
        assertEquals("decimal[big:300,big:675,big:-2820,null]",
                text(Kernels.arithmetic(a, BinaryOperator.TIMES, ints(2L, 3L, 4L, 5L), "r", 2, 0, 2, INT64)));
        assertEquals("decimal[big:250,big:425,big:-405,null]",
                text(Kernels.arithmetic(ints(1L, 2L, 3L, 4L), BinaryOperator.PLUS, a, "r", 0, 2, 2, INT64)));
    }

    @Test
    void testScalarArithmetic() {
        assertEquals("8", text(Kernels.scalar(5L, DataType.INT64, 0, BinaryOperator.PLUS, 3L, DataType.INT64, 0,
                null, "expr")));
        assertEquals("ERR integer overflow in \"n\": 9223372036854775807 + 1 exceeds the signed 64-bit range "
                + "(cast an operand to a wider/decimal type)",
                text(Kernels.scalar(MAX, DataType.INT64, 0,
                        BinaryOperator.PLUS, 1L, DataType.INT64, 0, null, "n")));
        assertEquals("big:250", text(Kernels.scalar(BigInteger.valueOf(150), DataType.DECIMAL, 2,
                BinaryOperator.PLUS, 1L, DataType.INT64, 0, 2, "expr")));
        assertEquals("0.75", text(Kernels.scalar(BigInteger.valueOf(150), DataType.DECIMAL, 2,
                BinaryOperator.DIVIDE, 2L, DataType.INT64, 0, null, "expr")));
        assertEquals("ERR division by zero", text(Kernels.scalar(5L, DataType.INT64, 0, BinaryOperator.MODULO, 0L,
                DataType.INT64, 0, null, "expr")));
        assertEquals("ERR division by zero", text(Kernels.scalar(BigInteger.valueOf(150), DataType.DECIMAL, 2,
                BinaryOperator.MODULO, BigInteger.ZERO, DataType.DECIMAL, 2, 2, "expr")));
        assertEquals("1.5", text(Kernels.scalar(7.5, DataType.FLOAT64, 0, BinaryOperator.MODULO, 2L,
                DataType.INT64, 0, null, "expr")));
    }

    @Test
    void testIsIn() {
        final var integers = ints(1L, 2L, 3L, null);
        assertEquals("TFTN", text(Kernels.isIn(integers, set(1L, 3L), false)));
        assertEquals("FTFN", text(Kernels.isIn(integers, set(1L, 3L), true)));
        assertEquals("TNNN", text(Kernels.isIn(integers, set(1L, null), false)));
        assertEquals("FNNN", text(Kernels.isIn(integers, set(1L, null), true)));
        final var texts = strings("a", "b", null, "a", "c");
        assertEquals("TFNTF", text(Kernels.isIn(texts, set("a"), false)));
        assertEquals("FTNFT", text(Kernels.isIn(texts, set("a"), true)));
        assertEquals("TNNTN", text(Kernels.isIn(texts, set("a", null), false)));
        assertEquals("FNNFN", text(Kernels.isIn(texts, set("a", null), true)));
        // An immutable set may refuse a null query; a list without a null must still work with one.
        assertEquals("TFNTF", text(Kernels.isIn(texts, Set.of("a"), false)));
    }

    @Test
    void testGatherPadsNegativeIndicesWithNulls() {
        final int[] indices = {2, 0, -1, 1};
        assertEquals("int64[null,10,null,20]", text(Kernels.gather(ints(10L, 20L, null), indices)));
        assertEquals("float64[3.5,1.5,null,2.5]", text(Kernels.gather(doubles(1.5, 2.5, 3.5), indices)));
        assertEquals("string[c,a,null,null]", text(Kernels.gather(strings("a", null, "c"), indices)));
        assertEquals("boolean[null,true,null,false]", text(Kernels.gather(bools(true, false, null), indices)));
        assertEquals("decimal[big:3,big:1,null,big:2]", text(Kernels.gather(decimals(1L, 2L, 3L), indices)));
        assertEquals("int64[30,10]", text(Kernels.gather(ints(10L, 20L, 30L), new int[]{2, 0})));
    }

    /**
     * Each primitive buffer gathers by its own loop, a slice from its start.
     */
    @Test
    void testGatherKeepsEachPrimitiveBuffer() {
        final int[] indices = {2, 0, -1, 1};
        for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32)) {
            assertEquals(type.toString().toLowerCase(Locale.ROOT) + "[3,1,null,2]", text(Kernels.gather(
                    IntegerColumn.of("x", type, Arrays.asList(1L, 2L, 3L)).value(), indices)));
        }
        assertEquals("float32[3.5,1.5,null,2.5]", text(Kernels.gather(FloatColumn.of("x", DataType.FLOAT32,
                Arrays.asList(1.5, 2.5, 3.5)).value(), indices)));
        // A slice gathers from its own rows, not its parent's.
        assertEquals("int64[40,20,null,30]", text(Kernels.gather(ints(10L, 20L, 30L, 40L).slice(1, 4), indices)));
    }

    @Test
    void testInterleaveAndConcat() {
        assertEquals("int64[10,3,1,20,2]", text(Kernels.interleave(List.of(ints(1L, 2L, 3L), ints(10L, 20L)),
                new int[]{1, 0, 0, 1, 0}, new int[]{0, 2, 0, 1, 1})));
        assertEquals("int64[1,null,3]", text(Kernels.concat(List.of(ints(1L, null), ints(3L)))));
    }

    // An int16 column is rebuilt as int16, not int32.

    @Test
    void testColumnFromValuesKeepsInt16() {
        assertEquals(DataType.INT16, Kernels.values("v", DataType.INT16, List.of(1L, 2L, 3L)).value().type());
    }

    @Test
    void testConstantAndMaskConversions() {
        assertEquals("float64[5.0,5.0,5.0]", text(Kernels.constant(5L, DataType.FLOAT64, "lit", 3)));
        assertEquals("int64[5,5]", text(Kernels.constant(5L, DataType.INT64, "lit", 2)));
        assertEquals("string[null,null]", text(Kernels.constant(null, DataType.STRING, "lit", 2)));
        assertEquals("boolean[true,false,null]", text(Kernels.column(mask("TFN"), "m")));
        assertEquals("TNF", text(Kernels.mask(bools(true, null, false))));
        assertFalse(Kernels.column(mask("TF"), "m").nullable());
    }

    @Test
    void testNumberNumbersRepeatedNamesAndKeepsDecimals() {
        // The numbering a SQL and a DataFrame result take, each field keeping its qualifier, precision and scale.
        final var table = Table.of("t", List.of(ints(1L).withName("id"), ints(2L).withName("id"),
                decimals(150L).withName("price")),
                new Schema(List.of(
                        Field.of("id", DataType.INT64).withQualifier("t"),
                        Field.of("id", DataType.INT64).withQualifier("u"),
                        Field.decimal("price", 10, 2).withQualifier("t"))))
                .value();
        final var out = Kernels.number(table).value();
        assertEquals(List.of("t.id/null/null", "u.id_1/null/null", "t.price/10/2"), out.schema().fields().stream()
                .map(field -> field.qualifier() + "." + field.name() + "/" + field.precision() + "/" + field.scale())
                .toList());
        assertEquals(List.of("id", "id_1", "price"), out.columns().stream().map(Column::name).toList());
        final var unique = Table.of("t", List.of(ints(1L)), new Schema(List.of(Field.of("x", DataType.INT64))))
                .value();
        assertSame(unique, Kernels.number(unique).value());
    }

    @Test
    void testTextWritesADecimalOnlyAtAScale() {
        assertEquals("1.50", Kernels.text(BigInteger.valueOf(150), 2));
        assertEquals("1e+21", Kernels.text(1e21, 0));
        assertThrows(IllegalArgumentException.class, () -> Kernels.text(BigInteger.valueOf(150)));
        assertThrows(IllegalArgumentException.class, () -> Kernels.text(List.of(1L)));
    }
}
