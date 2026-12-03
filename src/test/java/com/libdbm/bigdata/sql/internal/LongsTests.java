package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Integer arithmetic over int64 columns and literals, on their {@code long}s,
 * gives what the boxed loop gives, which a list column of the same values takes: the same values, nulls,
 * overflow and division by zero.
 */
class LongsTests {

    private static final List<BinaryOperator> OPERATORS = List.of(BinaryOperator.PLUS, BinaryOperator.MINUS,
            BinaryOperator.TIMES, BinaryOperator.DIVIDE, BinaryOperator.MODULO);

    private static final long[] POOL = {0, 1, -1, 2, 7, -9, 1_000_003, Long.MAX_VALUE, Long.MIN_VALUE, 3_037_000_500L};

    /**
     * A column's values, or the failure's kind and message.
     */
    private static Object outcome(final Result<Column, ErrorDetails> result) {
        return result.ok() ? result.value().values() : result.error().kind() + " " + result.error().message();
    }

    private static List<Long> values(final Random random, final int rows) {
        final var out = new ArrayList<Long>(rows);
        for (var i = 0; i < rows; i++) {
            out.add(random.nextInt(8) == 0 ? null : POOL[random.nextInt(POOL.length)]);
        }
        return out;
    }

    @Test
    void testColumnsAndLiteralsAgreeWithTheBoxedLoop() {
        final var random = new Random(13);
        for (var round = 0; round < 300; round++) {
            final var rows = 1 + random.nextInt(6);
            final var x = values(random, rows);
            final var y = values(random, rows);
            final Column a = ok(IntegerColumn.of("a", DataType.INT64, x));
            final Column b = ok(IntegerColumn.of("b", DataType.INT64, y));
            final Column boxedA = ok(ListColumn.of("a", DataType.INT64, x));
            final Column boxedB = ok(ListColumn.of("b", DataType.INT64, y));
            final var literal = POOL[random.nextInt(POOL.length)];
            for (final var operator : OPERATORS) {
                assertEquals(outcome(Kernels.arithmetic(boxedA, operator, boxedB, "r", 0, 0, null, DataType.INT64)),
                        outcome(Kernels.arithmetic(a, operator, b, "r", 0, 0, null, DataType.INT64)),
                        x + " " + operator + " " + y);
                assertEquals(outcome(Kernels.arithmetic(boxedA, operator, literal, "r", 0, 0, null,
                        DataType.INT64)), outcome(
                                Kernels.arithmetic(a, operator, literal, "r", 0, 0, null,
                                        DataType.INT64)),
                        x + " " + operator + " " + literal);
            }
        }
    }
}
