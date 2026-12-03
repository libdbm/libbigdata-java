package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Arithmetic associativity and precedence, and integer literals beyond int64.
 */
class ArithmeticTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t", List.of(IntegerColumn.of("n", DataType.INT64, List.of(1L), false)
                .value()), new Schema(List.of(Field.of("n", DataType.INT64, false)))).value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Object value(final String expression) {
        return ok(engine.execute("SELECT " + expression + " AS v FROM t")).column("v").value().orElseThrow().value(0);
    }

    @Test
    void testChainedSubtractionGroupsLeft() {
        assertEquals(5L, value("10 - 3 - 2")); // right-assoc would give 9
    }

    @Test
    void testChainedDivisionGroupsLeft() {
        assertEquals(10.0, value("100 / 5 / 2")); // right-assoc would give 40.0
    }

    @Test
    void testChainedModuloGroupsLeft() {
        assertEquals(0L, value("20 % 7 % 2")); // right-assoc would give 20 % 1 = 0
    }

    @Test
    void testAFourOperandSubtractionChainGroupsLeft() {
        assertEquals(83L, value("100 - 10 - 5 - 2")); // right-assoc gives 93
    }

    @Test
    void testMixedAndFoldInSourceOrder() {
        assertEquals(4L, value("1 + 2 - 3 + 4"));
    }

    @Test
    void testBindsTighterThan() {
        assertEquals(4L, value("10 - 2 * 3")); // left-to-right would give 24
    }

    @Test
    void testMixedPrecedenceAcrossAllFourOperators() {
        // 1 + (2*3) - (4/2) = 5
        assertEquals(5.0, value("1 + 2 * 3 - 4 / 2"));
    }

    @Test
    void testChainedMultiplicationIsStable() {
        assertEquals(24L, value("2 * 3 * 4"));
    }

    @Test
    void testParenthesesOverrideTheFold() {
        assertEquals(9L, value("10 - (3 - 2)"));
        assertEquals(5L, value("(10 - 3) - 2"));
    }

    @Test
    void testALoneOperandIsUnwrapped() {
        assertEquals(7L, value("7"));
    }

    /**
     * Integer literals beyond int64.
     */
    @Nested
    class IntegerLiterals {

        private List<DataType> types(final String sql) {
            return ok(engine.execute(sql)).schema().fields().stream().map(Field::type).toList();
        }

        @Test
        void testTheInt64MinimumIsAnInt64() {
            final var sql = "SELECT -9223372036854775808, 9223372036854775807";
            assertEquals(List.of(DataType.INT64, DataType.INT64), types(sql));
            assertEquals(List.of(List.of(Long.MIN_VALUE, Long.MAX_VALUE)), JoinTests.values(engine, sql));
        }

        @Test
        void testALargerLiteralIsAnExactDECIMALP0() {
            final var table = ok(engine.execute("SELECT 9223372036854775808 AS a, "
                    + "-99999999999999999999999999999999999999 AS b"));
            assertEquals(List.of(DataType.DECIMAL, DataType.DECIMAL),
                    table.schema().fields().stream().map(Field::type).toList());
            assertEquals(List.of(0, 0), table.schema().fields().stream().map(Field::scale).toList());
            final var row = table.row(0);
            assertEquals("9223372036854775808", String.valueOf(row.get("a")));
            assertEquals("-99999999999999999999999999999999999999", String.valueOf(row.get("b")));
            assertEquals(List.of(List.of(true)),
                    JoinTests.values(engine, "SELECT 9223372036854775808 - 1 = 9223372036854775807"));
        }

        @Test
        void testPast38DigitsItIsADOUBLEAsInDuckDB() {
            assertEquals(List.of(DataType.FLOAT64), types("SELECT 999999999999999999999999999999999999999"));
        }

        /**
         * A whole literal past 38 digits stays exact up to 2^128 - 1, and negated down to -2^127, as DuckDB 1.5.5
         * keeps it (HUGEINT, UHUGEINT); past them, and for a literal with a point, it is a double, as in DuckDB.
         */
        @Test
        void testPast38DigitsAWholeLiteralStaysExactWithinDuckDBsWidestIntegers() {
            final var table = ok(engine.execute("SELECT 123456789012345678901234567890123456789 AS a, "
                    + "340282366920938463463374607431768211455 AS b, -170141183460469231731687303715884105728 AS c"));
            assertEquals(List.of(DataType.DECIMAL, DataType.DECIMAL, DataType.DECIMAL),
                    table.schema().fields().stream().map(Field::type).toList());
            assertEquals(List.of(39, 39, 39), table.schema().fields().stream().map(Field::precision).toList());
            final var row = table.row(0);
            assertEquals(List.of("123456789012345678901234567890123456789", "340282366920938463463374607431768211455",
                    "-170141183460469231731687303715884105728"),
                    List.of(String.valueOf(row.get("a")),
                            String.valueOf(row.get("b")), String.valueOf(row.get("c"))));
            assertEquals(List.of(List.of(true)), JoinTests.values(engine,
                    "SELECT 123456789012345678901234567890123456789 > 12345678901234567890123456789012345678"));
            assertEquals(List.of(DataType.FLOAT64, DataType.FLOAT64, DataType.FLOAT64),
                    types("SELECT 340282366920938463463374607431768211456, "
                            + "-170141183460469231731687303715884105729, 12345678901234567890123456789012345678.9"));
        }
    }
}
