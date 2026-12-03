package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scalar functions check their argument types when the query is planned, naming the function and the argument, over
 * the correctness tables; then the functions' domains and messages.
 */
class ArgumentTypesTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"SELECT SQRT('x') AS r|SQRT,argument 1",
            "SELECT ABS(name) AS r FROM t WHERE id > 100|ABS,argument 1", "SELECT TRUE + 1 AS r|boolean",
            "SELECT ROUND(1.5, 'a') AS r|ROUND,argument 2", "SELECT POWER(2, 'x') AS r|POWER,argument 2",
            "SELECT SUBSTR('hello', 2.0) AS r|SUBSTR,argument 2", "SELECT LEFT('hello', 'x') AS r|LEFT,argument 2"})
    void testAnArgumentOfTheWrongTypeNamesTheFunctionAndTheArgument(final String sql, final String words) {
        final var error = failsWith(engine.execute(sql), Kind.INVALID);
        for (final var word : words.split(",")) {
            assertTrue(error.message().contains(word), error.message());
        }
        assertFalse(error.message().contains("Invalid argument"), error.message());
    }

    @Test
    void testNULLArgumentsAreStillAccepted() {
        assertEquals(List.of(Arrays.asList(null, null, null)), JoinTests.values(engine,
                "SELECT SQRT(NULL) AS a, ABS(NULL) AS b, SUBSTR('hello', NULL) AS c"));
    }

    // The domains and messages

    @Test
    void testTheMessages() {
        final String[][] cases = {{"SQRT('x')", "SQRT takes a number for argument 1, not string"},
                {"POWER(2, 'x')", "POWER takes a number for argument 2, not string"},
                {"ROUND(TRUE)", "ROUND takes a number for argument 1, not boolean"},
                {"SUBSTR('hello', 2.0)", "SUBSTR takes an integer for argument 2, not decimal"},
                {"SUBSTR('hello', 1, CAST(2 AS DOUBLE))", "SUBSTR takes an integer for argument 3, not float64"},
                {"SUBSTR('hello', 'x')", "SUBSTR takes an integer for argument 2, not string"},
                {"LEFT('hello', 'x')", "LEFT takes an integer for argument 2, not string"},
                {"RIGHT('hello', 1.5e0)", "RIGHT takes an integer for argument 2, not float64"},
                {"LEFT('hello', TRUE)", "LEFT takes an integer for argument 2, not boolean"},
                {"TRUE + 1", "Cannot apply + to boolean and int32; CAST the boolean to a number"},
                {"1 - TRUE", "Cannot apply - to int32 and boolean; CAST the boolean to a number"},
                {"TRUE + TRUE", "Cannot apply + to boolean and boolean; CAST the boolean to a number"},
                {"TRUE + NULL", "Cannot apply + to boolean and null; CAST the boolean to a number"},
                {"TRUE + 'x'", "Cannot apply + to boolean and string; CAST the boolean to a number"},
                {"MOD(TRUE, 2)", "Cannot apply % to boolean and int32; CAST the boolean to a number"}};
        for (final var each : cases) {
            assertEquals(each[1], failsWith(engine.execute("SELECT " + each[0]), Kind.INVALID).message(), each[0]);
        }
    }

    @Test
    void testAPositionIsRefusedByTypeWhenPlannedThoughNoRowReachesIt() {
        assertEquals("SUBSTR takes an integer for argument 2, not decimal",
                failsWith(engine.execute("SELECT SUBSTR(name, 2.0) FROM t WHERE id > 100"), Kind.INVALID).message());
    }

    @Test
    void testSUBSTRClampsAHugeLength() {
        assertEquals(List.of(List.of("ello", "", "")), JoinTests.values(engine,
                "SELECT SUBSTR('hello', 2, 9223372036854775807) AS a, "
                        + "SUBSTR('hello', -9223372036854775807, 9223372036854775807) AS b, "
                        + "SUBSTR('hello', 9223372036854775807, 9223372036854775807) AS c"));
    }

    @Test
    void testSQRTOfANegativeNumberIsInvalid() {
        for (final var sql : List.of("SELECT SQRT(-1)", "SELECT SQRT(-1.5)", "SELECT SQRT(salary - 70000) FROM t")) {
            assertEquals("SQRT cannot take the square root of a negative number",
                    failsWith(engine.execute(sql), Kind.INVALID).message(), sql);
        }
        assertEquals(List.of(List.of(-0.0, Double.NaN, 2.0)), JoinTests.values(engine,
                "SELECT SQRT(-0.0e0) AS a, SQRT(CAST('NaN' AS DOUBLE)) AS b, SQRT(4) AS c"));
    }

    @Test
    void testPOWEROfANegativeNumberToAFractionIsInvalid() {
        for (final var sql : List.of("SELECT POWER(-8, 0.5)", "SELECT POWER(-8, 1.0 / 3)")) {
            assertEquals("POWER of a negative number to a fractional exponent is not real",
                    failsWith(engine.execute(sql), Kind.INVALID).message(), sql);
        }
        assertEquals(List.of(List.of(64.0, -512.0, Double.POSITIVE_INFINITY, Double.NaN, Math.sqrt(2))),
                JoinTests.values(engine, "SELECT POWER(-8, 2) AS a, POWER(-8, 3.0) AS b, "
                        + "POWER(-2, CAST('Infinity' AS DOUBLE)) AS c, POWER(-2, CAST('NaN' AS DOUBLE)) AS d, "
                        + "POWER(2, 0.5) AS e"));
    }

    @Test
    void testTRIMRemovesSpacesOnly() {
        assertEquals(List.of(List.of("a", 2L, "\ta\t", "\u00a0a")), JoinTests.values(engine,
                "SELECT TRIM('  a  ') AS a, LENGTH(TRIM(' a\t ')) AS b, TRIM(' \ta\t ') AS c, "
                        + "TRIM('\u00a0a ') AS d"));
    }
}
