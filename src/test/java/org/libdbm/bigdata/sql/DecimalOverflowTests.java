package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libdbm.bigdata.core.Kind;

import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A DECIMAL result needing more than 38 digits is INVALID: decimal arithmetic, and SUM past 38 digits, where DuckDB
 * and PostgreSQL return a value past the column's declared precision.
 */
class DecimalOverflowTests {

    private static final String NINES = "99999999999999999999999999999999999999";

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT CAST(" + NINES + " AS DECIMAL(38,0)) + 1",
            "SELECT CAST(9999999999999999999 AS DECIMAL(38,0)) * CAST(9999999999999999999999 AS DECIMAL(38,0))"})
    void testOverflows(final String sql) {
        failsWith(engine.execute(sql), Kind.INVALID, "overflow");
    }

    /**
     * Decimal arithmetic past 38 digits is INVALID, and its message names the operator.
     */
    @Test
    void testDecimalArithmeticPast38DigitsIsInvalid() {
        failsWith(engine.execute("SELECT CAST(" + NINES + " AS DECIMAL(38,0)) + 1"), Kind.INVALID,
                "decimal overflow in \"expr\": the result of + needs more than 38 digits (cast an operand to DOUBLE)");
        failsWith(engine.execute("SELECT 99999999999999999999.9 * 99999999999999999999.9"), Kind.INVALID,
                "decimal overflow in \"expr\": the result of * needs more than 38 digits");
        failsWith(engine.execute("SELECT -CAST(" + NINES + " AS DECIMAL(38,0)) - 1"), Kind.INVALID,
                "the result of - needs more than 38 digits");
        assertEquals(List.of(new BigInteger(NINES).subtract(BigInteger.ONE), BigInteger.ONE),
                ok(engine.execute("SELECT CAST(" + NINES + " AS DECIMAL(38,0)) - 1 AS a, CAST(" + NINES
                        + " AS DECIMAL(38,0)) % 7 AS b")).rows().getFirst().values().stream()
                        .map(value -> new BigInteger(value.toString())).toList());
    }

    /**
     * A SUM past 38 digits is INVALID.
     */
    @Test
    void testASUMPast38DigitsIsInvalid() {
        failsWith(engine.execute("SELECT SUM(x) FROM (SELECT CAST(" + NINES + " AS DECIMAL(38,0)) AS x "
                        + "UNION ALL SELECT CAST(1 AS DECIMAL(38,0))) t"), Kind.INVALID,
                "decimal overflow in \"SUM\": the sum needs more than 38 digits (cast the argument to DOUBLE)");
        failsWith(engine.execute("SELECT k, SUM(x) FROM (SELECT 1 AS k, CAST(" + NINES.substring(2)
                        + ".99 AS DECIMAL(38,2)) AS x UNION ALL SELECT 1, CAST(0.01 AS DECIMAL(38,2))) t GROUP BY k"),
                Kind.INVALID, "decimal overflow");
        final var table = ok(engine.execute("SELECT SUM(x) AS s FROM (SELECT CAST(" + NINES.substring(1)
                + "8 AS DECIMAL(38,0)) AS x UNION ALL SELECT CAST(1 AS DECIMAL(38,0))) t"));
        assertEquals(NINES, table.row(0).get("s").toString());
    }
}
