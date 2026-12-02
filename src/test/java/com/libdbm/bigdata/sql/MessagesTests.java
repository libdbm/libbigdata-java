package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Parser and binder errors name the rule broken, over a table {@code t}.
 */
class MessagesTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "b", 2L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testAnAggregateInGROUPBYSaysSo() {
        for (final var sql : List.of("SELECT COUNT(*) FROM t GROUP BY COUNT(*)", "SELECT a FROM t GROUP BY SUM(a)",
                "SELECT SUM(a) AS s FROM t GROUP BY s")) {
            assertEquals("GROUP BY cannot contain an aggregate: group by a column or expression of the input",
                    failsWith(engine.execute(sql), Kind.INVALID, "GROUP BY cannot contain an aggregate").message(),
                    sql);
        }
    }

    @Test
    void testANestedAggregateSaysSo() {
        failsWith(engine.execute("SELECT SUM(MAX(a)) FROM t"), Kind.INVALID, "cannot be nested");
    }

    @Test
    void testNegationOverflowSaysSo() {
        for (final var sql : List.of("SELECT -(-9223372036854775807 - 1)",
                "SELECT -x FROM (SELECT CAST(-128 AS TINYINT) AS x) y")) {
            final var error = failsWith(engine.execute(sql), Kind.INVALID, "overflow in negation");
            assertFalse(error.message().contains("0 -"), sql);
        }
    }

    @Test
    void testAZeroLengthIdentifierIsAParseError() {
        for (final var sql : List.of("SELECT 1 AS \"\"", "SELECT \"\" FROM t")) {
            failsWith(engine.execute(sql), Kind.INVALID, "SQL Parse Error");
        }
    }

    @Test
    void testComparisonsDoNotChain() {
        for (final var sql : List.of("SELECT 1 < 2 = TRUE", "SELECT a = b = TRUE FROM t")) {
            assertEquals("SQL Parse Error: comparisons do not chain: parenthesize one side of =",
                    failsWith(engine.execute(sql), Kind.INVALID, "SQL Parse Error").message(), sql);
        }
    }

    @Test
    void testISStillFollowsAComparison() {
        final var table = ok(engine.execute("SELECT (a = 1) IS TRUE AS x, a IS NULL = FALSE AS y FROM t"));
        assertEquals(row("x", true, "y", true), table.row(0));
    }
}
