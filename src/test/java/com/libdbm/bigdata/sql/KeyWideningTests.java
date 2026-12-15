package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.dataframe.DataFrame;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Integer and floating keys compare as DOUBLE, as {@code =} compares them, in a hash join and in IN; boxed keys of
 * integers above 2^53 that differ stay distinct.
 */
class KeyWideningTests {

    // 2^53 + 1 is 2^53 as a DOUBLE.
    private static final String SIDES = "(SELECT 9007199254740993 AS x) a JOIN (SELECT CAST(9007199254740992 AS DOUBLE) "
            + "AS y) b";

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private String values(final String sql) {
        return JoinTests.values(engine, sql).toString();
    }

    @Test
    void testAHashJoinOfIntegerAndDoubleKeysWidensToDOUBLE() {
        assertEquals("[[true]]", values("SELECT 9007199254740993 = CAST(9007199254740992 AS DOUBLE)"));
        assertEquals("[[9007199254740993]]", values("SELECT a.x FROM " + SIDES + " ON a.x = b.y"));
        assertEquals("[[9007199254740993]]", values("SELECT a.x FROM " + SIDES + " ON b.y = a.x"));
        assertEquals("[[1, 1.0]]", values("SELECT a.x, b.y FROM (SELECT 1 AS x) a JOIN (SELECT 1.0E0 AS y) b "
                + "ON a.x = b.y"));
        assertEquals("[]", values("SELECT a.x FROM (SELECT 1 AS x) a JOIN (SELECT 1.5E0 AS y) b ON a.x = b.y"));
    }

    @Test
    void testINOverAMixComparesAsDOUBLE() {
        assertEquals("[[true, true, false]]", values("SELECT 9007199254740993 IN (CAST(9007199254740992 AS DOUBLE), "
                + "1.5E0), 2 IN (2.0E0), 2 IN (2.5E0)"));
        assertEquals("[[true]]", values("SELECT 9007199254740993 IN (SELECT CAST(9007199254740992 AS DOUBLE))"));
        assertEquals("[[9007199254740993]]", values("SELECT x FROM (SELECT 9007199254740993 AS x) a WHERE x IN "
                + "(SELECT CAST(9007199254740992 AS DOUBLE))"));
        assertEquals("[]", values("SELECT x FROM (SELECT 9007199254740993 AS x) a WHERE x NOT IN "
                + "(SELECT CAST(9007199254740992 AS DOUBLE))"));
    }

    @Test
    void testIntegersAbove2To53ThatDifferStayDistinct() {
        assertEquals("[[2, 2]]", values("SELECT COUNT(DISTINCT x), COUNT(*) FROM (SELECT x FROM (VALUES "
                + "(9007199254740993), (9007199254740992)) v(x) GROUP BY x) g"));
        assertEquals("[[2]]", values("SELECT COUNT(*) FROM (SELECT DISTINCT x FROM (VALUES (9007199254740993), "
                + "(9007199254740992)) v(x)) d"));
    }

    /**
     * A DataFrame join plans the same hash join, so an integer key matches the double it equals. It joins by name,
     * merging the key into its common type, DOUBLE, so an integer no DOUBLE holds exactly is refused, not rounded.
     */
    @Test
    void testADataFrameJoinMatchesAsTheHashJoin() {
        final var left = ok(DataFrame.rows(List.of(Map.of("k", 2L, "a", "x"), Map.of("k", 3L, "a", "z"))));
        final var right = ok(DataFrame.rows(List.of(Map.of("k", 2.0, "b", "y"))));
        assertEquals(1, ok(left.join(right, "k").execute()).size());
        final var big = ok(DataFrame.rows(List.of(Map.of("k", 9007199254740993L, "a", "x"))));
        final var near = ok(DataFrame.rows(List.of(Map.of("k", 9007199254740992.0, "b", "y"))));
        failsWith(big.join(near, "k").execute(), Kind.INVALID, "cannot be represented exactly as float64");
    }
}
