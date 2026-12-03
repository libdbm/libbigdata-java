package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the limits {@link SQLParser} keeps against denial of service: the nesting depth of an expression and the
 * branches of a statement. The places the depth and branch limits fall for each kind of statement are those found by
 * running a reference parser.
 */
class LimitsTests {

    private static final String DEEP = "SQL expression nests deeper than 4096 levels";

    private final SQLParser parser = new SQLParser();

    private static String chain(final int operands) {
        return String.join(" + ", Collections.nCopies(operands, "1"));
    }

    private void rejects(final String sql) {
        final var result = parser.parse(sql);
        assertFalse(result.ok(), () -> sql.substring(0, Math.min(80, sql.length())));
        assertEquals(Kind.INVALID, result.error().kind());
    }

    // ---- SQL parser DoS guard ----

    @Test
    void testDeeplyNestedParenthesesFailInsteadOfOverflowing() {
        rejects("SELECT " + "(".repeat(400) + "1" + ")".repeat(400));
    }

    @Test
    void testAModestlyNestedExpressionStillParses() {
        assertTrue(parser.parse("SELECT (((1)))").ok());
    }

    @Test
    void testParenthesesInsideADoubleQuotedStringDoNotTripTheGuard() {
        assertTrue(parser.parse("SELECT \"" + "(".repeat(400) + "\"").ok());
    }

    @Test
    void testParenthesesInsideABacktickIdentifierDoNotTripTheGuard() {
        assertTrue(parser.parse("SELECT `" + "(".repeat(400) + "` FROM t").ok());
    }

    /**
     * A right-nested set operation is parsed once per level, not once per path: depth 30 is immediate.
     */
    @Test
    @Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testARightNestedSetOperationParsesInLinearTime() {
        var sql = "(SELECT 1)";
        for (var i = 0; i < 30; i++) {
            sql = "(SELECT 1) UNION (" + sql + ")";
        }
        assertTrue(parser.parse(sql).ok());
        assertTrue(parser.parse(sql + " ORDER BY 1 LIMIT 1").ok());
    }

    // ---- expression nesting limit ----

    @Test
    void test2000NestedCaseExpressionsFail() {
        rejects("SELECT " + "CASE WHEN a = 1 THEN ".repeat(2000) + "1" + " END".repeat(2000) + " FROM t");
    }

    @Test
    void testCaseNestingPastTheLimitIsRejectedBeforeParsing() {
        final var result = parser.parse("SELECT " + "CASE WHEN a = 1 THEN ".repeat(300) + "1" + " END".repeat(300)
                + " FROM t");
        assertTrue(result.error().message().contains("300 levels"), result.error().message());
    }

    @Test
    void test2000ChainedNotFail() {
        rejects("SELECT * FROM t WHERE " + "NOT ".repeat(2000) + "a = 1");
    }

    @Test
    void test2000ChainedUnaryMinusFail() {
        rejects("SELECT " + "- ".repeat(2000) + "1 FROM t");
    }

    @Test
    void testModestNestingStillParses() {
        final var sql = "SELECT " + "CASE WHEN a = 1 THEN ".repeat(200) + "1" + " END".repeat(200) + " FROM t "
                + "WHERE NOT (" + "(".repeat(50) + "a = 1" + ")".repeat(50) + ")";
        assertInstanceOf(Statement.Select.class, parser.parse(sql).value());
    }

    @Test
    @Timeout(10)
    void testNestedDerivedTablesParseInLinearTime() {
        for (final var depth : new int[]{20, 250}) {
            final var start = System.nanoTime();
            final var sql = "SELECT * FROM " + "(SELECT * FROM ".repeat(depth) + "t" + ") x".repeat(depth);
            assertInstanceOf(Statement.Select.class, parser.parse(sql).value());
            assertTrue(System.nanoTime() - start < 1_000_000_000L, "depth " + depth);
        }
    }

    @Test
    void testKeywordsInsideIdentifiersAndStringsAreNotCounted() {
        final var sql = "SELECT \"case\", 'CASE CASE CASE', notes, endpoint FROM t WHERE NOT a = 1";
        assertInstanceOf(Statement.Select.class, parser.parse(sql).value());
    }

    // ---- where the limits fall, as the reference parser places them ----

    /**
     * For each place an expression may stand, {@code first} is the length of {@code 1 + 1 + ...} first rejected: an
     * operand that is itself in an expression ({@code ... = 1}, a call's argument) is one level deeper.
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "SELECT #|4097", "SELECT a FROM t WHERE # = 1|4096", "SELECT a FROM t WHERE a IN (SELECT #)|4096",
            "SELECT * FROM a JOIN b ON # = 1|4096", "SELECT * FROM VALUES (#)|4097", "SELECT * FROM (SELECT #) d|4097",
            "WITH x AS (SELECT #) SELECT 1|4097", "INSERT INTO 't' VALUES (#)|4097", "UPDATE 't' SET a = #|4097",
            "DELETE FROM 't' WHERE # = 1|4096",
            "MERGE INTO 't' USING (SELECT # AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE|4097",
            "CREATE VIEW v AS SELECT #|4097", "SELECT a FROM t ORDER BY #|4097",
            "SELECT a FROM t GROUP BY # HAVING # > 0|4096", "SELECT f(#)|4096", "SELECT CASE WHEN # THEN 1 END|4096",
            "SELECT CAST(# AS INT)|4096", "SELECT 1 UNION SELECT #|4097",
            "SELECT * FROM a JOIN b USING (x) WHERE # = 1|4096"})
    void testTheDepthLimitFallsWhereExpected(final String shape, final int first) {
        assertTrue(parser.parse(shape.replace("#", chain(first - 1))).ok(), shape);
        final var result = parser.parse(shape.replace("#", chain(first)));
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals(DEEP, result.error().message());
    }

    @Test
    void testTheDepthLimitAppliesToASingleExpression() {
        assertTrue(parser.expression(chain(4096)).ok());
        assertEquals(DEEP, parser.expression(chain(4097)).error().message());
    }

    @Test
    void testAMergeSetIsChecked() {
        // The walk reaches a MERGE's SET values as well as its source query.
        final var sql = "MERGE INTO 't' USING 's' ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = ";
        assertTrue(parser.parse(sql + chain(4096)).ok());
        assertEquals(DEEP, parser.parse(sql + chain(4097)).error().message());
        assertEquals(DEEP, parser.parse(sql + "1, w = " + chain(4097)).error().message());
    }

    @Test
    void testACREATETABLEQueryIsChecked() {
        // The query of a CREATE TABLE is checked when parsed, never left to fail deep in planning.
        assertTrue(parser.parse("CREATE TABLE c AS SELECT " + chain(4096)).ok());
        assertEquals(DEEP, parser.parse("CREATE TABLE c AS SELECT " + chain(4097)).error().message());
    }

    @Test
    void testAMergeConditionAndInsertValuesAreChecked() {
        // The walk reaches a MERGE's condition and its INSERT values.
        final var sql = "MERGE INTO 't' USING 's' ON t.id = s.id WHEN MATCHED AND ";
        assertTrue(parser.parse(sql + chain(4096) + " THEN DELETE").ok());
        assertEquals(DEEP, parser.parse(sql + chain(4097) + " THEN DELETE").error().message());
        assertEquals(DEEP, parser.parse("MERGE INTO 't' USING 's' ON t.id = s.id WHEN NOT MATCHED THEN INSERT "
                + "VALUES (" + chain(4097) + ")").error().message());
    }

    @ParameterizedTest
    @ValueSource(strings = {"EXCEPT", "INTERSECT"})
    void testAnExceptOrIntersectChainPastTheLimitIsInvalid(final String operator) {
        assertTrue(parser.parse(String.join(" " + operator + " ", Collections.nCopies(2048, "SELECT 1"))).ok());
        final var result = parser.parse(String.join(" " + operator + " ", Collections.nCopies(2049, "SELECT 1")));
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("An EXCEPT/INTERSECT chain joins 2049 branches (limit 2048)", result.error().message());
    }

    @ParameterizedTest
    @ValueSource(strings = {"UNION", "UNION ALL"})
    void testAUnionChainHasNoBranchLimit(final String operator) {
        assertTrue(parser.parse(String.join(" " + operator + " ", Collections.nCopies(2049, "SELECT 1"))).ok());
    }

    @Test
    void testOnlyExceptAndIntersectCountInAMixedChain() {
        final var sql = new StringBuilder("SELECT 1");
        for (var i = 1; i < 2049; i++) {
            sql.append(i % 2 == 0 ? " EXCEPT SELECT 1" : " INTERSECT SELECT 1").append(" UNION SELECT 1");
        }
        assertEquals("An EXCEPT/INTERSECT chain joins 2049 branches (limit 2048)",
                parser.parse(sql.toString()).error().message());
    }

    @Test
    void testAChainInASubqueryIsChecked() {
        final var sql = "SELECT * FROM (" + String.join(" EXCEPT ", Collections.nCopies(2049, "SELECT 1")) + ") d";
        assertEquals("An EXCEPT/INTERSECT chain joins 2049 branches (limit 2048)", parser.parse(sql).error().message());
    }

    @Test
    void testTheBranchLimitIsFoundBeforeTheDepthBelowIt() {
        final var chain = String.join(" EXCEPT ", Collections.nCopies(2049, "SELECT 1"));
        assertEquals("An EXCEPT/INTERSECT chain joins 2049 branches (limit 2048)",
                parser.parse(chain + " ORDER BY " + chain(5000)).error().message());
        assertEquals("An EXCEPT/INTERSECT chain joins 2049 branches (limit 2048)",
                parser.parse("SELECT " + chain(5000) + " FROM (" + chain + ") d").error().message());
    }
}
