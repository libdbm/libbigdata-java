package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Subqueries: correlated IN subqueries and EXISTS / NOT EXISTS, IN subqueries under three-valued logic, the typing of
 * their keys, NULL literals and mixed comparisons, and an uncorrelated IN subquery's GROUP BY and LIMIT; then the
 * placements standard SQL takes: an uncorrelated EXISTS, EXISTS and IN in a select list, under OR and NOT, in
 * CASE, HAVING and ON, a correlated NOT IN, and scalar subqueries. Each of those expectations is DuckDB's answer to
 * the same statement.
 */
class SubqueryTests {

    private static final String GOLD = "SELECT cust, region FROM o WHERE cust IN "
            + "(SELECT cust FROM c WHERE c.region = o.region AND c.tier = 'gold') ORDER BY cust, region";
    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static Table ints(final String name, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("n", DataType.INT64, values, true))),
                new Schema(List.of(Field.of("n", DataType.INT64, true)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void register(final String name, final List<Map<String, Object>> rows) {
        ok(engine.register(name, ok(Table.rows(name, rows))));
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    // IN / NOT IN three-valued logic: t = {1, 3}, u = {1, NULL}.

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    private void threeValued() {
        ok(engine.register("t", ints("t", List.of(1L, 3L))));
        ok(engine.register("u", ints("u", Arrays.asList(1L, null))));
    }

    @Test
    void testINSELECTIsASemiJoin() {
        threeValued();
        // A null in the build matches nothing, so it neither adds nor removes a semi match.
        assertEquals(List.of(row("n", 1L)), rows("SELECT n FROM t WHERE n IN (SELECT n FROM u)"));
    }

    @Test
    void testNOTINSELECTWithANULLInTheResultYieldsNothing() {
        threeValued();
        assertEquals(0, ok(engine.execute("SELECT n FROM t WHERE n NOT IN (SELECT n FROM u)")).size());
    }

    @Test
    void testNOTINSELECTOverANullFreeResultIsAPlainAntiJoin() {
        threeValued();
        assertEquals(List.of(row("n", 3L)), rows("SELECT n FROM t WHERE n NOT IN (SELECT n FROM u WHERE n = 1)"));
    }

    @Test
    void testINSELECTAlongsideAnotherConjunct() {
        threeValued();
        assertEquals(List.of(row("n", 1L)), rows("SELECT n FROM t WHERE n IN (SELECT n FROM u) AND n < 2"));
    }

    @Test
    void testACorrelatedINSubqueryDecorrelates() {
        threeValued();
        assertEquals(List.of(row("n", 1L)), rows("SELECT n FROM t WHERE n IN (SELECT n FROM u WHERE u.n = t.n)"));
    }

    // correlated IN subqueries: orders o (cust, region) and customers c (cust, region, tier).

    @Test
    void testAMultiColumnINSubqueryFailsLoud() {
        threeValued();
        assertEquals("IN (SELECT …) must return exactly 1 column, got 2",
                failsWith(engine.execute("SELECT n FROM t WHERE n IN (SELECT n, n FROM u)"), Kind.INVALID).message());
    }

    private void customers() {
        register("o", List.of(row("cust", 1L, "region", "E"), row("cust", 2L, "region", "W"),
                row("cust", 3L, "region", "E"), row("cust", 1L, "region", "W")));
        register("c", List.of(row("cust", 1L, "region", "E", "tier", "gold"),
                row("cust", 1L, "region", "W", "tier", "silver"), row("cust", 3L, "region", "E", "tier", "gold")));
    }

    @Test
    void testDecorrelatesToAMultiKeySemiJoin() {
        customers();
        // The same cust in another region (1/W is silver) must not match on cust alone.
        assertEquals(List.of(row("cust", 1L, "region", "E"), row("cust", 3L, "region", "E")), rows(GOLD));
    }

    @Test
    void testEqualsTheExplicitJOINDISTINCTItDecorrelatesTo() {
        customers();
        assertEquals(rows("SELECT DISTINCT o.cust, o.region FROM o JOIN c ON o.cust = c.cust AND o.region = c.region "
                + "WHERE c.tier = 'gold' ORDER BY o.cust, o.region"), rows(GOLD));
    }

    @Test
    void testACorrelatedNOTINDecidesByEachRowsGroup() {
        customers();
        // Each row's own group decides, as standard SQL has it.
        assertEquals(List.of(row("cust", 2L)), rows("SELECT cust FROM o WHERE cust NOT IN "
                + "(SELECT cust FROM c WHERE c.region = o.region)"));
    }

    @Test
    void testANonEquiCorrelationJoinsAsAResidual() {
        customers();
        // IN pairs c.cust = o.cust, which c.cust > o.cust then contradicts.
        assertEquals(0, ok(engine.execute("SELECT cust FROM o WHERE cust IN "
                + "(SELECT cust FROM c WHERE c.cust > o.cust)")).size());
    }

    @Test
    void testACorrelatedAggregateSubqueryFailsLoud() {
        customers();
        assertEquals("correlated IN (SELECT …) is only supported over a plain SELECT (no GROUP BY / DISTINCT / "
                + "aggregate / set operation / LIMIT / window function / QUALIFY)",
                failsWith(engine.execute(
                        "SELECT cust FROM o WHERE cust IN (SELECT MAX(cust) FROM c WHERE c.region = o.region)"),
                        Kind.UNSUPPORTED).message());
    }

    // EXISTS / NOT EXISTS

    private void orders() {
        register("o", List.of(row("cust", 1L, "region", "E"), row("cust", 2L, "region", "W"),
                row("cust", 3L, "region", "E")));
        register("c", List.of(row("cust", 1L, "region", "E", "tier", "gold"),
                row("cust", 3L, "region", "E", "tier", "silver")));
    }

    @Test
    void testCorrelatedEXISTSIsASemiJoin() {
        orders();
        assertEquals(List.of(row("cust", 1L), row("cust", 3L)),
                rows("SELECT cust FROM o WHERE EXISTS (SELECT 1 FROM c WHERE c.cust = o.cust) ORDER BY cust"));
    }

    @Test
    void testCorrelatedNOTEXISTSIsAPlainAntiJoin() {
        orders();
        assertEquals(List.of(row("cust", 2L)),
                rows("SELECT cust FROM o WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.cust = o.cust)"));
    }

    @Test
    void testEXISTSWithALocalFilterAndTwoCorrelationKeys() {
        orders();
        assertEquals(List.of(row("cust", 1L)), rows("SELECT cust FROM o WHERE EXISTS (SELECT 1 FROM c WHERE "
                + "c.cust = o.cust AND c.region = o.region AND c.tier = 'gold')"));
    }

    @Test
    void testAnUncorrelatedEXISTSRunsOnce() {
        orders();
        // An uncorrelated EXISTS runs once, as standard SQL takes it.
        assertEquals(List.of(row("cust", 1L), row("cust", 2L), row("cust", 3L)),
                rows("SELECT cust FROM o WHERE EXISTS (SELECT 1 FROM c) ORDER BY cust"));
    }

    // An uncorrelated IN subquery keeps its GROUP BY and LIMIT, and the IN column may be the
    // correlation column.

    private void review() {
        register("t", List.of(row("n", 1L), row("n", 2L), row("n", 3L), row("n", 4L)));
        register("u", List.of(row("n", 1L), row("n", 2L), row("n", 2L), row("n", 4L)));
        register("g", List.of(row("n", 1L, "grp", "a"), row("n", 2L, "grp", "a"), row("n", 3L, "grp", "b"),
                row("n", 4L, "grp", "b")));
    }

    @Test
    void testINSubqueryPreservesGROUPBY() {
        review();
        assertEquals(List.of(row("n", 2L), row("n", 4L)),
                rows("SELECT n FROM t WHERE n IN (SELECT MAX(n) FROM g GROUP BY grp) ORDER BY n"));
    }

    @Test
    void testINSubqueryPreservesLIMIT() {
        review();
        assertEquals(List.of(row("n", 1L)), rows("SELECT n FROM t WHERE n IN (SELECT n FROM u LIMIT 1)"));
    }

    @Test
    void testINSubqueryPreservesASetOperation() {
        review();
        register("a", List.of(row("n", 1L)));
        register("b", List.of(row("n", 2L)));
        assertEquals(List.of(row("n", 1L), row("n", 2L)),
                rows("SELECT n FROM t WHERE n IN (SELECT n FROM a UNION SELECT n FROM b) ORDER BY n"));
    }

    @Test
    void testCorrelatedINWhereTheINColumnIsTheCorrelationColumn() {
        register("o", List.of(row("cust", 1L), row("cust", 2L), row("cust", 3L)));
        register("c", List.of(row("cust", 1L), row("cust", 2L)));
        assertEquals(List.of(row("cust", 1L), row("cust", 2L)),
                rows("SELECT cust FROM o WHERE cust IN (SELECT c.cust FROM c WHERE c.cust = o.cust) ORDER BY cust"));
    }

    // typing of keys, NULL literals and mixed comparisons

    private void typing() {
        register("t", List.of(row("a", 1L, "s", "x", "x", 12.34), row("a", 2L, "s", "y", "x", 5.0)));
        ok(engine.register("p", ok(engine.execute("SELECT a, CAST(x AS DECIMAL(9,2)) AS d FROM t"))));
    }

    @Test
    void testADecimalKeyMatchesADoubleKey() {
        typing();
        assertEquals(List.of(row("a", 1L)), rows("SELECT a FROM p WHERE d IN (SELECT 12.34 AS v)"));
        assertEquals(List.of(row("a", 1L)), rows("SELECT p.a FROM p JOIN (SELECT 12.34 AS v) x ON p.d = x.v"));
    }

    @Test
    void testANULLLiteralTakesTheTypeOfTheOtherBranches() {
        typing();
        final var result = ok(engine.execute("SELECT CASE WHEN a > 1 THEN NULL ELSE a END AS c FROM t"));
        assertTrue(result.schema().field("c").orElseThrow().type().integer());
        assertEquals(Arrays.asList(1L, null), result.column("c").value().orElseThrow().values());
        assertEquals(List.of(row("v", 2L)), rows("SELECT COALESCE(NULL, 1) + 1 AS v"));
        assertEquals(Arrays.asList(1L, 2L, null), column("SELECT a FROM t UNION ALL SELECT NULL", "a"));
    }

    @Test
    void testAStringColumnComparedWithANumberIsAnError() {
        typing();
        for (final var sql : List.of("SELECT s FROM t WHERE s = 1", "SELECT s FROM t WHERE s IN (1, 2)",
                "SELECT a FROM t WHERE a IN (SELECT s FROM t)")) {
            failsWith(engine.execute(sql), Kind.INVALID);
        }
        // The message names the types and never the join's synthetic key.
        final var plain = "A string value cannot be compared or combined with a int64 value; CAST one side to the "
                + "other's type";
        assertEquals(plain, failsWith(engine.execute("SELECT a FROM t WHERE a IN (SELECT s FROM t)"), Kind.INVALID)
                .message());
        // The literal 1 is an INTEGER.
        assertEquals(plain.replace("int64", "int32"), failsWith(engine.execute("SELECT 1 FROM (SELECT s FROM t) a "
                + "WHERE s IN (SELECT 1 AS id)"), Kind.INVALID).message());
        assertEquals(plain, failsWith(engine.execute("SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t u WHERE u.s = "
                + "t.a)"), Kind.INVALID).message());
        // A date key against a string one is refused.
        ok(engine.register("w", ok(engine.execute("SELECT a, DATE '2024-01-01' AS d FROM t"))));
        assertEquals("Cannot compare a date with a string; CAST one side to the other's type", failsWith(
                engine.execute("SELECT a FROM w WHERE d IN (SELECT s FROM t)"), Kind.INVALID).message());
        assertEquals("Cannot compare an int64 with a boolean; CAST one side to the other's type", failsWith(
                engine.execute("SELECT 1 FROM t WHERE a IN (SELECT a = 1 FROM t)"), Kind.INVALID).message());
    }

    // The placements standard SQL takes. Each expectation is DuckDB's.

    @Test
    void testAnUncorrelatedEXISTSOverNoRowsKeepsNothing() {
        orders();
        assertEquals(0, ok(engine.execute("SELECT cust FROM o WHERE EXISTS (SELECT 1 FROM c WHERE tier = 'x')"))
                .size());
        assertEquals(3, ok(engine.execute("SELECT cust FROM o WHERE NOT EXISTS (SELECT 1 FROM c WHERE tier = 'x')"))
                .size());
        assertEquals(List.of(true), column("SELECT EXISTS (SELECT 1) AS e", "e"));
    }

    @Test
    void testEXISTSAndINInTheSelectList() {
        orders();
        assertEquals(List.of(true, false, true), column("SELECT cust, EXISTS (SELECT 1 FROM c WHERE c.cust = o.cust) "
                + "AS e FROM o ORDER BY cust", "e"));
        assertEquals(List.of(true, false, false), column("SELECT cust, cust IN (SELECT cust FROM c WHERE "
                + "tier = 'gold') AS g FROM o ORDER BY cust", "g"));
        assertEquals(List.of(false, true, false), column("SELECT cust, NOT EXISTS (SELECT 1 FROM c WHERE "
                + "c.cust = o.cust) AS e FROM o ORDER BY cust", "e"));
    }

    @Test
    void testASubqueryUnderORAndNOT() {
        orders();
        assertEquals(List.of(row("cust", 1L), row("cust", 2L)), rows("SELECT cust FROM o WHERE cust = 2 OR EXISTS "
                + "(SELECT 1 FROM c WHERE c.cust = o.cust AND tier = 'gold') ORDER BY cust"));
        assertEquals(List.of(row("cust", 2L)), rows("SELECT cust FROM o WHERE NOT (cust IN (SELECT cust FROM c))"));
        assertEquals(List.of(row("cust", 2L)), rows("SELECT cust FROM o WHERE cust + 0 IN (SELECT cust + 1 FROM c)"));
    }

    @Test
    void testASubqueryInCASEHAVINGAndON() {
        orders();
        assertEquals(List.of("y", "n", "y"), column("SELECT cust, CASE WHEN cust IN (SELECT cust FROM c) THEN 'y' "
                + "ELSE 'n' END AS m FROM o ORDER BY cust", "m"));
        assertEquals(List.of(row("region", "E", "n", 2L)), rows("SELECT region, COUNT(*) AS n FROM o GROUP BY region "
                + "HAVING EXISTS (SELECT 1 FROM c WHERE c.region = o.region)"));
        assertEquals(List.of(row("region", "W")), rows("SELECT region FROM o GROUP BY region "
                + "HAVING COUNT(*) NOT IN (SELECT COUNT(*) FROM c)"));
        assertEquals(List.of(row("cust", 3L, "tier", "silver")), rows("SELECT o.cust, c.tier FROM o JOIN c "
                + "ON o.cust = c.cust AND EXISTS (SELECT 1 FROM c AS d WHERE d.cust = o.cust AND d.tier = 'silver')"));
    }

    // A subquery in ON, ORDER BY and GROUP BY is a mark.

    @Test
    void testASubqueryInONReadingEitherSideOrBoth() {
        orders();
        assertEquals(List.of(row("cust", 1L, "tier", null), row("cust", 2L, "tier", null), row("cust", 3L,
                "tier", "silver")), rows(
                        "SELECT o.cust, c.tier FROM o LEFT JOIN c ON o.cust = c.cust AND c.tier IN "
                                + "(SELECT tier FROM c WHERE region = 'E' AND cust > 2) ORDER BY o.cust"));
        assertEquals(List.of(row("cust", 1L, "cc", 3L), row("cust", 3L, "cc", 1L), row("cust", 3L, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o JOIN c ON o.region = c.region AND o.cust + c.cust IN "
                        + "(SELECT cust + 3 FROM c) ORDER BY o.cust, cc"));
    }

    @Test
    void testASubqueryInTheONOfAnOuterSemiOrAntiJoinReadingBothSides() {
        // DuckDB 1.5.5 refuses this ("Cannot perform non-inner join on subquery!"); here each pair's mark decides
        // whether the pair matches.
        orders();
        final var on = " ON o.region = c.region AND o.cust + c.cust IN (SELECT cust + 3 FROM c) ORDER BY o.cust, cc";
        assertEquals(List.of(row("cust", 1L, "cc", 3L), row("cust", 2L, "cc", null), row("cust", 3L, "cc", 1L),
                row("cust", 3L, "cc", 3L)), rows("SELECT o.cust, c.cust AS cc FROM o LEFT JOIN c" + on));
        assertEquals(List.of(row("cust", 1L, "cc", 3L), row("cust", 3L, "cc", 1L), row("cust", 3L, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o RIGHT JOIN c" + on));
        assertEquals(List.of(row("cust", 1L, "cc", 1L), row("cust", 2L, "cc", null), row("cust", 3L, "cc", null),
                row("cust", null, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o FULL JOIN c ON o.region = "
                        + "c.region AND o.cust + c.cust NOT IN (SELECT cust + 3 FROM c) ORDER BY o.cust, cc"));
        assertEquals(List.of(1L, 3L), column("SELECT o.cust FROM o SEMI JOIN c ON o.region = c.region AND o.cust + "
                + "c.cust IN (SELECT cust + 3 FROM c) ORDER BY o.cust", "cust"));
        assertEquals(List.of(2L), column("SELECT o.cust FROM o ANTI JOIN c ON o.region = c.region AND o.cust + "
                + "c.cust IN (SELECT cust + 3 FROM c) ORDER BY o.cust", "cust"));
        // A correlated EXISTS, a correlated scalar subquery and ALL, each reading both sides.
        assertEquals(List.of(row("cust", 1L, "cc", 1L), row("cust", 2L, "cc", null), row("cust", 3L, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o LEFT JOIN c ON EXISTS (SELECT 1 FROM c AS d WHERE d.cust = "
                        + "o.cust AND d.tier = c.tier) ORDER BY o.cust, cc"));
        assertEquals(List.of(row("cust", 1L, "cc", 1L), row("cust", 1L, "cc", 3L), row("cust", 2L, "cc", null),
                row("cust", 3L, "cc", 1L), row("cust", 3L, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o LEFT "
                        + "JOIN c ON c.cust = (SELECT MAX(d.cust) FROM c AS d WHERE d.region = o.region AND d.tier = "
                        + "c.tier) ORDER BY o.cust, cc"));
        assertEquals(List.of(row("cust", 1L, "cc", 3L), row("cust", 2L, "cc", 3L), row("cust", 3L, "cc", 1L),
                row("cust", 3L, "cc", 3L)),
                rows("SELECT o.cust, c.cust AS cc FROM o LEFT JOIN c ON o.cust < c.cust "
                        + "OR o.cust + c.cust > ALL (SELECT cust FROM c) ORDER BY o.cust, cc"));
    }

    @Test
    void testAnUncorrelatedSubqueryRunsBeforeThePlan() {
        // It runs once, before the statement, so its error is the statement's even
        // where no row reads it, and its value stands wherever a constant may.
        orders();
        failsWith(engine.execute("SELECT CASE WHEN cust = 99 THEN (SELECT cust FROM c) END AS x FROM o"),
                Kind.INVALID, "A scalar subquery returned more than one row");
        assertEquals(List.of(1L, 3L), column("SELECT cust FROM o WHERE EXISTS (SELECT 1 FROM c WHERE tier = 'gold') "
                + "AND cust IN (SELECT cust FROM c) ORDER BY cust LIMIT (SELECT COUNT(*) FROM c)", "cust"));
        assertEquals(List.of(row("d", new Decimal(BigInteger.valueOf(3500), 3))), rows("SELECT (SELECT CAST(3.5 AS "
                + "DECIMAL(10,3))) AS d"));
    }

    @Test
    void testASubqueryInORDERBY() {
        orders();
        assertEquals(List.of(2L, 3L, 1L), column("SELECT cust FROM o ORDER BY cust IN (SELECT cust FROM c), cust "
                + "DESC", "cust"));
        final var star = ok(engine.execute("SELECT * FROM o ORDER BY EXISTS (SELECT 1 FROM c WHERE c.region = "
                + "o.region) DESC, cust"));
        assertEquals(List.of("cust", "region"), star.schema().names());
        assertEquals(List.of(1L, 3L, 2L), star.column("cust").value().orElseThrow().values());
        assertEquals(List.of("W", "E"), column("SELECT DISTINCT region FROM o ORDER BY region IN (SELECT region "
                + "FROM c WHERE tier = 'gold'), region", "region"));
        assertEquals(List.of("E", "W"), column("SELECT region, COUNT(*) AS n FROM o GROUP BY region ORDER BY "
                + "region IN (SELECT region FROM c) DESC", "region"));
        assertEquals(List.of(2L, 3L, 1L), column("SELECT cust FROM o UNION SELECT cust FROM c ORDER BY cust IN "
                + "(SELECT cust FROM c WHERE tier = 'gold'), cust", "cust"));
    }

    @Test
    void testASubqueryInGROUPBY() {
        orders();
        assertEquals(List.of(row("g", false, "n", 1L), row("g", true, "n", 2L)), rows("SELECT cust IN (SELECT cust "
                + "FROM c) AS g, COUNT(*) AS n FROM o GROUP BY cust IN (SELECT cust FROM c) ORDER BY g"));
        assertEquals(List.of(1L, 2L), column("SELECT COUNT(*) AS n FROM o GROUP BY EXISTS (SELECT 1 FROM c WHERE "
                + "c.cust = o.cust) ORDER BY n", "n"));
    }

    @Test
    void testACorrelatedNOTINIsUNKNOWNOnlyForANULLInItsOwnGroup() {
        register("l", List.of(row("id", 1L, "g", "a", "n", 1L), row("id", 2L, "g", "a", "n", 5L),
                row("id", 3L, "g", "b", "n", 5L), row("id", 4L, "g", "c", "n", null)));
        register("r", List.of(row("g", "a", "n", 1L), row("g", "a", "n", null), row("g", "b", "n", 2L)));
        // Group a holds a NULL, so 5 NOT IN it is UNKNOWN; group b does not; group c is empty, so NOT IN is TRUE.
        assertEquals(List.of(row("id", 3L), row("id", 4L)), rows("SELECT id FROM l WHERE n NOT IN "
                + "(SELECT n FROM r WHERE r.g = l.g) ORDER BY id"));
        assertEquals(Arrays.asList(false, null, true, true), column("SELECT id, n NOT IN (SELECT n FROM r WHERE "
                + "r.g = l.g) AS m FROM l ORDER BY id", "m"));
        assertEquals(Arrays.asList(true, null, false, false), column("SELECT id, n IN (SELECT n FROM r WHERE "
                + "r.g = l.g) AS m FROM l ORDER BY id", "m"));
    }

    @Test
    void testAnINSubqueryInTheSelectListMatchesADecimalByValue() {
        typing();
        assertEquals(List.of(true, false), column("SELECT a, d IN (SELECT 12.34 AS v) AS m FROM p ORDER BY a", "m"));
        assertEquals(List.of(false, true), column("SELECT a, 5 IN (SELECT d FROM p WHERE p.a = t.a) AS m FROM t "
                + "ORDER BY a", "m"));
    }

    @Test
    void testAScalarSubqueryIsAValue() {
        orders();
        assertEquals(List.of(row("cust", 3L)), rows("SELECT cust FROM o WHERE cust = (SELECT MAX(cust) FROM c)"));
        assertEquals(List.of(3L, 3L, 3L), column("SELECT (SELECT MAX(cust) FROM c) AS m FROM o", "m"));
        assertEquals(List.of(row("v", 2L)), rows("SELECT (SELECT 1) + 1 AS v"));
        assertEquals("1.50", rows("SELECT (SELECT CAST(1.5 AS DECIMAL(9,2))) AS v").getFirst().get("v").toString());
    }

    @Test
    void testAScalarSubqueryWithNoRowIsNULL() {
        orders();
        assertEquals(Arrays.asList(null, null, null), column("SELECT (SELECT cust FROM c WHERE tier = 'x') AS m "
                + "FROM o", "m"));
    }

    @Test
    void testAScalarSubqueryOfMoreThanOneRowOrColumnIsAnError() {
        orders();
        assertEquals("A scalar subquery returned more than one row",
                failsWith(engine.execute("SELECT (SELECT cust FROM c) AS m FROM o"), Kind.INVALID).message());
        assertEquals("A scalar subquery returns one column, not 2",
                failsWith(engine.execute("SELECT (SELECT cust, tier FROM c) AS m FROM o"), Kind.INVALID).message());
    }

    @Test
    void testACorrelatedScalarSubqueryReadsItsOwnRow() {
        customers();
        // The rows a group matches, then the one none does, as the LEFT join gives them.
        assertEquals(Arrays.asList("gold", "gold", "silver", null), column("SELECT cust, (SELECT tier FROM c WHERE "
                + "c.cust = o.cust AND c.region = o.region) AS t FROM o", "t"));
        failsWith(engine.execute("SELECT (SELECT tier FROM c WHERE c.cust = o.cust) AS t FROM o"), Kind.INVALID,
                "A scalar subquery returned more than one row");
    }

    @Test
    void testACorrelatedAggregateScalarSubqueryOverNoRows() {
        orders();
        // Region W has no customer: COUNT over no rows is 0 and MAX is NULL, as the subquery gives on its own.
        final var sql = "SELECT cust, (SELECT COUNT(*) FROM c WHERE c.region = o.region) AS n, "
                + "(SELECT MAX(cust) FROM c WHERE c.region = o.region) AS m FROM o ORDER BY cust";
        assertEquals(List.of(2L, 0L, 2L), column(sql, "n"));
        assertEquals(Arrays.asList(3L, null, 3L), column(sql, "m"));
    }

    /**
     * The correlated scalar tables: t (id, k, j) and u (k, j, v), nullable INT64; k 1 has two u rows.
     */
    private void correlated() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, true), Field.of("k", DataType.INT64,
                true), Field.of("j", DataType.INT64, true)));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "k", 1L, "j", 1L), row("id", 2L, "k", 2L,
                "j", 1L), row("id", 3L, "k", 3L, "j", 1L), row("id", 4L, "k", null, "j", 1L)), schema))));
        register("u", List.of(row("k", 1L, "j", 1L, "v", 10L), row("k", 1L, "j", 2L, "v", 20L),
                row("k", 2L, "j", 1L, "v", 5L)));
    }

    /**
     * A correlated scalar subquery in WHERE, and SELECT * lists no value column.
     */
    @Test
    void testInWHEREAndSELECTListsNoValueColumn() {
        correlated();
        final var rows = ok(engine.execute("SELECT * FROM t WHERE 10 < (SELECT SUM(v) FROM u WHERE u.k = t.k) "
                + "ORDER BY id"));
        assertEquals(List.of("id", "k", "j"), rows.schema().names());
        assertEquals(List.of(1L), rows.column("id").value().orElseThrow().values());
    }

    /**
     * A correlation other than an equality in a scalar subquery is unsupported.
     */
    @Test
    void testACorrelationOtherThanAnEqualityIsUnsupported() {
        correlated();
        failsWith(engine.execute("SELECT (SELECT MAX(v) FROM u WHERE u.k > t.k) FROM t"), Kind.UNSUPPORTED);
    }

    /**
     * An EXISTS whose form decides it.
     */
    @Test
    void testEXISTSWhoseFormDecidesIt() {
        correlated();
        assertEquals(List.of(1L, 2L, 3L, 4L), column("SELECT id FROM t WHERE EXISTS (SELECT COUNT(*) FROM u WHERE "
                + "u.k = t.k) ORDER BY id", "id"));
        assertEquals(List.of(), column("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k LIMIT 0) "
                + "ORDER BY id", "id"));
        assertEquals(List.of(1L, 2L), column("SELECT id FROM t WHERE EXISTS (SELECT DISTINCT v FROM u WHERE "
                + "u.k = t.k LIMIT 1) ORDER BY id", "id"));
        assertEquals(List.of(3L, 4L), column("SELECT id FROM t WHERE NOT EXISTS (SELECT j FROM u WHERE u.k = t.k "
                + "GROUP BY j) ORDER BY id", "id"));
    }

    @Test
    void testACorrelationOtherThanAnEqualityOutsideTheWHEREIsAMark() {
        orders();
        assertEquals(List.of(true, true, false), column("SELECT cust, EXISTS (SELECT 1 FROM c WHERE c.cust > "
                + "o.cust) AS e FROM o ORDER BY cust", "e"));
    }

    // The placements left refused, each with a message that says why.

    @Test
    void testACorrelatedSubqueryOverAGroupingIsRefused() {
        orders();
        failsWith(engine.execute("SELECT (SELECT COUNT(*) FROM c WHERE c.region = o.region GROUP BY tier) AS n "
                + "FROM o"), Kind.UNSUPPORTED, "a correlated scalar subquery is only supported over a plain SELECT "
                        + "(no GROUP BY / HAVING / DISTINCT / set operation / LIMIT / window function / QUALIFY)");
        failsWith(engine.execute("SELECT EXISTS (SELECT tier FROM c WHERE c.region = o.region GROUP BY tier "
                + "HAVING COUNT(*) > 1) AS e FROM o"), Kind.UNSUPPORTED, "a correlated subquery is only supported "
                        + "over a plain SELECT");
        failsWith(engine.execute("SELECT cust FROM o WHERE cust IN (SELECT o.cust FROM c WHERE c.cust = 1)"),
                Kind.UNSUPPORTED, "o is referenced elsewhere");
    }

    /**
     * Repeated prefixes and IS precedence: NOT x IN (SELECT ...) runs as NOT IN.
     */
    @Test
    void testNOTXINSELECTRunsAsNOTIN() {
        final var fixture = JoinTests.correctness(EngineOptions.defaults());
        try {
            assertEquals(List.of(List.of(2L), List.of(4L), List.of(10L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE NOT id IN (SELECT tid FROM u WHERE tid IS NOT NULL) ORDER BY id"));
        } finally {
            fixture.close();
        }
    }

    // Repeated prefixes and IS chains parse, as in DuckDB.
    @Test
    void testRepeatedSignsAndNOT() {
        final var fixture = JoinTests.correctness(EngineOptions.defaults());
        try {
            assertEquals(List.of(List.of(1L, 2L, true)), JoinTests.values(fixture, "SELECT - -1, -+-2, NOT NOT TRUE"));
            assertEquals(List.of(List.of(1L), List.of(3L), List.of(10L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE NOT NOT age > 20 ORDER BY id"));
        } finally {
            fixture.close();
        }
    }

    @Test
    void testISBindsAtComparisonPrecedenceLeftToRight() {
        final var fixture = JoinTests.correctness(EngineOptions.defaults());
        try {
            assertEquals(List.of(List.of(true, true)), JoinTests.values(fixture,
                    "SELECT age IS NULL = false, 1 = 1 IS NOT NULL FROM t WHERE id = 1"));
        } finally {
            fixture.close();
        }
    }

    /**
     * Bare outer columns in correlated subqueries.
     */
    @Nested
    class BareOuterColumnsInCorrelatedSubqueries {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testANameOnlyTheEnclosingQueryHasBindsThere() {
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id AND amount < age) ORDER BY id"));
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(10L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE amount < age) ORDER BY id"));
        }

        @Test
        void testACorrelationWrittenWithABareOuterNameIsCorrelated() {
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE amount < age) ORDER BY id"));
        }

        @Test
        void testANameBothScopesHaveBindsToTheSubquery() {
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE id > 100) ORDER BY id"));
        }

        @Test
        void testASubquerysOwnColumnInsideAnINListBinds() {
            // A subquery's own column inside an IN list binds to the subquery.
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L), List.of(10L)), JoinTests.values(
                    fixture, "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.amount IN (t.age, 5.0)) "
                            + "ORDER BY id"));
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT id FROM t WHERE EXISTS "
                    + "(SELECT 1 FROM u WHERE u.tid = t.id AND u.amount IN (t.age, 5.0)) ORDER BY id"));
        }

        @Test
        void testABareOuterNameAtEachLevel() {
            // A bare name binds in the nearest scope that has it, and an
            // equality written with one is a correlation.
            assertEquals(List.of(), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE tid = age) ORDER BY id"));
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture, "SELECT id FROM t WHERE id IN "
                    + "(SELECT tid FROM u WHERE tid IN (SELECT id FROM t WHERE age > amount)) ORDER BY id"));
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture, "SELECT id FROM t WHERE id IN "
                    + "(SELECT m.id FROM t m WHERE m.id IN (SELECT tid FROM u WHERE amount < age)) ORDER BY id"));
            // Unquoted, in any case.
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(10L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE AMOUNT < AGE) ORDER BY id"));
        }
    }
}
