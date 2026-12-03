package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.References;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import com.libdbm.bigdata.sql.parser.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GROUP BY and HAVING: the planner's GROUP BY, ordinal positions (with ORDER BY positions in or out of range), GROUP
 * BY over same-named columns, and the reading of group keys after the aggregate step.
 *
 * <p>Where a query's row order does not matter, the rows are compared sorted or by key.
 */
class GroupByTests {

    private SQLEngine engine;

    private static Decimal decimal(final long value) {
        return new Decimal(BigInteger.valueOf(value), 0);
    }

    private static List<List<Object>> values(final List<Map<String, Object>> rows) {
        final var out = new ArrayList<List<Object>>();
        for (final var row : rows) {
            out.add(new ArrayList<>(row.values()));
        }
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("k", DataType.INT64, List.of(1L, 2L, 3L, 4L, 5L, 6L), false)),
                ok(IntegerColumn.of("v", DataType.INT64, List.of(10L, 20L, 30L, 40L, 50L, 60L), false))),
                new Schema(List.of(Field.of("k", DataType.INT64, false), Field.of("v", DataType.INT64, false)))))));
        ok(engine.register("o", ok(Table.of("o", List.of(
                ok(StringColumn.of("k", List.of("a", "b", "a", "c"), false)),
                ok(IntegerColumn.of("v", DataType.INT64, List.of(3L, 1L, 4L, 2L), false))),
                new Schema(List.of(Field.of("k", DataType.STRING), Field.of("v", DataType.INT64, false)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    // The planner's GROUP BY

    private Map<Object, Object> by(final String sql, final String key, final String value) {
        final var out = new HashMap<Object, Object>();
        for (final var row : rows(sql)) {
            out.put(row.get(key), row.get(value));
        }
        return out;
    }

    @Test
    void testABareOuterNameBesideANestedINSubqueryBindsToTheOuterTable() {
        try (var sql = JoinTests.correctness(EngineOptions.defaults())) {
            // `age` is t's: only Alice (30) has a u row.
            assertEquals(List.of(1L), ok(sql.execute("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = "
                    + "t.id AND age IN (SELECT 30 AS q)) ORDER BY id")).columns().getFirst().values());
        }
    }

    @Test
    void testGROUPBYExprWithTheExprInSELECTBinds() {
        // odd k: 1,3,5; even k: 2,4,6
        assertEquals(Map.of(1L, 3L, 0L, 3L), by("SELECT k % 2 AS g, COUNT(*) AS c FROM t GROUP BY k % 2", "g", "c"));
    }

    @Test
    void testGROUPBYExprSUMOverIt() {
        final var byG = by("SELECT k % 2 AS g, SUM(v) AS s FROM t GROUP BY k % 2", "g", "s");
        assertEquals(decimal(90), byG.get(1L)); // 10+30+50
        assertEquals(decimal(120), byG.get(0L)); // 20+40+60
    }

    @Test
    void testHAVINGOverAPlainColumnGroupAggregateStillWorks() {
        assertEquals(6, rows("SELECT k, COUNT(*) AS c FROM t GROUP BY k HAVING COUNT(*) >= 1").size());
    }

    @Test
    void testORDERBYAGroupKeyNOTInTheSELECTList() {
        // k is a group key the SELECT list does not hold: ORDER BY k must still bind, and k is trimmed after.
        final var result = rows("SELECT COUNT(*) AS c FROM t GROUP BY k ORDER BY k DESC");
        assertEquals(6, result.size());
        assertEquals(List.of(1L, 1L, 1L, 1L, 1L, 1L), result.stream().map(row -> row.get("c")).toList());
        assertFalse(result.getFirst().containsKey("k"));
    }

    @Test
    void testORDERBYAGroupEXPRESSIONNotInSELECT() {
        assertEquals(2, rows("SELECT COUNT(*) AS c FROM t GROUP BY k % 2 ORDER BY k % 2").size());
    }

    @Test
    void testAPlainColumnGROUPBYORDERBYStillWorksRegression() {
        final var result = rows("SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY k");
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), result.stream().map(row -> row.get("k")).toList());
    }

    @Test
    void testORDERBYAnAggregateAliasStillWorks() {
        // The even group sums higher.
        assertEquals(decimal(120),
                rows("SELECT k % 2 AS g, SUM(v) AS s FROM t GROUP BY k % 2 ORDER BY s DESC").getFirst().get("s"));
    }

    @Test
    void testORDERBYTheSelectedGroupExpressionByItsAlias() {
        assertEquals(List.of(0L, 1L), rows("SELECT k % 2 AS g, COUNT(*) AS c FROM t GROUP BY k % 2 ORDER BY g")
                .stream().map(row -> row.get("g")).toList());
    }

    // ordinal positions (the GROUP BY tests)

    @Test
    void testGROUPBYExprExprInSELECTOrderedByTheExpr() {
        assertEquals(List.of(0L, 1L, 2L), rows("SELECT k % 3 AS g, COUNT(*) AS c FROM t GROUP BY k % 3 ORDER BY k % 3")
                .stream().map(row -> row.get("g")).toList());
    }

    @Test
    void testGROUPBYTakesANameNotAPosition() {
        for (final var sql : List.of("SELECT k, SUM(v) AS s FROM o GROUP BY 1", "SELECT * FROM o GROUP BY 1, 2",
                "SELECT k, SUM(v) FROM o GROUP BY 2")) {
            failsWith(engine.execute(sql), Kind.INVALID, "GROUP BY position");
        }
    }

    @Test
    void testGROUPBYAColumnNameGroupsByIt() {
        final var result = new ArrayList<>(rows("SELECT k, SUM(v) AS s FROM o GROUP BY k"));
        result.sort(Comparator.comparing(row -> (String) row.get("k")));
        assertEquals(List.of("a", "b", "c"), result.stream().map(row -> row.get("k")).toList());
        // SUM over integers is an exact decimal.
        assertEquals(List.of(decimal(7), decimal(1), decimal(2)), result.stream().map(row -> row.get("s")).toList());
    }

    // Group keys after the aggregate step.

    @Test
    void testAnyIntegerInOrOutOfRangeIsRefusedAsAPosition() {
        for (final var sql : List.of("SELECT k, v FROM o ORDER BY 9", "SELECT k, v FROM o ORDER BY 0",
                "SELECT k, SUM(v) FROM o GROUP BY 3", "SELECT k, SUM(v) FROM o GROUP BY 0")) {
            failsWith(engine.execute(sql), Kind.INVALID, "position");
        }
        failsWith(engine.execute("SELECT k, SUM(v) FROM o GROUP BY 1"), Kind.INVALID,
                "GROUP BY position 1 is not supported: group by a column name or expression");
    }

    @Test
    void testASelectAliasNamesAGroupKeyAndAnInputColumnWins() {
        assertEquals(Map.of(1L, 3L, 0L, 3L), by("SELECT k % 2 AS m, COUNT(*) AS c FROM t GROUP BY m", "m", "c"));
        // `k` is an input column, so GROUP BY k groups by it, not by the alias.
        assertEquals(6, rows("SELECT v AS k, COUNT(*) AS c FROM t GROUP BY v").size());
        // An aggregate's alias names the aggregate, which GROUP BY cannot contain.
        failsWith(engine.execute("SELECT SUM(v) AS s FROM t GROUP BY s"), Kind.INVALID,
                "GROUP BY cannot contain an aggregate");
    }

    @Test
    void testAQualifiedOrBareColumnMatchesItsGroupKey() {
        assertEquals(6, rows("SELECT t.k, SUM(v) AS s FROM t GROUP BY k").size());
        assertEquals(6, rows("SELECT k, SUM(v) AS s FROM t GROUP BY t.k").size());
    }

    @Test
    void testAGROUPBYWithNoAggregateGivesItsGroups() {
        assertEquals(3, rows("SELECT k FROM o GROUP BY k").size());
        // `SELECT *` lists every input column, so each must be grouped.
        failsWith(engine.execute("SELECT * FROM o GROUP BY k"), Kind.INVALID,
                "Column \"v\" must appear in the GROUP BY clause or be used in an aggregate function");
        assertEquals(List.of("k", "v"), ok(engine.execute("SELECT * FROM o GROUP BY v, k")).schema().names());
        // A constant per group.
        assertEquals(List.of(Map.of("expr", 1L), Map.of("expr", 1L), Map.of("expr", 1L)),
                rows("SELECT 1 FROM o GROUP BY k"));
    }

    @Test
    void testHAVINGWithoutGROUPBYFiltersTheOneGroup() {
        assertEquals(List.of(Map.of("COUNT", 6L)), rows("SELECT COUNT(*) FROM t HAVING COUNT(*) > 1"));
        assertEquals(List.of(), rows("SELECT COUNT(*) FROM t HAVING COUNT(*) > 10"));
    }

    @Test
    void testHAVINGOverAGroupKeyColumn() {
        assertEquals(List.of(new LinkedHashMap<>(Map.of("k", "a", "n", 2L))),
                rows("SELECT k, COUNT(*) AS n FROM o GROUP BY k HAVING k = 'a'"));
        // An ungrouped column reports the GROUP BY error, as in the SELECT list.
        failsWith(engine.execute("SELECT k FROM o GROUP BY k HAVING v > 1"), Kind.INVALID,
                "Column \"v\" must appear in the GROUP BY clause or be used in an aggregate function");
    }

    @Test
    void testTwoEqualGroupKeysAreOneKey() {
        assertEquals(rows("SELECT k, SUM(v) AS s FROM o GROUP BY k ORDER BY k"),
                rows("SELECT k, SUM(v) AS s FROM o GROUP BY k, k ORDER BY k"));
    }

    // A group key written as an expression is read from its group, as standard SQL reads it.
    @Test
    void testHAVINGReadsAGroupKeyExpression() {
        assertEquals(List.of(Map.of("c", 3L)), rows("SELECT COUNT(*) AS c FROM t GROUP BY k % 2 HAVING k % 2 = 1"));
    }

    // group by same-named columns: t and u each have an id

    // A group key inside IN is found.
    @Test
    void testAGroupKeyExpressionInsideIN() {
        assertEquals(Map.of(true, 3L, false, 3L),
                by("SELECT (k % 2) IN (1) AS m, COUNT(*) AS c FROM t GROUP BY k % 2", "m", "c"));
        failsWith(engine.execute("SELECT v IN (1) AS m FROM t GROUP BY k"), Kind.INVALID, "Column \"v\" must appear");
    }

    private void named() {
        ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                List.of(1L, 1L, 2L), false))), new Schema(List.of(Field.of("id", DataType.INT64)))))));
        ok(engine.register("u", ok(Table.of("u", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                List.of(10L, 20L), false))), new Schema(List.of(Field.of("id", DataType.INT64)))))));
    }

    @Test
    void testGROUPBYTIdUIdKeepsTwoDistinctColumns() {
        named();
        final var result = ok(engine.execute("SELECT t.id, u.id, COUNT(*) AS n FROM t CROSS JOIN u "
                + "GROUP BY t.id, u.id ORDER BY t.id, u.id"));
        assertEquals(3, result.schema().size());
        assertEquals(List.of(List.of(1L, 10L, 2L), List.of(1L, 20L, 2L), List.of(2L, 10L, 1L),
                List.of(2L, 20L, 1L)), values(result.rows()));
    }

    @Test
    void testGROUPBYOneOfTwoSameNamedColumnsStillPlans() {
        named();
        assertEquals(List.of(4L, 2L), ok(engine.execute("SELECT t.id, COUNT(*) AS n FROM t CROSS JOIN u "
                + "GROUP BY t.id ORDER BY t.id")).column("n").value().orElseThrow().values());
    }

    @Test
    void testORDERBYOverSELECTOfSameNamedColumnsStillPlans() {
        named();
        assertEquals(6, ok(engine.execute("SELECT * FROM t CROSS JOIN u ORDER BY t.id, u.id")).size());
    }

    @Test
    void testGROUPBYTIdUIdWithSELECTReturnsBothKeys() {
        named();
        final var result = ok(engine.execute("SELECT * FROM t CROSS JOIN u GROUP BY t.id, u.id"));
        assertEquals(2, result.schema().size());
        assertEquals(4, result.size());
    }

    // Keys in another order than the input's: `SELECT *` lists the input order, a shared name under its qualifier.
    @Test
    void testSELECTWithKeysOutOfInputOrderQualifiesASharedName() {
        named();
        final var result = ok(engine.execute("SELECT * FROM t CROSS JOIN u GROUP BY u.id, t.id"));
        assertEquals(List.of("id", "id_1"), result.schema().names());
        assertEquals(List.of(List.of(1L, 10L), List.of(1L, 20L), List.of(2L, 10L), List.of(2L, 20L)),
                values(result.rows()));
        // A bare key two columns share is neither's key.
        failsWith(engine.execute("SELECT * FROM t CROSS JOIN u GROUP BY id"), Kind.INVALID,
                "Column \"id\" must appear in the GROUP BY clause");
    }

    /**
     * CAST keys compare precision and scale.
     */
    @Nested
    class CASTKeysComparePrecisionAndScale {

        @Test
        void testASelectItemCastingToAnotherScaleThanTheKeyIsRejectedAsDuckDB() {
            try (var sql = JoinTests.correctness(EngineOptions.defaults())) {
                final var error = failsWith(sql.execute("SELECT CAST(salary AS DECIMAL(10,0)) AS k FROM t "
                        + "GROUP BY CAST(salary AS DECIMAL(10,2)) ORDER BY k"), Kind.INVALID);
                assertTrue(error.message().contains("GROUP BY"), error.message());
            }
        }

        @Test
        void testTheSameCastIsStillTheKey() {
            try (var sql = JoinTests.correctness(EngineOptions.defaults())) {
                assertEquals(5, ok(sql.execute("SELECT CAST(salary AS DECIMAL(10,2)) AS k FROM t "
                        + "GROUP BY CAST(salary AS DECIMAL(10,2)) ORDER BY k NULLS FIRST")).size());
            }
        }
    }

    /**
     * Group keys written again in HAVING.
     */
    @Nested
    class GroupKeysWrittenAgainInHAVING {

        @Test
        void testAColumnOutsideTheKeysInHAVINGIsStillRejected() {
            try (var sql = JoinTests.correctness(EngineOptions.defaults())) {
                failsWith(sql.execute("SELECT COUNT(*) AS c FROM t GROUP BY id % 2 HAVING age = 1"), Kind.INVALID);
            }
        }
    }

    /**
     * GROUP BY lists.
     */
    @Nested
    class Lists {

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
        void testARepeatedGROUPBYItemIsOneKey() {
            for (final var sql : List.of("SELECT dept FROM t GROUP BY dept, dept ORDER BY dept",
                    "SELECT dept FROM t GROUP BY t.dept, dept ORDER BY dept")) {
                assertEquals(
                        List.of(List.of("Eng"), List.of("HR"), List.of("Sales"),
                                Collections.singletonList((Object) null)),
                        JoinTests.values(fixture, sql), sql);
            }
        }

        @Test
        void testSELECTWithGROUPBYNamesAnUngroupedColumn() {
            for (final var sql : List.of("SELECT * FROM t GROUP BY dept",
                    "SELECT * FROM t GROUP BY dept HAVING COUNT(*) > 1",
                    "SELECT * FROM t GROUP BY dept ORDER BY COUNT(*)")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "\"id\" must appear in the GROUP BY clause");
            }
        }

        @Test
        void testSELECTWithEveryColumnGroupedListsThemInInputOrder() {
            final var table = ok(fixture.execute("SELECT * FROM (SELECT dept, age FROM t) s GROUP BY age, dept "
                    + "ORDER BY dept, age"));
            assertEquals(List.of("dept", "age"), table.schema().names());
            assertEquals(List.of("Eng", 9L), List.copyOf(table.rows().getFirst().values()));
        }
    }

    /**
     * Rewrites keep IN lists and qualifiers.
     */
    @Nested
    class Rewrites {

        private static final String A = "(SELECT 1 AS id, 10 AS ts UNION ALL SELECT 2, 20 UNION ALL SELECT 3, 20)";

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
        void testAnINListOverAGroupKey() {
            assertEquals(List.of(List.of(false, 2L), List.of(true, 1L)), JoinTests.values(fixture,
                    "SELECT (id % 2) IN (0) AS e, COUNT(*) AS c FROM " + A + " a GROUP BY id % 2 ORDER BY e"));
        }

        @Test
        void testASetOperationBranchOverAJoinKeepsItsQualifiers() {
            assertEquals(List.of(List.of(1L, 2L), List.of(1L, 1L)), JoinTests.values(fixture,
                    "SELECT 1 AS x, 2 AS y UNION ALL SELECT * FROM (SELECT 1 AS id) c "
                            + "JOIN (SELECT 1 AS id) d ON c.id = d.id"));
            assertEquals(List.of(List.of(1L, 2L)), JoinTests.values(fixture,
                    "SELECT 1 AS x, 2 AS y INTERSECT SELECT * FROM (SELECT 1 AS id) c "
                            + "JOIN (SELECT 2 AS id) d ON c.id + 1 = d.id"));
        }

        @Test
        void testADISTINCTAggregateOverAJoinKeepsItsQualifiers() {
            assertEquals(List.of(List.of(10L, 1L, 1L), List.of(20L, 1L, 2L)), JoinTests.values(fixture,
                    "SELECT a.ts, COUNT(DISTINCT b.ts) AS d, COUNT(*) AS c FROM " + A + " a JOIN " + A
                            + " b ON a.id = b.id GROUP BY a.ts ORDER BY a.ts"));
            // Keys from two tables: the plain aggregate, with the same answer.
            assertEquals(List.of(List.of(10L, 1L, 1L, 1L, 1L), List.of(20L, 2L, 1L, 1L, 1L), List.of(20L, 3L, 1L, 1L,
                    1L)), JoinTests.values(fixture,
                            "SELECT a.ts, b.id, COUNT(DISTINCT b.ts) AS d, "
                                    + "COUNT(DISTINCT a.id) AS e, COUNT(*) AS c FROM " + A + " a JOIN " + A
                                    + " b ON a.id = b.id GROUP BY a.ts, b.id ORDER BY a.ts, b.id"));
        }
    }

    /**
     * Each walker of the planner reaches a node nested in each expression form, as a run per nesting. The projection
     * pushed into the scan is checked in {@link PushdownTests}.
     */
    @Nested
    class EachWalkerReachesANodeNestedIn {

        /**
         * {@code X} nested in each expression node that has children, at each position a child can take.
         */
        private static final Map<String, String> NESTINGS = nestings();

        private SQLEngine fixture;

        private static Map<String, String> nestings() {
            final var out = new LinkedHashMap<String, String>();
            out.put("binary", "(X) + 0");
            out.put("unary", "-(X)");
            out.put("function", "ABS(X)");
            out.put("CASE operand", "CASE X WHEN -1 THEN 0 ELSE 1 END");
            out.put("CASE condition", "CASE WHEN X > -1 THEN 1 ELSE 0 END");
            out.put("CASE result", "CASE WHEN 1 = 1 THEN X END");
            out.put("CASE else", "CASE WHEN 1 = 0 THEN 0 ELSE X END");
            out.put("IN operand", "(X) IN (-1)");
            out.put("IN value", "-1 IN (X)");
            out.put("CAST", "CAST(X AS DOUBLE)");
            return out;
        }

        private static Stream<Arguments> walkers() {
            return NESTINGS.entrySet().stream().map(entry -> Arguments.of(entry.getKey(), entry.getValue()));
        }

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAColumnIsMadeCanonical(final String name, final String nesting) {
            // The SELECT item matches the GROUP BY key only once both are written with the stored name.
            assertFalse(JoinTests.values(fixture, "SELECT " + nesting.replace("X", "AGE") + " AS x FROM t GROUP BY "
                    + nesting.replace("X", "age")).isEmpty(), name);
            // The key in another case.
            assertFalse(JoinTests.values(fixture, "SELECT " + nesting.replace("X", "age") + " AS x FROM t GROUP BY "
                    + nesting.replace("X", "Age")).isEmpty(), name);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testACorrelatedSubquerySeesTheOuterColumn(final String name, final String nesting) {
            // A bare outer name is qualified; the conjunct then relates the scopes, and its inner column is
            // projected.
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE (" + nesting.replace("X", "age")
                            + ") IS NOT NULL) ORDER BY id"),
                    name);
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE id IN (SELECT tid FROM u WHERE (" + nesting.replace("X", "u.amount")
                            + ") IS NOT NULL OR t.age < 0) ORDER BY id"),
                    name);
            // An outer qualifier outside the WHERE is refused.
            failsWith(fixture.execute("SELECT id FROM t WHERE id IN (SELECT " + nesting.replace("X", "t.age")
                    + " FROM u)"), Kind.UNSUPPORTED, "t is referenced elsewhere");
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAGroupKeyIsFoundAndMatched(final String name, final String nesting) {
            final var nested = nesting.replace("X", "id % 2");
            // The key is reached inside the item, and the whole item matches a key written the same way.
            assertEquals(2, JoinTests.values(fixture, "SELECT " + nested + " AS x FROM t GROUP BY id % 2").size(),
                    name);
            assertFalse(JoinTests.values(fixture, "SELECT " + nested + " AS x FROM t GROUP BY " + nested).isEmpty(),
                    name);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAnAggregateIsFoundAndHoisted(final String name, final String nesting) {
            // The row-expression compiler returns an Err for an aggregate in a row expression.
            final var planner = new QueryPlanner(new Catalog(), EngineOptions.defaults());
            final var parsed = ok(new SQLParser().expression(nesting.replace("X", "SUM(age)")));
            failsWith(Malformed.caught(() -> planner.compileScalar(parsed, new Schema(List.of(Field.of("age",
                    DataType.INT32))))), Kind.INVALID,
                    "An aggregate function is not allowed in a row expression: SUM");
            assertEquals(1, JoinTests.values(fixture, "SELECT " + nesting.replace("X", "SUM(age)") + " AS x FROM t")
                    .size());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAGroupKeyORDERBYReadsIsCarried(final String name, final String nesting) {
            assertEquals(5, JoinTests.values(fixture, "SELECT COUNT(*) AS c FROM t GROUP BY age ORDER BY "
                    + nesting.replace("X", "age")).size());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAnORDERBYColumnIsCarriedForTheSort(final String name, final String nesting) {
            assertEquals(5, JoinTests.values(fixture, "SELECT id FROM t ORDER BY " + nesting.replace("X", "age"))
                    .size());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testASubquerysTablesAreReferenced(final String name, final String nesting) {
            final var statement = ok(new SQLParser().parse("SELECT " + nesting.replace("X", "(SELECT MAX(tid) FROM u)")
                    + " FROM t"));
            assertEquals(Set.of("t", "u"), References.of((Statement.Select) statement).tables());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("walkers")
        void testAnInvariantReadsOnlyTheRow(final String name, final String nesting) {
            final var table = ok(Table.rows("r", List.of(Map.of("age", 1L))));
            final var evaluator = new SQLInvariantEvaluator();
            ok(evaluator.violations(table, "(" + nesting.replace("X", "age") + ") IS NOT NULL"));
            failsWith(evaluator.violations(table, "(" + nesting.replace("X", "(SELECT 1)") + ") IS NOT NULL"),
                    Kind.INVALID, "only column predicates");
        }
    }

    /**
     * Strict qualifiers in grouped queries.
     */
    @Nested
    class Qualifiers {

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
        void testAnUnknownQualifierIsAnErrorNamingIt() {
            for (final var sql : List.of("SELECT zz.dept FROM t GROUP BY dept",
                    "SELECT dept FROM t GROUP BY dept ORDER BY zz.dept", "SELECT DISTINCT dept FROM t ORDER BY zz.dept",
                    "SELECT dept, COUNT(*) FROM t GROUP BY dept HAVING zz.dept IS NULL")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "zz.dept");
            }
        }

        @Test
        void testAQualifiedGroupKeySortsByItsOwnColumn() {
            final var join = "FROM t a JOIN t b ON a.id = b.id + 1 GROUP BY a.dept, b.dept";
            assertEquals(List.of(Arrays.asList(null, "Sales"), List.of("Eng", "Eng"), List.of("Sales", "Eng")),
                    JoinTests.values(fixture, "SELECT a.dept, b.dept " + join + " ORDER BY b.dept DESC, a.dept"));
            assertEquals(List.of(Arrays.asList(null, "Sales", 1L), List.of("Eng", "Eng", 1L), List.of("Sales", "Eng",
                    1L)), JoinTests.values(fixture,
                            "SELECT a.dept, b.dept, COUNT(*) " + join
                                    + " ORDER BY b.dept DESC, a.dept"));
        }

        @Test
        void testAQualifiedReferenceToAnUnqualifiedKeyStillMatches() {
            assertEquals(List.of(List.of("Eng", 2L), List.of("HR", 1L), List.of("Sales", 1L), Arrays.asList(null, 1L)),
                    JoinTests.values(fixture, "SELECT t.dept, COUNT(*) FROM t GROUP BY dept ORDER BY t.dept"));
        }
    }
}
