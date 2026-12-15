package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.sql.parser.Expression;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LIST, STRUCT and MAP literals: {@code [a, b]}, {@code {'k': v}} and {@code MAP {k: v}} parse at any nesting, type
 * as DuckDB 1.5.5 unifies them, and are refused with DuckDB's words. Ported from Dart's
 * {@code nested_literals_test.dart}; its ORDER BY, GROUP BY, DISTINCT, UNION and window cases, which need a value
 * cast to text, are in {@link NestedValueTests}.
 */
class NestedLiteralTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private static Expression.Call call(final String text) {
        return assertInstanceOf(Expression.Call.class, ok(new SQLParser().expression(text)));
    }

    private Object typed(final String literal) {
        return ok(engine.execute("SELECT TYPEOF(" + literal + ") AS t")).rows().getFirst().get("t");
    }

    private Object value(final String sql) {
        return ok(engine.execute(sql)).rows().getFirst().values().iterator().next();
    }

    @Test
    void testEachFormIsACallOfItsInternalFunction() {
        final var list = call("[1, [2], {k: 3}, MAP {}]");
        assertEquals("[]", list.name());
        assertEquals(4, list.arguments().size());
        assertEquals("[]", assertInstanceOf(Expression.Call.class, list.arguments().get(1)).name());
        final var struct = assertInstanceOf(Expression.Call.class, list.arguments().get(2));
        assertEquals("{}", struct.name());
        assertEquals("k", assertInstanceOf(Expression.Literal.class, struct.arguments().getFirst()).value());
        final var map = assertInstanceOf(Expression.Call.class, list.arguments().get(3));
        assertEquals("MAP {}", map.name());
        assertTrue(map.arguments().isEmpty());
        assertTrue(call("[]").arguments().isEmpty());
        assertEquals(2, call("[1, 2,]").arguments().size());
        assertEquals(6, call("{'a': 1, \"b\": 2, c: 3,}").arguments().size());
        assertEquals(4, call("MAP {'a' || 'b': 1, 2: 3}").arguments().size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{1: 2}", "{'a' || 'b': 1}", "[,]"})
    void testAStructNeedsAMemberAndAKeyThatIsAStringOrAName(final String text) {
        assertFalse(new SQLParser().expression(text).ok(), text);
    }

    @Test
    void testBracketsAndBracesNestUnderTheDepthLimit() {
        failsWith(engine.execute("SELECT " + "[".repeat(300) + "1" + "]".repeat(300)), Kind.INVALID,
                "SQL nesting too deep");
        failsWith(engine.execute("SELECT " + "{'a': ".repeat(300) + "1" + "}".repeat(300)), Kind.INVALID,
                "SQL nesting too deep");
        // A brace inside a string is text, as FORMAT's are.
        assertEquals("1-[2]", value("SELECT FORMAT('{}-[{}]', 1, 2) AS f"));
    }

    @Test
    void testElementsUnifyAsInDuckDB() {
        final var cases = new String[][]{{"[1::TINYINT, 2::BIGINT]", "BIGINT[]"}, {"[1::TINYINT, 2]", "TINYINT[]"},
                {"[1::TINYINT, 300]", "INTEGER[]"}, {"[1, 2.5]", "DECIMAL(11,1)[]"},
                {"[1::BIGINT, 1.5]", "DECIMAL(20,1)[]"}, {"[1::DECIMAL(4,2), 100]", "DECIMAL(12,2)[]"},
                {"[1, 2.5::DOUBLE]", "DOUBLE[]"}, {"[1, NULL]", "INTEGER[]"}, {"[NULL]", "\"NULL\"[]"},
                {"[]", "\"NULL\"[]"}, {"[[], [1]]", "INTEGER[][]"}, {"[[1], [2.5]]", "DECIMAL(11,1)[][]"},
                {"[{'a': 1}, {'b': 'x'}]", "STRUCT(a INTEGER, b VARCHAR)[]"},
                {"[{'a': 1}, {'A': 2.5}]", "STRUCT(a DECIMAL(11,1))[]"},
                {"{'a': NULL, 'my key': [1]}", "STRUCT(a \"NULL\", \"my key\" INTEGER[])"},
                {"MAP {}", "MAP(\"NULL\", \"NULL\")"}, {"MAP {'k': NULL}", "MAP(VARCHAR, \"NULL\")"},
                {"MAP {1: 'a', 2: NULL}", "MAP(INTEGER, VARCHAR)"},
                {"[MAP {'a': 1}, MAP {'b': 2.5}]", "MAP(VARCHAR, DECIMAL(11,1))[]"}};
        for (final var each : cases) {
            assertEquals(each[1], typed(each[0]), each[0]);
        }
    }

    @Test
    void testTheValuesAreBuiltAtTheirShape() {
        assertEquals(List.of(1L, 2L), value("SELECT [1, 2]"));
        assertEquals(List.of(List.of(), List.of(1L)), value("SELECT [[], [1]]"));
        assertEquals(Map.of("a", 1L, "b", "x"), value("SELECT {'a': 1, b: 'x'}"));
        assertEquals(Map.of(1L, "a", 2L, "b"), value("SELECT MAP {1: 'a', 2: 'b'}"));
        final var structs = (List<?>) value("SELECT [{'a': 1}, {'b': 'x'}]");
        assertEquals(2, structs.size());
        assertEquals(1L, ((Map<?, ?>) structs.getFirst()).get("a"));
        assertTrue(((Map<?, ?>) structs.getFirst()).containsKey("b"));
        assertEquals("x", ((Map<?, ?>) structs.get(1)).get("b"));
    }

    @Test
    void testIncompatibleElementsADuplicateKeyAndANullMapKeyAreErrors() {
        failsWith(engine.execute("SELECT [1, 'a']"), Kind.INVALID,
                "The LIST elements have no common type: string and int32; CAST one to the other's type");
        failsWith(engine.execute("SELECT [{'a': 1}, {'a': [1]}]"), Kind.INVALID, "struct(a int32)");
        failsWith(engine.execute("SELECT {'a': 1, 'A': 2}"), Kind.INVALID, "Duplicate struct entry name \"A\"");
        failsWith(engine.execute("SELECT {'': 1}"), Kind.INVALID, "A STRUCT member needs a name");
        failsWith(engine.execute("SELECT MAP {NULL: 1}"), Kind.INVALID, "Map keys can not be NULL");
        failsWith(engine.execute("SELECT MAP {'a': 1, 'a': 2}"), Kind.INVALID, "Map keys must be unique");
    }

    @Test
    void testEXPLAINWritesEachForm() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            final var steps = ok(fixture.execute("EXPLAIN SELECT [1, 2.5] AS a, {'n': name, 'k': [id]} AS s, "
                    + "MAP {'k': 1, 'j': NULL} AS m, [] AS e, [id] = [2.5] AS c FROM t")).rows().stream()
                    .filter(row -> "physical"
                            .equals(row.get("plan")))
                    .map(row -> (String) row.get("step")).toList();
            assertTrue(steps.stream().anyMatch(step -> step.startsWith("Projection [1.0, 2.5] AS a, "
                    + "{'n': t.name, 'k': [t.id]} AS s, MAP {'k': 1, 'j': NULL} AS m, [] AS e, "
                    + "(CAST([t.id] AS DECIMAL(11,1)[]) = [2.5]) AS c")), steps.toString());
        }
    }

    private static List<List<Object>> rows(final long threshold, final String sql) {
        try (var fixture = JoinTests.correctness(EngineOptions.builder().threshold(threshold).build())) {
            return JoinTests.values(fixture, sql);
        }
    }

    // A list of one decimal at its scale, as the rows give it.
    private static List<Object> tenths(final String value) {
        return Collections.singletonList(value == null ? null : new Decimal(new BigDecimal(value).unscaledValue(),
                new BigDecimal(value).scale()));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testORDERBYAListNULLElementsAfterValues(final long threshold) {
        assertEquals(List.of(List.of(4L, Arrays.asList(null, 4L)), List.of(3L, List.of(100L, 3L)), List.of(1L,
                List.of(30L, 1L)), List.of(10L, List.of(29L, 10L)), List.of(2L, List.of(9L, 2L))), rows(threshold,
                        "SELECT id, [age, id] FROM t ORDER BY [age, id] DESC, id"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testGROUPBYAStructAndDISTINCTOfAList(final long threshold) {
        final var nobody = new HashMap<String, Object>();
        nobody.put("d", null);
        assertEquals(List.of(List.of(Map.of("d", "Eng"), 2L), List.of(Map.of("d", "HR"), 1L), List.of(Map.of("d",
                "Sales"), 1L), List.of(nobody, 1L)), rows(threshold, "SELECT {'d': dept}, COUNT(*) FROM t "
                        + "GROUP BY {'d': dept} ORDER BY {'d': dept}"));
        assertEquals(List.of(List.of(List.of("Eng")), List.of(List.of("HR")), List.of(List.of("Sales")), List.of(
                Collections.singletonList(null))), rows(threshold,
                        "SELECT d FROM (SELECT DISTINCT [dept] AS d FROM t) s ORDER BY d"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 4096, 1})
    void testUNIONOfTwoShapesAndAWindowPartitionedByAStruct(final long threshold) {
        assertEquals(List.of(List.of(tenths("1.0")), List.of(tenths("2.0")), List.of(tenths("2.5")), List.of(tenths(
                "3.0")), List.of(tenths("4.0")), List.of(tenths("10.0"))), rows(threshold,
                        "SELECT l FROM (SELECT [id] AS l FROM t UNION SELECT [2.5]) x ORDER BY l"));
        assertEquals(List.of(List.of(1L, List.of(80000.0)), List.of(2L, List.of(80000.0)), List.of(3L, List.of(
                600.5)), List.of(4L, Collections.singletonList(null)), List.of(10L, List.of(65000.0))), rows(threshold,
                        "SELECT id, MAX([salary]) OVER (PARTITION BY {'d': dept}) FROM t ORDER BY id"));
    }

    @Test
    void testBranchesAndComparisonsTakeTheCommonShape() {
        assertEquals(true, value("SELECT [1] = [1.0]"));
        assertEquals(true, value("SELECT {'a': 1} = {'A': 1.0}"));
        assertEquals(true, value("SELECT [1] IN ([2.5], [1.0])"));
        assertEquals("DECIMAL(11,1)[]", typed("CASE WHEN TRUE THEN [1] ELSE [2.5] END"));
        assertEquals("DECIMAL(11,1)[]", typed("COALESCE(NULL, [1], [2.5])"));
        assertEquals(tenths("1.0"), value("SELECT COALESCE([1], [2.5])"));
        assertEquals(tenths("2.5"), value("SELECT GREATEST([1], [2.5])"));
        assertEquals("STRUCT(a INTEGER, b VARCHAR)", typed("COALESCE({'a': 1}, {'b': 'x'})"));
        assertEquals(List.of(tenths("1.0"), tenths("2.5")), ok(engine.execute(
                "SELECT * FROM (VALUES ([1]), ([2.5])) v(l)")).rows().stream().map(row -> row.get("l")).toList());
        failsWith(engine.execute("SELECT [1] = ['a']"), Kind.INVALID, "Cannot compare");
        failsWith(engine.execute("SELECT CASE WHEN TRUE THEN [1] ELSE ['a'] END"), Kind.INVALID,
                "CASE branches have no common type");
        failsWith(engine.execute("SELECT [1] UNION SELECT ['a']"), Kind.INVALID,
                "Set operation column 1 has no common type (list(int32) vs list(string))");
        failsWith(engine.execute("SELECT [1] + 1"), Kind.INVALID, "Cannot apply");
    }
}
