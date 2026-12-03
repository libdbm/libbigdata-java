package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.sql.parser.Expression.Binary;
import com.libdbm.bigdata.sql.parser.Expression.Column;
import com.libdbm.bigdata.sql.parser.Expression.Literal;
import com.libdbm.bigdata.sql.parser.Statement.Select;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link SQLParser#parse} on statements: list productions, VALUES tables, join conditions, clause keywords and
 * star items. {@code statements.jsonl} holds, for each statement production and its edge cases, the tree or error
 * the reference parser gives, and each must come out the same here.
 */
class StatementTests {

    /**
     * The clause keywords: the words that may follow a table.
     */
    private static final List<String> CLAUSE = List.of("INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "SEMI",
            "ANTI", "ASOF", "POSITIONAL", "LATERAL", "JOIN", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET",
            "UNION", "INTERSECT", "EXCEPT", "ON", "USING", "QUALIFY", "WINDOW", "TABLESAMPLE");

    private static Statement parse(final String sql) {
        final var result = new SQLParser().parse(sql);
        assertTrue(result.ok(), () -> sql + ": " + result.error());
        return result.value();
    }

    private static Select select(final String sql) {
        return assertInstanceOf(Select.class, parse(sql));
    }

    // ---- multi-element list productions ----

    private static void rejects(final String sql) {
        final var result = new SQLParser().parse(sql);
        assertFalse(result.ok(), sql);
        assertEquals(Kind.INVALID, result.error().kind());
    }

    private static Relation.Values values(final String sql) {
        return assertInstanceOf(Relation.Values.class, select(sql).from().getFirst());
    }

    @Test
    void testSelectListKeepsAllItemsInOrder() {
        final var select = select("SELECT a, b, c, d FROM t");
        assertEquals(List.of("a", "b", "c", "d"),
                select.items().stream().map(item -> ((Column) item.expression()).name()).toList());
    }

    @Test
    void testGroupByKeepsAllExpressions() {
        assertEquals(3, select("SELECT a FROM t GROUP BY a, b, c").groups().size());
    }

    @Test
    void testOrderByKeepsAllItemsWithTheirDirections() {
        final var select = select("SELECT a FROM t ORDER BY a ASC, b DESC, c ASC");
        assertEquals(List.of(true, false, true), select.orders().stream().map(Statement.Order::ascending).toList());
    }

    @Test
    void testInKeepsEveryValueOnOneNode() {
        final var in = assertInstanceOf(Expression.In.class, select("SELECT a FROM t WHERE a IN (1, 2, 3, 4)").where());
        assertFalse(in.negated());
        assertNull(in.select());
        assertEquals("a", ((Column) in.operand()).name());
        assertEquals(List.of(1L, 2L, 3L, 4L), in.values().stream().map(value -> ((Literal) value).value()).toList());
    }

    @Test
    void testNotInSetsNegatedAndKeepsEveryValue() {
        final var in = assertInstanceOf(Expression.In.class,
                select("SELECT a FROM t WHERE a NOT IN (1, 2, 3)").where());
        assertTrue(in.negated());
        assertEquals(3, in.values().size());
    }

    @Test
    void testASingleValueInListIsStillAnInNode() {
        final var in = assertInstanceOf(Expression.In.class, select("SELECT a FROM t WHERE a IN (1)").where());
        assertEquals(1, in.values().size());
        assertFalse(in.negated());
    }

    @Test
    void testInSelectParsesToTheSubqueryForm() {
        final var in = assertInstanceOf(Expression.In.class,
                select("SELECT a FROM t WHERE a IN (SELECT b FROM u)").where());
        assertNotNull(in.select());
        assertTrue(in.values().isEmpty());
    }

    @Test
    void testNotInSelectParsesToTheNegatedSubqueryForm() {
        final var in = assertInstanceOf(Expression.In.class,
                select("SELECT a FROM t WHERE a NOT IN (SELECT b FROM u)").where());
        assertNotNull(in.select());
        assertTrue(in.negated());
    }

    @Test
    void testAListHoldingAScalarSubqueryStaysAList() {
        final var in = assertInstanceOf(Expression.In.class,
                select("SELECT a FROM t WHERE a IN ((SELECT b FROM u), 2)").where());
        assertNull(in.select());
        assertEquals(2, in.values().size());
    }

    @Test
    @Timeout(5)
    void testNestedInListsParseInLinearTime() {
        // Each IN is parsed once, never as a list and then again as a subquery, which would double the work per level.
        final var start = System.nanoTime();
        rejects("SELECT " + "1 IN (".repeat(30) + "1," + ")".repeat(30));
        assertTrue(System.nanoTime() - start < 500_000_000L);
    }

    @Test
    void testInWithoutParenthesesIsRejected() {
        rejects("SELECT a FROM t WHERE a IN b");
        rejects("SELECT a FROM t WHERE a NOT IN b");
    }

    @Test
    void testExistsParsesToAnExistsExpression() {
        final var exists = assertInstanceOf(Expression.Exists.class,
                select("SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u)").where());
        assertNotNull(exists.select());
    }

    @Test
    void testNOTEXISTSParsesAsANegatedEXISTS() {
        // The leading NOT is folded into the EXISTS.
        final var exists = assertInstanceOf(Expression.Exists.class,
                select("SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u)").where());
        assertTrue(exists.negated());
    }

    @Test
    void testFunctionArgumentsKeepCountAndOrder() {
        final var call = assertInstanceOf(Expression.Call.class,
                select("SELECT COALESCE(a, b, c) AS v FROM t").items().getFirst().expression());
        assertEquals(List.of("a", "b", "c"),
                call.arguments().stream().map(argument -> ((Column) argument).name()).toList());
    }

    @Test
    void testFromCommaListKeepsAllTableReferences() {
        assertEquals(3, select("SELECT a FROM t1, t2, t3").from().size());
    }

    @Test
    void testJoinUsingKeepsAllColumns() {
        final var joined = assertInstanceOf(Relation.Joined.class,
                select("SELECT * FROM t1 JOIN t2 USING (a, b, c)").from().getFirst());
        final var using = assertInstanceOf(Condition.Using.class, joined.joins().getFirst().condition());
        assertEquals(List.of("a", "b", "c"), using.columns());
    }

    @Test
    void testChainedAndKeepsEveryConjunct() {
        final var root = assertInstanceOf(Binary.class,
                select("SELECT a FROM t WHERE a = 1 AND b = 2 AND c = 3").where());
        assertEquals(Binary.Operator.AND, root.operator());
        assertEquals(Binary.Operator.AND, assertInstanceOf(Binary.class, root.left()).operator());
    }

    @Test
    void testChainedOrKeepsEveryDisjunct() {
        final var root = assertInstanceOf(Binary.class,
                select("SELECT a FROM t WHERE a = 1 OR b = 2 OR c = 3").where());
        assertEquals(Binary.Operator.OR, root.operator());
        assertEquals(Binary.Operator.OR, assertInstanceOf(Binary.class, root.left()).operator());
    }

    @Test
    void testWithKeepsEveryCTEAndItsColumnList() {
        final var query = assertInstanceOf(Statement.Query.class,
                parse("WITH x(p, q) AS (SELECT a, b FROM t), y AS (SELECT c FROM t) SELECT p FROM x"));
        assertEquals(2, query.ctes().size());
        assertEquals(List.of("p", "q"), query.ctes().getFirst().columns());
        assertEquals(List.of("x", "y"), query.ctes().stream().map(Statement.CTE::name).toList());
    }

    // ---- VALUES table (AST shape) ----

    @Test
    void testANestedQueryKeepsItsOwnWITHAndTheMATERIALIZEDHintsAreRead() {
        // A parenthesized query may start with a WITH, held on the query.
        final var derived = assertInstanceOf(Relation.Derived.class,
                select("SELECT * FROM (WITH c AS MATERIALIZED (SELECT 1), d AS NOT MATERIALIZED (SELECT 2) "
                        + "SELECT * FROM c) s").from().getFirst());
        assertEquals(List.of("c", "d"), derived.select().ctes().stream().map(Statement.CTE::name).toList());
        final var in = assertInstanceOf(Expression.In.class,
                select("SELECT 1 WHERE 1 IN (WITH c AS (SELECT 1) SELECT * FROM c)").where());
        assertEquals(1, in.select().ctes().size());
        final var query = assertInstanceOf(Statement.Query.class,
                parse("WITH a AS (WITH b AS (SELECT 1) SELECT * FROM b) SELECT * FROM a"));
        assertEquals("b", query.ctes().getFirst().select().ctes().getFirst().name());
    }

    @Test
    void testLATERALMarksADerivedTable() {
        // LATERAL before a derived table, in a comma list or after JOIN.
        final var from = select("SELECT * FROM t, LATERAL (SELECT t.a) s, (SELECT 1) u").from();
        assertTrue(assertInstanceOf(Relation.Derived.class, from.get(1)).lateral());
        assertFalse(assertInstanceOf(Relation.Derived.class, from.get(2)).lateral());
        final var joined = assertInstanceOf(Relation.Joined.class,
                select("SELECT * FROM t LEFT JOIN LATERAL (SELECT t.a) s(x) ON true").from().getFirst());
        final var derived = assertInstanceOf(Relation.Derived.class, joined.joins().getFirst().right());
        assertTrue(derived.lateral());
        assertEquals(List.of("x"), derived.columns());
        rejects("SELECT * FROM t, LATERAL u");
    }

    @Test
    void testRowsAndPerRowExpressionsBothKeepTheirCounts() {
        final var values = values("SELECT * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        assertEquals(3, values.rows().size());
        assertEquals(List.of(2, 2, 2), values.rows().stream().map(List::size).toList());
    }

    @Test
    void testAliasAndItsColumnListSurvive() {
        final var values = values("SELECT n FROM VALUES (1, 'a'), (2, 'b') AS t(n, s)");
        assertEquals("t", values.alias());
        assertEquals(List.of("n", "s"), values.columns());
    }

    // ---- join conditions ----

    @Test
    void testABareAliasWithoutAColumnListLeavesNoColumns() {
        // The record holds an empty list.
        final var values = values("SELECT * FROM VALUES (1), (2) AS t");
        assertEquals("t", values.alias());
        assertTrue(values.columns().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "INNER ", "LEFT ", "LEFT OUTER ", "RIGHT ", "FULL OUTER "})
    void testAJoinWithoutOnOrUsingIsInvalid(final String type) {
        final var result = new SQLParser().parse("SELECT * FROM a " + type + "JOIN b");
        assertEquals(Kind.INVALID, result.error().kind());
        assertTrue(result.error().message().contains("ON or USING"), result.error().message());
    }

    @Test
    void testOuterJoinsWithOnOrUsingStillParse() {
        select("SELECT * FROM a LEFT JOIN b ON a.id = b.id");
        select("SELECT * FROM a FULL JOIN b USING (id)");
    }

    // ---- clause keywords are never table aliases ----

    @Test
    void testCrossJoinAndCommaJoinsNeedNoCondition() {
        select("SELECT * FROM a CROSS JOIN b");
        select("SELECT * FROM a, b");
    }

    @Test
    void testNoClauseKeywordIsReadAsAnAliasWithoutAS() {
        final var parser = new SQLParser();
        assertEquals(26, CLAUSE.size());
        for (final var word : CLAUSE) {
            for (final var sql : List.of("SELECT * FROM t " + word, "SELECT * FROM t " + word
                    + " JOIN u ON t.id = u.tid", "SELECT * FROM (SELECT 1 AS id) " + word)) {
                final var result = parser.parse(sql);
                if (!result.ok()) {
                    continue; // rejected: never an alias
                }
                final var from = assertInstanceOf(Select.class, result.value()).from().getFirst();
                final var alias = switch (from) {
                    case Relation.Named named -> named.alias();
                    case Relation.Derived derived -> derived.alias();
                    case Relation.Joined joined -> switch (joined.left()) {
                        case Relation.Named named -> named.alias();
                        case Relation.Derived derived -> derived.alias();
                        default -> null;
                    };
                    default -> null;
                };
                assertFalse(word.equalsIgnoreCase(alias), sql);
            }
        }
    }

    @Test
    void testAJoinWordParsesToItsJoinType() {
        // SEMI and ANTI are joins of their own type; ASOF and POSITIONAL are parse errors.
        for (final var type : List.of(Relation.Join.Type.SEMI, Relation.Join.Type.ANTI)) {
            final var from = select("SELECT * FROM t " + type.name().toLowerCase() + " JOIN u ON age > tid").from();
            final var joined = assertInstanceOf(Relation.Joined.class, from.getFirst());
            assertEquals("t", ((Relation.Named) joined.left()).table());
            assertNull(((Relation.Named) joined.left()).alias());
            assertEquals(type, joined.joins().getFirst().type());
        }
        assertEquals("SQL Parse Error: POSITIONAL JOIN is not supported",
                new SQLParser().parse("SELECT * FROM t POSITIONAL JOIN u").error().message());
    }

    // ---- star items ----

    @Test
    void testASelectListMixesStarQStarAndExpressions() {
        final var items = select("SELECT t.*, *, a * b AS c, id FROM t").items();
        assertEquals(4, items.size());
        assertEquals("t", assertInstanceOf(Expression.QualifiedStar.class, items.getFirst().expression()).table());
        assertInstanceOf(Expression.Star.class, items.get(1).expression());
        assertInstanceOf(Binary.class, items.get(2).expression());
        assertEquals("c", items.get(2).alias());
        assertInstanceOf(Column.class, items.get(3).expression());
        // A star first.
        final var leading = select("SELECT *, id FROM t").items();
        assertEquals(2, leading.size());
        assertInstanceOf(Expression.Star.class, leading.getFirst().expression());
        assertInstanceOf(Column.class, leading.get(1).expression());
        // A star takes no alias.
        rejects("SELECT * AS x FROM t");
        rejects("SELECT t.* AS x FROM t");
    }

    // ---- every production against the reference parser's results ----

    @Test
    void testEveryStatementBuildsItsTreeOrFails() {
        final var parser = new SQLParser();
        final var misses = new ArrayList<String>();
        final var entries = Corpus.read("statements.jsonl", Corpus.STATEMENT);
        for (final var entry : entries) {
            final var result = parser.parse(entry.sql());
            final var actual = result.ok() ? Trees.text(result.value()) : "error: " + result.error().message();
            final var expected = entry.expected();
            if (!actual.equals(expected)) {
                misses.add(entry.sql() + "\n  expected: " + expected + "\n  actual: " + actual);
            }
        }
        assertEquals(374, entries.size());
        assertTrue(misses.isEmpty(), misses.size() + " differ:\n" + String.join("\n", misses));
    }
}
