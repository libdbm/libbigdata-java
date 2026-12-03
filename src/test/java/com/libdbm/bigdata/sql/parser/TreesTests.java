package com.libdbm.bigdata.sql.parser;

import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.sql.parser.Expression.Binary;
import com.libdbm.bigdata.sql.parser.Expression.Column;
import com.libdbm.bigdata.sql.parser.Expression.Literal;
import com.libdbm.bigdata.sql.parser.Expression.Unary;
import com.libdbm.bigdata.sql.parser.Relation.Join;
import com.libdbm.bigdata.sql.parser.Statement.Item;
import com.libdbm.bigdata.sql.parser.Statement.Select;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link Trees} and the tree's records: hand-built trees print as the reference harness prints the reference
 * parser's trees for the statements in each test's comment.
 */
class TreesTests {

    private static Column column(final String name) {
        return new Column(null, name, false);
    }

    private static Literal literal(final Object value) {
        return new Literal(value);
    }

    private static Select select(final Expression... items) {
        return new Select(false, List.of(items).stream().map(item -> new Item(item, null)).toList(), List.of(), null,
                List.of(), null, List.of(), null, null, false, List.of(), List.of(), Map.of(), null);
    }

    @Test
    void testASelectWithEveryClause() {
        // SELECT DISTINCT -a AS n, COUNT(DISTINCT b), CASE a WHEN 1 THEN 'x' ELSE NULL END, a NOT IN (1, 2),
        // NOT EXISTS (SELECT 1), (SELECT 2), CAST(a AS INTEGER), 1.5e0, INTERVAL '1 day', TRUE
        // FROM t AS u (p) JOIN v USING (p) LEFT JOIN 'f.csv' ON u.p = v.p
        // WHERE a <> 1 GROUP BY a HAVING a > 0 ORDER BY a DESC NULLS FIRST LIMIT 5 OFFSET 2
        final var items = List.of(
                new Item(new Unary(Unary.Operator.MINUS, column("a")), "n"),
                new Item(new Expression.Call("COUNT", List.of(column("b")), true, null), null),
                new Item(new Expression.Case(column("a"),
                        List.of(new Expression.Case.When(literal(1L), literal("x"))), literal(null)), null),
                new Item(new Expression.In(column("a"), List.of(literal(1L), literal(2L)), null, true), null),
                new Item(new Unary(Unary.Operator.NOT, new Expression.Exists(select(literal(1L)), false)), null),
                new Item(new Expression.Subquery(select(literal(2L))), null),
                new Item(new Expression.Cast(column("a"), "INTEGER", false), null),
                new Item(literal(1.5), null),
                new Item(literal(new Interval(0, 1, 0)), null),
                new Item(literal(true), null));
        final var from = new Relation.Joined(new Relation.Named("t", "u", false, List.of("p")), List.of(
                new Join(Join.Type.INNER, new Relation.Named("v", null, false, List.of()),
                        new Condition.Using(List.of("p")), false),
                new Join(Join.Type.LEFT, new Relation.Named("f.csv", null, true, List.of()),
                        new Condition.On(new Binary(new Column("u", "p", false), Binary.Operator.EQUAL,
                                new Column("v", "p", false))),
                        false)));
        final var tree = new Select(true, items, List.of(from), new Binary(column("a"), Binary.Operator.UNEQUAL,
                literal(1L)), List.of(column("a")), new Binary(column("a"), Binary.Operator.GREATER, literal(0L)),
                List.of(new Statement.Order(column("a"), false, true)), literal(5L), literal(2L), false,
                List.of(), List.of(), Map.of(), null);
        assertEquals("(select true [(item (unary \"-\" (column _ \"a\")) \"n\") (item (call \"COUNT\" "
                + "[(column _ \"b\")] true _) _) (item (case (column _ \"a\") [(when (literal int:1) "
                + "(literal \"x\"))] (literal _)) _) (item (in (column _ \"a\") [(literal int:1) (literal int:2)] _ "
                + "true) _) (item (unary \"NOT\" (exists (select false [(item (literal int:1) _)] [] _ [] _ [] _ _ "
                + "[]) false)) _) (item (subquery (select false [(item (literal int:2) _)] [] _ [] _ [] _ _ [])) _) "
                + "(item (cast (column _ \"a\") \"INTEGER\") _) (item (literal double:1.5) _) (item (literal "
                + "(interval 0 1 0)) _) (item (literal true) _)] [(joined (named _ \"t\" \"u\" false [\"p\"]) "
                + "[(join INNER (named _ \"v\" _ false []) (using [\"p\"])) (join LEFT (named _ \"f.csv\" _ true []) "
                + "(on (binary \"=\" (column \"u\" \"p\") (column \"v\" \"p\"))))])] (binary \"<>\" (column _ \"a\") "
                + "(literal int:1)) [(column _ \"a\")] (binary \">\" (column _ \"a\") (literal int:0)) [(order "
                + "(column _ \"a\") false true)] 5 2 [])", Trees.text(tree));
    }

    @Test
    void testValuesADerivedTableAndASetOperation() {
        // SELECT * FROM VALUES (1), (2) w(q), (SELECT 3) d (r) UNION ALL SELECT 4
        final var tree = new Select(false, List.of(new Item(new Expression.Star(), null)), List.of(
                new Relation.Values(List.of(List.of(literal(1L)), List.of(literal(2L))), "w", List.of("q")),
                new Relation.Derived(select(literal(3L)), "d", List.of("r"), false)), null, List.of(), null, List.of(),
                null, null, false, List.of(new Statement.Operation(Statement.Operation.Type.UNION_ALL,
                        select(literal(4L)))),
                List.of(), Map.of(), null);
        assertEquals("(select false [(item (star) _)] [(values [[(literal int:1)] [(literal int:2)]] \"w\" [\"q\"]) "
                + "(derived (select false [(item (literal int:3) _)] [] _ [] _ [] _ _ []) \"d\" [\"r\"])] _ [] _ [] _ "
                + "_ [(operation UNION_ALL (select false [(item (literal int:4) _)] [] _ [] _ [] _ _ []))])",
                Trees.text(tree));
    }

    @Test
    void testAQueryWithARecursiveCTE() {
        // WITH RECURSIVE c (n) AS (SELECT 1) SELECT n FROM c WHERE n IN (SELECT 1)
        final var body = new Select(false, List.of(new Item(column("n"), null)),
                List.of(new Relation.Named("c", null, false, List.of())),
                new Expression.In(column("n"), List.of(), select(literal(1L)), false), List.of(), null, List.of(),
                null, null, false, List.of(), List.of(), Map.of(), null);
        final var tree = new Statement.Query(List.of(new Statement.CTE("c", List.of("n"), select(literal(1L)), true)),
                body);
        assertEquals("(query [(cte \"c\" [\"n\"] (select false [(item (literal int:1) _)] [] _ [] _ [] _ _ []) true)] "
                + "(select false [(item (column _ \"n\") _)] [(named _ \"c\" _ false [])] (in (column _ \"n\") [] "
                + "(select false [(item (literal int:1) _)] [] _ [] _ [] _ _ []) false) [] _ [] _ _ []))",
                Trees.text(tree));
    }

    @Test
    void testInsertUpdateAndDelete() {
        // INSERT INTO 't' (a, b) VALUES (1, 'x'), (2, 'y')
        assertEquals("(insert \"t\" [\"a\" \"b\"] [[(literal int:1) (literal \"x\")] [(literal int:2) "
                + "(literal \"y\")]])",
                Trees.text(new Statement.Insert("t", false, List.of("a", "b"),
                        List.of(List.of(literal(1L), literal("x")), List.of(literal(2L), literal("y"))), null)));
        // UPDATE 't' SET a = a + 1 WHERE b = 'x'
        assertEquals("(update \"t\" [(set \"a\" (binary \"+\" (column _ \"a\") (literal int:1)))] (binary \"=\" "
                + "(column _ \"b\") (literal \"x\")))",
                Trees.text(new Statement.Update("t", false, null,
                        List.of(new Statement.Assignment("a", new Binary(column("a"), Binary.Operator.PLUS,
                                literal(1L)))),
                        List.of(), new Binary(column("b"), Binary.Operator.EQUAL,
                                literal("x")))));
        // DELETE FROM 't'
        assertEquals("(delete \"t\" _)", Trees.text(new Statement.Delete("t", false, null)));
    }

    @Test
    void testMergeAndViews() {
        // MERGE INTO 'dir/t' AS t USING 's' ON t.id = s.id WHEN MATCHED THEN UPDATE SET *
        // WHEN NOT MATCHED THEN INSERT *
        assertEquals("(merge \"dir/t\" \"s\" _ [\"id\"] [\"id\"] true false true [] \"t\" \"s\")",
                Trees.text(new Statement.Merge("dir/t", false, "s", null, List.of("id"), List.of("id"), true, false,
                        true, List.of(), null, List.of(), null, "t", "s")));
        // MERGE INTO 't' USING 's' ON id = id WHEN MATCHED AND a THEN DELETE WHEN NOT MATCHED THEN INSERT (id)
        // VALUES (id)
        assertEquals("(merge \"t\" \"s\" _ [\"id\"] [\"id\"] false true true [] \"t\" \"s\" condition=(column _ "
                + "\"a\") columns=[\"id\"] values=[(column _ \"id\")])",
                Trees.text(new Statement.Merge("t", false,
                        "s", null, List.of("id"), List.of("id"), false, true, true, List.of(), column("a"),
                        List.of("id"), List.of(column("id")), "t", "s")));
        // CREATE OR REPLACE VIEW v (a) AS SELECT 1
        assertEquals("(create \"v\" [\"a\"] (select false [(item (literal int:1) _)] [] _ [] _ [] _ _ []) true "
                + "false)",
                Trees.text(new Statement.CreateView("v", List.of("a"), List.of(), select(literal(1L)), true,
                        false)));
        // DROP VIEW IF EXISTS v
        assertEquals("(drop \"v\" true)", Trees.text(new Statement.DropView("v", true)));
    }

    @Test
    void testTheNodesTheGrammarNeverBuilds() {
        // A qualified star and a FILTER, built by hand; their form follows the reference harness's code.
        assertEquals("(qstar \"t\")", Trees.text(new Expression.QualifiedStar("t")));
        assertEquals("(call \"SUM\" [(column _ \"a\")] false (literal true))",
                Trees.text(new Expression.Call("SUM", List.of(column("a")), false, literal(true))));
    }

    @Test
    void testANaturalJoinIsMarkedAndNoOtherJoinChanges() {
        final var right = new Relation.Named("b", null, false, List.of());
        assertEquals("(join LEFT (named _ \"b\" _ false []) _ natural)", Trees.text(new Relation.Joined(
                new Relation.Named("a", null, false, List.of()), List.of(new Join(Join.Type.LEFT, right, null,
                        true))))
                .replaceFirst("^\\(joined \\(named _ \"a\" _ false \\[\\]\\) \\[(.*)\\]\\)$", "$1"));
        assertEquals("(joined (named _ \"a\" _ false []) [(join CROSS (named _ \"b\" _ false []) _)])",
                Trees.text(new Relation.Joined(new Relation.Named("a", null, false, List.of()),
                        List.of(new Join(Join.Type.CROSS, right, null, false)))));
    }

    @Test
    void testEveryOperatorKeepsItsText() {
        assertEquals("OR AND = <> < <= > >= LIKE NOT LIKE IS IS NOT IS DISTINCT FROM IS NOT DISTINCT FROM + - * / %",
                String.join(" ", List.of(Binary.Operator.values()).stream().map(Binary.Operator::text).toList()));
        assertEquals("NOT - + ~",
                String.join(" ", List.of(Unary.Operator.values()).stream().map(Unary.Operator::text).toList()));
    }

    @Test
    void testListsAreCopiedImmutable() {
        final var names = new ArrayList<>(List.of("a"));
        final var using = new Condition.Using(names);
        names.add("b");
        assertEquals(List.of("a"), using.columns());
        assertThrows(UnsupportedOperationException.class, () -> using.columns().add("c"));
        final var row = new ArrayList<Expression>(List.of(literal(1L)));
        final var values = new Relation.Values(List.of(row), null, List.of());
        row.add(literal(2L));
        assertEquals(1, values.rows().getFirst().size());
        assertThrows(UnsupportedOperationException.class, () -> values.rows().getFirst().add(literal(3L)));
    }

    @Test
    void testRequiredComponentsRejectNull() {
        assertThrows(NullPointerException.class, () -> new Column("t", null, false));
        assertThrows(NullPointerException.class, () -> new Binary(null, Binary.Operator.AND, literal(true)));
        assertThrows(NullPointerException.class, () -> new Expression.Cast(literal(1L), null, false));
        assertThrows(NullPointerException.class, () -> new Relation.Named(null, null, false, List.of()));
        assertThrows(NullPointerException.class, () -> new Statement.Delete(null, false, null));
        assertThrows(NullPointerException.class, () -> new Statement.Merge("t", false, null, null, List.of(),
                List.of(), false, false, false, List.of(), null, List.of(), null, null, null));
    }
}
