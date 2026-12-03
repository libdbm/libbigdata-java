package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Binding: an unknown column fails loud, valid queries still work, an outer join still gives its NULLs, and an
 * unquoted name matches in any case.
 */
class BindingTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t", List.of(
                IntegerColumn.of("id", DataType.INT64, List.of(3L, 1L, 2L), false).value(),
                FloatColumn.of("amount", DataType.FLOAT64, List.of(30.0, 10.0, 20.0), false).value()),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("amount", DataType.FLOAT64,
                        false))))
                .value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testSelectOfAnUnknownColumnThrows() {
        failsWith(engine.execute("SELECT nope FROM t"), Kind.INVALID);
    }

    @Test
    void testWhereOnAnUnknownColumnThrowsNotSilentlyFilterAll() {
        failsWith(engine.execute("SELECT id FROM t WHERE nope = 1"), Kind.INVALID);
    }

    @Test
    void testAnUnknownColumnInsideAnExpressionThrows() {
        failsWith(engine.execute("SELECT id + nope AS x FROM t"), Kind.INVALID);
    }

    @Test
    void testORDERBYANonProjectedColumnSortsCorrectly() {
        // amount is not in the SELECT list; the sort still reads it, and it is trimmed from the output.
        final var result = ok(engine.execute("SELECT id FROM t ORDER BY amount DESC"));
        assertEquals(List.of(3L, 2L, 1L), result.column("id").value().orElseThrow().values());
        assertEquals(List.of("id"), result.schema().names());
    }

    @Test
    void testORDERBYAProjectedColumnStillWorks() {
        final var result = ok(engine.execute("SELECT id, amount FROM t ORDER BY id ASC"));
        assertEquals(List.of(1L, 2L, 3L), result.column("id").value().orElseThrow().values());
    }

    @Test
    void testLEFTJOINNullFillsUnmatchedRightColumnsWithoutError() {
        ok(engine.register("l", Table.of("l", List.of(IntegerColumn.of("k", DataType.INT64, List.of(1L, 2L), false)
                .value()), new Schema(List.of(Field.of("k", DataType.INT64, false)))).value()));
        ok(engine.register("r", Table.of("r", List.of(IntegerColumn.of("k", DataType.INT64, List.of(1L), false)
                .value(), IntegerColumn.of("v", DataType.INT64, List.of(99L), false).value()),
                new Schema(List.of(Field.of("k", DataType.INT64, false), Field.of("v", DataType.INT64, true))))
                .value()));
        final var rows = ok(engine.execute("SELECT l.k, r.v FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.k")).rows();
        assertEquals(2, rows.size());
        assertNull(rows.get(1).get("v")); // k=2 unmatched gives null, not an error
    }

    /**
     * In the select list, WHERE and joins, an unquoted name matches in any case, a quoted one exactly.
     */
    @Nested
    class UnquotedNamesIgnoreCase {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", 1L);
            row.put("A", 2L);
            ok(fixture.register("w", ok(Table.rows("w", List.of(row)))));
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testAColumnAndAQualifierInAnyCase() {
            final var table = ok(fixture.execute("SELECT ID, T.Name FROM t WHERE Id = 1"));
            // The output takes the stored name, as in DuckDB.
            assertEquals(List.of("id", "name"), table.schema().names());
            assertEquals(List.of(List.of(1L, "Alice")), JoinTests.values(fixture,
                    "SELECT ID, T.Name FROM t WHERE Id = 1"));
            assertEquals(List.of(List.of(2L)), JoinTests.values(fixture, "SELECT x.ID FROM T AS X WHERE x.id = 2"));
        }

        @Test
        void testAQuotedNameMatchesExactly() {
            failsWith(fixture.execute("SELECT \"ID\" FROM t"), Kind.INVALID, "Unknown column: ID");
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT \"id\" FROM t WHERE id = 1"));
        }

        // A quoted column under a qualifier in another case binds.
        @Test
        void testAQuotedColumnUnderAQualifierInAnotherCaseBinds() {
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L), List.of(10L)),
                    JoinTests.values(fixture, "SELECT X.\"id\" FROM t x ORDER BY x.id"));
        }

        @Test
        void testAQuotedNameInACorrelationBindsExactly() {
            // "x" is the outer x, not the inner X.
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT id FROM (SELECT 1 AS id, 2 AS x) t "
                    + "WHERE EXISTS (SELECT 1 FROM (SELECT 9 AS X) u WHERE \"x\" = 2 AND u.X = t.id + 8)"));
        }

        @Test
        void testTwoNamesDifferingOnlyInCaseAreAmbiguousUnquoted() {
            assertEquals("Ambiguous column \"a\": a, A differ only in case; quote it to choose one, e.g. \"a\"",
                    failsWith(fixture.execute("SELECT a FROM w"), Kind.INVALID).message());
            assertEquals(List.of(List.of(1L, 2L)), JoinTests.values(fixture, "SELECT \"a\", \"A\" FROM w"));
            assertEquals(List.of(List.of(1L, 2L)), JoinTests.values(fixture, "SELECT * FROM w"));
        }

        @Test
        void testGROUPBYHAVINGAndORDERBYInAnotherCase() {
            final var sql = "SELECT DEPT, COUNT(*) AS N FROM t GROUP BY dept HAVING Count(*) > 0 ORDER BY Dept "
                    + "NULLS LAST";
            assertEquals(List.of("dept", "N"), ok(fixture.execute(sql)).schema().names());
            assertEquals(List.of(List.of("Eng", 2L), List.of("HR", 1L), List.of("Sales", 1L), Arrays.asList(null, 1L)),
                    JoinTests.values(fixture, sql));
            assertEquals(List.of(List.of(9L), List.of(30L)),
                    JoinTests.values(fixture, "SELECT age AS Years FROM t WHERE id < 3 ORDER BY years"));
            assertEquals(
                    List.of(List.of("Eng"), List.of("HR"), List.of("Sales"), Collections.singletonList((Object) null)),
                    JoinTests.values(fixture, "SELECT Dept AS d FROM t GROUP BY D ORDER BY D NULLS LAST"));
        }

        @Test
        void testHAVINGAndAnAggregateInAnotherCase() {
            assertEquals(List.of(List.of("Eng"), List.of("Sales")), JoinTests.values(fixture,
                    "SELECT dept FROM t GROUP BY dept HAVING DEPT <> 'HR' ORDER BY Dept"));
            assertEquals(List.of(List.of("HR", 29L), List.of("Eng", 30L), List.of("Sales", 100L)), JoinTests.values(
                    fixture, "SELECT dept, MAX(age) AS m FROM t GROUP BY Dept HAVING MAX(AGE) > 20 ORDER BY M"));
        }

        @Test
        void testABareORDERBYKeyNamesAnAliasInAnyCaseFirst() {
            // A bare key is the alias, inside an expression the column.
            assertEquals(List.of(List.of(9L), List.of(30L), List.of(100L)),
                    JoinTests.values(fixture, "SELECT age AS ID FROM t WHERE id < 4 ORDER BY id"));
            assertEquals(List.of(List.of(30L), List.of(9L), List.of(100L)),
                    JoinTests.values(fixture, "SELECT age AS ID FROM t WHERE id < 4 ORDER BY id + 0"));
        }

        @Test
        void testJoinsUSINGSubqueriesCTEsAndViews() {
            assertEquals(List.of(List.of(1L, "x"), List.of(1L, "y"), Arrays.asList(3L, null)), JoinTests.values(
                    fixture, "SELECT A.ID, B.Tag FROM t a JOIN u B ON a.Id = b.TID ORDER BY b.tag"));
            final var using = "SELECT ID, TAG FROM t JOIN (SELECT tid AS Id, tag FROM u) v USING (id) ORDER BY TAG";
            assertEquals(List.of("id", "tag"), ok(fixture.execute(using)).schema().names());
            assertEquals(List.of(List.of(1L, "x"), List.of(1L, "y"), Arrays.asList(3L, null)),
                    JoinTests.values(fixture, using));
            assertEquals(List.of(List.of(1L), List.of(3L)),
                    JoinTests.values(fixture, "SELECT id FROM t WHERE ID IN (SELECT TID FROM u) ORDER BY ID"));
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.Tid = T.Id) ORDER BY id"));
            assertEquals(List.of(List.of(4L), List.of(10L)), JoinTests.values(fixture,
                    "WITH C(Big) AS (SELECT id FROM t) SELECT BIG FROM c WHERE big > 3 ORDER BY Big"));
            ok(fixture.execute("CREATE VIEW V AS SELECT Id AS Key FROM t"));
            assertEquals(List.of(List.of(2L)), JoinTests.values(fixture, "SELECT KEY FROM v WHERE key = 2"));
        }

        @Test
        void testTStarAndUSINGWithAKeyInAnotherCase() {
            assertEquals(List.of(List.of(1L, "Alice", 30L, 70000.0, "Eng")),
                    JoinTests.values(fixture, "SELECT T.* FROM t WHERE id = 1"));
            assertEquals(List.of(List.of(5L)),
                    JoinTests.values(fixture, "SELECT COUNT(*) FROM t a JOIN t b USING (ID)"));
        }

        @Test
        void testAUSINGKeyInAnotherCaseKeepsEachSidesOwnKey() {
            // A qualified key in any case reads its own side; NATURAL takes keys in any case too. The merged key on
            // the row only v has (99) is taken from v, as the join is a RIGHT join.
            final var v = " FROM t RIGHT JOIN (SELECT tid AS Id, tag FROM u) v USING (id) ";
            final var sql = "SELECT ID, T.Id, V.ID" + v + "ORDER BY Id NULLS LAST, TAG";
            assertEquals(List.of(Arrays.asList(1L, 1L, 1L), Arrays.asList(1L, 1L, 1L), Arrays.asList(3L, 3L, 3L),
                    Arrays.asList(99L, null, 99L), Arrays.asList(null, null, null)), JoinTests.values(fixture, sql));
            // v's own key keeps its stored name.
            assertEquals(List.of("id", "id_1", "Id"), ok(fixture.execute(sql)).schema().names());
            assertEquals(List.of(List.of(1L, "Alice"), List.of(1L, "Alice"), List.of(3L, "Carol")), JoinTests.values(
                    fixture, "SELECT ID, Name FROM t NATURAL JOIN (SELECT tid AS ID FROM u) v ORDER BY id"));
        }

        // The right side's USING key keeps its stored name, as DuckDB names it.
        @Test
        void testAUSINGKeyInAnotherCaseKeepsTheRightSidesStoredName() {
            final var v = " FROM t JOIN (SELECT tid AS Id, tag FROM u) v USING (id) ";
            final var named = ok(fixture.execute("SELECT v.Id, t.ID" + v + "ORDER BY t.id"));
            assertEquals(List.of("Id", "id"), named.schema().names());
            assertEquals(List.of(List.of(1L, 1L), List.of(1L, 1L), List.of(3L, 3L)), JoinTests.values(fixture,
                    "SELECT v.Id, t.ID" + v + "ORDER BY t.id"));
            assertEquals(List.of(List.of(1L), List.of(1L), List.of(3L)),
                    JoinTests.values(fixture, "SELECT v.\"Id\"" + v + "ORDER BY v.\"Id\""));
            failsWith(fixture.execute("SELECT v.\"id\"" + v), Kind.INVALID, "Unknown column: v.id");
            assertEquals(List.of("Id", "n"), ok(fixture.execute("SELECT v.Id, COUNT(*) AS n" + v
                    + "WHERE v.Id > 0 GROUP BY v.Id ORDER BY v.Id")).schema().names());
            assertEquals(List.of("id", "tag"), ok(fixture.execute("SELECT ID, TAG" + v + "ORDER BY TAG")).schema()
                    .names());
            // A table whose key is stored so is read for it.
            final var k = new LinkedHashMap<String, Object>();
            k.put("ID", 1L);
            k.put("x", "p");
            ok(fixture.register("k", ok(Table.rows("k", List.of(k, Map.of("ID", 3L, "x", "q"))))));
            assertEquals(List.of(List.of("p"), List.of("q")),
                    JoinTests.values(fixture, "SELECT x FROM t JOIN k USING (id) ORDER BY x"));
            final var read = ok(fixture.execute("SELECT k.id, x, id FROM t JOIN k USING (id) ORDER BY x"));
            assertEquals(List.of("ID", "x", "id"), read.schema().names());
            assertEquals(List.of(List.of(1L, "p", 1L), List.of(3L, "q", 3L)), JoinTests.values(fixture,
                    "SELECT k.id, x, id FROM t JOIN k USING (id) ORDER BY x"));
        }

        @Test
        void testAnOuterQualifierInAnotherCase() {
            // A correlation's inner qualifier in another case is still the subquery's own.
            assertEquals(List.of(List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE U.tid = T.ID) ORDER BY id"));
            assertEquals(List.of(List.of(1L, 2L), List.of(3L, 1L)), JoinTests.values(fixture,
                    "SELECT id, (SELECT COUNT(*) FROM u WHERE U.Tid = T.Id) AS n FROM t WHERE ID IN (1, 3) "
                            + "ORDER BY Id"));
        }

        @Test
        void testAJoinConditionInAnyCase() {
            // The ON condition, WHERE and the select list over a join bind names in any case.
            assertEquals(List.of(List.of(1L, 100L), List.of(1L, 101L), List.of(3L, 102L)), JoinTests.values(fixture,
                    "SELECT T.ID, u.Id FROM t JOIN U ON t.Id = U.TID WHERE U.AMOUNT > 0 ORDER BY U.id"));
            assertEquals(List.of(List.of(3L)), JoinTests.values(fixture,
                    "SELECT T.ID FROM t, u WHERE T.id = U.Tid AND U.Tag IS NULL"));
        }
    }
}
