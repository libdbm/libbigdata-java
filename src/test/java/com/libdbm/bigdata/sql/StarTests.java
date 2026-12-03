package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code t.*}: the columns of the table or alias {@code t}, in order, as {@code *} gives them, a repeated name
 * numbered, over one table or either side of a join. The
 * expectations are standard SQL's.
 */
class StarTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t", List.of(IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L), false)
                .value(), StringColumn.of("s", List.of("x", "y"), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("s", DataType.STRING, false))))
                .value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    @Test
    void testAQualifiedStarExpandsToTheTablesColumns() {
        final var result = query("SELECT t.* FROM t");
        assertEquals(List.of("a", "s"), result.schema().names());
        assertEquals(List.of(Map.of("a", 1L, "s", "x"), Map.of("a", 2L, "s", "y")), result.rows());
    }

    @Test
    void testAQualifiedStarStandsBesideOtherItems() {
        final var result = query("SELECT a + 1 AS b, t.*, s FROM t WHERE a > 1");
        // The repeated bare name is numbered.
        assertEquals(List.of("b", "a", "s", "s_1"), result.schema().names());
        assertEquals(List.of(3L, 2L, "y", "y"), List.copyOf(result.row(0).values()));
    }

    @Test
    void testAnAliasNamesTheTable() {
        assertEquals(List.of("a", "s"), query("SELECT x.* FROM t x").schema().names());
        final var derived = query("SELECT d.* FROM (SELECT a, a + 1 FROM t) d");
        assertEquals(List.of("a", "expr"), derived.schema().names());
        assertEquals(List.of(1L, 2L), List.copyOf(derived.row(0).values()));
    }

    @Test
    void testAQualifiedStarNamingNoTableIsInvalid() {
        failsWith(engine.execute("SELECT u.* FROM t"), Kind.INVALID, "Unknown table: u");
        // An alias hides the table's own name.
        failsWith(engine.execute("SELECT t.* FROM t x"), Kind.INVALID, "Unknown table: t");
    }

    @Test
    void testAQualifiedStarWhereAnExpressionIsRequiredIsInvalid() {
        // t.* is a SELECT item only, so elsewhere the statement ends before it, and in a call it is the call's star.
        failsWith(engine.execute("SELECT UPPER(t.*) FROM t"), Kind.INVALID, "UPPER takes 1 argument, not 0");
        failsWith(engine.execute("SELECT a FROM t WHERE t.* IS NULL"), Kind.INVALID,
                "SQL Parse Error at line 1, column 24: end of input expected");
        failsWith(engine.execute("SELECT t.* + 1 FROM t"), Kind.INVALID,
                "SQL Parse Error at line 1, column 12: end of input expected");
    }

    @Test
    void testAQualifiedStarOverAJoinExpandsThatSidesColumns() {
        ok(engine.register("u", Table.of("u", List.of(IntegerColumn.of("a", DataType.INT64, List.of(2L, 3L), false)
                .value(), IntegerColumn.of("b", DataType.INT64, List.of(20L, 30L), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.INT64, false))))
                .value()));
        final var result = query("SELECT t.*, u.b FROM t JOIN u ON t.a = u.a");
        assertEquals(List.of("a", "s", "b"), result.schema().names());
        assertEquals(List.of(Map.of("a", 2L, "s", "y", "b", 20L)), result.rows());
        // Both sides' stars repeat a bare name, which is numbered.
        assertEquals(List.of("a", "s", "a_1", "b"),
                query("SELECT t.*, u.* FROM t JOIN u ON t.a = u.a").schema().names());
        // A side's star lists that side's own columns, its USING key among them.
        assertEquals(List.of("a", "b"), query("SELECT u.* FROM t JOIN u USING (a)").schema().names());
    }

    @Test
    void testAQualifiedStarOverAUSINGJoinListsThatSidesOwnKey() {
        // Each side's star is its columns in its order, its USING key read as its own (NULL on a row the join pads),
        // while SELECT * lists the merged key once, first.
        ok(engine.register("u", ok(Table.rows("u", List.of(Map.of("b", 20L, "a", 2L), Map.of("b", 30L, "a", 3L)),
                new Schema(List.of(Field.of("b", DataType.INT64, false), Field.of("a", DataType.INT64, false)))))));
        final var right = query("SELECT u.* FROM t FULL JOIN u USING (a) ORDER BY b");
        assertEquals(List.of("b", "a"), right.schema().names());
        assertEquals(List.of(List.of(20L, 2L), List.of(30L, 3L), Arrays.asList(null, null)), right.rows().stream()
                .map(row -> (List<Object>) new ArrayList<>(row.values())).toList());
        assertEquals(List.of("a", "s"), query("SELECT t.* FROM t JOIN u USING (a)").schema().names());
        assertEquals(List.of("b", "a", "a_1", "s"),
                query("SELECT u.*, t.* FROM t JOIN u USING (a)").schema().names());
        assertEquals(List.of("a", "s", "b"), query("SELECT * FROM t JOIN u USING (a)").schema().names());
        assertEquals(List.of("b", "a"), query("SELECT u.* FROM t NATURAL JOIN u").schema().names());
    }

    @Test
    void testAQualifiedStarInACallIsTheStar() {
        // f(t.*) is f(*), whatever t names, so COUNT(t.*) counts every row, padded ones included, as DuckDB.
        assertEquals(2L, query("SELECT COUNT(t.*) AS c FROM t").row(0).get("c"));
        assertEquals(2L, query("SELECT COUNT(t.*) AS c FROM t LEFT JOIN (SELECT 5 AS a) u ON t.a = u.a").row(0)
                .get("c"));
        assertEquals(2L, query("SELECT COUNT(x.*) AS c FROM t").row(0).get("c"));
        failsWith(engine.execute("SELECT COUNT(DISTINCT t.*) AS c FROM t"), Kind.INVALID,
                "COUNT(DISTINCT *) is not allowed: name the columns, as in COUNT(DISTINCT a)");
    }

    @Test
    void testADerivedTableWithoutAnAliasIsUnnamedSubquery() {
        // As DuckDB names it.
        assertEquals(List.of(1L, 2L), query("SELECT * FROM (SELECT a FROM t) ORDER BY a").column(0).values());
        assertEquals(List.of(1L, 2L), query("SELECT unnamed_subquery.a FROM (SELECT a FROM t) ORDER BY a")
                .column(0).values());
        assertEquals(List.of("a", "s"), query("SELECT * FROM (SELECT a FROM t), (SELECT s FROM t) LIMIT 1")
                .schema().names());
        failsWith(engine.execute("SELECT * FROM (SELECT a FROM t) JOIN (SELECT a FROM t) ON TRUE"), Kind.INVALID,
                "Duplicate field name: unnamed_subquery.a");
    }

    /**
     * Star items in a select list, over the correctness tables.
     */
    @Nested
    class StarItems {

        private static final List<Object> ALICE = List.of(1L, "Alice", 30L, 70000.0, "Eng");

        private SQLEngine fixture;

        private static List<Object> with(final List<Object> before, final List<Object> after) {
            final var out = new ArrayList<>(before);
            out.addAll(ALICE);
            out.addAll(after);
            return out;
        }

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testAStarMixedWithOtherItemsExpandsInPlace() {
            assertEquals(List.of(with(List.of(), List.of(1L))),
                    JoinTests.values(fixture, "SELECT *, id FROM t WHERE id = 1"));
            assertEquals(List.of(with(List.of(1L), List.of())),
                    JoinTests.values(fixture, "SELECT t.id, * FROM t WHERE id = 1"));
            assertEquals(List.of(with(List.of(10L), List.of(1L))),
                    JoinTests.values(fixture, "SELECT id * 10 AS x, t.*, 1 AS one FROM t WHERE id = 1"));
        }

        @Test
        void testAnUnknownQualifierFails() {
            failsWith(fixture.execute("SELECT x.* FROM t"), Kind.INVALID, "Unknown table: x");
        }
    }

    /**
     * Derived tables over joins, over the correctness tables.
     */
    @Nested
    class DerivedTablesOverJoins {

        private static final String JOIN = "(SELECT * FROM t JOIN u ON t.id = u.tid) s";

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
        void testARepeatedNameIsNumberedAsDuckDBNamesIt() {
            final var table = ok(fixture.execute("SELECT * FROM " + JOIN + " WHERE amount > 6"));
            assertEquals(List.of("id", "name", "age", "salary", "dept", "id_1", "tid", "amount", "tag"),
                    table.schema().names());
            assertEquals(List.of(List.of(1L, "Alice", 30L, 70000.0, "Eng", 101L, 1L, 7.0, "y")),
                    JoinTests.values(fixture, "SELECT * FROM " + JOIN + " WHERE amount > 6"));
        }

        @Test
        void testEachNumberedColumnIsReachableByItsName() {
            assertEquals(List.of(List.of(1L, 100L), List.of(1L, 101L), List.of(3L, 102L)),
                    JoinTests.values(fixture, "SELECT s.id, s.id_1 FROM " + JOIN + " ORDER BY s.id_1"));
        }

        @Test
        void testANumberedNameSkipsOneAlreadyInUse() {
            final var table = ok(fixture.execute("SELECT * FROM (SELECT * FROM t JOIN "
                    + "(SELECT id, id AS id_1 FROM u) v ON t.id = v.id) s"));
            // As DuckDB: the repeated id takes id_1, and the id_1 after it id_1_1.
            assertEquals(List.of("id", "name", "age", "salary", "dept", "id_1", "id_1_1"), table.schema().names());
        }

        @Test
        void testADerivedTableNumbersTheRepeatedNamesOfItsSelectList() {
            // DuckDB's answers. A bare name reads the first column of its name.
            assertEquals(List.of(List.of(1L), List.of(1L), List.of(3L)), JoinTests.values(fixture,
                    "SELECT id FROM (SELECT x.id, y.id AS id FROM t x JOIN u y ON x.id = y.tid) s ORDER BY id"));
            assertEquals(List.of(List.of(1L, 100L), List.of(1L, 101L), List.of(3L, 102L)), JoinTests.values(fixture,
                    "SELECT s.id, s.id_1 FROM (SELECT t.id, u.id FROM t JOIN u ON t.id = u.tid) s ORDER BY s.id_1"));
            assertEquals(List.of(List.of(1L, 30L), List.of(2L, 9L)), JoinTests.values(fixture,
                    "SELECT id, id_1 FROM (SELECT id, age AS id FROM t) s WHERE id < 3 ORDER BY id"));
            // A qualified ORDER BY key inside reads its own column, and a filter above reads the numbered one.
            assertEquals(List.of(List.of(3L, 102L)), JoinTests.values(fixture, "SELECT * FROM (SELECT t.id, u.id "
                    + "FROM t JOIN u ON t.id = u.tid ORDER BY u.id DESC LIMIT 1) s"));
            assertEquals(List.of(List.of(101L), List.of(102L)), JoinTests.values(fixture, "SELECT s.id_1 FROM "
                    + "(SELECT t.id, u.id FROM t JOIN u ON t.id = u.tid) s WHERE s.id_1 > 100 ORDER BY s.id_1"));
        }

        @Test
        void testALaterNameIsNumberedPastTheOnesBeforeItInADerivedTable() {
            // The numbering of a SELECT list's names, aliased, bare or grouped, inside a derived table.
            assertEquals(List.of("x", "x_1", "x_1_1"),
                    ok(fixture.execute("SELECT * FROM (SELECT 1 AS x, 2 AS x, 3 AS x_1) q")).schema().names());
            assertEquals(List.of("id", "id_1", "n"), ok(fixture.execute("SELECT * FROM (SELECT t.id, u.id, "
                    + "COUNT(*) AS n FROM t JOIN u ON t.id = u.tid GROUP BY t.id, u.id) s")).schema().names());
            assertEquals(List.of("id", "id_1"),
                    ok(fixture.execute("SELECT * FROM (SELECT x.id, x.ID FROM t x) s")).schema().names());
            // A computed item's automatic name is still suffixed by its position, and an alias equal to it fails.
            assertEquals(List.of("expr", "expr_2"),
                    ok(fixture.execute("SELECT * FROM (SELECT age + 1, age + 2 FROM t) s")).schema().names());
            failsWith(fixture.execute("SELECT * FROM (SELECT age + 1, age + 1 AS expr FROM t) s"), Kind.INVALID,
                    "Duplicate field name: expr");
        }

        @Test
        void testANumberedColumnIsAJoinKey() {
            // A further join reads the numbered name on its side.
            assertEquals(List.of(Arrays.asList(100L, "x"), Arrays.asList(101L, "y"), Arrays.asList(102L, null)),
                    JoinTests.values(fixture, "SELECT s.id_1, v.tag FROM " + JOIN
                            + " JOIN u v ON s.id_1 = v.id ORDER BY s.id_1"));
        }

        @Test
        void testAColumnListRenamesTheNumberedColumns() {
            // The list renames the first columns; the rest keep their numbered names.
            assertEquals(List.of("a", "b", "age", "salary", "dept", "id_1", "tid", "amount", "tag"),
                    ok(fixture.execute("SELECT * FROM (SELECT * FROM t JOIN u ON t.id = u.tid) s(a, b)")).schema()
                            .names());
        }
    }
}
