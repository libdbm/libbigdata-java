package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code UNION [ALL] BY NAME}, as DuckDB gives it: the chains it folds into, BY NAME as a derived table and a CTE, and
 * the refusals.
 */
class ByNameTests {

    private SQLEngine engine;

    private static List<Object> answer(final List<String> names, final List<?>... rows) {
        return List.of(names, List.of(rows));
    }

    private static List<Object> values(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", GroupingSetsTests.table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The names and rows of {@code sql}'s answer.
     */
    private List<Object> run(final String sql) {
        final var result = ok(engine.execute(sql));
        final var rows = new ArrayList<List<Object>>();
        result.rows().forEach(row -> rows.add(new ArrayList<>(row.values())));
        return List.of(result.schema().names(), rows);
    }

    @Test
    void testUNIONBYNAMEMatchesColumnsByNameNULLWhereOneIsMissing() {
        assertEquals(answer(List.of("a", "b"), values(1L, 2L), values(4L, 3L)),
                run("SELECT 1 AS a, 2 AS b UNION BY NAME SELECT 3 AS b, 4 AS a ORDER BY a"));
        assertEquals(answer(List.of("a", "b", "c"), values(1L, 2L, null), values(null, 3L, 4L)),
                run("SELECT 1 AS a, 2 AS b UNION ALL BY NAME SELECT 3 AS b, 4 AS c ORDER BY b"));
        assertEquals(answer(List.of("a"), values(1L), values(1L)),
                run("SELECT 1 AS a UNION ALL BY NAME SELECT 1 AS A"));
        assertEquals(answer(List.of("a", "b"), values(1L, null), values(null, 2L)),
                run("SELECT 1 AS a UNION BY NAME SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b ORDER BY a NULLS LAST"));
    }

    /**
     * What is before BY NAME folds first; the INTERSECTs after it bind to its right operand, an EXCEPT to it all.
     */
    @Test
    void testTheChainsItFoldsInto() {
        assertEquals(answer(List.of("a", "b"), values(null, 2L), values(1L, null), values(5L, null)),
                run("SELECT 1 AS a UNION ALL SELECT 5 UNION BY NAME SELECT 2 AS b INTERSECT SELECT 2 AS c ORDER BY a "
                        + "NULLS FIRST"));
        assertEquals(answer(List.of("a"), values(2L)),
                run("SELECT a FROM (SELECT 1 AS a) x UNION BY NAME SELECT 2 AS a EXCEPT SELECT 1"));
        assertEquals(answer(List.of("a", "b"), values(1L, 2L), values(1L, 3L)), run("SELECT 1 AS a, 2 AS b UNION "
                + "BY NAME SELECT 2 AS b, 1 AS a UNION BY NAME SELECT 3 AS b, 1 AS a ORDER BY b"));
        assertEquals(answer(List.of("a", "a_1"), values(1L, null), values(2L, 3L)),
                run("SELECT 1 AS a UNION BY NAME SELECT 2 AS a, 3 AS a ORDER BY a"));
    }

    /**
     * Over tables, as a derived table, in a CTE, with ORDER BY ALL; the column types widen as by position.
     */
    @Test
    void testOverTablesAndAsAQuery() {
        assertEquals(answer(List.of("id", "dept", "other"), values(null, "x", 10L), values(null, "x", 30L),
                values(null, "y", 20L), values(null, "y", 40L), values(1L, "Eng", null), values(2L, "Eng", null),
                values(3L, "HR", null), values(4L, null, null)),
                run("SELECT id, dept FROM t UNION ALL BY NAME SELECT "
                        + "tag AS dept, id * 10 AS other FROM t ORDER BY id NULLS FIRST, dept"));
        assertEquals(answer(List.of("a", "b"), values(1L, null), values(null, 2L)),
                run("SELECT * FROM (SELECT 1 AS a UNION BY NAME SELECT 2 AS b) s ORDER BY a"));
        assertEquals(answer(List.of("COUNT"), values(2L)),
                run("WITH c AS (SELECT 1 AS a UNION ALL BY NAME SELECT 2 AS b) SELECT COUNT(*) FROM c"));
        assertEquals(answer(List.of("a"), values(1L)), run("SELECT 1 AS a UNION BY NAME SELECT 1 AS a ORDER BY ALL"));
        assertEquals(List.of("1.0", "2.5"), ok(engine.execute("SELECT 1 AS a UNION ALL BY NAME SELECT 2.5 AS a ORDER "
                + "BY a")).rows().stream().map(row -> row.values().iterator().next().toString()).toList());
    }

    /**
     * The messages: BY NAME after INTERSECT or EXCEPT, and a name twice in one operand.
     */
    @Test
    void testTheRefusals() {
        failsWith(engine.execute("SELECT 1 AS a INTERSECT BY NAME SELECT 2 AS a"), Kind.INVALID,
                "SQL Parse Error: BY NAME is written after UNION or UNION ALL alone");
        failsWith(engine.execute("SELECT 1 AS a EXCEPT BY NAME SELECT 2 AS a"), Kind.INVALID,
                "BY NAME is written after UNION or UNION ALL alone");
        failsWith(engine.execute("SELECT 1 AS a, 2 AS A UNION BY NAME SELECT 1 AS a"), Kind.INVALID,
                "UNION BY NAME: the name A is twice in one branch");
        // A column with no common type is INVALID, as by position.
        failsWith(engine.execute("SELECT 'x' AS a UNION ALL BY NAME SELECT 1 AS a"), Kind.INVALID,
                "Set operation column 1 has no common type (string vs int32)");
    }
}
