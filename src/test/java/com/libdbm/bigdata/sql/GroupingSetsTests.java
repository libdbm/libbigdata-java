package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.internal.logical.LogicalExpression;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GROUPING SETS, ROLLUP, CUBE, {@code GROUP BY ()} and GROUPING(), each answer as DuckDB gives it, with DISTINCT,
 * window functions, QUALIFY, a named WINDOW and ORDER BY run once over the whole result.
 */
class GroupingSetsTests {

    private SQLEngine engine;

    /**
     * The table {@code t}: an id, a department (one NULL) and a tag, every column but the department set.
     */
    static Table table() {
        final var rows = new ArrayList<Map<String, Object>>();
        final Object[][] values = {{1L, "Eng", "x"}, {2L, "Eng", "y"}, {3L, "HR", "x"}, {4L, null, "y"}};
        for (final var row : values) {
            final var map = new LinkedHashMap<String, Object>();
            map.put("id", row[0]);
            map.put("dept", row[1]);
            map.put("tag", row[2]);
            rows.add(map);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("dept", DataType.STRING), Field.of("tag", DataType.STRING, false)))));
    }

    private static List<Object> row(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        return SelectFormsTests.rows(engine, sql);
    }

    @Test
    void testCUBEWithGROUPINGOfOneKeyAndOfTwo() {
        assertEquals(List.of(row("Eng", "x", 1L, 0L, 0L), row("Eng", "y", 1L, 0L, 0L), row("Eng", null, 2L, 0L, 1L),
                row("HR", "x", 1L, 0L, 0L), row("HR", null, 1L, 0L, 1L), row(null, "x", 2L, 1L, 2L),
                row(null, "y", 1L, 0L, 0L), row(null, "y", 2L, 1L, 2L), row(null, null, 1L, 0L, 1L),
                row(null, null, 4L, 1L, 3L)),
                rows("SELECT dept, tag, COUNT(*) AS n, GROUPING(dept) AS g, "
                        + "GROUPING(dept, tag) AS h FROM t GROUP BY CUBE (dept, tag) ORDER BY ALL"));
    }

    /**
     * A CASE is a key written alike in the select list and in GROUP BY, ROLLUP and CUBE, as Dart and DuckDB match it.
     */
    @Test
    void testACASEMatchesItselfAsAKey() {
        final var from = " AS k, COUNT(*) AS c FROM (VALUES (1), (-1), (2)) v(x) GROUP BY ";
        final var searched = "CASE WHEN x > 0 THEN 'p' ELSE 'n' END";
        assertEquals(List.of(row("n", 1L), row("p", 2L), row(null, 3L)), rows("SELECT " + searched + from
                + "ROLLUP (" + searched + ") ORDER BY k NULLS LAST"));
        final var simple = "CASE x WHEN 1 THEN 'one' ELSE 'other' END";
        assertEquals(List.of(row("one", 1L), row("other", 2L), row(null, 3L)), rows("SELECT " + simple + from
                + "CUBE (" + simple + ") ORDER BY k NULLS LAST"));
        assertEquals(List.of(row("n", 1L), row("p", 2L)), rows("SELECT " + searched + from + searched
                + " ORDER BY k NULLS LAST"));
        // A CASE that differs from the key is not one.
        failsWith(engine.execute("SELECT CASE WHEN x > 1 THEN 'p' ELSE 'n' END" + from + "ROLLUP (" + searched
                + ")"), Kind.INVALID, "Unknown column: x");
    }

    @Test
    void testGROUPINGSETSWithHAVINGAKeyCrossedWithROLLUP() {
        assertEquals(List.of(row("Eng", 2L), row(null, 4L)), rows("SELECT dept, COUNT(*) AS n FROM t GROUP BY "
                + "GROUPING SETS ((dept), ()) HAVING COUNT(*) > 1 ORDER BY dept"));
        assertEquals(List.of(row("Eng", "x", 1L), row("Eng", "y", 1L), row("Eng", null, 2L), row("HR", "x", 1L),
                row("HR", null, 1L), row(null, "y", 1L), row(null, null, 1L)),
                rows("SELECT dept, tag, COUNT(*) AS n "
                        + "FROM t GROUP BY dept, ROLLUP (tag) ORDER BY ALL"));
    }

    @Test
    void testGROUPBYIsOneGroup() {
        assertEquals(List.of(row(4L)), rows("SELECT COUNT(*) AS n FROM t GROUP BY ()"));
        assertEquals(List.of(row(1L)), rows("SELECT 1 AS one FROM t GROUP BY ()"));
    }

    @Test
    void testTooManyGroupingSetsIsKindLimit() {
        final var keys = String.join(", ", Collections.nCopies(13, "id"));
        failsWith(engine.execute("SELECT COUNT(*) FROM t GROUP BY CUBE (" + keys + ")"), Kind.LIMIT,
                "grouping sets");
    }

    @Test
    void testDISTINCTOverEverySetAtOnce() {
        assertEquals(List.of(row(1L), row(2L)), rows("SELECT DISTINCT count(*) c FROM t "
                + "GROUP BY GROUPING SETS ((dept), (tag)) ORDER BY c"));
    }

    @Test
    void testAWindowFunctionOverEverySetAtOnce() {
        // SUM of an integer is a decimal of scale 0.
        assertEquals(List.of(row("Eng", 2L, "8"), row("HR", 1L, "8"), row(null, 1L, "8"), row(null, 4L, "8")),
                rows("SELECT dept, count(*) c, sum(count(*)) OVER () s FROM t GROUP BY ROLLUP (dept) "
                        + "ORDER BY dept NULLS LAST, c"));
    }

    @Test
    void testQUALIFYAndANamedWINDOW() {
        assertEquals(List.of(row(null, 4L)), rows("SELECT dept, count(*) c FROM t GROUP BY ROLLUP (dept) "
                + "QUALIFY row_number() OVER (ORDER BY count(*) DESC) = 1"));
        assertEquals(List.of(row(null, 4L, 1L), row("Eng", 2L, 2L), row("HR", 1L, 3L), row(null, 1L, 3L)),
                rows("SELECT dept, count(*) c, rank() OVER w r FROM t GROUP BY ROLLUP (dept) "
                        + "WINDOW w AS (ORDER BY count(*) DESC) ORDER BY r, dept NULLS LAST"));
    }

    @Test
    void testORDERBYAKeyThatIsNotSelected() {
        assertEquals(List.of(row(1L), row(4L), row(2L), row(1L)), rows("SELECT count(*) c FROM t GROUP BY "
                + "ROLLUP (dept) ORDER BY dept NULLS FIRST, c"));
    }

    // Limits, refusals and expression keys

    /**
     * Twelve keys make the most sets, 4,096, with its message; a CUBE of many keys is LIMIT at once.
     */
    @Test
    void testTheSetCapHoldsAndACUBEOfManyKeysIsLIMIT() {
        failsWith(engine.execute("SELECT COUNT(*) FROM t GROUP BY CUBE (" + String.join(", ", Collections.nCopies(13,
                "id")) + ")"), Kind.LIMIT, "GROUP BY makes more than 4096 grouping sets");
        failsWith(engine.execute("SELECT COUNT(*) FROM t GROUP BY CUBE (" + String.join(", ", Collections.nCopies(64,
                "id")) + ")"), Kind.LIMIT, "GROUP BY makes more than 4096 grouping sets");
        failsWith(engine.execute("SELECT COUNT(*) FROM t GROUP BY CUBE (id, dept, tag, id, dept, tag), "
                + "CUBE (id, dept, tag, id, dept, tag), dept, ROLLUP (tag)"), Kind.LIMIT,
                "GROUP BY makes more than 4096 grouping sets");
        assertEquals(4096, rows("SELECT COUNT(*) FROM t GROUP BY id, CUBE (" + String.join(", ",
                Collections.nCopies(12, "dept")) + ")").size() / 4);
    }

    /**
     * A key a set leaves out is NULL, so its column is nullable though the table's is not (the Batch invariant).
     */
    @Test
    void testANonNullKeyLeftOutOfASetIsNullable() {
        final var result = ok(engine.execute("SELECT id, tag, COUNT(*) AS n FROM t GROUP BY ROLLUP (id, tag) "
                + "ORDER BY id, tag"));
        assertEquals(List.of(true, true, true), result.schema().fields().stream().map(Field::nullable).toList());
        // The logical aggregate types a key nullable under sets, and keeps a plain GROUP BY's as its input's.
        final var id = new LogicalExpression.Column("id", "t", DataType.INT64, false);
        final var scan = new LogicalPlan.Scan("t", "t", table().schema());
        assertTrue(new LogicalPlan.Aggregate(scan, List.of(id), List.of(), List.of(), List.of(List.of(0)))
                .schema().fields().getFirst().nullable());
        assertFalse(new LogicalPlan.Aggregate(scan, List.of(id), List.of(), List.of()).schema().fields().getFirst()
                .nullable());
        assertEquals(row(null, null, 4L), rows("SELECT id, tag, COUNT(*) AS n FROM t GROUP BY ROLLUP (id, tag) "
                + "ORDER BY id, tag").getLast());
        // A test of the key for NULL reads it as nullable, above the aggregate and over it.
        assertEquals(List.of(row(null, 4L)), rows("SELECT id, COUNT(*) AS n FROM t GROUP BY ROLLUP (id) "
                + "HAVING id IS NULL"));
        assertEquals(List.of(row(null, 4L)), rows("SELECT * FROM (SELECT id, COUNT(*) AS n FROM t "
                + "GROUP BY ROLLUP (id)) q WHERE q.id IS NULL"));
        assertEquals(List.of(row(0L, 4L)), rows("SELECT COALESCE(id, 0) AS k, COUNT(*) AS n FROM t "
                + "GROUP BY ROLLUP (id) HAVING id IS NULL"));
    }

    /**
     * GROUPING outside grouping sets, and grouping sets with a set operation, are refused.
     */
    @Test
    void testGROUPINGOutsideGroupingSetsAndASetOperationAreRefused() {
        failsWith(engine.execute("SELECT GROUPING(dept) FROM t GROUP BY dept"), Kind.INVALID,
                "Unknown function: GROUPING");
        failsWith(engine.execute("SELECT dept, COUNT(*) FROM t GROUP BY ROLLUP (dept) UNION ALL SELECT 'x', 1"),
                Kind.UNSUPPORTED, "GROUPING SETS with a set operation or DISTINCT ON is not supported");
    }

    /**
     * An expression key, DISTINCT aggregates per set, a repeated set, and a key that is one set's.
     */
    @Test
    void testExpressionKeysDistinctAggregatesAndRepeatedSets() {
        assertEquals(List.of(row("ENG", 2L), row("HR", 1L), row(null, 1L), row(null, 4L)), rows("SELECT upper(dept) "
                + "u, COUNT(*) c FROM t GROUP BY ROLLUP (upper(dept)) ORDER BY u, c"));
        assertEquals(List.of(row("Eng", "3", 2L), row("HR", "3", 1L), row(null, "4", 1L), row(null, "10", 2L)),
                rows("SELECT dept, SUM(DISTINCT id) s, COUNT(DISTINCT tag) c FROM t GROUP BY ROLLUP (dept) "
                        + "ORDER BY dept, s"));
        assertEquals(List.of(row("Eng"), row("Eng"), row("HR"), row("HR"), row((Object) null), row((Object) null)),
                rows("SELECT dept FROM t GROUP BY GROUPING SETS ((dept), (dept)) ORDER BY dept"));
        assertEquals(List.of(row(0L), row(0L), row(0L), row(3L)), rows("SELECT GROUPING(dept, dept) g FROM t "
                + "GROUP BY ROLLUP (dept) ORDER BY g"));
        assertEquals(List.of(row("Eng", 2L), row("HR", 1L), row(null, 1L)), rows("SELECT dept, COUNT(*) FROM t "
                + "GROUP BY dept, () ORDER BY dept"));
    }
}
