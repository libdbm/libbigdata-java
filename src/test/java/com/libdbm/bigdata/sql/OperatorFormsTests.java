package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Operator forms as DuckDB has them, each answer as DuckDB gives it: the cast forms, IS [NOT] DISTINCT FROM, the
 * pattern operators, the postfix ISNULL and NOTNULL tests and row values.
 */
class OperatorFormsTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", null),
                row("id", 3L, "name", "c"))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The one row of {@code SELECT select}, its values in column order.
     */
    private List<Object> values(final String select) {
        final var rows = ok(engine.execute("SELECT " + select)).rows();
        assertEquals(1, rows.size(), select);
        return new ArrayList<>(rows.getFirst().values());
    }

    /**
     * That {@code SELECT select} is INVALID with a message holding {@code message}.
     */
    private void fails(final String select, final String message) {
        failsWith(engine.execute("SELECT " + select), Kind.INVALID, message);
    }

    @Test
    void testTRYCASTAndTypeSynonyms() {
        assertEquals(Arrays.asList(6L, 1L, "VARCHAR", null, 12L, null), values("'5'::INT + 1, '1'::INT::BIGINT, "
                + "TYPEOF(1::VARCHAR), TRY_CAST('abc' AS INT), TRY_CAST('12' AS INT), "
                + "TRY_CAST(DATE '2024-01-01' AS INT)"));
        assertEquals(List.of("BIGINT", "INTEGER", "SMALLINT", "TINYINT", "VARCHAR", "DOUBLE"),
                values("TYPEOF(CAST(1 AS INT8)), TYPEOF(CAST(1 AS INT4)), TYPEOF(CAST(1 AS INT2)), "
                        + "TYPEOF(CAST(1 AS INT1)), TYPEOF(CAST(1 AS STRING)), TYPEOF(CAST(1 AS FLOAT8))"));
        fails("CAST('abc' AS INT)", "convert");
        fails("CAST(DATE '2024-01-01' AS INT)", "no conversion");
    }

    @Test
    void testBLOBCastsCompareByContent() {
        assertEquals(List.of(true, true, true), values("CAST('ab' AS BLOB) = CAST('ab' AS BLOB), "
                + "CAST('ab' AS BLOB) < CAST('b' AS BLOB), CAST('ab' AS BLOB) < CAST('abc' AS BLOB)"));
    }

    @Test
    void testCastFormsAnswer() {
        // A cast binds tighter than a sign, so `-1::VARCHAR` negates text.
        fails("-1::VARCHAR", "Cannot apply - to int64 and string");
        assertEquals(List.of("INTEGER", "DECIMAL(2,1)", "DOUBLE", "VARCHAR", "\"NULL\"", "DATE", "BOOLEAN", "DOUBLE",
                "TIMESTAMP", "TIME", "BLOB"),
                values("TYPEOF(1), TYPEOF(1.5), TYPEOF(1e0), TYPEOF('a'), "
                        + "TYPEOF(NULL), TYPEOF(DATE '2024-01-01'), TYPEOF(TRUE), TYPEOF(CAST(1 AS FLOAT4)), "
                        + "TYPEOF(TIMESTAMP '2024-01-01 00:00:00'), TYPEOF(TIME '10:00'), TYPEOF(CAST('a' AS BYTEA))"));
        // TRY_CAST is NULL for a value out of range, text that does not convert and a pair with no conversion.
        assertEquals(Arrays.asList(null, null, null, null, null, null), values("TRY_CAST('300' AS TINYINT), "
                + "TRY_CAST(1e300 AS BIGINT), TRY_CAST('x' AS DATE), TRY_CAST(123.456 AS DECIMAL(4,2)), "
                + "TRY_CAST(TIME '10:00' AS DATE), TRY_CAST(1 AS BLOB)"));
        fails("CAST(1 AS BLOB)", "Could not convert '1' to binary");
        assertEquals(List.of("ab"), values("CAST(CAST('ab' AS VARBINARY) AS VARCHAR)"));
        assertEquals(List.of(row("c", "1", "n", null), row("c", "2", "n", null), row("c", "3", "n", null)),
                ok(engine.execute("SELECT id::VARCHAR AS c, TRY_CAST(name AS INT) AS n FROM t ORDER BY id")).rows());
        // Binary values order, group and compare by their bytes.
        final var sorted = ok(engine.execute("SELECT CAST(name AS BLOB) AS x FROM t WHERE name IS NOT NULL "
                + "ORDER BY x DESC")).rows();
        assertEquals(List.of("c", "a"), sorted.stream().map(each -> new String((byte[]) each.get("x"))).toList());
    }

    @Test
    void testPostfixISNULLAndNOTNULL() {
        assertEquals(List.of(true, false, true), values("NULL ISNULL, 1 ISNULL, 1 NOTNULL"));
    }

    @Test
    void testPostfixISNULLAndNOTNULLTestEachRow() {
        // ISNULL and NOTNULL are postfix tests, as in DuckDB.
        assertEquals(List.of(row("id", 2L)), ok(engine.execute("SELECT id FROM t WHERE name ISNULL")).rows());
        assertEquals(List.of(row("x", false), row("x", true), row("x", false)),
                ok(engine.execute("SELECT name isnull x FROM t ORDER BY id")).rows());
        assertEquals(List.of(row("y", true), row("y", false), row("y", true)),
                ok(engine.execute("SELECT name NOTNULL AS y FROM t ORDER BY id")).rows());
        assertEquals(List.of(row("v", true), row("v", false), row("v", true)),
                ok(engine.execute("SELECT NOT name ISNULL AS v FROM t ORDER BY id")).rows());
        // Still names after AS, as columns and as a table alias.
        assertEquals(List.of(row("isnull", 1L)),
                ok(engine.execute("SELECT 1 AS isnull FROM t notnull WHERE notnull.id = 1")).rows());
        // As IS NULL, a comparison may follow it.
        assertEquals(List.of(row("a", true), row("a", false), row("a", true)),
                ok(engine.execute("SELECT name ISNULL = false AS a FROM t ORDER BY id")).rows());
    }

    @Test
    void testRowValuesInINAsDuckDBComparesThem() {
        assertEquals(Arrays.asList(true, true, false, true, true, null), values("(1, 2) IN ((1, 2)), "
                + "(1, 2) IN ((1, 2), (3, 4)), (1, NULL) IN ((1, 2)), (1, NULL) IN ((1, NULL)), "
                + "(1, 2) NOT IN ((3, NULL)), (1, 2) IN ((3, 4), NULL)"));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 1L, "age", 30L), row("id", 2L, "age", 40L),
                row("id", 3L, "age", 30L))))));
        ok(engine.register("u", ok(Table.rows("u", List.of(row("tid", 1L, "x", 30L), row("tid", 2L, "x", null))))));
        final var semi = ok(engine.execute("SELECT id FROM t WHERE (id, age) IN (SELECT tid, x FROM u) ORDER BY id"));
        assertEquals(List.of(1L), semi.column("id").value().orElseThrow().values());
        // A subquery's rows compare three-valued: (2, 40) against (2, NULL).
        final var marks = ok(engine.execute("SELECT id, (id, age) NOT IN (SELECT tid, x FROM u) AS m FROM t "
                + "ORDER BY id"));
        assertEquals(Arrays.asList(false, null, true), marks.column("m").value().orElseThrow().values());
        final var error = failsWith(engine.execute("SELECT id FROM t WHERE (id, age) IN (SELECT tid FROM u)"),
                Kind.INVALID);
        assertTrue(error.message().contains("2 columns"), error.message());
    }

    @Test
    void testILIKELIKEESCAPESIMILARTOAndGLOB() {
        assertEquals(List.of(true, false, false, true, false, true, false),
                values("'ABC' ILIKE 'a%', 'abc' NOT ILIKE 'A%', 'aBc' NOT ILIKE 'AB%', "
                        + "'abc' ~~ 'a%', 'abc' !~~ 'a%', 'ABC' ~~* 'a%', 'abc' !~~* 'A%'"));
        assertEquals(List.of(true, false, true, true),
                values("'a_c' LIKE 'a\\_c' ESCAPE '\\', 'abc' LIKE 'a\\_c' ESCAPE '\\', "
                        + "'a%' LIKE 'a#%' ESCAPE '#', 'ab' NOT LIKE 'a#%' ESCAPE '#'"));
        fails("'a' LIKE 'a' ESCAPE 'xy'", "Escape string must be");
        fails("'a' LIKE 'a\\' ESCAPE '\\'", "must not end with escape");
        assertEquals(List.of(true, true, true, true, true, false, true),
                values("'abc' SIMILAR TO 'a.c', 'abc' NOT SIMILAR TO 'a.', "
                        + "'abc' GLOB 'a*', 'abc' GLOB '[a-c]*', 'xbc' GLOB '[!a]bc', "
                        + "'abc' GLOB 'a?', 'abc' NOT GLOB 'b*'"));
    }

    @Test
    void testPatternOperatorsTestEachRow() {
        // Each pattern operator over a column with a NULL.
        assertEquals(List.of(row("id", 1L, "name", "a"), row("id", 3L, "name", "c")),
                ok(engine.execute("SELECT id, name FROM t WHERE name SIMILAR TO '[a-c]' ORDER BY id")).rows());
        assertEquals(List.of(List.of(1L, true, false, true), Arrays.asList(2L, null, null, null),
                List.of(3L, false, true, true)),
                ok(engine.execute("SELECT id, name ILIKE 'A', name NOT SIMILAR TO "
                        + "'a', name GLOB '?' FROM t ORDER BY id")).rows().stream()
                        .map(each -> new ArrayList<>(each.values())).toList());
    }

    @Test
    void testGLOBSetsAndLIKEEscapesAnswer() {
        // A [ with no closing bracket is itself, and GLOB is case-sensitive.
        assertEquals(List.of(true, true, true, true, false, true, false),
                values("'a[b' GLOB 'a[b', 'ab' GLOB 'a[^a]', 'a]' GLOB 'a[]]', 'a-' GLOB 'a[a-]', "
                        + "'b' GLOB '[a-c', '😀' GLOB '?', 'ABC' GLOB 'a*'"));
        assertEquals(Arrays.asList(true, false, true, true, null, null),
                values("'a%b' LIKE 'a\\%b' ESCAPE '\\', 'axb' LIKE 'a\\%b' ESCAPE '\\', "
                        + "'a_b' LIKE 'a_b' ESCAPE '', 'A_c' ILIKE 'a$_C' ESCAPE '$', "
                        + "NULL LIKE 'a' ESCAPE '\\', 'a' LIKE 'a' ESCAPE NULL"));
        assertEquals(List.of(true, true, false),
                values("'ab' SIMILAR TO 'a|ab', 'ab' SIMILAR TO 'a)|(b', 'x' SIMILAR TO 'X'"));
    }

    /**
     * ILIKE reads its escape from the pattern as written, as PostgreSQL does, then compares the text with each
     * literal character in any case: an upper-case escape escapes, and a lower-case letter that is not the escape is
     * a letter.
     */
    @Test
    void testILIKEReadsTheEscapeAsWritten() {
        assertEquals(List.of(true, false, true, true, false, true, false),
                values("'a%b' ILIKE 'aX%b' ESCAPE 'X', 'axb' ILIKE 'aX%b' ESCAPE 'X', 'AXB' ILIKE 'axb' ESCAPE 'X', "
                        + "'A%B' ILIKE 'aX%B' ESCAPE 'X', 'a%b' NOT ILIKE 'aX%b' ESCAPE 'X', "
                        + "'ÄB' ILIKE 'ä%' ESCAPE '!', 'ab' ILIKE 'aX_' ESCAPE 'X'"));
        fails("'a' ILIKE 'aX' ESCAPE 'X'", "must not end with escape");
    }

    @Test
    void testISNOTDISTINCTFROMAndISNOTUNKNOWNNeverGiveNULL() {
        assertEquals(List.of(true, false, true, true, true, true, true, false),
                values("1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM NULL, "
                        + "1 IS NOT DISTINCT FROM 1, NULL IS NOT DISTINCT FROM NULL, "
                        + "1 IS NOT DISTINCT FROM 1.0, NULL IS UNKNOWN, TRUE IS NOT UNKNOWN, "
                        + "NULL IS NOT UNKNOWN"));
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void testISNOTDISTINCTFROMIsAHashKeyTwoNULLsMatch(@TempDir final Path spill) throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            rows.add(row("k", i % 7 == 0 ? null : (long) (i % 50)));
        }
        final var table = ok(Table.rows("u", rows));
        // Rows per key: 50 keys and the NULLs, every pair of rows a key joins.
        final var counts = new HashMap<Object, Long>();
        for (final var each : rows) {
            counts.merge(Objects.requireNonNullElse(each.get("k"), "null"), 1L, Long::sum);
        }
        final var expected = counts.values().stream().mapToLong(n -> n * n).sum();
        final var query = "SELECT COUNT(*) AS n FROM u a JOIN u b ON a.k IS NOT DISTINCT FROM b.k";
        for (final var options : List.of(EngineOptions.defaults(),
                EngineOptions.builder().threshold(2048).directory(spill).build())) {
            try (var sql = ok(SQLEngine.open(options))) {
                ok(sql.register("u", table));
                assertEquals(List.of(row("n", expected)), ok(sql.execute(query)).rows());
                final var plan = ok(sql.execute("EXPLAIN " + query)).rows().stream()
                        .map(step -> (String) step.get("step")).toList();
                assertTrue(plan.stream().anyMatch(step -> step.contains("HashJoin inner")));
                assertTrue(plan.stream().anyMatch(step -> step.contains(" on ")));
            }
            assertEquals(0, SortSpillTests.files(spill), "spill dir not clean");
        }
    }

    /**
     * A table of an id, a department NULL on one row, and a name.
     */
    private void departments() {
        final var rows = new ArrayList<Map<String, Object>>();
        rows.add(row("id", 1L, "dept", "Eng", "name", "b"));
        rows.add(row("id", 2L, "dept", "Eng", "name", "a"));
        rows.add(row("id", 3L, "dept", "HR", "name", "c"));
        rows.add(row("id", 4L, "dept", null, "name", "d"));
        rows.add(row("id", 10L, "dept", "HR", "name", "e"));
        ok(engine.register("d", ok(Table.rows("d", rows))));
    }

    private List<List<Object>> table(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(each -> (List<Object>) new ArrayList<>(each.values()))
                .toList();
    }

    @Test
    void testISDISTINCTFROMTestsEachRowAndFilters() {
        departments();
        assertEquals(List.of(List.of(1L, false, false, false), List.of(2L, false, false, false),
                List.of(3L, true, true, false), List.of(4L, true, false, true), List.of(10L, true, true, false)),
                table("SELECT id, dept IS DISTINCT FROM 'Eng', dept IS NOT DISTINCT FROM 'HR', "
                        + "dept IS NOT DISTINCT FROM NULL FROM d ORDER BY id"));
        assertEquals(List.of(List.of(3L), List.of(4L), List.of(10L)),
                table("SELECT id FROM d WHERE dept IS DISTINCT FROM 'Eng' ORDER BY id"));
        assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(10L)),
                table("SELECT id FROM d WHERE NOT (dept IS NOT DISTINCT FROM NULL) ORDER BY id"));
        assertEquals(List.of(List.of(true, false)),
                table("SELECT 1 IS DISTINCT FROM 2 AS x, (1 IS DISTINCT FROM NULL) IS NULL"));
        // Typed as a comparison, but a string literal is not read as a date or boolean.
        fails("DATE '2024-01-01' IS DISTINCT FROM '2024-01-01'",
                "Cannot compare a date with a string; CAST one side to the other's type");
        fails("TRUE IS DISTINCT FROM 'yes'", "Cannot compare a boolean with a string");
        fails("1 IS DISTINCT FROM '1'", "A string literal '1' cannot be compared or combined with a int32 value");
        fails("DATE '2024-01-01' IS DISTINCT FROM 1", "Cannot compare a date with an int32");
    }

    @Test
    void testISNOTDISTINCTFROMKeysEveryJoinType() {
        // A WHERE above a LEFT JOIN that a NULL passes does not make it inner.
        departments();
        assertEquals(List.of(Arrays.asList(1L, 2L), Arrays.asList(2L, null), Arrays.asList(3L, 10L),
                Arrays.asList(4L, null), Arrays.asList(10L, null)),
                table("SELECT a.id, b.id FROM d a LEFT JOIN d b ON a.dept IS NOT DISTINCT FROM b.dept "
                        + "AND a.id < b.id ORDER BY a.id, b.id"));
        assertEquals(List.of(List.of(2L, 3L), List.of(3L, 4L)),
                table("SELECT a.id, b.id FROM d a JOIN d b ON a.dept IS DISTINCT FROM b.dept AND a.id = b.id - 1 "
                        + "ORDER BY a.id"));
        assertEquals(List.of(List.of(1L, 1L), List.of(1L, 2L), List.of(2L, 1L), List.of(2L, 2L), List.of(3L, 3L),
                List.of(3L, 10L), List.of(10L, 3L), List.of(10L, 10L)),
                table("SELECT a.id, b.id FROM d a LEFT JOIN d b ON a.dept IS NOT DISTINCT FROM b.dept "
                        + "WHERE b.id IS DISTINCT FROM 4 ORDER BY a.id, b.id"));
        assertEquals(List.of(List.of(1L, 1L), List.of(2L, 2L), List.of(3L, 3L), List.of(4L, 4L), List.of(10L, 10L)),
                table("SELECT a.id, b.id FROM d a FULL JOIN d b ON a.dept IS NOT DISTINCT FROM b.dept "
                        + "AND a.id = b.id ORDER BY a.id, b.id"));
        assertEquals(List.of(List.of(5L)), table("SELECT COUNT(*) FROM d a JOIN d b ON a.dept IS NOT DISTINCT FROM "
                + "b.dept AND a.name IS NOT DISTINCT FROM b.name"));
        assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(10L)),
                table("SELECT id FROM d WHERE EXISTS (SELECT 1 FROM d b WHERE b.dept IS NOT DISTINCT FROM d.dept "
                        + "AND b.id <> d.id) ORDER BY id"));
    }

    @Test
    void testANullSafeJoinIsHeldToMaxOutputRows(@TempDir final Path spill) {
        // The NULL key joins every NULL row with every other, past the cap, as an equality's does.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 2000; i++) {
            rows.add(row("k", i % 2 == 0 ? null : (long) i));
        }
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(1000L).directory(spill)
                .build()))) {
            ok(capped.register("u", ok(Table.rows("u", rows))));
            failsWith(capped.execute("SELECT a.k FROM u a JOIN u b ON a.k IS NOT DISTINCT FROM b.k"), Kind.LIMIT,
                    "INNER JOIN exceeds maxOutputRows");
            assertEquals(1000, ok(capped.execute("SELECT a.k FROM u a JOIN u b ON a.k = b.k")).size());
        }
    }
}
