package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The LIMIT and FETCH forms, DISTINCT ON and SELECT ALL, sampling and the literal
 * forms, each as DuckDB has them.
 */
class QueryFormsTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static List<Object> longs(final long... values) {
        return Arrays.stream(values).boxed().map(Object.class::cast).toList();
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var values : new Object[][]{{1L, "Eng", "b"}, {2L, "Eng", "a"}, {3L, "HR", "c"},
                {4L, null, "d"}, {10L, "HR", "e"}}) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", values[0]);
            row.put("dept", values[1]);
            row.put("name", values[2]);
            rows.add(row);
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        return JoinTests.values(engine, sql);
    }

    private List<Object> ids(final String sql) {
        return rows(sql).stream().map(List::getFirst).toList();
    }

    @Test
    void testDISTINCTONAndSELECTALL() {
        assertEquals(List.of(List.of("Eng", "a"), List.of("HR", "c"), Arrays.asList(null, "d")),
                rows("SELECT DISTINCT ON (dept) dept, name FROM t ORDER BY dept, name"));
        assertEquals(List.of(List.of("Eng", "b"), List.of("HR", "e"), Arrays.asList(null, "d")),
                rows("SELECT DISTINCT ON (dept) dept, name FROM t ORDER BY dept, name DESC"));
        assertEquals(List.of(List.of(2L, "Eng", "a"), List.of(10L, "HR", "e"), Arrays.asList(4L, null, "d")),
                rows("SELECT DISTINCT ON (dept) * FROM t ORDER BY dept, id DESC"));
        assertEquals(longs(1, 2), ids("SELECT ALL id FROM t ORDER BY id LIMIT 2"));
    }

    @Test
    void testSELECTALLIsTheDefault() {
        assertEquals(longs(1, 2), ids("SELECT ALL id FROM t ORDER BY id LIMIT 2"));
        assertEquals(longs(1, 2, 3, 4, 10), ids("SELECT ALL * FROM t ORDER BY id"));
        assertEquals(longs(1, 2), ids("SELECT ALL 1 AS id UNION ALL SELECT ALL 2 ORDER BY id"));
        failsWith(engine.execute("SELECT ALL DISTINCT dept FROM t"), Kind.INVALID,
                "SQL Parse Error at line 1, column 12: \"(\" expected");
    }

    @Test
    void testLIMITAndOFFSETTakeConstantsNULLALLAndAPercentage() {
        final var ordered = "SELECT id FROM t ORDER BY id";
        assertEquals(longs(1, 2), ids(ordered + " LIMIT 1 + 1"));
        assertEquals(longs(1, 2, 3), ids(ordered + " LIMIT 2.5"));
        assertEquals(longs(3, 4), ids(ordered + " LIMIT 2 OFFSET 1.5"));
        assertEquals(longs(1, 2, 3, 4, 10), ids(ordered + " LIMIT NULL"));
        assertEquals(longs(1, 2, 3, 4, 10), ids(ordered + " LIMIT ALL"));
        assertEquals(longs(1, 2), ids(ordered + " LIMIT (SELECT 2)"));
        assertEquals(longs(1, 2), ids(ordered + " LIMIT 40%"));
        assertEquals(longs(2, 3), ids(ordered + " LIMIT 50% OFFSET 1"));
        assertEquals(longs(1, 2), ids(ordered + " FETCH FIRST 2 ROWS ONLY"));
        assertEquals(longs(4), ids(ordered + " OFFSET 3 ROWS FETCH NEXT 1 ROW ONLY"));
        failsWith(engine.execute(ordered + " LIMIT -1"), Kind.INVALID, "negative");
        failsWith(engine.execute(ordered + " LIMIT id"), Kind.INVALID, "constant");
    }

    @Test
    void testTheLimitFormsAnswer() {
        // A count rounds half up, saturating past int64; a percentage rounds down.
        final var ordered = "SELECT id FROM t ORDER BY id";
        final var all = longs(1, 2, 3, 4, 10);
        assertEquals(all, ids(ordered + " LIMIT 9223372036854775807"));
        assertEquals(all, ids(ordered + " LIMIT 99999999999999999999"));
        assertEquals(all, ids(ordered + " LIMIT 1e300"));
        assertEquals(all, ids(ordered + " LIMIT 1e1"));
        assertEquals(longs(), ids(ordered + " LIMIT -0.0"));
        assertEquals(longs(1), ids(ordered + " LIMIT 0.5"));
        assertEquals(longs(1, 2), ids(ordered + " LIMIT 2.4"));
        assertEquals(longs(1, 2, 3, 4), ids(ordered + " LIMIT 2 + 1 * 2"));
        assertEquals(longs(1), ids(ordered + " LIMIT 7 % 3"));
        assertEquals(longs(1, 2), ids(ordered + " LIMIT (SELECT MAX(id) FROM t) - 8"));
        assertEquals(all, ids(ordered + " LIMIT (SELECT NULL)"));
        assertEquals(all, ids(ordered + " LIMIT (SELECT 1 FROM t WHERE false)"));
        assertEquals(all, ids(ordered + " LIMIT CAST(NULL AS INTEGER) OFFSET NULL"));
        assertEquals(longs(), ids(ordered + " LIMIT 1 OFFSET 10000000000000000000"));
        assertEquals(longs(4, 10), ids(ordered + " LIMIT ALL OFFSET 3"));
        assertEquals(all, ids("(SELECT id FROM t ORDER BY id) LIMIT ALL"));
        // A percentage: 33.4% of 5 rows is 1; `1 + 1%` is 2%, so none; NULL% is all of them.
        assertEquals(longs(1), ids(ordered + " LIMIT 33.4%"));
        assertEquals(longs(), ids(ordered + " LIMIT 1 + 1%"));
        assertEquals(longs(2, 3), ids(ordered + " LIMIT 40% OFFSET 1"));
        assertEquals(longs(2, 3, 4, 10), ids(ordered + " LIMIT NULL% OFFSET 1"));
        // OFFSET first, ROW or ROWS after it, and FETCH with or without a count.
        assertEquals(longs(2, 3, 4, 10), ids(ordered + " OFFSET 1 ROWS"));
        assertEquals(longs(2, 3), ids(ordered + " OFFSET 1 ROW LIMIT 2"));
        assertEquals(longs(2), ids(ordered + " OFFSET 1 FETCH FIRST ROW ONLY"));
        assertEquals(longs(1), ids(ordered + " FETCH NEXT ROWS ONLY"));
        assertEquals(longs(1, 2), ids(ordered + " FETCH FIRST 2 ROW ONLY"));
    }

    @Test
    void testTheLimitFormsFail() {
        final var ordered = "SELECT id FROM t ORDER BY id";
        final var messages = new LinkedHashMap<String, String>();
        messages.put(" LIMIT -1.5", "LIMIT must not be negative, got -1.5");
        messages.put(" LIMIT -2.0", "LIMIT must not be negative, got -2.0");
        messages.put(" LIMIT 1 OFFSET -1", "OFFSET must not be negative, got -1");
        messages.put(" LIMIT CAST('NaN' AS DOUBLE)", "LIMIT must not be negative, got NaN");
        messages.put(" LIMIT 'a'", "LIMIT takes a number, not a");
        messages.put(" LIMIT TRUE", "LIMIT takes a number, not true");
        messages.put(" LIMIT DATE '2020-01-01'", "LIMIT takes a number, not 2020-01-01 00:00:00.000Z");
        messages.put(" LIMIT id", "LIMIT takes a constant number");
        messages.put(" OFFSET name", "OFFSET takes a constant number");
        messages.put(" LIMIT ABS(nosuch(1))", "LIMIT takes a constant number");
        messages.put(" LIMIT 101%", "LIMIT takes a percentage up to 100, not 101");
        messages.put(" LIMIT -1%", "LIMIT % must not be negative, got -1");
        messages.put(" LIMIT id%", "LIMIT % takes a constant number");
        messages.put(" LIMIT 100.5%", "LIMIT takes a percentage up to 100, not 100.5");
        messages.put(" FETCH FIRST 2 ONLY", "SQL Parse Error at line 1, column 30: end of input expected");
        messages.put(" LIMIT 2 FETCH FIRST 1 ROW ONLY", "SQL Parse Error at line 1, column 38: end of input expected");
        for (final var entry : messages.entrySet()) {
            assertEquals(entry.getValue(), failsWith(engine.execute(ordered + entry.getKey()), Kind.INVALID)
                    .message(), entry.getKey());
        }
        for (final var tail : List.of(" LIMIT 1 / 0", " LIMIT (SELECT 2, 3)", " LIMIT (SELECT id FROM t)")) {
            failsWith(engine.execute(ordered + tail), Kind.INVALID);
        }
    }

    @Test
    void testALimitPercentHoldsItsInputUnderTheCaps() {
        // The input is held whole to count it.
        final var sql = "SELECT id FROM t LIMIT 50%";
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxMaterializedRows(3L).build()))) {
            ok(capped.register("t", ok(engine.execute("SELECT * FROM t"))));
            assertEquals("LIMIT percent input exceeds maxRows=3; pass ScanOptions.builder().maxRows(null) to allow "
                    + "it, or read in batches (a reader's batches, SQLEngine.stream) for bounded memory",
                    failsWith(capped.execute(sql), Kind.LIMIT).message());
            assertEquals(1, ok(capped.execute("SELECT id FROM t LIMIT 1")).size());
        }
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxMaterializedBytes(16L).build()))) {
            ok(capped.register("t", ok(engine.execute("SELECT * FROM t"))));
            failsWith(capped.execute(sql), Kind.LIMIT, "LIMIT percent input exceeds maxBytes=16");
        }
        for (final var threshold : List.of(1L << 20, 0L)) {
            try (var budgeted = ok(SQLEngine.open(EngineOptions.builder().memory(16L).strict(true)
                    .threshold(threshold).build()))) {
                ok(budgeted.register("t", ok(engine.execute("SELECT * FROM t"))));
                failsWith(budgeted.execute(sql), Kind.LIMIT, "LIMIT percent input exceeds the memory budget");
            }
        }
    }

    @Test
    @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testALimitPercentStopsAtTheDeadline() {
        // The input read whole to count it stops at the query's deadline.
        final var values = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 1000; i++) {
            values.add(Map.of("v", i));
        }
        try (var unbounded = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).build()))) {
            ok(unbounded.register("a", ok(Table.rows("a", values))));
            failsWith(unbounded.execute("SELECT x.v FROM a x, a y, a z LIMIT 1%", ScanOptions.defaults(),
                    Duration.ofMillis(200)), Kind.TIMEOUT);
        }
    }

    @Test
    void testSamplingSchemaQualifiedNamesAndCOUNTT() {
        for (final var sql : List.of("SELECT COUNT(*) AS n FROM t TABLESAMPLE (100 PERCENT)",
                "SELECT COUNT(*) AS n FROM t TABLESAMPLE 100%", "SELECT COUNT(*) AS n FROM t USING SAMPLE 100%",
                "SELECT COUNT(*) AS n FROM t USING SAMPLE 0%", "SELECT COUNT(*) AS n FROM main.t",
                "SELECT COUNT(*) AS n FROM memory.main.t", "SELECT COUNT(t.*) AS n FROM t",
                "SELECT COUNT(*) AS n FROM (SELECT * FROM t)")) {
            assertEquals(sql.contains(" 0%") ? 0L : 5L, ok(engine.execute(sql)).rows().getFirst().get("n"), sql);
        }
        failsWith(engine.execute("SELECT COUNT(*) FROM other.t"), Kind.INVALID, "Unknown schema");
    }

    @Test
    void testTheSampleFormsAnswer() {
        // A sample keeps round(n * p / 100) rows, half away from zero; a method in
        // parentheses is read and ignored; USING SAMPLE samples the FROM item before WHERE.
        final var counts = new LinkedHashMap<String, Long>();
        counts.put("FROM t TABLESAMPLE 50 PERCENT (bernoulli)", 3L);
        counts.put("FROM t USING SAMPLE 50% (system)", 3L);
        counts.put("FROM t TABLESAMPLE (50%)", 3L);
        counts.put("FROM t TABLESAMPLE 1e1%", 1L);
        counts.put("FROM t TABLESAMPLE 1_0%", 1L);
        counts.put("FROM t TABLESAMPLE 1.5%", 0L);
        counts.put("FROM (SELECT * FROM t) s TABLESAMPLE 100% WHERE s.id > 0", 5L);
        counts.put("FROM t x TABLESAMPLE 0% WHERE x.id > 0", 0L);
        counts.put("FROM t JOIN t u TABLESAMPLE 100% ON t.id = u.id", 5L);
        counts.put("FROM t USING SAMPLE 100% WHERE id > 2", 3L);
        counts.put("FROM t JOIN t u ON t.id = u.id USING SAMPLE 100%", 5L);
        counts.put("FROM t x TABLESAMPLE 100%, t y WHERE x.id = y.id", 5L);
        counts.put("FROM t x WHERE EXISTS (SELECT 1 FROM t z TABLESAMPLE 100% WHERE z.id = x.id)", 5L);
        counts.put("FROM t x WHERE x.id IN (SELECT z.id FROM t z TABLESAMPLE 100% WHERE z.id = x.id)", 5L);
        counts.put("FROM t x TABLESAMPLE 100%, t y WHERE x.id = y.id AND EXISTS (SELECT 1 FROM t z WHERE z.id = x.id)",
                5L);
        for (final var entry : counts.entrySet()) {
            final var sql = "SELECT COUNT(*) AS n " + entry.getKey();
            assertEquals(entry.getValue(), ok(engine.execute(sql)).rows().getFirst().get("n"), sql);
        }
    }

    @Test
    void testTheSampleFormsFail() {
        final var messages = new LinkedHashMap<String, String>();
        messages.put("SELECT COUNT(*) AS n FROM t TABLESAMPLE 101%",
                "SQL Parse Error: A sample percentage is between 0 and 100, not 101.0");
        messages.put("SELECT COUNT(*) AS n FROM t TABLESAMPLE 100.5 PERCENT",
                "SQL Parse Error: A sample percentage is between 0 and 100, not 100.5");
        messages.put("SELECT COUNT(*) AS n FROM t, t u USING SAMPLE 10%",
                "SQL Parse Error: USING SAMPLE takes one FROM item; join the tables first");
        messages.put("SELECT 1 USING SAMPLE 10%",
                "SQL Parse Error: USING SAMPLE takes one FROM item; join the tables first");
        messages.put("SELECT COUNT(*) AS n FROM t TABLESAMPLE 50",
                "SQL Parse Error at line 1, column 29: end of input expected");
        messages.put("SELECT COUNT(*) AS n FROM t TABLESAMPLE -1%",
                "SQL Parse Error at line 1, column 29: end of input expected");
        for (final var entry : messages.entrySet()) {
            assertEquals(entry.getValue(), failsWith(engine.execute(entry.getKey()), Kind.INVALID).message(),
                    entry.getKey());
        }
    }

    @Test
    void testASampledFileIsRead() throws IOException {
        // A path under TABLESAMPLE is read as a FROM path is.
        final var path = Files.writeString(directory.resolve("ids.csv"), "id\n1\n2\n3\n");
        try (var external = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            assertEquals(3L, ok(external.execute("SELECT COUNT(*) AS n FROM '" + path + "' TABLESAMPLE 100%"))
                    .rows().getFirst().get("n"));
        }
    }

    @Test
    void testASampleHoldsItsInputUnderTheCaps() {
        // The sample's input is held whole.
        try (var capped = ok(SQLEngine.open(EngineOptions.builder().maxMaterializedBytes(16L).build()))) {
            ok(capped.register("t", ok(engine.execute("SELECT * FROM t"))));
            failsWith(capped.execute("SELECT COUNT(*) AS n FROM t TABLESAMPLE 50%"), Kind.LIMIT,
                    "sample input exceeds maxBytes=16");
        }
    }

    @Test
    void testLiteralAndListForms() {
        final var rows = rows("SELECT 1_000_000 AS a, 1_0.5 AS b, $$it's$$ AS c, $tag$x$tag$ AS d, 'a'\n'b' AS e, "
                + "1 AS order, 2 AS select, 3,");
        assertEquals(1, rows.size());
        final var row = new ArrayList<>(rows.getFirst());
        row.set(1, "b");
        assertEquals(List.of(1000000L, "b", "it's", "x", "ab", 1L, 2L, 3L), row);
        assertEquals(List.of(List.of(1L)), rows("SELECT s.select FROM (SELECT 1 AS \"select\") s"));
    }

    @Test
    void testFETCHIsAClauseWordAndLATERALReserved() {
        // FETCH is a clause word and LATERAL is reserved.
        failsWith(engine.execute("SELECT lateral FROM t"), Kind.INVALID, "(reserved word LATERAL;");
        failsWith(engine.execute("SELECT id FROM t fetch"), Kind.INVALID, "column 18: end of input expected");
        assertEquals(List.of(List.of(1L)), rows("SELECT fetch FROM (SELECT 1 AS fetch) x"));
        assertEquals(List.of(List.of(1L)), rows("SELECT x.fetch FROM (SELECT 1 AS fetch) x"));
    }
}
