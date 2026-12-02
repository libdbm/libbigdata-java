package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.util.JSON;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * EXPLAIN returns a query's logical and physical plans as rows: each node on its own row, indented under its parent,
 * with estimates, the build side of a join and the filters pushed to a scan; the rows of each node, parameters, a
 * read-only engine and a stream; and a probe set compared with the reference rows.
 */
class ExplainTests {

    /**
     * The reason of a probe whose physical plan holds a folded decimal, which the reference rows hold unscaled.
     */
    private static final String DECIMAL = "A folded decimal is written at its scale (2.0), where the reference rows "
            + "hold it unscaled (20)";
    /**
     * The probes whose rows differ from the reference rows, by reason, each by its line in
     * {@code explain.probes.jsonl}. Those differing by a folded decimal's text agree in their logical plan.
     */
    private static final Map<String, List<Integer>> DIFFERENT = Map.of(
            DECIMAL, List.of(3, 42),
            "IS DISTINCT FROM is written as itself, where the reference rows hold null for it", List.of(47),
            "tree: a recursive CTE is renamed at the Recursive and its step restated when built, where the reference "
                    + "restates each branch by a projection to its column list", List.of(32, 33),
            "tree: the filter rule moves a conjunct pushed to a scan under a semi join into a Filter there; the "
                    + "reference keeps the Filter above the semi join, which both place over the scan", List.of(45));
    private SQLEngine engine;

    /**
     * The tables t of ids 0 to 99, each in group {@code id % 3}, and u of ten ids each with a word.
     */
    private static void register(final SQLEngine engine) {
        final var t = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 100; i++) {
            t.add(row("id", i, "g", i % 3));
        }
        final var u = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 10; i++) {
            u.add(row("tid", i, "w", "x" + i));
        }
        ok(engine.register("t", ok(Table.rows("t", t))));
        ok(engine.register("u", ok(Table.rows("u", u))));
    }

    /**
     * The USING tables: o of keys 0 to 39, each in class {@code k % 7}, and s of the keys 1, 3 and 5.
     */
    private static void using(final SQLEngine engine) {
        final var o = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 40; i++) {
            o.add(row("k", i, "c", i % 7));
        }
        ok(engine.register("o", ok(Table.rows("o", o))));
        ok(engine.register("s", ok(Table.rows("s", List.of(row("k", 1L), row("k", 3L), row("k", 5L))))));
    }

    /**
     * A row of {@code names} and {@code values} alternating, its columns in that order.
     */
    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    /**
     * The rows of {@code EXPLAIN sql}, each {@code plan<TAB>step}.
     */
    private static List<String> explain(final SQLEngine engine, final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().map(row -> row.get("plan") + "\t"
                + row.get("step")).toList();
    }

    /**
     * The steps of {@code rows} of one plan, {@code logical} or {@code physical}.
     */
    private static List<String> steps(final List<String> rows, final String plan) {
        return rows.stream().filter(row -> row.startsWith(plan + "\t")).map(row -> row.substring(plan.length() + 1))
                .toList();
    }

    /**
     * {@code row} without its {@code (estimated N rows)}.
     */
    private static String unestimated(final String row) {
        return row.replaceAll(" \\(estimated \\d+ rows\\)", "");
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        register(engine);
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testListsTheLogicalThenThePhysicalPlan() {
        final var table = ok(engine.execute("EXPLAIN SELECT id FROM t WHERE id > 5"));
        assertEquals(List.of("plan", "step"), table.schema().names());
        assertEquals(List.of(DataType.STRING, DataType.STRING), table.schema().fields().stream().map(Field::type)
                .toList());
        final var plans = table.rows().stream().map(row -> row.get("plan")).toList();
        assertEquals(new HashSet<>(List.of("logical", "physical")), new HashSet<>(plans));
        assertTrue(plans.indexOf("physical") > plans.lastIndexOf("logical"));
        final var physical = steps(explain(engine, "SELECT id FROM t WHERE id > 5"), "physical");
        assertTrue(physical.getFirst().startsWith("Projection"));
        assertTrue(physical.stream().anyMatch(step -> step.contains("Filter (t.id > 5)")));
        assertTrue(physical.stream().anyMatch(step -> step.stripLeading().startsWith("TableScan t")));
        // A child is indented under its parent.
        assertTrue(physical.getLast().startsWith("  "));
    }

    @Test
    void testAJoinShowsItsBuildSideAndEstimates() {
        final var join = explain(engine, "SELECT t.id, u.w FROM t JOIN u ON t.id = u.tid").stream()
                .map(row -> row.substring(row.indexOf('\t') + 1))
                .filter(step -> step.stripLeading().startsWith("HashJoin")).findFirst().orElseThrow();
        assertTrue(join.contains("inner"));
        assertTrue(join.contains("build right"));
        assertTrue(join.contains("t.id = u.tid"));
        assertTrue(join.contains("estimated"));
    }

    @Test
    void testExplainOfAWriteIsInvalid() {
        failsWith(engine.execute("EXPLAIN DELETE FROM 'x' WHERE id = 1"), Kind.INVALID);
    }

    @Test
    void testAFileScanShowsItsPushedFilter(@TempDir final Path directory) {
        final var path = directory.resolve("t.parquet").toString();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(new LocalStorage(), Location.file(path),
                ok(Table.rows("t", ok(engine.execute("SELECT id, g FROM t")).rows()))));
        try (var files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var rows = ok(files.execute("EXPLAIN SELECT COUNT(*) AS n FROM '" + path + "' WHERE g = 1")).rows();
            final var scan = rows.stream().map(row -> (String) row.get("step"))
                    .filter(step -> step.stripLeading().startsWith("FileScan")).findFirst().orElseThrow();
            assertTrue(scan.contains("filter g = 1"));
            assertTrue(rows.stream().filter(row -> row.get("plan").equals("logical"))
                    .anyMatch(row -> ((String) row.get("step")).contains("Aggregate")));
        }
    }

    /**
     * The rows of each kind of node.
     */
    @Test
    void testEachNodeHasItsRow() {
        assertEquals(List.of(
                        "logical\tProjection [id]",
                        "logical\t  Filter [id]",
                        "logical\t    TableScan t filter id > 5 [id]",
                        // Ids 0 to 99: 95 of them above 5, from the column's profile.
                        "physical\tProjection t.id AS id (estimated 95 rows)",
                        "physical\t  Filter (t.id > 5) (estimated 95 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT id FROM t WHERE id > 5"));
        assertEquals(List.of(
                        "logical\tProjection [id, w]",
                        "logical\t  Join inner [id, tid, w]",
                        "logical\t    TableScan t [id]",
                        "logical\t    TableScan u [tid, w]",
                        "physical\tProjection t.id AS id, u.w AS w (estimated 100 rows)",
                        "physical\t  HashJoin inner build right on t.id = u.tid (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)",
                        "physical\t    TableScan u [tid, w] (estimated 10 rows)"),
                explain(engine, "SELECT t.id, u.w FROM t JOIN u ON t.id = u.tid"));
        assertEquals(List.of(
                        "logical\tProjection [w, id]",
                        "logical\t  Join inner [tid, w, id]",
                        "logical\t    TableScan u [tid, w]",
                        "logical\t    TableScan t [id]",
                        "physical\tProjection u.w AS w, t.id AS id (estimated 100 rows)",
                        "physical\t  HashJoin inner build left on u.tid = t.id (estimated 100 rows)",
                        "physical\t    TableScan u [tid, w] (estimated 10 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT u.w, t.id FROM u JOIN t ON u.tid = t.id"));
        assertEquals(List.of(
                        "logical\tProjection [id, w]",
                        "logical\t  Join left [id, tid, w]",
                        "logical\t    TableScan t [id]",
                        "logical\t    TableScan u [tid, w]",
                        "physical\tProjection t.id AS id, u.w AS w (estimated 100 rows)",
                        "physical\t  HashJoin left build right on t.id = u.tid residual (u.w <> 'x1') (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)",
                        "physical\t    TableScan u [tid, w] (estimated 10 rows)"),
                explain(engine, "SELECT t.id, u.w FROM t LEFT JOIN u ON t.id = u.tid AND u.w <> 'x1'"));
        assertEquals(List.of(
                        "logical\tLimit 5 offset 2 [id]",
                        "logical\t  Projection [id]",
                        "logical\t    TableScan t [id]",
                        "physical\tLimit 5 offset 2 (estimated 5 rows)",
                        "physical\t  Projection t.id AS id (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT id FROM t LIMIT 5 OFFSET 2"));
        assertEquals(List.of(
                        "logical\tSort [id]",
                        "logical\t  Projection [id]",
                        "logical\t    TableScan t [id]",
                        "physical\tSort id DESC NULLS LAST (estimated 100 rows)",
                        "physical\t  Projection t.id AS id (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT id FROM t ORDER BY id DESC"));
        assertEquals(List.of(
                        "logical\tProjection [n, SUM]",
                        "logical\t  Aggregate 0 keys [__agg$0, __agg$1]",
                        "logical\t    Filter [id, g]",
                        "logical\t      TableScan t filter g = 1 [id, g]",
                        "physical\tProjection __agg$0 AS n, __agg$1 AS SUM (estimated 1 rows)",
                        "physical\t  Aggregate by [] COUNT(*) AS __agg$0, SUM(t.id) AS __agg$1 (estimated 1 rows)",
                        "physical\t    Filter (t.g = 1) (estimated 33 rows)",
                        "physical\t      TableScan t [id, g] (estimated 100 rows)"),
                explain(engine, "SELECT COUNT(*) AS n, SUM(id) FROM t WHERE g = 1"));
        assertEquals(List.of(
                        "logical\tProjection [x]",
                        "logical\t  Alias a [x]",
                        "logical\t    Projection [x]",
                        "logical\t      TableScan t [id]",
                        "physical\tProjection a.x AS x (estimated 100 rows)",
                        "physical\t  Alias a (estimated 100 rows)",
                        "physical\t    Projection t.id AS x (estimated 100 rows)",
                        "physical\t      TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT a.x FROM (SELECT id AS x FROM t) a"));
    }

    /**
     * An inner join with keys is estimated at its larger input, one without keys at every pair.
     */
    @Test
    void testAnInnerJoinIsEstimated() {
        assertEquals(List.of(
                        "logical\tProjection [id]",
                        "logical\t  Join inner [id, id]",
                        "logical\t    TableScan t [id]",
                        "logical\t    TableScan t [id]",
                        "physical\tProjection a.id AS id (estimated 100 rows)",
                        "physical\t  HashJoin inner build right on a.id = b.id (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)"),
                explain(engine, "SELECT a.id FROM t a JOIN t b ON a.id = b.id"));
        assertEquals(List.of(
                        "logical\tProjection [id]",
                        "logical\t  Join inner [id, tid]",
                        "logical\t    TableScan t [id]",
                        "logical\t    TableScan u [tid]",
                        "physical\tProjection a.id AS id (estimated 1000 rows)",
                        "physical\t  HashJoin inner build right residual (a.id > b.tid) (estimated 1000 rows)",
                        "physical\t    TableScan t [id] (estimated 100 rows)",
                        "physical\t    TableScan u [tid] (estimated 10 rows)"),
                explain(engine, "SELECT a.id FROM t a JOIN u b ON a.id > b.tid"));
    }

    /**
     * A parameter binds before planning, so the plan shows its value as a literal.
     */
    @Test
    void testExplainShowsABoundParameterAsItsLiteral() {
        final var table = ok(engine.execute("EXPLAIN SELECT $1", List.of(7), ScanOptions.defaults(), null));
        assertEquals(List.of(
                        "logical\tProjection [expr]",
                        "logical\t  Values 1 rows [column1]",
                        "physical\tProjection 7 AS expr (estimated 1 rows)",
                        "physical\t  Values 1 rows (estimated 1 rows)"),
                table.rows().stream().map(row -> row.get("plan") + "\t" + row.get("step")).toList());
        failsWith(engine.execute("EXPLAIN SELECT $1", List.of(), ScanOptions.defaults(), null), Kind.INVALID,
                "The statement takes 1 parameter, not 0");
    }

    /**
     * An explained query past the depth limit is refused as the query is.
     */
    @Test
    void testAnExplainedQueryPastTheDepthLimitIsRefusedAsTheQueryIs() {
        final var deep = "SELECT " + String.join(" + ", Collections.nCopies(5000, "1"));
        failsWith(engine.execute(deep), Kind.INVALID, "SQL expression nests deeper than 4096 levels");
        failsWith(engine.execute("EXPLAIN " + deep), Kind.INVALID, "SQL expression nests deeper than 4096 levels");
    }

    /**
     * A bound value is written as its text, a string quoted.
     */
    @Test
    void testABoundValueIsWritten() {
        final var values = List.of(Instant.parse("2024-01-02T03:04:05.006Z"), true, 2.5, "it's", new byte[]{1, 2},
                1.0);
        final var texts = List.of("2024-01-02 03:04:05.006Z", "true", "2.5", "'it''s'", "[1, 2]", "1.0");
        for (var i = 0; i < values.size(); i++) {
            final var rows = ok(engine.execute("EXPLAIN SELECT $1 AS v", List.of(values.get(i)),
                    ScanOptions.defaults(), null)).rows();
            assertEquals("Projection " + texts.get(i) + " AS v (estimated 1 rows)", rows.get(2).get("step"));
        }
    }

    /**
     * EXPLAIN writes nothing, so a read-only engine answers it.
     */
    @Test
    void testExplainAnswersOnAReadOnlyEngine() {
        try (var reader = ok(SQLEngine.open(EngineOptions.builder().readOnly(true).build()))) {
            register(reader);
            assertEquals(explain(engine, "SELECT id FROM t WHERE id > 5"), explain(reader,
                    "SELECT id FROM t WHERE id > 5"));
        }
    }

    /**
     * A stream answers EXPLAIN as {@code execute} does, its rows in one batch.
     */
    @Test
    @Timeout(30)
    void testAStreamAnswersExplainInOneBatch() {
        try (var stream = engine.stream("EXPLAIN SELECT id FROM t WHERE id > 5")) {
            final var batches = stream.map(Results::ok).toList();
            assertEquals(1, batches.size());
            assertEquals(explain(engine, "SELECT id FROM t WHERE id > 5"), batches.getFirst().rows().stream()
                    .map(row -> row.get("plan") + "\t" + row.get("step")).toList());
        }
        try (var stream = engine.stream("EXPLAIN SELECT $1", List.of(), null)) {
            final var batches = stream.toList();
            assertEquals(1, batches.size());
            failsWith(batches.getFirst(), Kind.INVALID, "The statement takes 1 parameter, not 0");
        }
    }

    /**
     * Each probe of the set gives the reference rows in {@code explain.probes.jsonl} but for their
     * estimates, or differs for the reason {@link #DIFFERENT} gives.
     */
    @Test
    void testTheProbeSetGivesItsRows(@TempDir final Path directory) throws IOException {
        final var reasons = new HashMap<Integer, String>();
        DIFFERENT.forEach((reason, lines) -> lines.forEach(line -> reasons.put(line, reason)));
        final var path = directory.resolve("t.parquet").toString();
        try (var probes = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
             var stream = ExplainTests.class.getResourceAsStream("explain.probes.jsonl");
             var reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
            register(probes);
            final var d = new ArrayList<Map<String, Object>>();
            for (var i = 1L; i <= 6; i++) {
                d.add(row("k", i, "x", i * 1.5, "s", i == 3 ? null : "s" + i, "n", i % 2 == 0 ? i : null));
            }
            ok(probes.register("d", ok(Table.rows("d", d))));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(new LocalStorage(), Location.file(path),
                    ok(Table.rows("t", ok(probes.execute("SELECT id, g FROM t")).rows()))));
            final var lines = reader.lines().toList();
            assertTrue(lines.size() >= 20);
            for (var line = 1; line <= lines.size(); line++) {
                @SuppressWarnings("unchecked") final var probe = (Map<String, Object>) ok(JSON.parse(lines.get(line - 1)));
                @SuppressWarnings("unchecked")
                // Rows compared without their estimates, which this engine takes from column profiles.
                final var reference = ((List<List<String>>) probe.get("rows")).stream()
                        .map(row -> unestimated(row.getFirst() + "\t" + row.get(1))).toList();
                final var sql = ((String) probe.get("sql")).replace("$DIR", directory.toString());
                final var java = explain(probes, sql).stream().map(row -> unestimated(row.replace(
                        directory.toString(), "$DIR"))).toList();
                final var reason = reasons.get(line);
                if (reason == null) {
                    assertEquals(reference, java, sql);
                } else {
                    assertNotEquals(reference, java, line + " now agrees; remove it from " + reason);
                    if (reason.equals(DECIMAL)) {
                        assertEquals(steps(reference, "logical"), steps(java, "logical"), sql);
                    }
                }
            }
        }
    }

    /**
     * A recursive CTE shows its labels: {@code Recursive union all} or {@code Recursive union} over the anchor and the
     * step, the step reading the
     * {@code WorkingTable}.
     */
    @Test
    void testARecursiveCTEShowsLabels() {
        final var all = steps(explain(engine, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r "
                + "WHERE n < 5) SELECT n FROM r"), "physical");
        assertEquals(List.of("Projection r.n AS n", "  Alias r", "    Recursive union all"), all.subList(0, 3));
        assertEquals("              WorkingTable", all.getLast());
        final var distinct = steps(explain(engine, "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r "
                + "WHERE n < 5) SELECT n FROM r"), "physical");
        assertEquals("    Recursive union", distinct.get(2));
        assertTrue(steps(explain(engine, "WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 5) "
                + "SELECT n FROM r"), "logical").contains("            WorkingTable [n]"));
    }

    /**
     * A USING key is written as the merged key as the left key, the right key under a RIGHT join and {@code COALESCE}
     * of both under a FULL join, a side's own key as that side's column, and a join listing both sides' columns. The
     * join keeps the merged key as a column of its own under an internal qualifier, which no step shows.
     */
    @Test
    void testAUSINGKeyIsWritten() {
        using(engine);
        assertEquals(List.of("logical\tProjection [k]", "logical\t  Join full [k, k]",
                        "logical\t    TableScan o [k]", "logical\t    TableScan s [k]",
                        "physical\tProjection COALESCE(o.k, s.k) AS k (estimated 43 rows)",
                        "physical\t  HashJoin full build right on o.k = s.k (estimated 43 rows)",
                        "physical\t    TableScan o [k] (estimated 40 rows)",
                        "physical\t    TableScan s [k] (estimated 3 rows)"),
                explain(engine, "SELECT k FROM o FULL JOIN s USING (k)"));
        assertEquals("Projection COALESCE(o.k, s.k) AS k, o.k AS k_1, s.k AS k_2 (estimated 43 rows)",
                steps(explain(engine, "SELECT k, o.k, s.k FROM o FULL JOIN s USING (k)"), "physical").getFirst());
        assertEquals("Projection s.k AS k (estimated 3 rows)",
                steps(explain(engine, "SELECT k FROM o RIGHT JOIN s USING (k)"), "physical").getFirst());
        assertEquals("Projection o.k AS k, o.c AS c (estimated 40 rows)",
                steps(explain(engine, "SELECT * FROM o NATURAL JOIN s"), "physical").getFirst());
        assertEquals(List.of("Projection [k]", "  Join inner [k, k, k]", "    Join inner [k, k]",
                        "      TableScan o [k]", "      TableScan s [k]", "    TableScan s [k]"),
                steps(explain(engine, "SELECT k FROM o JOIN s USING (k) JOIN s y USING (k)"), "logical"));
        for (final var sql : List.of("SELECT o.k FROM o JOIN s x USING (k)",
                "SELECT k, o.c FROM o LEFT JOIN s USING (k)",
                "SELECT k FROM o FULL JOIN s USING (k) FULL JOIN s y USING (k)",
                "SELECT COUNT(*) FROM o JOIN s USING (k) WHERE k > 1",
                "SELECT o.k FROM o JOIN s x USING (k) WHERE k IN (SELECT k FROM s)")) {
            assertTrue(explain(engine, sql).stream().noneMatch(step -> step.indexOf('\u0000') >= 0), sql);
        }
    }

    /**
     * A filter on a bare USING key runs below the join on the side the key is read from: the left side under an
     * inner, left or NATURAL join, the right side under a RIGHT join, and above a FULL join, where the key is
     * {@code COALESCE} of both sides.
     */
    @Test
    void testAFilterOnAUSINGKeyRunsBelowTheJoin() {
        using(engine);
        final var plans = List.of(
                Map.entry("SELECT COUNT(*) FROM o JOIN s USING (k) WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin inner build right on o.k = s.k (estimated 12 rows)",
                        "      Filter (o.k > 1) (estimated 12 rows)",
                        "        TableScan o [k] (estimated 40 rows)",
                        "      TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o LEFT JOIN s USING (k) WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin left build right on o.k = s.k (estimated 12 rows)",
                        "      Filter (o.k > 1) (estimated 12 rows)",
                        "        TableScan o [k] (estimated 40 rows)",
                        "      TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o RIGHT JOIN s USING (k) WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin right build right on o.k = s.k (estimated 1 rows)",
                        "      TableScan o [k] (estimated 40 rows)",
                        "      Filter (s.k > 1) (estimated 1 rows)",
                        "        TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o FULL JOIN s USING (k) WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    Filter (COALESCE(o.k, s.k) > 1) (estimated 13 rows)",
                        "      HashJoin full build right on o.k = s.k (estimated 43 rows)",
                        "        TableScan o [k] (estimated 40 rows)",
                        "        TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o NATURAL JOIN s WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin inner build right on o.k = s.k (estimated 12 rows)",
                        "      Filter (o.k > 1) (estimated 12 rows)",
                        "        TableScan o [k] (estimated 40 rows)",
                        "      TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o JOIN s USING (k) JOIN s y USING (k) WHERE k > 1", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin inner build right on o.k = y.k (estimated 12 rows)",
                        "      HashJoin inner build right on o.k = s.k (estimated 12 rows)",
                        "        Filter (o.k > 1) (estimated 12 rows)",
                        "          TableScan o [k] (estimated 40 rows)",
                        "        TableScan s [k] (estimated 3 rows)",
                        "      TableScan s [k] (estimated 3 rows)")),
                Map.entry("SELECT COUNT(*) FROM o JOIN s USING (k) WHERE k > 1 AND c = 2", List.of(
                        "Projection __agg$0 AS COUNT (estimated 1 rows)",
                        "  Aggregate by [] COUNT(*) AS __agg$0 (estimated 1 rows)",
                        "    HashJoin inner build right on o.k = s.k (estimated 12 rows)",
                        "      Filter ((o.k > 1) AND (o.c = 2)) (estimated 12 rows)",
                        "        TableScan o [k, c] (estimated 40 rows)",
                        "      TableScan s [k] (estimated 3 rows)")));
        final var counts = List.of(2L, 38L, 2L, 38L, 2L, 2L, 0L);
        for (var i = 0; i < plans.size(); i++) {
            final var sql = plans.get(i).getKey();
            // The shape, without estimates, which the profiles give.
            assertEquals(plans.get(i).getValue().stream().map(ExplainTests::unestimated).toList(),
                    steps(explain(engine, sql), "physical").stream().map(ExplainTests::unestimated).toList(), sql);
            assertEquals(counts.get(i), ok(engine.execute(sql)).rows().getFirst().values().iterator().next(), sql);
        }
    }
}
