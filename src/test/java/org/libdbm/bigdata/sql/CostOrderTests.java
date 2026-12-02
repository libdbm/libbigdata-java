package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.sql.internal.physical.Choice;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A run of inner joins is joined in the order of least estimated intermediate rows. A query written badly runs in the
 * order a good one would, and answers as written: the reference
 * keeps the written order by holding its first join in a derived table, which ends the run. {@code SELECT *} keeps its
 * columns in the written order.
 */
class CostOrderTests {

    private static final ScanOptions CAPS = ScanOptions.builder().maxRows(null).build();
    /**
     * Each query written badly, and the same in its written order.
     */
    private static final List<Map.Entry<String, String>> QUERIES = List.of(
            Map.entry("SELECT COUNT(*) AS c, SUM(b.id) AS s FROM big b JOIN mid m ON b.r = m.id JOIN tiny t "
                            + "ON m.r = t.id WHERE t.f = 1",
                    "SELECT COUNT(*) AS c, SUM(x.id) AS s FROM (SELECT b.id, m.r FROM big b JOIN mid m ON b.r = m.id) "
                            + "x JOIN tiny t ON x.r = t.id WHERE t.f = 1"),
            Map.entry("SELECT COUNT(*) AS c, SUM(b.id) AS s FROM big b, mid m, tiny t WHERE b.r = m.id "
                            + "AND m.r = t.id AND t.f = 1 AND b.id > m.id",
                    "SELECT COUNT(*) AS c, SUM(x.id) AS s FROM (SELECT b.id, m.r, m.id AS mid FROM big b JOIN mid m "
                            + "ON b.r = m.id) x JOIN tiny t ON x.r = t.id WHERE t.f = 1 AND x.id > x.mid"),
            Map.entry("SELECT b.id, m.id AS mid, t.id AS tid FROM big b JOIN mid m ON b.r = m.id JOIN tiny t "
                            + "ON m.r = t.id AND t.f = 1 ORDER BY b.id, m.id",
                    "SELECT x.id, x.mid, t.id AS tid FROM (SELECT b.id, m.id AS mid, m.r FROM big b JOIN mid m "
                            + "ON b.r = m.id) x JOIN tiny t ON x.r = t.id AND t.f = 1 ORDER BY x.id, x.mid"));
    /**
     * Each join whose right side is the larger, and the same written the other way round, its right the smaller.
     */
    private static final List<Map.Entry<String, String>> FLIPS = List.of(
            Map.entry("SELECT t.id, t.f, b.id AS bid FROM tiny t LEFT JOIN big b ON t.id = b.r ORDER BY t.id, bid",
                    "SELECT t.id, t.f, b.id AS bid FROM big b RIGHT JOIN tiny t ON t.id = b.r ORDER BY t.id, bid"),
            Map.entry("SELECT t.id, m.id AS mid FROM tiny t FULL JOIN mid m ON t.id = m.r AND m.f = 1 "
                            + "ORDER BY t.id, mid",
                    "SELECT t.id, m.id AS mid FROM mid m FULL JOIN tiny t ON t.id = m.r AND m.f = 1 "
                            + "ORDER BY t.id, mid"),
            Map.entry("SELECT t.id, b.id AS bid FROM big b RIGHT JOIN tiny t ON t.id = b.r AND b.id < 1000 "
                            + "ORDER BY t.id, bid",
                    "SELECT t.id, b.id AS bid FROM tiny t LEFT JOIN big b ON t.id = b.r AND b.id < 1000 "
                            + "ORDER BY t.id, bid"),
            Map.entry("SELECT COUNT(*) AS c, SUM(b.id - t.id) AS s FROM tiny t JOIN big b ON t.id = b.r "
                            + "AND b.id > t.id * 100",
                    "SELECT COUNT(*) AS c, SUM(b.id - t.id) AS s FROM big b JOIN tiny t ON t.id = b.r "
                            + "AND b.id > t.id * 100"));
    private SQLEngine engine;

    /**
     * {@code rows} rows of id, a key into a table of {@code span} rows, and a flag set on one row in 100.
     */
    private static Table table(final String name, final int rows, final int span) {
        final var out = new ArrayList<Map<String, Object>>(rows);
        for (var i = 0; i < rows; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("r", (long) (i * 7L % span));
            row.put("f", i % 100 == 0 ? 1L : 0L);
            out.add(row);
        }
        return ok(Table.rows(name, out, new Schema(List.of(Field.of("id", DataType.INT64), Field.of("r",
                DataType.INT64), Field.of("f", DataType.INT64)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.unbounded()));
        ok(engine.register("big", table("big", 200_000, 20_000)));
        ok(engine.register("mid", table("mid", 20_000, 300)));
        ok(engine.register("tiny", table("tiny", 300, 300)));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<String> explain(final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream().filter(row -> "physical".equals(row.get("plan")))
                .map(row -> (String) row.get("step")).toList();
    }

    @Test
    void testAJoinWrittenBadlyAnswersAsWritten() {
        for (final var entry : QUERIES) {
            final var seen = Choice.watch(() -> ok(engine.execute(entry.getKey(), CAPS))).stream()
                    .filter(choice -> choice.operator().equals("order")).toList();
            assertEquals(1, seen.size(), entry.getKey());
            assertEquals(ok(engine.execute(entry.getValue(), CAPS)).rows(), ok(engine.execute(entry.getKey(), CAPS))
                    .rows(), entry.getKey());
        }
    }

    @Test
    void testTheSmallerJoinRunsFirst() {
        // The tiny table's flagged rows meet mid first; big, the largest, joins their result last.
        final var steps = explain(QUERIES.getFirst().getKey());
        final var joins = steps.stream().filter(step -> step.strip().startsWith("HashJoin")).toList();
        assertEquals(2, joins.size(), String.join("\n", steps));
        assertTrue(joins.get(0).contains("b.r = m.id"), String.join("\n", steps));
        assertTrue(joins.get(1).contains("m.r = t.id"), String.join("\n", steps));
        assertTrue(steps.stream().anyMatch(step -> step.strip().startsWith("Arrange")), String.join("\n", steps));
    }

    @Test
    void testAStarKeepsTheWrittenColumnOrder() {
        final var sql = "SELECT * FROM big b JOIN mid m ON b.r = m.id JOIN tiny t ON m.r = t.id WHERE t.f = 1 "
                + "ORDER BY b.id, m.id";
        final var table = ok(engine.execute(sql, CAPS));
        assertEquals(List.of("id", "r", "f", "id_1", "r_1", "f_1", "id_2", "r_2", "f_2"), table.schema().fields()
                .stream().map(Field::name).toList());
        // Each column where it was written: b.r is m.id, and m.r is t.id, in every row.
        final var columns = table.columns();
        assertTrue(table.size() > 0);
        assertEquals(columns.get(1).values(), columns.get(3).values());
        assertEquals(columns.get(4).values(), columns.get(6).values());
    }

    @Test
    void testAJoinWrittenWellIsLeftAsWritten() {
        final var sql = "SELECT COUNT(*) AS c FROM tiny t JOIN mid m ON m.r = t.id JOIN big b ON b.r = m.id "
                + "WHERE t.f = 1";
        final var seen = Choice.watch(() -> ok(engine.execute(sql, CAPS))).stream()
                .filter(choice -> choice.operator().equals("order")).toList();
        assertTrue(seen.isEmpty(), seen.toString());
    }

    /**
     * A join whose larger side would build near the spill threshold builds on its smaller side, whatever its type;
     * far under it, or with spilling off, it builds as written.
     */
    @Test
    void testTheSmallerSideBuildsWhateverTheJoinTypeNearTheSpillThreshold(@TempDir final Path directory) {
        for (final var entry : FLIPS) {
            final var seen = Choice.watch(() -> ok(engine.execute(entry.getKey(), CAPS))).stream()
                    .filter(choice -> choice.operator().equals("build")).toList();
            assertTrue(seen.isEmpty(), "unbounded: " + entry.getKey());
        }
        engine.close();
        // A 512 KiB threshold: mid's 20,000 rows and big's 200,000 are each estimated past half of it.
        engine = ok(SQLEngine.open(EngineOptions.builder().threshold(512 << 10).directory(directory).build()));
        ok(engine.register("big", table("big", 200_000, 20_000)));
        ok(engine.register("mid", table("mid", 20_000, 300)));
        ok(engine.register("tiny", table("tiny", 300, 300)));
        for (final var entry : FLIPS) {
            final var seen = Choice.watch(() -> ok(engine.execute(entry.getKey(), CAPS))).stream()
                    .filter(choice -> choice.operator().equals("build")).toList();
            // The RIGHT join of big and tiny already builds on tiny; the others swap their sides.
            final var flips = !entry.getKey().contains("RIGHT JOIN");
            assertEquals(flips, !seen.isEmpty(), entry.getKey());
            final var written = Choice.watch(() -> ok(engine.execute(entry.getValue(), CAPS))).stream()
                    .filter(choice -> choice.operator().equals("build")).toList();
            assertEquals(!flips, !written.isEmpty(), entry.getValue());
            assertEquals(ok(engine.execute(entry.getValue(), CAPS)).rows(), ok(engine.execute(entry.getKey(), CAPS))
                    .rows(), entry.getKey());
        }
        // A LEFT join of tiny and big runs as a RIGHT join building on tiny, its columns as written.
        final var steps = explain(FLIPS.getFirst().getKey());
        assertTrue(steps.stream().anyMatch(step -> step.contains("HashJoin right build right")), String.join("\n",
                steps));
        assertTrue(steps.stream().anyMatch(step -> step.strip().startsWith("Arrange")), String.join("\n", steps));
    }
}
