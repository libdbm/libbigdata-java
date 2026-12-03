package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DISTINCT ON runs after WHERE, window functions and QUALIFY, and may sort by an expression it does not select, on
 * the correctness tables; then the keys and ORDER BY matched to the items, the refusals, and the row kept spilling as
 * a grouping does.
 */
@Timeout(120)
class DistinctOnTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static List<Object> row(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        return JoinTests.values(engine, sql);
    }

    @Test
    void testQUALIFYRunsBeforeDISTINCTON() {
        assertEquals(List.of(row("Eng", 2L), row("HR", 10L), row("Sales", 3L), row(null, 4L)), rows("SELECT DISTINCT "
                + "ON (dept) dept, id FROM t QUALIFY row_number() OVER (ORDER BY id) > 1 ORDER BY dept, id"));
    }

    @Test
    void testAWindowFunctionInTheSelectList() {
        assertEquals(List.of(row("Eng", 1L, 1L), row("HR", 10L, 5L), row("Sales", 3L, 3L), row(null, 4L, 4L)),
                rows("SELECT DISTINCT ON (dept) dept, id, row_number() OVER (ORDER BY id) r FROM t ORDER BY dept, id"));
    }

    @Test
    void testORDERBYAnExpressionThatIsNotSelected() {
        assertEquals(List.of(row("Eng", 2L), row("HR", 10L), row("Sales", 3L), row(null, 4L)), rows("SELECT DISTINCT "
                + "ON (dept) dept, id FROM t WHERE id > 1 ORDER BY dept, age DESC"));
        assertEquals(List.of(row("Eng", "Alice!"), row("HR", "Eve!"), row("Sales", "Carol!"), row(null, null)),
                rows("SELECT DISTINCT ON (dept) dept, name || '!' n FROM t ORDER BY dept, id"));
    }

    // Keys, ORDER BY, refusals and spilling

    /**
     * ORDER BY matched to an item by its alias or regardless of its qualifier; a key not selected; the paging.
     */
    @Test
    void testTheKeysAndORDERBYReadTheItems() {
        assertEquals(List.of(row("Eng", 2L), row("HR", 10L), row("Sales", 3L), row(null, 4L)), rows("SELECT DISTINCT "
                + "ON (dept) dept AS d, id FROM t ORDER BY d, id DESC"));
        assertEquals(List.of(row("Eng", 1L), row("HR", 10L), row("Sales", 3L), row(null, 4L)), rows("SELECT DISTINCT "
                + "ON (t.dept) dept, id FROM t ORDER BY t.dept, t.id"));
        assertEquals(List.of(row(1L), row(3L), row(4L), row(10L)), rows("SELECT DISTINCT ON (dept) id FROM t "
                + "ORDER BY id"));
        assertEquals(List.of(row("Sales", 3L)), rows("SELECT DISTINCT ON (dept) dept, id FROM t ORDER BY dept, id "
                + "DESC LIMIT 1 OFFSET 2"));
        // Each item named as written, a repeat numbered, as the projection names them.
        assertEquals(List.of("id", "dept", "id_1"), ok(engine.execute("SELECT DISTINCT ON (dept) id, dept, id FROM t "
                + "ORDER BY dept")).schema().names());
        assertEquals(List.of(row(1L, 101L), row(10L, null), row(3L, 102L), row(4L, null)), rows("SELECT DISTINCT ON "
                + "(t.dept) t.id, u.id FROM t LEFT JOIN u ON t.id = u.tid ORDER BY t.dept, u.id DESC NULLS LAST"));
    }

    /**
     * The refusals: with GROUP BY or a set operation, an ungrouped item, ALL beside it, and the parse errors.
     */
    @Test
    void testTheRefusals() {
        final var message = "DISTINCT ON with GROUP BY or a set operation is not supported";
        failsWith(engine.execute("SELECT DISTINCT ON (dept) dept, count(*) FROM t GROUP BY dept"), Kind.UNSUPPORTED,
                message);
        failsWith(engine.execute("SELECT DISTINCT ON (dept) dept FROM t GROUP BY ROLLUP (dept)"), Kind.UNSUPPORTED,
                message);
        failsWith(engine.execute("SELECT DISTINCT ON (dept) dept FROM t UNION SELECT 'x'"), Kind.UNSUPPORTED,
                message);
        failsWith(engine.execute("SELECT DISTINCT ON (dept) count(*) FROM t"), Kind.INVALID,
                "Column \"dept\" must appear in the GROUP BY clause or be used in an aggregate function");
        failsWith(engine.execute("SELECT DISTINCT ON (dept) dept, id FROM t ORDER BY ALL"), Kind.UNSUPPORTED,
                "Unsupported SQL expression: AllExpression");
        failsWith(engine.execute("SELECT DISTINCT ON a FROM t"), Kind.INVALID, "SQL Parse Error at line 1, column 17: "
                + "\"(\" expected (reserved word ON; to use it as a name, quote it: \"ON\")");
        failsWith(engine.execute("SELECT DISTINCT ON () a FROM t"), Kind.INVALID, "SQL Parse Error at line 1, "
                + "column 17: \"(\" expected");
    }

    /**
     * The row kept per key is the aggregate's, so under a small budget it spills to the aggregate's partitions and
     * answers as in memory, leaving no file after close.
     */
    @Test
    void testTheRowKeptSpillsAsAGroupingDoes() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 20000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", i * 7919 % 3000);
            row.put("v", i);
            row.put("s", "row " + i);
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows));
        final var sql = "SELECT DISTINCT ON (g) g, v, s FROM t ORDER BY g, v DESC";
        final List<List<Object>> want;
        try (var roomy = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).build()))) {
            ok(roomy.register("t", table));
            want = JoinTests.values(roomy, sql);
        }
        assertEquals(3000, want.size());
        try (var tight = ok(SQLEngine.open(EngineOptions.builder().threshold(1024).directory(directory).build()))) {
            ok(tight.register("t", table));
            try (var batches = tight.stream(sql)) {
                ok(batches.iterator().next());
                assertTrue(files() > 0, "the groups' partitions are on disk while they are aggregated");
            }
            assertEquals(want, JoinTests.values(tight, sql));
        }
        assertEquals(0, files());
    }

    private long files() throws IOException {
        try (var paths = Files.walk(directory)) {
            return paths.filter(Files::isRegularFile).count();
        }
    }
}
