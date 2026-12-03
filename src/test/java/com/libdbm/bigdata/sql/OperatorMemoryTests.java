package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The window returns all it took from the engine's shared
 * memory pool once a query ends, however it ends: its input fails, LIMIT stops it early, its stream is closed after
 * one batch, or it times out, and when a call fails inside a partition. Run with a small spill threshold and memory
 * budget, so the operator spills and reserves. The other operators' memory tests are with each operator's tests.
 */
class OperatorMemoryTests {

    private static final int ROWS = 20000;

    /**
     * The window's query over {@code t}.
     */
    private static final String WINDOW = "SELECT k, sum(k) OVER (PARTITION BY s ORDER BY k) AS w FROM t";

    @TempDir
    Path directory;

    private SQLEngine engine;

    /**
     * {@code sql} with every {@code FROM t} reading only rows whose CAST succeeds, which fails at the last row.
     */
    private static String failing(final String sql) {
        return sql.replaceAll("FROM t\\b", "FROM (SELECT * FROM t WHERE CAST(n AS INTEGER) >= 0) t");
    }

    @BeforeEach
    void setup() {
        // The last row's `n` is not a number, so a CAST of it fails only after the operator has taken most of its
        // input.
        final var rows = new ArrayList<Map<String, Object>>(ROWS);
        for (var i = 0; i < ROWS; i++) {
            rows.add(Map.of("k", (long) i, "s", "v" + i % 700, "n", i == ROWS - 1 ? "x" : String.valueOf(i)));
        }
        engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).memory(1L << 20).directory(directory)
                .build()));
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    @Timeout(60)
    void testAWindowWhoseCallFailsInsideAPartition() {
        failsWith(engine.execute("SELECT k, sum(CAST(n AS INTEGER)) OVER (PARTITION BY s) AS w FROM t"),
                Kind.INVALID);
        assertEquals(0, engine.memory().used());
    }

    /**
     * The window returns the memory it took.
     */
    @Nested
    class Window {

        @Test
        @Timeout(60)
        void testWhoseInputFails() {
            failsWith(engine.execute(failing(WINDOW)), Kind.INVALID);
            assertEquals(0, engine.memory().used());
        }

        @Test
        @Timeout(60)
        void testStoppedByLIMIT() {
            ok(engine.execute("SELECT * FROM (" + WINDOW + ") q LIMIT 5"));
            assertEquals(0, engine.memory().used());
        }

        @Test
        @Timeout(60)
        void testWhoseStreamIsCancelled() {
            try (var batches = engine.stream(WINDOW)) {
                ok(batches.findFirst().orElseThrow());
            }
            // Waits for the query to end.
            ok(engine.execute("SELECT 1"));
            assertEquals(0, engine.memory().used());
        }

        @Test
        @Timeout(60)
        void testThatTimesOut() {
            // Answers or times out: either way it must return its memory.
            final var result = engine.execute(WINDOW, ScanOptions.defaults(), Duration.ofMillis(5));
            if (!result.ok()) {
                assertEquals(Kind.TIMEOUT, result.error().kind());
            }
            ok(engine.execute("SELECT 1"));
            assertEquals(0, engine.memory().used());
        }
    }
}
