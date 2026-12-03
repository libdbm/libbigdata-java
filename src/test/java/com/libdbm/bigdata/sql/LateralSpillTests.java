package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static com.libdbm.bigdata.sql.JoinResidualTests.numbers;
import static com.libdbm.bigdata.sql.JoinResidualTests.side;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A LATERAL subquery's plan (D's DISTINCT, the subquery's GROUP BY over D and the join back, all the engine's own
 * operators), in the style of {@link ScalarJoinSpillTests}: past the spill threshold it gives the rows it gives in
 * memory and leaves no spill file; it keeps the output cap, maxSpillBytes and the deadline.
 */
class LateralSpillTests {

    /**
     * The thresholds compared against spilling off: 1 byte, 2,048, and the default.
     */
    private static final List<Long> THRESHOLDS = List.of(1L, 2048L, EngineOptions.THRESHOLD);
    private final Random random = new Random(11);
    private final Table l = side("l", numbers(random, 3000, 50, 7), numbers(random, 3000, 60, 7), 0);
    private final Table r = side("r", numbers(random, 2000, 40, 9), numbers(random, 2000, 30, 9), 10000);
    @TempDir
    Path directory;

    /**
     * The rows of {@code sql} over {@code l} and {@code r} at {@code threshold}, each as text, sorted.
     */
    private List<String> rows(final long threshold, final String sql) {
        try (var engine = SortSpillTests.engine(threshold, directory)) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            final var out = new ArrayList<>(ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
            Collections.sort(out);
            return out;
        }
    }

    @Test
    void testALATERALMatchesInMemory() throws IOException {
        for (final var sql : List.of(
                "SELECT l.id, s.c FROM l, LATERAL (SELECT COUNT(*) c FROM r WHERE r.k = l.k) s",
                "SELECT l.id, s.v FROM l LEFT JOIN LATERAL (SELECT v FROM r WHERE r.k = l.k AND r.v > l.v) s ON true",
                "SELECT l.id, s.k, s.n FROM l, LATERAL (SELECT k, COUNT(*) n FROM r WHERE r.k < l.k GROUP BY k) s "
                        + "WHERE l.id < 300")) {
            final var memory = rows(0, sql);
            for (final var threshold : THRESHOLDS) {
                assertEquals(memory, rows(threshold, sql), threshold + ": " + sql);
                assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
            }
        }
    }

    @Test
    void testALATERALKeepsTheOutputCapAndMaxSpillBytes() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(1000L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT l.id, s.v FROM l, LATERAL (SELECT v FROM r WHERE r.k < l.k) s"),
                    Kind.LIMIT);
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT l.id, s.v FROM l, LATERAL (SELECT v FROM r WHERE r.k = l.k) s"),
                    Kind.LIMIT, "maxSpillBytes=4096");
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    @Timeout(60)
    void testALATERALStopsAtItsDeadlineLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .unbounded(true).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT COUNT(*) FROM l, LATERAL (SELECT r.v FROM r, r AS q WHERE r.k <> l.k) s",
                    new ScanOptions(null, null, null, null, null), Duration.ofMillis(300)), Kind.TIMEOUT);
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, SortSpillTests.files(directory));
        }
    }
}
