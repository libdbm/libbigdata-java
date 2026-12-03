package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A spill threshold far below any partition still answers. A spilled partition may hold at least 1 MiB in memory, as
 * a join's build side does, so a GROUP BY, two DISTINCT aggregates, UNION, INTERSECT and EXCEPT answer at 0, 1 and 64
 * bytes. There is one method per threshold, each query checked in turn.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TinyThresholdTests {

    private static final Map<String, Long> QUERIES = Map.of(
            "SELECT COUNT(*) AS n FROM (SELECT i % 25000 AS k, COUNT(*) AS c FROM t GROUP BY i % 25000) z", 25000L,
            "SELECT COUNT(*) AS n FROM (SELECT i % 3 AS g, COUNT(DISTINCT i) AS a, SUM(DISTINCT i % 7) AS b FROM t "
                    + "GROUP BY i % 3) z",
            3L,
            "SELECT COUNT(*) AS n FROM (SELECT i FROM t UNION SELECT i FROM u) z", 50000L,
            "SELECT COUNT(*) AS n FROM (SELECT i FROM t INTERSECT SELECT i FROM u) z", 30000L,
            "SELECT COUNT(*) AS n FROM (SELECT i FROM t EXCEPT SELECT i FROM u) z", 20000L);

    @TempDir
    Path directory;

    private static Table numbers(final String name, final int n) {
        final var rows = new ArrayList<Map<String, Object>>(n);
        for (var i = 0; i < n; i++) {
            rows.add(Map.of("i", (long) i));
        }
        return ok(Table.rows(name, rows));
    }

    private void answers(final long threshold) {
        for (final var entry : QUERIES.entrySet()) {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).directory(directory)
                    .build()))) {
                ok(engine.register("t", numbers("t", 50000)));
                ok(engine.register("u", numbers("u", 30000)));
                final var table = ok(engine.execute(entry.getKey()));
                assertEquals(List.of(Map.of("n", entry.getValue())), table.rows(), entry.getKey());
            }
        }
    }

    @Test
    void testSpillThresholdBytes0Answers() {
        answers(0);
    }

    @Test
    void testSpillThresholdBytes1Answers() {
        answers(1);
    }

    @Test
    void testSpillThresholdBytes64Answers() {
        answers(64);
    }
}
