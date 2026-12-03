package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code agg(x) FILTER (WHERE c)} aggregates only the rows where c holds, for every aggregate, with DISTINCT, grouped
 * and global, in memory and spilled: the thresholds 256 MiB and 1,024 bytes.
 */
@Timeout(60)
class AggregateFilterTests {

    @TempDir
    Path directory;

    /**
     * An engine at {@code threshold} over a 2,000-row table {@code t}.
     */
    private SQLEngine engine(final long threshold) {
        final var engine = SortSpillTests.engine(threshold, directory);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 2000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", i % 4);
            row.put("v", i % 10);
            row.put("n", i % 7 == 0 ? null : i);
            rows.add(row);
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
        return engine;
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 1024L})
    void testGlobalAgainstTheEquivalentCASE(final long threshold) {
        try (var engine = engine(threshold)) {
            assertEquals(ok(engine.execute("SELECT COUNT(CASE WHEN v < 3 THEN 1 END) AS a, "
                    + "COUNT(CASE WHEN v < 3 THEN n END) AS b, SUM(CASE WHEN g = 1 THEN v END) AS c, "
                    + "AVG(CASE WHEN g = 1 THEN v END) AS d, MIN(CASE WHEN v = 9 THEN n END) AS e, "
                    + "MAX(CASE WHEN v = 9 THEN n END) AS f, COUNT(DISTINCT CASE WHEN g = 2 THEN v END) AS h FROM t"))
                    .row(0),
                    ok(engine.execute("SELECT COUNT(*) FILTER (WHERE v < 3) AS a, "
                            + "COUNT(n) FILTER (WHERE v < 3) AS b, SUM(v) FILTER (WHERE g = 1) AS c, "
                            + "AVG(v) FILTER (WHERE g = 1) AS d, MIN(n) FILTER (WHERE v = 9) AS e, "
                            + "MAX(n) FILTER (WHERE v = 9) AS f, COUNT(DISTINCT v) FILTER (WHERE g = 2) AS h FROM t"))
                            .row(0));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 1024L})
    void testGrouped(final long threshold) {
        try (var engine = engine(threshold)) {
            final var table = ok(engine.execute("SELECT g, COUNT(*) FILTER (WHERE v >= 5) AS n, COUNT(*) AS m FROM t "
                    + "GROUP BY g ORDER BY g"));
            assertEquals(List.of(200L, 300L, 200L, 300L), table.column("n").value().orElseThrow().values());
            assertEquals(List.of(500L, 500L, 500L, 500L), table.column("m").value().orElseThrow().values());
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {256L << 20, 1024L})
    void testAFilterNoRowPassesGives0ForCOUNTAndNULLOtherwise(final long threshold) {
        try (var engine = engine(threshold)) {
            final var row = ok(engine.execute("SELECT COUNT(*) FILTER (WHERE v > 100) AS a, "
                    + "SUM(v) FILTER (WHERE v > 100) AS b FROM t")).row(0);
            assertEquals(Arrays.asList(0L, null), new ArrayList<>(row.values()));
        }
    }

    @Test
    void testFILTEROnAScalarFunctionIsInvalid() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            failsWith(engine.execute("SELECT UPPER('a') FILTER (WHERE TRUE)"), Kind.INVALID);
        }
    }
}
