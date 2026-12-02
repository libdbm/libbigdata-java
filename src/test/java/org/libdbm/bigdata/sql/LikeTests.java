package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A {@code LIKE 'prefix%'} filter prunes a Parquet file's row groups by the prefix's range. LIKE against a reference
 * matcher is checked in {@code ExpressionsTests.testLIKEAndNOTLIKE}.
 */
class LikeTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testAPrefixPatternPrunesByItsRange(@TempDir final Path directory) {
        final var path = directory.resolve("t.parquet").toString();
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            rows.add(Map.of("s", "n%04d".formatted(i)));
        }
        ok(new ParquetWriter(ParquetOptions.builder().rows(500).build()).write(new LocalStorage(),
                Location.file(path), ok(Table.rows("t", rows))));
        final var plan = ok(engine.execute("EXPLAIN SELECT s FROM '" + path + "' WHERE s LIKE 'n12%'")).rows()
                .stream().map(row -> row.values().stream().map(String::valueOf).collect(Collectors.joining(" ")))
                .collect(Collectors.joining("\n"));
        assertTrue(plan.contains("n12"), plan);
        assertTrue(plan.contains("n13"), plan);
        final var count = ok(engine.execute("SELECT COUNT(*) AS c FROM '" + path + "' WHERE s LIKE 'n12%'"));
        assertEquals(100L, count.rows().getFirst().get("c"));
        // A prefix ending past U+FFFF keeps only its lower bound.
        final var top = ok(engine.execute("SELECT COUNT(*) AS c FROM '" + path + "' WHERE s LIKE 'n\uFFFF%'"));
        assertEquals(0L, top.rows().getFirst().get("c"));
    }

    /**
     * Only {@code column LIKE} a constant with a prefix gives a scan its range, the last
     * code point one higher and past the surrogates to U+E000, only its lower bound when that code point is U+FFFF or
     * above; none without a prefix, for NOT LIKE, ILIKE, LIKE ...
     * ESCAPE (the function LIKE_ESCAPE) or a pattern that is the column. A folded pattern gives its range.
     */
    @Test
    void testOnlyALIKEOfAPrefixGivesARange() {
        final var words = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 10; i++) {
            words.add(Map.of("w", "x" + i));
        }
        ok(engine.register("u", ok(Table.rows("u", words))));
        final var cases = new LinkedHashMap<String, String>();
        cases.put("w LIKE 'x%'", "TableScan u filter (w >= 'x' AND w < 'y') [w]");
        cases.put("w LIKE 'a\uD7FF%'", "TableScan u filter (w >= 'a\uD7FF' AND w < 'a\uE000') [w]");
        cases.put("w LIKE 'x' || '1%'", "TableScan u filter (w >= 'x1' AND w < 'x2') [w]");
        cases.put("w LIKE 'a\uFFFF%'", "TableScan u filter w >= 'a\uFFFF' [w]");
        cases.put("w LIKE 'a\uD83D\uDE00%'", "TableScan u filter w >= 'a\uD83D\uDE00' [w]");
        for (final var none : List.of("w LIKE '%x'", "w LIKE '_x%'", "w NOT LIKE 'x%'", "w ILIKE 'x%'",
                "w LIKE 'x%' ESCAPE '!'", "'x%' LIKE w")) {
            cases.put(none, "TableScan u [w]");
        }
        cases.forEach((where, scan) -> {
            final var rows = ok(engine.execute("EXPLAIN SELECT w FROM u WHERE " + where)).rows();
            assertEquals(scan, ((String) rows.get(2).get("step")).strip(), where);
        });
    }
}
