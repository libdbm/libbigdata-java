package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.physical.Choice;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A hash join's build keys narrow its probe side's file scan before it opens.
 * Each query answers as over the same fact rows held in memory, where no scan takes a filter; the joins that
 * keep no probe row without a match (INNER on either side, SEMI, the probe side of RIGHT) push one, and LEFT, FULL and
 * ANTI never do. The fact table: 200,000 rows in ten row groups, {@code k} sorted (NULL in every 97th row), {@code s}
 * its text, {@code r} random.
 */
class RuntimeFilterTests {

    private static final int ROWS = 200_000;

    private static final ScanOptions CAPS = ScanOptions.builder().maxRows(null).build();
    private static final String EU = "(SELECT * FROM d WHERE region = 'EU')";
    /**
     * Each query, and whether a runtime filter reaches the fact table's scan.
     */
    private static final List<Map.Entry<String, Boolean>> QUERIES = List.of(
            Map.entry("SELECT f.id, e.k FROM f JOIN " + EU + " e ON f.k = e.k ORDER BY f.id", true),
            Map.entry("SELECT f.id, e.k FROM " + EU + " e JOIN f ON e.k = f.k ORDER BY f.id", true),
            Map.entry("SELECT f.id, e.name FROM f JOIN " + EU + " e ON f.s = e.name ORDER BY f.id", true),
            Map.entry("SELECT f.id FROM f JOIN " + EU + " e ON f.k = e.k AND f.s = e.name ORDER BY f.id", true),
            Map.entry("SELECT f.r, COUNT(*) AS c FROM f JOIN " + EU + " e ON f.r = e.k GROUP BY f.r ORDER BY f.r",
                    true),
            Map.entry("SELECT f.id FROM f WHERE f.k IN (SELECT k FROM d WHERE region = 'EU') ORDER BY f.id", true),
            Map.entry("SELECT f.id FROM f WHERE EXISTS (SELECT 1 FROM d WHERE d.k = f.k AND d.region = 'EU') "
                    + "ORDER BY f.id", true),
            Map.entry("SELECT f.id, e.k FROM f RIGHT JOIN " + EU + " e ON f.k = e.k ORDER BY e.k, f.id", true),
            Map.entry("SELECT f.id, e.k, g.name FROM f JOIN " + EU + " e ON f.k = e.k JOIN (SELECT * FROM d WHERE "
                    + "k BETWEEN 505 AND 530) g ON f.s = g.name ORDER BY f.id", true),
            Map.entry("SELECT f.id, e.k FROM f LEFT JOIN " + EU + " e ON f.k = e.k ORDER BY f.id", false),
            Map.entry("SELECT f.id, e.k FROM f FULL JOIN " + EU + " e ON f.k = e.k ORDER BY f.id, e.k", false),
            Map.entry("SELECT COUNT(*) AS c FROM f WHERE NOT EXISTS (SELECT 1 FROM d WHERE d.k = f.k AND "
                    + "d.region = 'EU')", false),
            Map.entry("SELECT f.id FROM f JOIN " + EU + " e ON f.k IS NOT DISTINCT FROM e.k ORDER BY f.id", false));
    private static final Instant BASE = Instant.parse("2024-01-01T00:00:00Z");
    private static final List<Field> TYPED = List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
            Field.of("m", DataType.DECIMAL).withDecimal(10, 2), Field.of("x", DataType.FLOAT64));
    @TempDir
    Path directory;

    private static Table fact() {
        final var random = new Random(3);
        final var rows = new ArrayList<Map<String, Object>>(ROWS);
        for (var i = 0; i < ROWS; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("k", i % 97 == 0 ? null : (long) (i / 100));
            row.put("s", "n%05d".formatted(i / 100));
            row.put("r", (long) random.nextInt(2000));
            row.put("v", (double) (i % 13));
            rows.add(row);
        }
        return ok(Table.rows("f", rows, new Schema(List.of(Field.of("id", DataType.INT64), Field.of("k",
                DataType.INT64), Field.of("s", DataType.STRING), Field.of("r", DataType.INT32),
                Field.of("v",
                        DataType.FLOAT64)))));
    }

    /**
     * 2,000 keys, twenty of them in 'EU', and one key no fact row holds.
     */
    private static Table dim() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var k = 0; k <= 2000; k++) {
            rows.add(Map.of("k", (long) k, "name", "n%05d".formatted(k), "region", k >= 500 && k < 520 || k == 2000
                    ? "EU" : "US"));
        }
        return ok(Table.rows("d", rows, new Schema(List.of(Field.of("k", DataType.INT64), Field.of("name",
                DataType.STRING), Field.of("region", DataType.STRING)))));
    }

    /**
     * {@code rows} rows of {@code k} (NULL in every 101st) from {@code from}, step 1, cycling over {@code span}.
     */
    private static Table keys(final String name, final int rows, final long from, final long span) {
        final var out = new ArrayList<Map<String, Object>>(rows);
        for (var i = 0; i < rows; i++) {
            final var row = new HashMap<String, Object>();
            row.put("k", i % 101 == 0 ? null : from + i % span);
            row.put("t", "t" + (from + i % span));
            row.put("w", (long) i);
            out.add(row);
        }
        return ok(Table.rows(name, out, new Schema(List.of(Field.of("k", DataType.INT64), Field.of("t",
                DataType.STRING), Field.of("w", DataType.INT64)))));
    }

    /**
     * Key {@code k} as a date, a timestamp, a decimal of scale 2 and a double.
     */
    private static Map<String, Object> typed(final long k) {
        final var row = new HashMap<String, Object>();
        row.put("d", BASE.plus(k, ChronoUnit.DAYS));
        row.put("ts", BASE.plus(k, ChronoUnit.HOURS));
        row.put("m", BigInteger.valueOf(k * 100 + 25));
        row.put("x", (double) k);
        return row;
    }

    private Location written(final Table fact) {
        final var location = Location.file(directory.resolve("f.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(ROWS / 10).build()).write(new LocalStorage(), location,
                fact));
        return location;
    }

    @Test
    void testAJoinAnswersAsWithoutItsRuntimeFilter() {
        final var fact = fact();
        final var location = written(fact);
        for (final var spilled : List.of(false, true)) {
            final var options = spilled ? EngineOptions.builder().external(true).threshold(64 << 10)
                    .directory(directory).build() : EngineOptions.builder().unbounded(true).external(true).build();
            try (var engine = ok(SQLEngine.open(options)); var reference = ok(SQLEngine.open(options))) {
                ok(engine.register("f", location));
                ok(engine.register("d", dim()));
                ok(reference.register("f", fact));
                ok(reference.register("d", dim()));
                for (final var entry : QUERIES) {
                    final var sql = entry.getKey();
                    final var label = (spilled ? "spilled: " : "") + sql;
                    final var out = new ArrayList<Table>();
                    final var seen = Choice.watch(() -> out.add(ok(engine.execute(sql, CAPS)))).stream()
                            .filter(choice -> choice.operator().equals("runtime")).toList();
                    assertEquals(ok(reference.execute(sql, CAPS)).rows(), out.getFirst().rows(), label);
                    assertEquals(entry.getValue(), !seen.isEmpty(), label + ": " + seen);
                }
            }
        }
    }

    @Test
    void testAStarJoinSkipsTheFactRowGroupsAndPagesOutsideTheDimensionsKeys() {
        final var location = written(fact());
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).external(true).build()))) {
            ok(engine.register("f", location));
            ok(engine.register("d", dim()));
            // Keys 500 to 519 lie in the third row group (rows 40,000 to 59,999): the other nine are pruned. A LEFT
            // join keeps every fact row, so it prunes none.
            final var counters = new Counters();
            final var table = counters.measure(() -> ok(engine.execute("SELECT COUNT(*) AS c, SUM(f.v) AS t FROM f "
                    + "JOIN (SELECT k FROM d WHERE region = 'EU' AND k < 2000) e ON f.k = e.k", CAPS)));
            assertEquals(1, table.size());
            assertEquals(9, counters.pruned.get());
            final var plain = new Counters();
            plain.measure(() -> ok(engine.execute("SELECT COUNT(*) AS c FROM f LEFT JOIN (SELECT k FROM d WHERE "
                    + "region = 'EU') e ON f.k = e.k", CAPS)));
            assertEquals(0, plain.pruned.get());
        }
    }

    @Test
    void testASpilledJoinDropsTheProbeRowsOutsideItsBuildBeforePartitioning() {
        // In memory: no scan takes a filter. The build (b) spills; the probe (a) holds keys 0 to 199,999, of which
        // only 40,000 to 49,999 are b's.
        final var a = keys("a", 200_000, 0, 200_000);
        final var b = keys("b", 50_000, 40_000, 10_000);
        final var spilled = EngineOptions.builder().threshold(64 << 10).directory(directory).build();
        try (var engine = ok(SQLEngine.open(spilled)); var reference = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            for (final var each : List.of(engine, reference)) {
                ok(each.register("a", a));
                ok(each.register("b", b));
            }
            for (final var entry : List.of(
                    Map.entry("SELECT COUNT(*) AS c, SUM(a.w + b.w) AS s FROM a JOIN b ON a.k = b.k", true),
                    Map.entry("SELECT COUNT(*) AS c, SUM(a.w) AS s FROM a JOIN b ON a.t = b.t", true),
                    Map.entry("SELECT COUNT(*) AS c FROM a WHERE a.k IN (SELECT k FROM b)", true),
                    Map.entry("SELECT COUNT(*) AS c, COUNT(a.w) AS m FROM a RIGHT JOIN b ON a.k = b.k", true),
                    Map.entry("SELECT COUNT(*) AS c, COUNT(b.w) AS m FROM a LEFT JOIN b ON a.k = b.k", false),
                    Map.entry("SELECT COUNT(*) AS c FROM a FULL JOIN b ON a.k = b.k", false),
                    Map.entry("SELECT COUNT(*) AS c FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k)",
                            false))) {
                final var sql = entry.getKey();
                final var counters = new Counters();
                final var table = counters.measure(() -> ok(engine.execute(sql, CAPS)));
                assertEquals(ok(reference.execute(sql, CAPS)).rows(), table.rows(), sql);
                // At least the probe rows whose key is outside 40,000 to 49,999, or NULL.
                assertEquals(entry.getValue(), counters.dropped.get() >= 190_000 - 2_000, sql + ": "
                        + counters.dropped.get());
            }
        }
    }

    @Test
    void testASpilledJoinDropsByAKeyNoScanTakes() {
        // The probe is a file: its k narrows the scan, but its v, computed, does not. Every probe k is in the build,
        // so only v drops rows: 190,000 of 200,000, once the build spills.
        final var probes = new ArrayList<Map<String, Object>>(ROWS);
        for (var i = 0; i < ROWS; i++) {
            probes.add(Map.of("k", (long) (i % 10_000), "u", (long) i));
        }
        final var location = Location.file(directory.resolve("p.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(ROWS / 10).build()).write(new LocalStorage(), location,
                ok(Table.rows("p", probes, new Schema(List.of(Field.of("k", DataType.INT64), Field.of("u",
                        DataType.INT64)))))));
        final var builds = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50_000; i++) {
            builds.add(Map.of("k", (long) (i % 10_000), "v", 40_001L + i % 10_000, "w", (long) i));
        }
        final var build = ok(Table.rows("b", builds, new Schema(List.of(Field.of("k", DataType.INT64), Field.of("v",
                DataType.INT64), Field.of("w", DataType.INT64)))));
        final var sql = "SELECT COUNT(*) AS c, SUM(b.w) AS s FROM (SELECT k, u + 1 AS v FROM p) a JOIN b "
                + "ON a.k = b.k AND a.v = b.v";
        final var spilled = EngineOptions.builder().external(true).threshold(64 << 10).directory(directory).build();
        try (var engine = ok(SQLEngine.open(spilled));
                var reference = ok(SQLEngine.open(EngineOptions.builder()
                        .unbounded(true).external(true).build()))) {
            for (final var each : List.of(engine, reference)) {
                ok(each.register("p", location));
                ok(each.register("b", build));
            }
            final var counters = new Counters();
            final var table = counters.measure(() -> ok(engine.execute(sql, CAPS)));
            assertEquals(ok(reference.execute(sql, CAPS)).rows(), table.rows());
            assertTrue(counters.dropped.get() >= 190_000, "dropped " + counters.dropped.get());
        }
    }

    @Test
    void testKeysOfEveryOrderedTypeNarrowTheScan() {
        // 100,000 rows, 1,000 a key, ten row groups; the dimension's 'EU' keys, 40 to 44, lie in the fifth.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100_000; i++) {
            final var row = typed(i / 1000);
            row.put("id", (long) i);
            rows.add(row);
        }
        final var fields = new ArrayList<>(TYPED);
        fields.add(Field.of("id", DataType.INT64));
        final var fact = ok(Table.rows("f", rows, new Schema(fields)));
        final var location = Location.file(directory.resolve("typed.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(10_000).build()).write(new LocalStorage(), location, fact));
        final var keys = new ArrayList<Map<String, Object>>();
        for (var k = 0L; k < 100; k++) {
            final var row = typed(k);
            row.put("region", k >= 40 && k < 45 ? "EU" : "US");
            keys.add(row);
        }
        // A NaN among the keys of 'NAN', and -0.0 for 0.0 in those of 'ZERO'.
        final var nan = typed(41);
        nan.put("x", Double.NaN);
        nan.put("region", "NAN");
        keys.add(nan);
        final var zero = typed(0);
        zero.put("x", -0.0);
        zero.put("region", "ZERO");
        keys.add(zero);
        final var dimension = new ArrayList<>(TYPED);
        dimension.add(Field.of("region", DataType.STRING));
        final var dim = ok(Table.rows("d", keys, new Schema(dimension)));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).external(true).build()));
                var reference = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("f", location));
            ok(reference.register("f", fact));
            for (final var each : List.of(engine, reference)) {
                ok(each.register("d", dim));
            }
            for (final var key : List.of("d", "ts", "m", "x")) {
                final var sql = "SELECT COUNT(*) AS c, SUM(f.id) AS s FROM f JOIN (SELECT * FROM d WHERE region = "
                        + "'EU') e ON f." + key + " = e." + key;
                final var counters = new Counters();
                final var out = new ArrayList<Table>();
                final var seen = Choice.watch(() -> counters.measure(() -> out.add(ok(engine.execute(sql, CAPS)))))
                        .stream().filter(choice -> choice.operator().equals("runtime")).toList();
                assertEquals(ok(reference.execute(sql, CAPS)).rows(), out.getFirst().rows(), sql);
                assertEquals(1, seen.size(), sql);
                assertEquals(9, counters.pruned.get(), sql);
            }
            // A date, timestamp or decimal filter prunes the fact's row groups by their statistics too: keys 90 to 99
            // are the last group's, keys 0 to 9 the first's.
            for (final var where : List.of("d >= DATE '2024-03-31'", "ts >= TIMESTAMP '2024-01-04 18:00:00'",
                    "m < 10.00")) {
                final var sql = "SELECT COUNT(*) AS c FROM f WHERE " + where;
                final var counters = new Counters();
                final var out = counters.measure(() -> ok(engine.execute(sql, CAPS)));
                assertEquals(ok(reference.execute(sql, CAPS)).rows(), out.rows(), sql);
                assertEquals(9, counters.pruned.get(), sql);
            }
            // A NaN key matches the probe's NaNs, which no range holds: that key takes no filter.
            final var nans = "SELECT COUNT(*) AS c FROM f JOIN (SELECT * FROM d WHERE region = 'NAN') e ON f.x = e.x";
            final var none = Choice.watch(() -> ok(engine.execute(nans, CAPS))).stream()
                    .filter(choice -> choice.operator().equals("runtime")).toList();
            assertTrue(none.isEmpty(), none.toString());
            assertEquals(ok(reference.execute(nans, CAPS)).rows(), ok(engine.execute(nans, CAPS)).rows());
            // -0.0 is 0.0: the probe's zeros are kept.
            final var zeros = "SELECT COUNT(*) AS c FROM f JOIN (SELECT * FROM d WHERE region = 'ZERO') e "
                    + "ON f.x = e.x";
            assertEquals(ok(reference.execute(zeros, CAPS)).rows(), ok(engine.execute(zeros, CAPS)).rows());
        }
    }
}
