package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * A slice is a view of its parent's buffers, so every reader of a column's raw
 * buffer and bitmap must read from its start. The table read here is a slice of a larger one, starting at row 3 (not
 * a byte of its bitmap), so every scan batch is a view at a start the bitmap does not align to; each query, the spill
 * and the Parquet and Arrow writers answer over it as over the same rows built fresh.
 */
class SlicesTests {

    private static final int N = 20_000;

    private static final Schema SCHEMA = new Schema(List.of(Field.of("i8", DataType.INT8),
            Field.of("i16", DataType.INT16), Field.of("i32", DataType.INT32), Field.of("i64", DataType.INT64),
            Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64), Field.of("d", DataType.DATE),
            Field.of("ts", DataType.TIMESTAMP), Field.of("m", DataType.DECIMAL).withDecimal(9, 2),
            Field.of("s", DataType.STRING), Field.of("b", DataType.BOOLEAN)));

    /**
     * The queries, each over every family of raw reader: kernels, keys, states, sorts, joins, windows, sets.
     */
    private static final List<String> QUERIES = List.of(
            "SELECT COUNT(*) AS c FROM t WHERE i64 > 0 AND f64 < 0.5",
            "SELECT i32 + i64 * 2 AS a, f32 * 2 AS b, CASE WHEN i16 > 0 THEN i64 ELSE i32 END AS c, d, ts FROM t "
                    + "WHERE i8 IN (1, 2, 3) ORDER BY a, b, c, d, ts",
            "SELECT i8, COUNT(*) AS c, SUM(i64) AS s, SUM(f64) AS f, AVG(m) AS a, MIN(d) AS l, MAX(ts) AS h, "
                    + "COUNT(m) AS n FROM t GROUP BY i8 ORDER BY i8",
            "SELECT SUM(i64) AS s, COUNT(f32) AS c, MIN(m) AS l, MAX(i16) AS h, SUM(m) AS t FROM t",
            "SELECT COUNT(DISTINCT i32) AS a, COUNT(DISTINCT d) AS b, COUNT(DISTINCT m) AS c FROM t",
            "SELECT i64, i32, ts FROM t ORDER BY i32, ts DESC NULLS FIRST, i64 LIMIT 300",
            "SELECT a.i64 AS x, b.f64 AS y FROM t a JOIN t b ON a.i32 = b.i32 AND a.d = b.d ORDER BY x, y LIMIT 300",
            "SELECT i16, SUM(i64) OVER (PARTITION BY i8 ORDER BY i64, i16) AS w FROM t ORDER BY i16, w LIMIT 300",
            "SELECT COUNT(*) AS c FROM t WHERE i32 IN (SELECT i32 FROM t WHERE i8 = 1)",
            "SELECT i64 FROM t WHERE m > 0 AND ts IS NOT NULL ORDER BY i64 LIMIT 50",
            "SELECT d, COUNT(*) AS c FROM (SELECT d FROM t UNION ALL SELECT d FROM t) q GROUP BY d ORDER BY d",
            "SELECT s, b, COUNT(*) AS c FROM t GROUP BY s, b ORDER BY s, b",
            "SELECT UPPER(s) AS u, LENGTH(s) AS n, s || 'x' AS j FROM t WHERE s LIKE 's1%' ORDER BY u, n, j",
            "SELECT s, i64 FROM t WHERE b AND s > 's2' ORDER BY s DESC NULLS LAST, i64 LIMIT 300",
            "SELECT COUNT(DISTINCT s) AS c, MIN(s) AS l, MAX(s) AS h FROM t",
            "SELECT a.s, COUNT(*) AS c FROM t a JOIN t b ON a.s = b.s AND a.i8 = b.i8 GROUP BY a.s ORDER BY a.s",
            "SELECT COUNT(*) AS c FROM t WHERE NOT b OR b IS NULL");
    @TempDir
    Path directory;

    /**
     * {@code n} random rows, every column with NULLs.
     */
    private static List<Map<String, Object>> rows(final int n, final long seed) {
        final var random = new Random(seed);
        final var day = Instant.parse("2024-03-01T00:00:00Z");
        final var out = new ArrayList<Map<String, Object>>(n);
        for (var k = 0; k < n; k++) {
            final var row = new HashMap<String, Object>();
            row.put("i8", random.nextInt(11) == 0 ? null : (long) random.nextInt(8));
            row.put("i16", random.nextInt(11) == 0 ? null : (long) random.nextInt(2000) - 1000);
            row.put("i32", random.nextInt(11) == 0 ? null : (long) random.nextInt(500));
            row.put("i64", random.nextInt(11) == 0 ? null : random.nextLong(1L << 40) - (1L << 39));
            row.put("f32", random.nextInt(11) == 0 ? null : random.nextFloat() * 100 - 50);
            row.put("f64", random.nextInt(11) == 0 ? null : random.nextDouble());
            row.put("d", random.nextInt(11) == 0 ? null : day.plus(Duration.ofDays(random.nextInt(60))));
            row.put("ts", random.nextInt(11) == 0 ? null : day.plusNanos(random.nextLong(1L << 40) * 1000));
            row.put("m", random.nextInt(11) == 0 ? null : BigInteger.valueOf(random.nextInt(200_000) - 100_000));
            row.put("s", random.nextInt(11) == 0 ? null : "s" + random.nextInt(40));
            row.put("b", random.nextInt(11) == 0 ? null : random.nextBoolean());
            out.add(row);
        }
        return out;
    }

    /**
     * The rows built fresh, and the same rows as a slice from row 3 of a larger table.
     */
    private static List<Table> tables() {
        final var rows = rows(N, 5);
        final var fresh = ok(Table.rows("t", rows, SCHEMA));
        final var padded = new ArrayList<Map<String, Object>>(rows(3, 9));
        padded.addAll(rows);
        padded.addAll(rows(5, 13));
        final var sliced = ok(Table.rows("t", padded, SCHEMA)).slice(3, 3 + N);
        return List.of(fresh, sliced);
    }

    @Test
    void testASliceSharesItsParentsBuffers() {
        final var access = Internals.access();
        final var parent = ok(Table.rows("t", rows(100, 1), SCHEMA));
        final var slice = parent.slice(3, 50);
        for (final var name : List.of("i8", "i16", "i32", "i64", "f32", "f64", "d", "ts", "m", "s", "b")) {
            final var column = slice.column(name).value().orElseThrow();
            assertSame(access.buffer(parent.column(name).value().orElseThrow()), access.buffer(column), name);
            assertEquals(3, access.start(column), name);
        }
    }

    @Test
    void testEveryQueryAnswersOverASliceAsOverFreshRows() {
        final var tables = tables();
        for (final var spilled : List.of(false, true)) {
            final var answers = new ArrayList<List<Map<String, Object>>>();
            for (final var table : tables) {
                final var options = spilled ? EngineOptions.builder().threshold(4096).directory(directory).build()
                        : EngineOptions.unbounded();
                try (var engine = ok(SQLEngine.open(options))) {
                    ok(engine.register("t", table));
                    final var out = new ArrayList<Map<String, Object>>();
                    for (final var sql : QUERIES) {
                        final var result = ok(engine.execute(sql, ScanOptions.builder().maxRows(null).build()));
                        out.add(Map.of("sql", sql, "rows", result.rows()));
                    }
                    answers.add(out);
                }
            }
            for (var q = 0; q < QUERIES.size(); q++) {
                assertEquals(answers.getFirst().get(q), answers.get(1).get(q), (spilled ? "spilled: " : "")
                        + QUERIES.get(q));
            }
        }
    }

    @Test
    void testTheWritersWriteASliceAsTheFreshRows() {
        final var tables = tables();
        final var storage = new MemoryStorage();
        final var parquet = new ArrayList<List<Map<String, Object>>>();
        final var arrow = new ArrayList<List<Map<String, Object>>>();
        for (var i = 0; i < tables.size(); i++) {
            final var location = ok(Location.parse("mem://b/t" + i + ".parquet"));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, tables.get(i)));
            parquet.add(ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                    ScanOptions.builder().maxRows(null).build())).rows());
            final var bytes = ok(new ArrowWriter(ArrowOptions.defaults()).bytes(tables.get(i)));
            arrow.add(ok(new ArrowReader(ArrowOptions.defaults()).read(bytes)).rows());
        }
        assertEquals(parquet.getFirst(), parquet.get(1));
        assertEquals(arrow.getFirst(), arrow.get(1));
        assertEquals(tables.getFirst().rows(), parquet.get(1));
    }
}
