package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.LongUnaryOperator;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * The SQL engine over a {@link FixedColumn}: an equality filter, a hash join and a GROUP BY give the answers they give
 * over the same bytes in a {@link ListColumn}, in memory and with spilling forced. Row {@code i} of {@code t} has key
 * {@code i % 100} and {@code k2} equal to it on every third row; {@code u} has one row a key.
 */
class FixedColumnSQLTests {

    private static final int ROWS = 3000;

    @TempDir
    Path directory;

    private static byte[] key(final long value) {
        return ByteBuffer.allocate(16).putLong(8, value).array();
    }

    /**
     * {@code count} keys of {@code value(i)}, as a fixed or a boxed column.
     */
    private static Column column(final String name, final int count, final boolean fixed,
                                 final LongUnaryOperator value) {
        if (fixed) {
            final var data = new byte[count * 16];
            for (var i = 0; i < count; i++) {
                System.arraycopy(key(value.applyAsLong(i)), 0, data, i * 16, 16);
            }
            return ok(FixedColumn.of(name, 16, data, null));
        }
        final var values = new ArrayList<Object>(count);
        for (var i = 0; i < count; i++) {
            values.add(key(value.applyAsLong(i)));
        }
        return ok(ListColumn.of(name, DataType.BINARY, values, false));
    }

    private static Table t(final boolean fixed) {
        final var schema = new Schema(List.of(Field.of("k", DataType.BINARY, false),
                Field.of("k2", DataType.BINARY, false), Field.of("v", DataType.INT64, false)));
        return ok(Table.of("t", List.of(column("k", ROWS, fixed, i -> i % 100),
                column("k2", ROWS, fixed, i -> i % 3 == 0 ? i % 100 : 1000 + i),
                ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, ROWS).boxed().toList(), false))), schema));
    }

    private static Table u(final boolean fixed) {
        final var schema = new Schema(List.of(Field.of("k", DataType.BINARY, false), Field.of("w", DataType.INT64,
                false)));
        return ok(Table.of("u", List.of(column("k", 100, fixed, i -> i),
                ok(IntegerColumn.of("w", DataType.INT64, LongStream.range(0, 100).map(i -> i * 10).boxed().toList(),
                        false))), schema));
    }

    /**
     * Each row of {@code table} as text, a byte array as hex, sorted.
     */
    private static List<String> text(final Table table) {
        final var out = new ArrayList<String>();
        for (final var row : table.rows()) {
            final var parts = new ArrayList<String>();
            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                parts.add(entry.getKey() + "=" + (entry.getValue() instanceof byte[] bytes
                        ? HexFormat.of().formatHex(bytes) : entry.getValue()));
            }
            out.add(String.join(",", parts));
        }
        out.sort(null);
        return out;
    }

    private List<String> run(final boolean fixed, final long threshold, final String sql) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).directory(directory)
                .build()))) {
            ok(engine.register("t", t(fixed)));
            ok(engine.register("u", u(fixed)));
            return text(ok(engine.execute(sql)));
        }
    }

    private void same(final String sql) {
        for (final var threshold : List.of(1L << 30, 4096L)) {
            final var expected = run(false, threshold, sql);
            assertFalse(expected.isEmpty(), sql);
            assertEquals(expected, run(true, threshold, sql), sql + " at threshold " + threshold);
        }
    }

    @Test
    void testFilter() {
        same("SELECT v, k FROM t WHERE k = k2");
    }

    @Test
    void testJoin() {
        same("SELECT t.v, u.w, u.k FROM t JOIN u ON t.k = u.k");
    }

    @Test
    void testLeftJoin() {
        same("SELECT t.v, u.w FROM t LEFT JOIN u ON t.k2 = u.k");
    }

    @Test
    void testGroup() {
        same("SELECT k, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY k");
    }

    @Test
    void testOrder() {
        same("SELECT k, v FROM t ORDER BY k, v LIMIT 50");
    }
}
