package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * UUID columns in SQL: the answers over a {@link FixedColumn} equal those over a {@link ListColumn} of the same
 * {@link UUID}s, in memory and with spilling forced, and UUIDs order as their text does. Key {@code i} has its high half's
 * top bit set for odd {@code i}, so {@link UUID#compareTo}, which compares signed, would order them differently.
 * Row {@code i} of {@code t} has key {@code i % 100} and {@code k2} equal to it on every third row; {@code u} has one
 * row a key.
 */
class UUIDSQLTests {

    private static final int ROWS = 3000;

    @TempDir
    Path directory;

    private static UUID key(final long value) {
        return new UUID((value % 2 == 0 ? 0L : Long.MIN_VALUE) | value, value * 31);
    }

    /**
     * {@code count} UUIDs of {@code value(i)}, as a fixed or a boxed column.
     */
    private static Column column(final String name, final int count, final boolean fixed,
                                 final IntFunction<UUID> value) {
        if (fixed) {
            final var data = new byte[count * 16];
            for (var i = 0; i < count; i++) {
                System.arraycopy(Conversions.bytes(value.apply(i)), 0, data, i * 16, 16);
            }
            return ok(FixedColumn.uuids(name, data, null));
        }
        return ok(ListColumn.of(name, DataType.UUID, IntStream.range(0, count).mapToObj(i -> (Object) value.apply(i))
                .toList(), false));
    }

    private static Table t(final boolean fixed) {
        final var schema = new Schema(List.of(Field.of("k", DataType.UUID, false),
                Field.of("k2", DataType.UUID, false), Field.of("v", DataType.INT64, false)));
        return ok(Table.of("t", List.of(column("k", ROWS, fixed, i -> key(i % 100)),
                column("k2", ROWS, fixed, i -> key(i % 3 == 0 ? i % 100 : 1000 + i)),
                ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, ROWS).boxed().toList(), false))), schema));
    }

    private static Table u(final boolean fixed) {
        final var schema = new Schema(List.of(Field.of("k", DataType.UUID, false), Field.of("w", DataType.INT64,
                false)));
        return ok(Table.of("u", List.of(column("k", 100, fixed, UUIDSQLTests::key),
                ok(IntegerColumn.of("w", DataType.INT64, LongStream.range(0, 100).map(i -> i * 10).boxed().toList(),
                        false))), schema));
    }

    /**
     * Each row of {@code table} as text, in order.
     */
    private static List<String> text(final Table table) {
        final var out = new ArrayList<String>();
        for (final var row : table.rows()) {
            final var parts = new ArrayList<String>();
            for (final Map.Entry<String, Object> entry : row.entrySet()) {
                parts.add(entry.getKey() + "=" + entry.getValue());
            }
            out.add(String.join(",", parts));
        }
        return out;
    }

    private Table query(final boolean fixed, final long threshold, final String sql, final Object... parameters) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).directory(directory)
                .build()))) {
            ok(engine.register("t", t(fixed)));
            ok(engine.register("u", u(fixed)));
            return ok(engine.execute(sql, Arrays.asList(parameters), ScanOptions.defaults(), null));
        }
    }

    /**
     * The rows of {@code sql}, sorted unless {@code ordered}, the same over both forms and with spilling forced.
     */
    private List<String> same(final boolean ordered, final String sql, final Object... parameters) {
        List<String> first = null;
        for (final var threshold : List.of(1L << 30, 4096L)) {
            final var expected = text(query(false, threshold, sql, parameters));
            final var actual = text(query(true, threshold, sql, parameters));
            if (!ordered) {
                expected.sort(null);
                actual.sort(null);
            }
            assertFalse(expected.isEmpty(), sql);
            assertEquals(expected, actual, sql + " at threshold " + threshold);
            first = first == null ? expected : first;
            assertEquals(first, expected, sql + " at threshold " + threshold);
        }
        return first;
    }

    private Result<Table, ErrorDetails> fails(final String sql) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).build()))) {
            ok(engine.register("t", t(true)));
            return engine.execute(sql);
        }
    }

    @Test
    void testFilter() {
        same(false, "SELECT v, k FROM t WHERE k = k2");
        same(false, "SELECT v FROM t WHERE k = '" + key(7) + "'");
        same(false, "SELECT v FROM t WHERE k = $1", key(7));
        same(false, "SELECT v FROM t WHERE k IN ('" + key(7) + "', '" + key(8) + "')");
        // Every odd key is above key(98) unsigned and below it signed: 50 keys of 30 rows.
        assertEquals(List.of("c=1500"), same(false, "SELECT COUNT(*) AS c FROM t WHERE k > '" + key(98) + "'"));
    }

    @Test
    void testJoin() {
        same(false, "SELECT t.v, u.w, u.k FROM t JOIN u ON t.k = u.k");
        same(false, "SELECT t.v, u.w FROM t LEFT JOIN u ON t.k2 = u.k");
    }

    @Test
    void testGroup() {
        same(false, "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY k");
        same(false, "SELECT DISTINCT k FROM t");
    }

    @Test
    void testOrder() {
        final var rows = same(true, "SELECT k FROM t GROUP BY k ORDER BY k");
        final var sorted = new ArrayList<>(rows);
        sorted.sort(null);
        assertEquals(sorted, rows);
        assertEquals(100, rows.size());
        same(true, "SELECT k, v FROM t ORDER BY k DESC, v LIMIT 50");
    }

    @Test
    void testMinMax() {
        final var texts = IntStream.range(0, 100).mapToObj(i -> key(i).toString()).sorted().toList();
        assertEquals(List.of("lo=" + texts.getFirst() + ",hi=" + texts.getLast()),
                same(false, "SELECT MIN(k) AS lo, MAX(k) AS hi FROM t"));
    }

    @Test
    void testCasts() {
        final var text = key(5).toString();
        final var table = query(true, 1L << 30, "SELECT CAST('" + text.toUpperCase() + "' AS UUID) AS a, "
                + "CAST(k AS VARCHAR) AS b, CAST(k AS BLOB) AS c, CAST(CAST(k AS BLOB) AS UUID) AS d, "
                + "TRY_CAST('zz' AS UUID) AS e, TRY_CAST(CAST('abc' AS BLOB) AS UUID) AS f FROM t WHERE v = 5");
        final var row = table.row(0);
        assertEquals(DataType.UUID, table.schema().field("a").orElseThrow().type());
        assertEquals(key(5), row.get("a"));
        assertEquals(text, row.get("b"));
        assertArrayEquals(Conversions.bytes(key(5)), (byte[]) row.get("c"));
        assertEquals(key(5), row.get("d"));
        assertNull(row.get("e"));
        assertNull(row.get("f"));
        failsWith(fails("SELECT CAST('zz' AS UUID) FROM t"), Kind.INVALID);
    }

    @Test
    void testMismatch() {
        failsWith(fails("SELECT v FROM t WHERE k = v"), Kind.INVALID);
    }
}
