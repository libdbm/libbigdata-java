package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A brute-force oracle: over random tables, every window
 * function and frame class is computed by its definition from the rows and agrees with the engine, in memory and
 * with a small spill threshold, where each of the two large partitions passes the 1 MiB partition budget and is
 * read back from its spill run.
 */
class WindowOracleTests {

    private static final String QUERY = "SELECT id, "
            + "ROW_NUMBER() OVER (PARTITION BY k ORDER BY o, id) AS c1, "
            + "RANK() OVER (PARTITION BY k ORDER BY o) AS c2, "
            + "DENSE_RANK() OVER (PARTITION BY k ORDER BY o) AS c3, "
            + "PERCENT_RANK() OVER (PARTITION BY k ORDER BY o) AS c4, "
            + "CUME_DIST() OVER (PARTITION BY k ORDER BY o) AS c5, "
            + "NTILE(5) OVER (PARTITION BY k ORDER BY o, id) AS c6, "
            + "SUM(v) OVER (PARTITION BY k ORDER BY o) AS c7, "
            + "COUNT(v) OVER (PARTITION BY k ORDER BY o, id ROWS UNBOUNDED PRECEDING) AS c8, "
            + "MAX(v) OVER (PARTITION BY k) AS c9, "
            + "SUM(v) OVER (PARTITION BY k ORDER BY o, id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS c10, "
            + "MIN(v) OVER (PARTITION BY k ORDER BY o RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS c11, "
            + "LAG(v, 2) OVER (PARTITION BY k ORDER BY o, id) AS c12, "
            + "LEAD(v) OVER (PARTITION BY k ORDER BY o, id) AS c13, "
            + "FIRST_VALUE(v) OVER (PARTITION BY k ORDER BY o, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c14, "
            + "LAST_VALUE(v) OVER (PARTITION BY k ORDER BY o, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c15, "
            + "NTH_VALUE(v, 2) OVER (PARTITION BY k ORDER BY o, id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c16 "
            + "FROM t ORDER BY id";

    @TempDir
    Path directory;

    /**
     * {@code n} random rows: {@code k} one of two partitions, NULL about one row in a hundred; {@code o} an order key
     * with ties, NULL about one row in twenty; {@code v} a value, NULL about one row in seven.
     */
    private static List<Map<String, Object>> rows(final long seed, final int n) {
        final var random = new Random(seed);
        final var out = new ArrayList<Map<String, Object>>(n);
        for (var i = 0; i < n; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("k", random.nextInt(100) == 0 ? null : (long) random.nextInt(2));
            row.put("o", random.nextInt(20) == 0 ? null : (long) random.nextInt(1000));
            row.put("v", random.nextInt(7) == 0 ? null : (long) random.nextInt(100));
            out.add(row);
        }
        return out;
    }

    /**
     * A row's value of {@code name}.
     */
    private static Long get(final Map<String, Object> row, final String name) {
        return (Long) row.get(name);
    }

    /**
     * Two order keys, NULLS LAST, as ascending sorts them.
     */
    private static int compare(final Long a, final Long b) {
        if (a == null || b == null) {
            return a == b ? 0 : a == null ? 1 : -1;
        }
        return a.compareTo(b);
    }

    /**
     * Each row's values by their definition, by id, in the order of {@link #QUERY}'s columns after id.
     */
    private static Map<Long, List<Object>> expected(final List<Map<String, Object>> rows) {
        final var partitions = new HashMap<Long, List<Map<String, Object>>>();
        rows.forEach(row -> partitions.computeIfAbsent(get(row, "k"), _ -> new ArrayList<>()).add(row));
        final var out = new HashMap<Long, List<Object>>();
        for (final var partition : partitions.values()) {
            final var part = new ArrayList<>(partition);
            part.sort(Comparator.<Map<String, Object>, Long>comparing(row -> get(row, "o"), WindowOracleTests::compare)
                    .thenComparing(row -> get(row, "id")));
            final var n = part.size();
            final var o = part.stream().map(row -> get(row, "o")).toList();
            final var v = part.stream().map(row -> get(row, "v")).toList();
            // Each row's peer group by o: its first and last row and the groups before it.
            final var first = new int[n];
            final var last = new int[n];
            final var groups = new int[n];
            for (var i = 0; i < n; i++) {
                final var broken = i == 0 || compare(o.get(i - 1), o.get(i)) != 0;
                first[i] = broken ? i : first[i - 1];
                groups[i] = i == 0 ? 0 : groups[i - 1] + (broken ? 1 : 0);
            }
            for (var i = n - 1; i >= 0; i--) {
                last[i] = i < n - 1 && first[i + 1] == first[i] ? last[i + 1] : i;
            }
            final var max = v.stream().filter(Objects::nonNull).mapToLong(Long::longValue).max();
            // The running sums and counts of the values that are not NULL, row by row.
            final var sums = new long[n + 1];
            final var counts = new long[n + 1];
            for (var i = 0; i < n; i++) {
                sums[i + 1] = sums[i] + (v.get(i) == null ? 0 : v.get(i));
                counts[i + 1] = counts[i] + (v.get(i) == null ? 0 : 1);
            }
            for (var i = 0; i < n; i++) {
                final var values = new ArrayList<Object>();
                values.add((long) i + 1);
                values.add((long) first[i] + 1);
                values.add((long) groups[i] + 1);
                values.add(n > 1 ? (double) first[i] / (n - 1) : 0.0);
                values.add((double) (last[i] + 1) / n);
                values.add(bucket(i, n, 5));
                values.add(counts[last[i] + 1] == 0 ? null : (Object) sums[last[i] + 1]);
                values.add(counts[i + 1]);
                values.add(max.isPresent() ? (Object) max.getAsLong() : null);
                values.add(sum(v, Math.max(0, i - 2), Math.min(n - 1, i + 3)));
                values.add(range(o, v, first, last, i));
                values.add(i >= 2 ? v.get(i - 2) : null);
                values.add(i + 1 < n ? v.get(i + 1) : null);
                final var low = Math.max(0, i - 1);
                final var high = Math.min(n - 1, i + 1);
                values.add(v.get(low));
                values.add(v.get(high));
                values.add(low + 1 <= high ? v.get(low + 1) : null);
                out.put(get(part.get(i), "id"), values);
            }
        }
        return out;
    }

    /**
     * The sum of the values of rows {@code from} to {@code to} that are not NULL, NULL for none.
     */
    private static Long sum(final List<Long> values, final int from, final int to) {
        final var present = values.subList(from, to + 1).stream().filter(Objects::nonNull).toList();
        return present.isEmpty() ? null : present.stream().mapToLong(Long::longValue).sum();
    }

    /**
     * The least value of row {@code i}'s RANGE frame of 2 PRECEDING to 2 FOLLOWING: the rows whose order key is
     * within 2 of the row's, or, for a NULL key, its NULL peers. The rows are in key order, so the frame is the run
     * around the row.
     */
    private static Long range(final List<Long> o, final List<Long> v, final int[] first, final int[] last,
            final int i) {
        final var key = o.get(i);
        var low = first[i];
        var high = last[i];
        if (key != null) {
            while (low > 0 && o.get(low - 1) != null && key - o.get(low - 1) <= 2) {
                low--;
            }
            while (high + 1 < o.size() && o.get(high + 1) != null && o.get(high + 1) - key <= 2) {
                high++;
            }
        }
        Long least = null;
        for (var j = low; j <= high; j++) {
            if (v.get(j) != null && (least == null || v.get(j) < least)) {
                least = v.get(j);
            }
        }
        return least;
    }

    /**
     * NTILE's bucket by its definition: the first {@code size % buckets} buckets hold one row more.
     */
    private static long bucket(final long index, final long size, final long buckets) {
        final var rows = size / buckets;
        final var larger = size % buckets;
        if (rows == 0) {
            return index + 1;
        }
        final var cut = larger * (rows + 1);
        return index < cut ? index / (rows + 1) + 1 : (index - cut) / rows + larger + 1;
    }

    /**
     * {@code engine}'s values of {@link #QUERY} over {@code rows}, by id, a decimal as its whole number.
     */
    private static Map<Long, List<Object>> answers(final EngineOptions options, final List<Map<String, Object>> rows) {
        try (var engine = ok(SQLEngine.open(options))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            final var out = new HashMap<Long, List<Object>>();
            for (final var row : ok(engine.execute(QUERY)).rows()) {
                final var values = new ArrayList<Object>();
                row.values().stream().skip(1).forEach(value -> values.add(value instanceof Decimal decimal
                        ? (Object) Math.round(decimal.toDouble()) : value));
                out.put(get(row, "id"), values);
            }
            return out;
        }
    }

    @Test
    @Timeout(600)
    void testEveryFunctionAgreesWithItsDefinitionInMemoryAndSpilled() throws IOException {
        // A small table, with many rows per order key, and a large one, whose two partitions each spill.
        for (final var table : List.of(rows(7, 3000), rows(11, 120_000))) {
            final var want = expected(table);
            for (final var options : List.of(EngineOptions.defaults(), EngineOptions.builder().threshold(4096)
                    .directory(directory).build())) {
                final var got = answers(options, table);
                assertEquals(want.size(), got.size());
                for (final var entry : want.entrySet()) {
                    assertEquals(entry.getValue(), got.get(entry.getKey()), () -> "id " + entry.getKey()
                            + " at threshold " + options.threshold());
                }
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }
}
