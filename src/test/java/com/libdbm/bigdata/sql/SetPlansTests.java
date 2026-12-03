package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Set operations on the shared operators. UNION is UNION ALL and a hash aggregate;
 * INTERSECT and EXCEPT are a semi or anti join on every column, NULL equal to NULL, over the left branch made
 * distinct by the aggregate. Each gives the multiset an exact computation gives, in memory and spilled, and under a
 * small memory budget partitions rather than fails. The data are random, and the exact computation is the
 * expectation. The ALL forms number each row's copies with ROW_NUMBER and
 * join on the columns and the number, and are checked here too.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SetPlansTests {

    private static final List<String> OPERATIONS = List.of("UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL",
            "EXCEPT", "EXCEPT ALL");
    private final Random random = new Random(155);
    private final List<Map<String, Object>> left = rows(3000);
    private final List<Map<String, Object>> right = rows(2000);
    @TempDir
    Path directory;

    /**
     * How many times each row of {@code table} occurs, each row as {@code a|b}.
     */
    private static Map<String, Integer> counts(final List<Map<String, Object>> table) {
        final var counts = new HashMap<String, Integer>();
        for (final var row : table) {
            counts.merge(row.get("a") + "|" + row.get("b"), 1, Integer::sum);
        }
        return counts;
    }

    private List<Map<String, Object>> rows(final int n) {
        final var out = new ArrayList<Map<String, Object>>(n);
        final var texts = List.of("x", "y", "é");
        for (var i = 0; i < n; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", random.nextInt(8) == 0 ? null : (long) random.nextInt(40));
            row.put("b", random.nextInt(8) == 0 ? null : texts.get(random.nextInt(3)));
            out.add(row);
        }
        return out;
    }

    /**
     * The multiset {@code operation} gives.
     */
    private Map<String, Integer> want(final String operation) {
        final var l = counts(left);
        final var r = counts(right);
        final var keys = new HashSet<>(l.keySet());
        keys.addAll(r.keySet());
        final var out = new HashMap<String, Integer>();
        for (final var key : keys) {
            final int a = l.getOrDefault(key, 0);
            final int b = r.getOrDefault(key, 0);
            final var count = switch (operation) {
                case "UNION" -> 1;
                case "UNION ALL" -> a + b;
                case "INTERSECT" -> a > 0 && b > 0 ? 1 : 0;
                case "INTERSECT ALL" -> Math.min(a, b);
                case "EXCEPT" -> a > 0 && b == 0 ? 1 : 0;
                default -> Math.max(a - b, 0);
            };
            if (count > 0) {
                out.put(key, count);
            }
        }
        return out;
    }

    private SQLEngine open(final EngineOptions.Builder builder) {
        final var engine = ok(SQLEngine.open(builder.directory(directory).build()));
        ok(engine.register("l", ok(Table.rows("l", left))));
        ok(engine.register("r", ok(Table.rows("r", right))));
        return engine;
    }

    @Test
    void testAUNIONUnderA1MBMemoryBudgetAnswers() {
        // INTEGER columns: the inputs fit the budget, their distinct rows do not.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50000; i++) {
            rows.add(Map.of("a", i, "b", i + 7));
        }
        final var schema = new Schema(List.of(Field.of("a", DataType.INT32, true), Field.of("b", DataType.INT32,
                true)));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().memory(1_000_000L).directory(directory)
                .build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows, schema))));
            final var table = ok(engine.execute("SELECT COUNT(*) AS c FROM (SELECT a FROM t UNION SELECT b FROM t) q"));
            assertEquals(List.of(Map.of("c", 50007L)), table.rows());
        }
    }

    /**
     * {@code operation} of l and r at spill threshold {@code spill}, against the exact multiset.
     */
    private void gives(final String operation, final long spill) {
        try (var engine = open(EngineOptions.builder().threshold(spill))) {
            final var table = ok(engine.execute("SELECT a, b FROM l " + operation + " SELECT a, b FROM r"));
            assertEquals(want(operation), counts(table.rows()), operation);
            assertEquals(List.of("a", "b"), table.schema().names());
        }
    }

    @Test
    void testUNION() {
        gives(OPERATIONS.getFirst(), 0);
    }

    @Test
    void testUNIONALL() {
        gives(OPERATIONS.get(1), 0);
    }

    @Test
    void testINTERSECT() {
        gives(OPERATIONS.get(2), 0);
    }

    @Test
    void testINTERSECTALL() {
        gives(OPERATIONS.get(3), 0);
    }

    @Test
    void testEXCEPT() {
        gives(OPERATIONS.get(4), 0);
    }

    @Test
    void testEXCEPTALL() {
        gives(OPERATIONS.get(5), 0);
    }

    @Test
    void testUNIONSpilled() {
        gives(OPERATIONS.getFirst(), 4096);
    }

    @Test
    void testUNIONALLSpilled() {
        gives(OPERATIONS.get(1), 4096);
    }

    @Test
    void testINTERSECTSpilled() {
        gives(OPERATIONS.get(2), 4096);
    }

    @Test
    void testINTERSECTALLSpilled() {
        gives(OPERATIONS.get(3), 4096);
    }

    @Test
    void testEXCEPTSpilled() {
        gives(OPERATIONS.get(4), 4096);
    }

    @Test
    void testEXCEPTALLSpilled() {
        gives(OPERATIONS.get(5), 4096);
    }

    @Test
    void testColumnsOfOneNameAndTypesTheBranchesShare() {
        try (var engine = open(EngineOptions.builder())) {
            // `a, b AS a`: two columns named a, each its own key.
            final var named = ok(engine.execute("SELECT COUNT(*) AS c FROM (SELECT a, b AS a FROM l INTERSECT "
                    + "SELECT a, b FROM r) q"));
            assertEquals(List.of(Map.of("c", (long) want("INTERSECT").size())), named.rows());
            // An integer branch and a decimal branch meet as decimals, and a double branch with both as doubles: 1
            // and 1.0 are one row either way.
            final var merged = ok(engine.execute("SELECT 1 AS v UNION SELECT 1.0 UNION SELECT 2.5 ORDER BY v"));
            assertEquals(List.of(Map.of("v", new Decimal(BigInteger.valueOf(10), 1)),
                    Map.of("v", new Decimal(BigInteger.valueOf(25), 1))), merged.rows());
            final var doubles = ok(engine.execute("SELECT 1 AS v UNION SELECT 1.0e0 UNION SELECT 2.5e0 ORDER BY v"));
            assertEquals(List.of(Map.of("v", 1.0), Map.of("v", 2.5)), doubles.rows());
            assertEquals(0, ok(engine.execute("SELECT 1 AS v EXCEPT ALL SELECT 1.0")).size());
        }
    }

    @Test
    void testROWNUMBERAloneNumbersEachPartitionAcrossBatches() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 9000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("k", i % 3 == 0 ? null : (long) (i % 7));
            row.put("v", (long) i);
            rows.add(row);
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            final var table = ok(engine.execute("SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS n, "
                    + "ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS m FROM t"));
            final var sorted = new ArrayList<>(table.rows());
            sorted.sort(Comparator.comparingLong(row -> (Long) row.get("v")));
            final var seen = new HashMap<Object, Long>();
            for (final var row : sorted) {
                final long n = seen.merge(String.valueOf(row.get("k")), 1L, Long::sum);
                assertEquals(n, row.get("n"), row.toString());
                assertEquals(n, row.get("m"), row.toString());
            }
            assertEquals(9000, sorted.size());
        }
    }
}
