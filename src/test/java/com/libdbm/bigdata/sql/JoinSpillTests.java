package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalHashJoin;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.JoinResidualTests.brute;
import static com.libdbm.bigdata.sql.JoinResidualTests.expected;
import static com.libdbm.bigdata.sql.JoinResidualTests.ids;
import static com.libdbm.bigdata.sql.JoinResidualTests.less;
import static com.libdbm.bigdata.sql.JoinResidualTests.numbers;
import static com.libdbm.bigdata.sql.JoinResidualTests.pairs;
import static com.libdbm.bigdata.sql.JoinResidualTests.side;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The grace hash join, the block nested loop and the cross join's spill: the grace hash join matches the join in
 * memory, the block nested loop join, skew, the cross join's spill, a join with a shared column name, stopping early
 * closes spill files, nested columns under memory pressure, the build side, multi-key and decimal join keys under
 * spill, and a cancelled JOIN stream leaves no spill files; then partitioned, spilled and skewed joins checked
 * against the nested-loop oracle ({@link JoinResidualTests}). Every engine spills under a {@link TempDir}, and every
 * test that spills checks that no spill file is left. Each join is compared with the same join in memory at several
 * thresholds: 1 byte, a few KB, and the default. Tests over a list of statements or join types are one loop each.
 * Last, blocking joins over hand-made inputs ({@link Inputs}) release what they hold.
 */
class JoinSpillTests {

    /**
     * The thresholds a join is compared at against spilling off: 1 byte, 2,048, and the default.
     */
    private static final List<Long> THRESHOLDS = List.of(1L, 2048L, EngineOptions.THRESHOLD);
    private static final String SELECT = "SELECT l.id, l.k, r.rk, r.rv FROM l";
    private static final String HOT = "SELECT l.k AS lk, l.v AS lv, r.v AS rv FROM l %s JOIN r ON l.k = r.k";
    private static final List<Long> PARTITIONED = List.of(1L, 2048L);
    private final Random correlated = new Random(11);
    private final Table cl = side("l", numbers(correlated, 400, 15, 8), numbers(correlated, 400, 40, 8), 0);

    // join spill
    private final Table cr = side("r", numbers(correlated, 300, 15, 8), numbers(correlated, 300, 40, 8), 1000);
    @TempDir
    Path directory;

    private static Table ints(final String name, final List<String> columns, final List<List<Long>> values,
            final List<Boolean> nullable) {
        final var built = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (var i = 0; i < columns.size(); i++) {
            built.add(ok(IntegerColumn.of(columns.get(i), DataType.INT64, values.get(i), nullable.get(i))));
            fields.add(Field.of(columns.get(i), DataType.INT64, nullable.get(i)));
        }
        return ok(Table.of(name, built, new Schema(fields)));
    }

    /**
     * A table of {@code id}, a key {@code k} that is NULL on about one row in seven, and {@code lv}.
     */
    private static Table left(final int n) {
        final var id = new ArrayList<Long>(n);
        final var k = new ArrayList<Long>(n);
        final var lv = new ArrayList<String>(n);
        var x = 11L;
        for (var i = 0; i < n; i++) {
            x = x * 1103515245 + 12345 & 0x7fffffff;
            id.add((long) i);
            k.add(x % 7 == 0 ? null : x % 40);
            lv.add("l" + x % 5);
        }
        return ok(Table.of("l", List.of(ok(IntegerColumn.of("id", DataType.INT64, id, false)),
                ok(IntegerColumn.of("k", DataType.INT64, k, true)), ok(StringColumn.of("lv", lv, false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64, true),
                        Field.of("lv", DataType.STRING, false)))));
    }

    /**
     * A table of a key {@code rk} that is NULL on about one row in nine, and {@code rv}.
     */
    private static Table right(final int n) {
        final var rk = new ArrayList<Long>(n);
        final var rv = new ArrayList<String>(n);
        var x = 99L;
        for (var i = 0; i < n; i++) {
            x = x * 1103515245 + 12345 & 0x7fffffff;
            rk.add(x % 9 == 0 ? null : x % 50);
            rv.add("r" + x % 6);
        }
        return ok(Table.of("r", List.of(ok(IntegerColumn.of("rk", DataType.INT64, rk, true)),
                ok(StringColumn.of("rv", rv, false))),
                new Schema(List.of(Field.of("rk", DataType.INT64, true),
                        Field.of("rv", DataType.STRING, false)))));
    }

    private static Map<String, Table> sides() {
        return Map.of("l", left(3000), "r", right(2000));
    }

    private static Table sequence(final String name, final String column, final int n, final long base) {
        return ints(name, List.of(column), List.of(LongStream.range(0, n).map(i -> base + i).boxed().toList()),
                List.of(false));
    }

    /**
     * {@code n} rows of key {@code i % mod} and value {@code i}.
     */
    private static Table keyed(final int n, final int mod) {
        return ints("t", List.of("k", "v"), List.of(LongStream.range(0, n).map(i -> i % mod).boxed().toList(),
                LongStream.range(0, n).boxed().toList()), List.of(false, false));
    }

    /**
     * A probe side of {@code keys}: the hot key 0, a key the build lacks (5) and nulls.
     */
    private static Table probe(final List<Long> keys) {
        return ints("t", List.of("k", "v"), List.of(keys, LongStream.range(0, keys.size()).map(i -> 100 + i).boxed()
                .toList()), List.of(true, false));
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static Table decimals(final String name, final List<Long> unscaled, final int scale) {
        return ok(Table.of(name, List.of(ok(ListColumn.of("d", DataType.DECIMAL,
                unscaled.stream().map(BigInteger::valueOf).toList(), false))),
                new Schema(List.of(Field.decimal("d", 10, scale).withNullable(false)))));
    }

    /**
     * The spill files this process holds open, from lsof.
     */
    private static long held() throws IOException {
        final var process = new ProcessBuilder("lsof", "-p", String.valueOf(ProcessHandle.current().pid()))
                .redirectErrorStream(true).start();
        final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        return output.lines().filter(line -> line.contains("spill-")).count();
    }

    private static Table nested(final String name, final String prefix, final int n) {
        final var payload = new ArrayList<Object>(n);
        for (var i = 0; i < n; i++) {
            payload.add(List.of((long) i, (long) i + 1));
        }
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(prefix + "k", DataType.INT64, LongStream.range(0, n)
                .map(i -> n - i).boxed().toList(), false)), ok(ListColumn.of(prefix + "payload", DataType.LIST,
                        payload, true))),
                new Schema(List.of(Field.of(prefix + "k", DataType.INT64, false),
                        Field.nested(prefix + "payload", DataType.LIST,
                                List.of(Field.of("element", DataType.INT64)))))));
    }

    // cross join spill

    private static PhysicalHashJoin join(final PhysicalPlan left, final PhysicalPlan right,
            final LogicalPlan.Join.Type type, final EngineOptions options) {
        return new PhysicalHashJoin(left, right, List.of(new PhysicalHashJoin.Equality(new PhysicalHashJoin.Reference(
                left.schema().fields().getFirst().name(), null), new PhysicalHashJoin.Reference("k", null))), type,
                null, false, options);
    }

    private SQLEngine engine(final long threshold) {
        return SortSpillTests.engine(threshold, directory);
    }

    /**
     * The rows of {@code sql} over {@code tables} at {@code threshold}, each as text, sorted.
     */
    private List<String> rows(final long threshold, final Map<String, Table> tables, final String sql) {
        try (var engine = engine(threshold)) {
            for (final var entry : tables.entrySet()) {
                ok(engine.register(entry.getKey(), entry.getValue()));
            }
            final var out = new ArrayList<>(ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
            Collections.sort(out);
            return out;
        }
    }

    /**
     * Assert {@code sql} gives its in-memory rows at every one of {@code thresholds}, leaving no spill file.
     */
    private void matches(final Map<String, Table> tables, final String sql, final List<Long> thresholds)
            throws IOException {
        final var memory = rows(0, tables, sql);
        for (final var threshold : thresholds) {
            final var spilled = rows(threshold, tables, sql);
            assertEquals(memory.size(), spilled.size(), "row count at " + threshold + " for: " + sql);
            assertEquals(memory, spilled, threshold + ": " + sql);
            assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
        }
    }

    // block nested loop join and skew join

    @Test
    void testInner() throws IOException {
        matches(sides(), SELECT + " JOIN r ON l.k = r.rk", THRESHOLDS);
    }

    @Test
    void testLeft() throws IOException {
        matches(sides(), SELECT + " LEFT JOIN r ON l.k = r.rk", THRESHOLDS);
    }

    @Test
    void testRight() throws IOException {
        matches(sides(), SELECT + " RIGHT JOIN r ON l.k = r.rk", THRESHOLDS);
    }

    @Test
    void testFull() throws IOException {
        matches(sides(), SELECT + " FULL JOIN r ON l.k = r.rk", THRESHOLDS);
    }

    @Test
    void testSemiAntiAndNullAwareAntiMatchInMemory() throws IOException {
        // The semi joins partition their distinct-key sets, and NOT IN's nulls are global.
        final var tables = sides();
        matches(tables, "SELECT l.id FROM l WHERE l.k IN (SELECT rk FROM r)", THRESHOLDS);
        matches(tables, "SELECT l.id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.rk = l.k)", THRESHOLDS);
        matches(tables, "SELECT l.id FROM l WHERE l.k NOT IN (SELECT rk FROM r WHERE rk IS NOT NULL)",
                THRESHOLDS);
        // A NULL on the build side makes NOT IN UNKNOWN for every row, however the build side is partitioned: the
        // left keys under 11 are in no partition's build, and still no row is kept.
        final var nulls = "SELECT l.id FROM l WHERE l.k NOT IN (SELECT CASE WHEN rk > 10 THEN rk END FROM r)";
        matches(tables, nulls, THRESHOLDS);
        for (final var threshold : THRESHOLDS) {
            assertEquals(List.of(), rows(threshold, tables, nulls));
        }
        assertEquals(List.of("{id=0}"), rows(1, Map.of("l", tables.get("l"), "r", tables.get("r")),
                "SELECT l.id FROM l WHERE l.k NOT IN (SELECT rk FROM r WHERE rk > 10) AND l.id = 0"));
    }

    @Test
    void testUSINGKDedupsTheKeyColumnUnderSpill() throws IOException {
        final var keys = LongStream.range(0, 50).boxed().toList();
        final var dim = ok(Table.of("d", List.of(ok(IntegerColumn.of("k", DataType.INT64, keys, false)),
                ok(StringColumn.of("dv", keys.stream().map(i -> "d" + i).toList(), false))),
                new Schema(List.of(Field.of("k", DataType.INT64, false), Field.of("dv", DataType.STRING, false)))));
        final var tables = Map.of("l", left(3000), "d", dim);
        final var sql = "SELECT * FROM l JOIN d USING (k)";
        matches(tables, sql, THRESHOLDS);
        try (var engine = engine(2048)) {
            ok(engine.register("l", left(3000)));
            ok(engine.register("d", dim));
            assertEquals(1, ok(engine.execute(sql)).schema().names().stream().filter("k"::equals).count());
        }
    }

    // join build side

    @Test
    void testBuildSideLargerThanBudgetSpillsToMultiplePartitions() throws IOException {
        matches(sides(), "SELECT l.id, r.rv FROM l JOIN r ON l.k = r.rk", THRESHOLDS);
    }

    @Test
    void testSpillFilesAreCleanedUpAfterTheQuery() throws IOException {
        try (var engine = engine(2048)) {
            ok(engine.register("l", left(3000)));
            ok(engine.register("r", right(2000)));
            ok(engine.execute("SELECT l.id, r.rv FROM l FULL JOIN r ON l.k = r.rk"));
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    // multi-key joins

    @Test
    void testCROSSJOINStaysCorrectInMemoryPath() {
        try (var engine = engine(2048)) {
            ok(engine.register("l", left(50)));
            ok(engine.register("r", right(40)));
            assertEquals(50L * 40, ok(engine.execute("SELECT COUNT(*) AS n FROM l CROSS JOIN r")).column("n")
                    .value().orElseThrow().value(0));
        }
    }

    // decimal join keys

    @Test
    void testCROSSJOINWithASpilledRightSideMatchesInMemory() throws IOException {
        final var tables = Map.of("l", sequence("l", "x", 20, 0), "r", sequence("r", "y", 4000, 1000));
        matches(tables, "SELECT x, y FROM l CROSS JOIN r", THRESHOLDS);
        assertEquals(20 * 4000, rows(2048, tables, "SELECT x, y FROM l CROSS JOIN r").size());
        try (var engine = engine(2048)) {
            for (final var entry : tables.entrySet()) {
                ok(engine.register(entry.getKey(), entry.getValue()));
            }
            try (var batches = engine.stream("SELECT x, y FROM l CROSS JOIN r")) {
                ok(batches.iterator().next());
                assertEquals(1, SortSpillTests.files(directory), "the right side is one run, read per left batch");
            }
        }
    }

    @Test
    void testCROSSJOINStillHonorsMaxOutputRowsUnderSpill() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(2048).directory(directory)
                .maxOutputRows(100L).build()))) {
            ok(engine.register("l", sequence("l", "x", 20, 0)));
            ok(engine.register("r", sequence("r", "y", 4000, 1000)));
            failsWith(engine.execute("SELECT x, y FROM l CROSS JOIN r"), Kind.LIMIT);
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    // spilling a join with a shared column name

    @Test
    void testANestedLoopWithASpilledRightSideMatchesInMemory() throws IOException {
        // A join with no key equality reads its spilled right side again for each left batch.
        final var tables = Map.of("l", sequence("l", "x", 300, 0), "r", sequence("r", "y", 3000, 0));
        for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
            matches(tables, "SELECT x, y FROM l " + type + " JOIN r ON y BETWEEN x * 20 AND x * 20 + 3",
                    THRESHOLDS);
        }
        matches(tables, "SELECT x FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.y > l.x * 10)", THRESHOLDS);
        matches(tables, "SELECT x FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.y > l.x * 10)", THRESHOLDS);
    }

    // stopping early closes spill files

    @Test
    void testHotKeyJoinHitsTheBoundedBlockNestedLoopAndMatchesInMemory() throws IOException {
        // About 1.28 MB under one key, past the 1 MB build floor: 256 KB partitions, re-partitions to the cap, and
        // joins by the block nested loop.
        final var tables = Map.of("l", probe(Arrays.asList(0L, 5L, null)), "r", keyed(80000, 1));
        for (final var type : List.of("INNER", "LEFT")) {
            matches(tables, HOT.formatted(type), List.of(256L << 10));
        }
    }

    @Test
    void testSingleHotKeyPartitionAtTheRecursionCapUsesTheBoundedBlockNestedLoopAndMatchesInMemoryForEveryJoinType()
            throws IOException {
        final var tables = Map.of("l", probe(Arrays.asList(0L, 0L, 0L, 5L, 5L, null, null)), "r", keyed(80000, 1));
        for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
            matches(tables, HOT.formatted(type), List.of(256L << 10));
        }
    }

    // spill / spill files are not leaked on early cancellation

    @Test
    void testSkewedGraceJoinRecursivelyRepartitionsAndMatchesInMemory() throws IOException {
        // About 2.4M rows over 64 keys against 2,000: 75M pairs into a COUNT, so the caps are off.
        final var tables = Map.of("l", keyed(2_400_000, 64), "r", keyed(2000, 64));
        final var sql = "SELECT COUNT(*) AS n FROM l JOIN r ON l.k = r.k";
        final var counts = new ArrayList<Object>();
        for (final var threshold : List.of(0L, 1L << 20)) {
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).directory(directory)
                    .unbounded(true).build()))) {
                for (final var entry : tables.entrySet()) {
                    ok(engine.register(entry.getKey(), entry.getValue()));
                }
                counts.add(ok(engine.execute(sql)).column("n").value().orElseThrow().value(0));
            }
        }
        assertEquals(counts.getFirst(), counts.get(1));
        assertEquals(0, SortSpillTests.files(directory));
    }

    @Test
    void testALeftSideTooLargeToBuildOnIsProbedInstead() throws IOException {
        // 400 left rows estimated smaller than 2000 right rows, but past a 1 KiB threshold: the rows read while
        // building are replayed as the probe side of the usual (spilling) right-side build.
        final var mid = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400; i++) {
            mid.add(row("k", (long) i * 3, "a", "a" + i));
        }
        final var big = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 2000; i++) {
            big.add(row("k", (long) (i / 2), "v", (long) i));
        }
        final var tables = Map.of("mid", ok(Table.rows("mid", mid)), "big", ok(Table.rows("big", big)));
        final var sql = "SELECT * FROM mid m JOIN big b ON m.k = b.k";
        assertEquals(668, rows(0, tables, sql).size());
        matches(tables, sql, List.of(1024L, 1L, EngineOptions.THRESHOLD));
    }

    // nested columns under memory pressure

    @Test
    void testACompositeKeyJoinSurvivesASpill() throws IOException {
        final var o = new ArrayList<Map<String, Object>>();
        final var p = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 500; i++) {
            o.add(row("a", (long) i, "b", (long) (i % 7), "v", "v" + i));
            p.add(row("a", (long) i, "b", (long) (i % 7), "w", "w" + i));
        }
        final var tables = Map.of("o", ok(Table.rows("o", o)), "p", ok(Table.rows("p", p)));
        final var sql = "SELECT COUNT(*) AS n FROM o JOIN p ON o.a = p.a AND o.b = p.b";
        assertEquals(List.of("{n=500}"), rows(256, tables, sql));
        matches(tables, sql, THRESHOLDS);
        matches(tables, "SELECT o.v, p.w FROM o FULL JOIN p ON o.a = p.a AND o.b = p.b AND o.a % 3 = 0",
                THRESHOLDS);
    }

    @Test
    void testADecimalJoinKeySurvivesASpill() throws IOException {
        // t: 1.5, 2.5 (scale 1); u: 1.50, 0.25 (scale 2). Routing and matching key alike, so 1.5 meets 1.50.
        final var tables = Map.of("t", decimals("t", List.of(15L, 25L), 1), "u", decimals("u", List.of(150L, 25L),
                2));
        try (var engine = engine(256)) {
            for (final var entry : tables.entrySet()) {
                ok(engine.register(entry.getKey(), entry.getValue()));
            }
            final var result = ok(engine.execute("SELECT t.d FROM t JOIN u ON t.d = u.d"));
            assertEquals(1, result.size());
            assertEquals(List.of(BigInteger.valueOf(15)), result.column("d").value().orElseThrow().values());
        }
        matches(tables, "SELECT t.d, u.d FROM t FULL JOIN u ON t.d = u.d", THRESHOLDS);
    }

    @Test
    void testSpillingAJoinWithASharedColumnName() throws IOException {
        final var t = new ArrayList<Map<String, Object>>();
        final var u = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 5000; i++) {
            t.add(row("id", (long) i, "v", (long) (i % 7)));
            u.add(row("id", (long) i, "w", (long) (i % 11)));
        }
        final var tables = Map.of("t", ok(Table.rows("t", t)), "u", ok(Table.rows("u", u)));
        for (final var sql : List.of("SELECT * FROM t JOIN u ON t.id = u.id ORDER BY u.w, t.id DESC",
                "SELECT DISTINCT * FROM t JOIN u ON t.id = u.id",
                "SELECT t.id, COUNT(*) AS n FROM t JOIN u ON t.id = u.id GROUP BY t.id")) {
            final var memory = rows(EngineOptions.THRESHOLD, tables, sql);
            assertEquals(5000, memory.size(), sql);
            assertEquals(memory, rows(4096, tables, sql), sql);
            assertEquals(0, SortSpillTests.files(directory), sql);
        }
    }

    @Test
    void testStoppingEarlyClosesSpillFiles() throws IOException {
        long before;
        try {
            before = held();
        } catch (final IOException error) {
            Assumptions.abort("lsof is not available");
            return;
        }
        final var t = new ArrayList<Map<String, Object>>();
        final var u = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 20000; i++) {
            t.add(row("id", (long) i));
            u.add(row("id", (long) i + 5));
        }
        try (var engine = engine(4096)) {
            ok(engine.register("t", ok(Table.rows("t", t))));
            ok(engine.register("u", ok(Table.rows("u", u))));
            for (final var sql : List.of("SELECT id FROM t UNION SELECT id FROM u LIMIT 1",
                    "SELECT id FROM t INTERSECT SELECT id FROM u LIMIT 1",
                    "SELECT id FROM t WHERE id IN (SELECT id FROM u) LIMIT 1",
                    "SELECT t.id FROM t JOIN u ON t.id = u.id LIMIT 1")) {
                assertEquals(1, ok(engine.execute(sql)).size(), sql);
                assertEquals(before, held(), sql);
                assertEquals(0, SortSpillTests.files(directory), sql);
            }
        }
    }

    @Test
    void testCancelledJOINStreamLeavesNoSpillFiles() throws IOException {
        try (var engine = engine(4096)) {
            ok(engine.register("a", SortSpillTests.data(8000)));
            ok(engine.register("b", SortSpillTests.data(8000)));
            try (var batches = engine.stream("SELECT a.id FROM a JOIN b ON a.id = b.id")) {
                ok(batches.iterator().next());
                assertTrue(SortSpillTests.files(directory) > 0, "the join holds its partitions while it is read");
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    void testASpillCapOrADeadlineLeavesNoSpillFiles() throws IOException {
        // A join that fails part way, on the spill cap or at its deadline, deletes its files.
        final var tables = Map.of("a", SortSpillTests.data(8000), "b", SortSpillTests.data(8000));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            for (final var entry : tables.entrySet()) {
                ok(engine.register(entry.getKey(), entry.getValue()));
            }
            failsWith(engine.execute("SELECT a.id FROM a FULL JOIN b ON a.id = b.id"), Kind.LIMIT,
                    "maxSpillBytes=4096");
            failsWith(engine.execute("SELECT a.id FROM a CROSS JOIN b"), Kind.LIMIT, "maxSpillBytes=4096");
            assertEquals(0, SortSpillTests.files(directory));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .unbounded(true).build()))) {
            ok(engine.register("l", keyed(2_000_000, 1000)));
            ok(engine.register("r", keyed(2_000_000, 1000)));
            failsWith(engine.execute("SELECT COUNT(*) FROM l LEFT JOIN r ON l.k = r.k",
                    new ScanOptions(null, null, null, null, null), Duration.ofMillis(300)), Kind.TIMEOUT);
            // The caller is answered at the deadline; the join may still be unwinding. The next query waits for it.
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    // The nested-loop oracle at the spilling thresholds

    private SQLEngine pressured() {
        final var engine = engine(256);
        ok(engine.register("a", nested("a", "a", 400)));
        ok(engine.register("b", nested("b", "b", 400)));
        return engine;
    }

    @Test
    void testORDERBYSpillsAListPayloadAndRoundTripsIt() {
        try (var engine = pressured()) {
            final var result = ok(engine.execute("SELECT * FROM a ORDER BY ak"));
            assertEquals(400, result.size());
            final var first = result.rows().getFirst();
            assertEquals(1L, first.get("ak"));
            assertEquals(List.of(399L, 400L), first.get("apayload"));
        }
    }

    @Test
    void testASortOverAProjectionSpillsAListPayload() {
        // The sort spills the projection's batches, whose schema must carry the list's children.
        try (var engine = pressured()) {
            final var result = ok(engine.execute("SELECT * FROM (SELECT ak, apayload AS p FROM a) s ORDER BY ak"));
            assertEquals(400, result.size());
            assertEquals(List.of(Field.of("element", DataType.INT64)), result.schema().field("p").orElseThrow()
                    .children());
            assertEquals(List.of(399L, 400L), result.rows().getFirst().get("p"));
        }
    }

    // a correlated subquery with a non-equality condition, partitioned

    @Test
    void testUNIONDedupSpillsAListPayloadAndRoundTripsIt() {
        try (var engine = pressured()) {
            final var result = ok(engine.execute("SELECT apayload FROM a UNION SELECT bpayload FROM b"));
            assertEquals(400, result.size()); // identical payloads dedup across the branches
            assertInstanceOf(List.class, result.rows().getFirst().get("apayload"));
        }
    }

    @Test
    void testAGraceJoinCarriesABuildSideListPayload() {
        try (var engine = pressured()) {
            final var result = ok(engine.execute("SELECT ak, bpayload FROM a JOIN b ON a.ak = b.bk"));
            assertEquals(400, result.size());
            assertTrue(result.rows().stream().allMatch(row -> row.get("bpayload") instanceof List<?>),
                    "the payload survives the spilled build side");
        }
    }

    private SQLEngine open(final Table l, final Table r, final long threshold) {
        final var engine = engine(threshold);
        ok(engine.register("l", l));
        ok(engine.register("r", r));
        return engine;
    }

    @Test
    void testEachTypePartitioned() throws IOException {
        // A key equality plus a residual, per join type, partitioned.
        final var random = new Random(7);
        final var l = side("l", numbers(random, 600, 20, 8), numbers(random, 600, 50, 8), 0);
        final var r = side("r", numbers(random, 500, 20, 8), numbers(random, 500, 50, 8), 1000);
        for (final var threshold : PARTITIONED) {
            try (var engine = open(l, r, threshold)) {
                for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                    assertEquals(expected(type, l, r, (lk, lv, rk, rv) -> less(lv, rv)),
                            pairs(engine, type, "l.k = r.k AND l.v < r.v"), threshold + " " + type);
                }
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    private void correlated(final String type, final String where) throws IOException {
        for (final var threshold : PARTITIONED) {
            try (var engine = open(cl, cr, threshold)) {
                assertEquals(expected(type, cl, cr, (lk, lv, rk, rv) -> less(lv, rv)), ids(engine, where),
                        String.valueOf(threshold));
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    void testEXISTSPartitioned() throws IOException {
        correlated("SEMI", "EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v)");
    }

    @Test
    void testNOTEXISTSPartitioned() throws IOException {
        correlated("ANTI", "NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v)");
    }

    @Test
    void testINPartitioned() throws IOException {
        correlated("SEMI", "l.k IN (SELECT r.k FROM r WHERE r.v > l.v)");
    }

    // a join with no equality (nested loop), spilled

    /**
     * NOT IN with such a condition, partitioned, through a mark join.
     */
    @Test
    void testNOTINWithSuchAConditionPartitioned() throws IOException {
        for (final var threshold : PARTITIONED) {
            try (var engine = open(cl, cr, threshold)) {
                assertEquals(JoinResidualTests.notIn(cl, cr), ids(engine, "l.k NOT IN (SELECT r.k FROM r WHERE "
                        + "r.v > l.v)"), String.valueOf(threshold));
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    // a residual on the skew path

    @Test
    void testEachTypeOnEachConditionSpilled() throws IOException {
        final var random = new Random(3);
        final var l = side("l", numbers(random, 150, 10, 9), numbers(random, 150, 60, 9), 0);
        final var r = side("r", numbers(random, 120, 10, 9), numbers(random, 120, 60, 9), 1000);
        final var cases = new HashMap<String, JoinResidualTests.On>();
        cases.put("l.v BETWEEN r.v - 2 AND r.v + 2", (lk, lv, rk, rv) -> lv != null && rv != null && lv >= rv - 2
                && lv <= rv + 2);
        cases.put("l.v < r.v", (lk, lv, rk, rv) -> less(lv, rv));
        cases.put("l.k = r.k OR l.v = r.v", (lk, lv, rk, rv) -> lk != null && lk.equals(rk) || lv != null
                && lv.equals(rv));
        for (final var threshold : PARTITIONED) {
            try (var engine = open(l, r, threshold)) {
                for (final var entry : cases.entrySet()) {
                    for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                        assertEquals(brute(type, l, r, entry.getValue()), pairs(engine, type, entry.getKey()),
                                threshold + " " + type + " ON " + entry.getKey());
                    }
                }
            }
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    // Blocking operators release what they hold: joins of hand-made inputs on j = k

    @Test
    void testAResidualOnTheSkewPath() throws IOException {
        // One hot key of about 1.3 MB on the build side cannot be split by salted repartitioning, so the join
        // reaches its recursion cap and the block nested loop.
        final var r = side("r", Collections.nCopies(80000, 0L), LongStream.range(0, 80000).map(i -> i % 100).boxed()
                .toList(), 100000);
        final var l = side("l", Arrays.asList(0L, 0L, 0L, 5L, null, 0L), Arrays.asList(10L, 99L, 200L, 3L, 4L,
                null), 0);
        try (var engine = open(l, r, 256 << 10)) {
            for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                assertEquals(expected(type, l, r, (lk, lv, rk, rv) -> less(lv, rv)),
                        pairs(engine, type, "l.k = r.k AND l.v < r.v"), type);
            }
            for (final var type : List.of("SEMI", "ANTI")) {
                final var where = (type.equals("ANTI") ? "NOT " : "") + "EXISTS (SELECT 1 FROM r WHERE r.k = l.k "
                        + "AND l.v < r.v)";
                assertEquals(expected(type, l, r, (lk, lv, rk, rv) -> less(lv, rv)), ids(engine, where), type);
            }
        }
        // Build values that differ from block to block, so a left row's pairs pass in some
        // blocks only and its matched bits must be merged across them.
        final var ordered = side("r", Collections.nCopies(80000, 0L), LongStream.range(0, 80000).boxed().toList(),
                100000);
        final var probe = side("l", Arrays.asList(0L, 0L, 0L, 5L, null, 0L), Arrays.asList(10L, 79990L, 40000L, 3L,
                4L, null), 0);
        try (var engine = open(probe, ordered, 256 << 10)) {
            for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                assertEquals(expected(type, probe, ordered, (lk, lv, rk, rv) -> less(rv, lv)),
                        pairs(engine, type, "l.k = r.k AND l.v > r.v"), type);
            }
            for (final var type : List.of("SEMI", "ANTI")) {
                final var where = (type.equals("ANTI") ? "NOT " : "") + "EXISTS (SELECT 1 FROM r WHERE r.k = l.k "
                        + "AND l.v > r.v)";
                assertEquals(expected(type, probe, ordered, (lk, lv, rk, rv) -> less(rv, lv)), ids(engine, where),
                        type);
            }
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    /**
     * A spilled partition of either join, hash or mark, may hold the threshold in memory, but never less than 1 MiB.
     */
    @Test
    void testAPartitionHoldsTheThresholdButNeverLessThanAMebibyte() {
        assertEquals(EngineOptions.PARTITION, EngineOptions.builder().threshold(1000).build().partition());
        assertEquals(8L << 20, EngineOptions.builder().threshold(8L << 20).build().partition());
    }

    @Test
    void testASpilledJoinWhoseInputFailsReturnsItsRuns() {
        // The build side's 5,000 rows pass the 20,000-byte threshold and are partitioned before its input returns
        // an Err.
        final var manager = new MemoryManager(1L << 30, false);
        final var schema = Inputs.schema("k", false);
        final var plan = join(Inputs.feed(0, 10, 1000, Inputs.schema("j", true)), Inputs.failing(schema,
                Inputs.batch(schema, LongStream.range(0, 5000).boxed().toList())), LogicalPlan.Join.Type.INNER,
                EngineOptions.builder().threshold(20000).build());
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            failsWith(Malformed.caught(operator::next), Kind.IO, Inputs.FAILED);
            assertTrue(Inputs.spilled(directory) > 0, "the build side is partitioned");
            operator.close();
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    @Test
    void testABlockNestedLoopGivesItsUnmatchedLeftRowsPastMaxOutputRows() {
        // Every right row has a NULL key, so the partition holding them can never be split by re-partitioning: at
        // the depth cap it takes the block nested loop. The NULL-keyed left rows land with them, match nothing, and
        // come out of its unmatched-left pass. Unmatched-left rows are at most the left input, which maxOutputRows
        // does not hold.
        final var left = Inputs.schema("j", true);
        final var right = Inputs.schema("k", true);
        final var plan = join(Inputs.list(left, List.of(Inputs.batch(left, Collections.nCopies(100, null)))),
                Inputs.list(right, Collections.nCopies(20, Inputs.batch(right, Collections.nCopies(10000, null)))),
                LogicalPlan.Join.Type.LEFT, EngineOptions.builder().threshold(4096).maxOutputRows(10L).build());
        Inputs.run(directory, null, () -> {
            final var operator = plan.execute();
            assertEquals(100L, ok(Inputs.drain(operator)));
            operator.close();
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    @Test
    void testASemiJoinRePartitionsHoldingNoKeySet() {
        // A hard 64 KiB budget the right side's 200,000 distinct keys cannot fit: each partition's key set is denied,
        // dropped and its runs partitioned again. The hook sees, at each re-partition, the keys
        // the set still holds and the memory still reserved: both 0.
        final var manager = new MemoryManager(64 * 1024, true);
        final var plan = join(Inputs.feed(0, 2, 1000), Inputs.feed(0, 40, 5000), LogicalPlan.Join.Type.SEMI,
                EngineOptions.builder().threshold(4096).build());
        final var held = new ArrayList<List<Long>>();
        Inputs.run(directory, manager, () -> {
            try (var operator = plan.execute(keys -> held.add(List.of((long) keys, manager.used())))) {
                assertEquals(2000L, ok(Inputs.drain(operator)));
            }
            assertFalse(held.isEmpty(), "the key set forced a re-partition");
            assertTrue(held.stream().allMatch(List.of(0L, 0L)::equals), held::toString);
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }
}
