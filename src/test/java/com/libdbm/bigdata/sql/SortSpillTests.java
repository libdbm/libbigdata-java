package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.physical.PhysicalSort;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.sql.internal.spill.Spill;
import com.libdbm.bigdata.sql.internal.spill.SpillBudget;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The external sort: spilled ORDER BY (every column type survives the merge, cleanup, cancellation and the
 * {@code maxSpillBytes} cap), a stream cancelled mid-way and a timed-out spilling sort leaving no spill files, a sort
 * forced to spill by the shared memory budget, the session's spill marker made again by a spilling ORDER BY, a sort
 * with more runs than file descriptors, in a child JVM under {@code ulimit -n}, a spilled sort on TIME, and a sort
 * whose input fails mid-spill returning its runs, over a hand-made input ({@link Inputs}). Every
 * engine spills under a {@link TempDir}, and every test that spills checks that no spill file is left. Each query is
 * compared at several thresholds (1 byte, a few KB, the default) with the same query in memory.
 */
class SortSpillTests {

    /**
     * The thresholds a query is compared at against spilling off: a run per batch, a few KB, and the default.
     */
    static final List<Long> THRESHOLDS = List.of(1L, 4096L, EngineOptions.THRESHOLD);

    private static final int ROWS = 8000;

    @TempDir
    Path directory;

    /**
     * The spill files under {@code directory}, at any depth.
     *
     * @param directory the spill directory
     * @return how many there are
     * @throws IOException when the directory cannot be listed
     */
    static long files(final Path directory) throws IOException {
        try (var paths = Files.walk(directory)) {
            return paths.filter(path -> Files.isRegularFile(path) && path.getFileName().toString()
                    .startsWith("spill-")).count();
        }
    }

    /**
     * The spill data: {@code n} rows of a distinct id, an amount, one of 11 categories and a score that
     * is NULL on about one row in nine, from a fixed linear congruential sequence.
     *
     * @param n the rows
     * @return the table, named t
     */
    static Table data(final int n) {
        final var id = new ArrayList<Long>(n);
        final var amount = new ArrayList<Double>(n);
        final var cat = new ArrayList<String>(n);
        final var score = new ArrayList<Double>(n);
        var x = 7919L;
        for (var i = 0; i < n; i++) {
            x = x * 1103515245 + 12345 & 0x7fffffff;
            id.add((long) i);
            amount.add((double) (x % 1000));
            cat.add("cat_" + x % 11);
            score.add(x % 9 == 0 ? null : (double) (x % 500));
        }
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, id, false)),
                ok(FloatColumn.of("amount", DataType.FLOAT64, amount, false)), ok(StringColumn.of("cat", cat, false)),
                ok(FloatColumn.of("score", DataType.FLOAT64, score, true))),
                new Schema(List.of(
                        Field.of("id", DataType.INT64, false), Field.of("amount", DataType.FLOAT64, false),
                        Field.of("cat", DataType.STRING, false), Field.of("score", DataType.FLOAT64, true)))));
    }

    /**
     * An engine spilling past {@code threshold} under {@code directory}; 0 keeps everything in memory.
     *
     * @param threshold the spill threshold
     * @param directory the spill directory
     * @return the engine
     */
    static SQLEngine engine(final long threshold, final Path directory) {
        return ok(SQLEngine.open(EngineOptions.builder().threshold(threshold).directory(directory).build()));
    }

    /**
     * The rows of {@code sql} over {@code table}, each as text, read at {@code threshold}.
     *
     * @param threshold the spill threshold
     * @param directory the spill directory
     * @param table     the table, registered under its name
     * @param sql       the query
     * @return the rows
     */
    static List<String> rows(final long threshold, final Path directory, final Table table, final String sql) {
        try (var engine = engine(threshold, directory)) {
            ok(engine.register(table.name(), table));
            return ok(engine.execute(sql)).rows().stream().map(Object::toString).toList();
        }
    }

    /**
     * Assert {@code sql} over {@code table} gives the rows it gives in memory at every one of {@link #THRESHOLDS},
     * in the same order when {@code ordered}, and leaves no spill file.
     *
     * @param directory the spill directory
     * @param table     the table
     * @param sql       the query
     * @param ordered   whether the order of the rows is compared
     * @throws IOException when the directory cannot be listed
     */
    static void matches(final Path directory, final Table table, final String sql, final boolean ordered)
            throws IOException {
        final var memory = rows(0, directory, table, sql);
        for (final var threshold : THRESHOLDS) {
            final var spilled = rows(threshold, directory, table, sql);
            assertEquals(memory.size(), spilled.size(), "row count at " + threshold + " for: " + sql);
            if (ordered) {
                assertEquals(memory, spilled, threshold + ": " + sql);
            } else {
                assertEquals(memory.stream().sorted().toList(), spilled.stream().sorted().toList(),
                        threshold + ": " + sql);
            }
            assertEquals(0, files(directory), "spill dir not clean: " + sql);
        }
    }

    // spill / ORDER BY (external merge-sort)

    /**
     * The budget data: {@code n} rows of a hashed id and a key of 50 values.
     *
     * @param n the rows
     * @return the table, named t
     */
    static Table budgeted(final int n) {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, LongStream.range(0, n)
                .map(i -> i * 2654435761L & 0x7fffffff).boxed().toList(), false)), ok(IntegerColumn.of("k",
                        DataType.INT64, LongStream.range(0, n).map(i -> i % 50).boxed().toList(), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64, false)))));
    }

    /**
     * The marker of the one session under {@code base}, the engine's.
     */
    static Path marker(final Path base) throws IOException {
        try (var paths = Files.list(base)) {
            return paths.filter(path -> path.getFileName().toString().startsWith(Session.PREFIX)).findFirst()
                    .orElseThrow().resolve(Session.MARKER);
        }
    }

    /**
     * The rows of {@code sql} over the budget data, with a threshold that never trips and a shared memory budget
     * of 4,096 bytes, and whether it spilled: the session's marker, removed first, is made again by a spill write.
     *
     * @param directory the spill directory
     * @param sql       the query
     * @return the rows and whether it spilled
     * @throws IOException when the marker cannot be removed
     */
    static Budgeted budgeted(final Path directory, final String sql) throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(4096L)
                .directory(directory).build()))) {
            ok(engine.register("t", budgeted(ROWS)));
            Files.delete(marker(directory));
            final var rows = ok(engine.execute(sql)).rows().stream().map(Object::toString).toList();
            return new Budgeted(rows, Files.exists(marker(directory)));
        }
    }

    @Test
    void testNumericKeyAscending() throws IOException {
        matches(directory, data(ROWS), "SELECT id, amount FROM t ORDER BY amount ASC, id ASC", true);
    }

    // spill

    @Test
    void testStringKeyDescending() throws IOException {
        matches(directory, data(ROWS), "SELECT id, cat FROM t ORDER BY cat DESC, id ASC", true);
    }

    @Test
    void testNullableKeyNullsPresent() throws IOException {
        matches(directory, data(ROWS), "SELECT id, score FROM t ORDER BY score ASC, id ASC", true);
    }

    // spill / spill files are not leaked on early cancellation

    @Test
    void testMultiColumnMixedDirection() throws IOException {
        matches(directory, data(ROWS), "SELECT cat, amount, id FROM t ORDER BY cat ASC, amount DESC, id ASC", true);
    }

    // A sort's runs are written in bounded batches, so its merge holds one bounded batch a run

    @Test
    void testEveryColumnTypeSurvivesTheMergeTiesInInputOrder() throws IOException {
        final var n = 3000;
        final var b = new ArrayList<Boolean>();
        final var f = new ArrayList<Double>();
        final var s = new ArrayList<String>();
        for (var i = 0; i < n; i++) {
            b.add(i % 5 == 0 ? null : i % 2 == 0);
            f.add(i % 9 == 0 ? null : i / 3.0);
            s.add(i % 11 == 0 ? null : "é" + i);
        }
        final var day = Instant.parse("2020-01-01T00:00:00Z");
        final var second = Instant.parse("2021-01-01T00:00:00Z");
        final var table = ok(Table.of("w", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, LongStream.range(0, n).boxed().toList(), false)),
                ok(IntegerColumn.of("k", DataType.INT64, LongStream.range(0, n).map(i -> i * 7 % 13).boxed()
                        .toList(), false)),
                ok(BoolColumn.of("b", b, true)), ok(FloatColumn.of("f", DataType.FLOAT64, f, true)),
                ok(StringColumn.of("s", s, true)),
                ok(ListColumn.of("m", DataType.DECIMAL, IntStream.range(0, n)
                        .mapToObj(i -> BigInteger.valueOf(i * 25L - 900)).toList(), false)),
                ok(ListColumn.of("dt", DataType.DATE, IntStream.range(0, n)
                        .mapToObj(i -> day.plus(Duration.ofDays(i % 400))).toList(), false)),
                ok(ListColumn.of("ts", DataType.TIMESTAMP, IntStream.range(0, n)
                        .mapToObj(i -> second.plusSeconds(i * 37L)).toList(), false)),
                ok(ListColumn.of("l", DataType.LIST, IntStream.range(0, n)
                        .mapToObj(i -> List.of((long) i, (long) (i % 3))).toList(), true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64, false),
                        Field.of("b", DataType.BOOLEAN, true), Field.of("f", DataType.FLOAT64, true),
                        Field.of("s", DataType.STRING, true), Field.decimal("m", 10, 2).withNullable(false),
                        Field.of("dt", DataType.DATE, false), Field.of("ts", DataType.TIMESTAMP, false),
                        Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64)))))));
        for (final var sql : List.of("SELECT * FROM w ORDER BY k", "SELECT * FROM w ORDER BY s DESC, k",
                "SELECT * FROM w ORDER BY m DESC")) {
            matches(directory, table, sql, true);
        }
    }

    // spill / maxSpillBytes cap

    @Test
    void testSpillFilesAreCleanedUpAfterTheQuery() throws IOException {
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(ROWS)));
            ok(engine.execute("SELECT id FROM t ORDER BY amount, id"));
            ok(engine.execute("SELECT cat, SUM(amount) AS s FROM t GROUP BY cat"));
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testCancelledORDERBYStreamLeavesNoSpillFiles() throws IOException {
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(ROWS)));
            try (var batches = engine.stream("SELECT id, amount FROM t ORDER BY amount, id")) {
                ok(batches.iterator().next());
                assertTrue(files(directory) > 0, "the merge holds its runs while it is read");
            }
            assertEquals(0, files(directory));
        }
    }

    // streaming / executeStream lock and lifecycle

    @Test
    void testASpilledSortsRunsHoldBatchesOfAtMost8192Rows() throws IOException {
        final var n = 300_000;
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("x", DataType.INT64,
                LongStream.range(0, n).map(i -> i * 7919 % n).boxed().toList(), false))),
                new Schema(List.of(Field.of("x", DataType.INT64, false)))));
        final var batches = new ArrayList<Integer>();
        final var schema = new Schema(List.of(Field.of("x", DataType.INT64, true)));
        try (var engine = engine(1L << 20, directory)) {
            ok(engine.register("t", table));
            final var seen = new ArrayList<Long>();
            try (var stream = engine.stream("SELECT x FROM t ORDER BY x")) {
                final var iterator = stream.iterator();
                final var first = ok(iterator.next());
                for (var row = 0; row < first.size(); row++) {
                    seen.add((Long) first.column(0).value(row));
                }
                // The runs are read while the merge holds them, each batch as a merge cursor decodes it.
                try (var paths = Files.walk(directory)) {
                    for (final var path : paths.filter(path -> path.getFileName().toString().startsWith("spill-"))
                            .toList()) {
                        try (var reader = ok(Spill.CODEC.reader(path, schema, Files.size(path)))) {
                            for (var batch = ok(reader.next()); batch.isPresent(); batch = ok(reader.next())) {
                                batches.add(batch.get().rows());
                            }
                        }
                    }
                }
                while (iterator.hasNext()) {
                    final var batch = ok(iterator.next());
                    for (var row = 0; row < batch.size(); row++) {
                        seen.add((Long) batch.column(0).value(row));
                    }
                }
            }
            assertEquals(LongStream.range(0, n).boxed().toList(), seen);
        }
        assertTrue(batches.size() > 1 && batches.stream().allMatch(rows -> rows <= 8192), batches.toString());
        assertEquals(n, batches.stream().mapToInt(Integer::intValue).sum());
    }

    // query deadline

    @Test
    void testATinyCapFailsASpillingQueryFast() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            ok(engine.register("t", data(ROWS)));
            failsWith(engine.execute("SELECT id FROM t ORDER BY amount, id"), Kind.LIMIT, "maxSpillBytes=4096");
            // Partial spill files are cleaned up by the operator's close on the failure.
            assertEquals(0, files(directory));
        }
    }

    // memory budget / global budget forces spilling

    @Test
    void testNullDefaultLeavesSpillingUnbounded() {
        try (var engine = engine(4096, directory)) {
            ok(engine.register("t", data(ROWS)));
            assertEquals(ROWS, ok(engine.execute("SELECT id FROM t ORDER BY amount, id")).size());
        }
    }

    @Test
    void testCancelMidStreamLeavesNoSpillFiles() throws IOException {
        final var spill = Files.createDirectory(directory.resolve("spill"));
        final var csv = Files.writeString(directory.resolve("s.csv"), "id,v\n" + IntStream.range(0, 60000)
                .mapToObj(i -> i + "," + i * 2).collect(Collectors.joining("\n")) + "\n").toAbsolutePath();
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).threshold(64 << 10)
                .directory(spill).build()))) {
            try (var batches = engine.stream("SELECT id FROM '" + csv + "' ORDER BY id")) {
                ok(batches.iterator().next()); // the sort is done: spilled and merging
            }
            assertEquals(0, files(spill));
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testATimedOutSpillingSortLeavesNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).unbounded(true)
                .threshold(1 << 16).build()))) {
            ok(engine.register("b", ok(Table.of("b", List.of(ok(IntegerColumn.of("v", DataType.INT64,
                    LongStream.range(0, 2_000_000).map(i -> i * 7919 % 2000003).boxed().toList(), false))),
                    new Schema(List.of(Field.of("v", DataType.INT64, true)))))));
            failsWith(engine.execute("SELECT v FROM b ORDER BY v", new ScanOptions(null, null, null, null, null),
                    Duration.ofMillis(300)), Kind.TIMEOUT);
            // The caller is answered at the deadline; the sort may still be unwinding. The next query waits for it.
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testORDERBYSpillsUnderTheBudgetAndMatchesInMemory() throws IOException {
        final var sql = "SELECT id FROM t ORDER BY id";
        final var budgeted = budgeted(directory, sql);
        assertTrue(budgeted.spilled(), "budget should have forced a spill");
        assertEquals(rows(0, directory, budgeted(ROWS), sql), budgeted.rows());
        assertEquals(0, files(directory));
    }

    @Test
    void testReservationsAreReleasedSoALaterQueryStillSpills() throws IOException {
        final var sql = "SELECT id FROM t ORDER BY id";
        final var reference = rows(0, directory, budgeted(ROWS), sql);
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(4096L)
                .directory(directory).build()))) {
            ok(engine.register("t", budgeted(ROWS)));
            assertEquals(reference, ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
            // A second run, after the first released its reservations.
            assertEquals(reference, ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
        }
        assertEquals(0, files(directory));
    }

    @Test
    void testALiveSessionThatSpillsReEstablishesItsLiveMarker() throws IOException {
        // A small positive threshold turns spilling on and trips almost at once (0 turns it off).
        try (var engine = engine(1, directory)) {
            final var marker = marker(directory);
            Files.delete(marker); // as a prior sweep would
            ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT64,
                    LongStream.range(0, 5000).map(i -> 5000 - i).boxed().toList(), false))),
                    new Schema(List.of(Field.of("a", DataType.INT64, false)))))));
            ok(engine.execute("SELECT a FROM t ORDER BY a"));
            assertTrue(Files.exists(marker));
        }
    }

    // The spill session marker is recreated, through a spilling ORDER BY

    @Test
    void testMoreRunsThanTheFanInAreMergedInPasses() throws IOException {
        // 70 batches at a 1-byte threshold are 70 runs, past the 64 merged at once: a pass combines them first.
        final var n = 70 * 1024;
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                LongStream.range(0, n).boxed().toList(), false)), ok(
                        IntegerColumn.of("k", DataType.INT64,
                                LongStream.range(0, n).map(i -> i * 7919 % 101).boxed().toList(), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64, false)))));
        final var sql = "SELECT k, id FROM t ORDER BY k DESC";
        assertEquals(rows(0, directory, table, sql), rows(1, directory, table, sql));
        assertEquals(0, files(directory));
        // The pass leaves two runs to merge: the first 64 combined, and the other 6 combined.
        final var catalog = new Catalog();
        catalog.register("t", table);
        final var plan = ok(new QueryPlanner(catalog, EngineOptions.builder().threshold(1).build())
                .plan(ok(new SQLParser().parse(sql))));
        final var session = ok(Session.open(directory, new SpillBudget(Long.MAX_VALUE)));
        final var merged = session.run(() -> {
            try (var operator = plan.execute()) {
                ok(operator.next());
                return files(directory);
            } catch (final IOException error) {
                throw new IllegalStateException(error);
            }
        });
        assertEquals(2, merged);
        ok(session.remove());
    }

    // The merge and the cleanup

    @Test
    void testClosingAfterAPartialReadDeletesTheRunsAndReleasesTheBudget() throws IOException {
        final var catalog = new Catalog();
        catalog.register("t", data(ROWS));
        final var options = EngineOptions.builder().threshold(1).build();
        final var plan = ok(new QueryPlanner(catalog, options).plan(ok(new SQLParser()
                .parse("SELECT id FROM t ORDER BY amount, id"))));
        final var budget = new SpillBudget(Long.MAX_VALUE);
        final var session = ok(Session.open(directory, budget));
        final var held = session.run(() -> {
            try (var operator = plan.execute()) {
                assertEquals(1024, ok(operator.next()).orElseThrow().rows());
                return List.of(budget.used(), files(directory));
            } catch (final IOException error) {
                throw new IllegalStateException(error);
            }
        });
        assertTrue(held.getFirst() > 0, "the runs are charged while they are read");
        assertEquals(8L, held.get(1), "a run per batch");
        assertEquals(0, budget.used());
        assertEquals(0, files(directory));
        ok(session.remove());
    }

    @Test
    void testSpillingOffNeverWritesASpillFile() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(0).memory(1L).strict(true)
                .directory(directory).build()))) {
            ok(engine.register("t", data(ROWS)));
            Files.delete(marker(directory));
            assertEquals(ROWS, ok(engine.execute("SELECT id FROM t ORDER BY amount, id")).size());
            assertFalse(Files.exists(marker(directory)), "no spill was written");
        }
    }

    @Test
    void testASpilledSortKeepsTheSecondaryOrderAcrossTheTie() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        final var expected = new ArrayList<List<Object>>();
        for (var id = 0L; id < 20000; id++) {
            rows.add(Map.of("id", id, "y", id % 5 == 1 ? -0.0 : 0.0));
            expected.add(List.of(id));
        }
        try (var fixture = JoinTests.correctness(EngineOptions.builder().threshold(1024).directory(directory)
                .build())) {
            ok(fixture.register("b", ok(Table.rows("b", rows))));
            assertEquals(expected, JoinTests.values(fixture, "SELECT id FROM b ORDER BY y, id"));
        }
        assertEquals(0, files(directory));
    }

    // One order for -0.0 and NaN, on the correctness tables spilling past 1 KiB

    @Test
    void testASpilledSortOnTIMEMatchesTheInMemorySort() {
        final var n = 6000;
        final var times = IntStream.range(0, n).mapToObj(i -> i % 13 == 0 ? null
                : Duration.ofNanos(i * 7919L % 86_400_000_000L * 1000)).toList();
        final var table = ok(Table.of("w", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, LongStream.range(0, n).boxed().toList(), false)),
                ok(ListColumn.of("t", DataType.TIME, times, true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("t", DataType.TIME, true)))));
        final var sql = "SELECT t FROM w ORDER BY t, id";
        assertEquals(rows(0, directory, table, sql), rows(4096, directory, table, sql));
    }

    // A spilled sort on TIME

    @Test
    @Timeout(180)
    void testASortWithMoreRunsThanFileDescriptorsCompletes() throws IOException, InterruptedException {
        // About 293 sorted runs under a 128-descriptor limit: the merge must not open them all at once.
        final var java = ProcessHandle.current().info().command().orElseThrow();
        final var path = Stream.of(System.getProperty("java.class.path", ""),
                System.getProperty("jdk.module.path", ""))
                .flatMap(entries -> Arrays.stream(entries.split(File.pathSeparator)))
                .filter(entry -> !entry.isEmpty()).collect(Collectors.joining(File.pathSeparator));
        final var outcome = directory.resolve("outcome.txt");
        final var spill = Files.createDirectory(directory.resolve("spill"));
        final var script = "ulimit -n 128 && exec \"$0\" -cp \"$1\" \"$2\" \"$3\" \"$4\"";
        final var process = new ProcessBuilder("sh", "-c", script, java, path, Sorter.class.getName(),
                spill.toString(), outcome.toString())
                .redirectErrorStream(true).redirectOutput(directory.resolve("log.txt").toFile()).start();
        final var code = process.waitFor();
        final var log = Files.readString(directory.resolve("log.txt"));
        assertEquals(0, code, log);
        assertEquals("sorted 300000 0 299999", Files.readString(outcome), log);
    }

    // A sort with more runs than file descriptors completes

    @Test
    void testASortWhoseInputFailsMidSpillReturnsItsRuns() {
        // 5,000 rows pass the 20,000-byte threshold, so the sort spills them before the input fails with an Err.
        final var manager = new MemoryManager(1L << 30, false);
        final var schema = Inputs.schema("k", false);
        final var plan = new PhysicalSort(Inputs.failing(schema, Inputs.batch(schema, LongStream.range(0, 5000)
                .boxed().toList())), List.of(new PhysicalSort.Key(
                        new PhysicalColumnExpression("k", DataType.INT64,
                                null),
                        false, false)),
                EngineOptions.builder().threshold(20000).build());
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            failsWith(Malformed.caught(operator::next), Kind.IO, Inputs.FAILED);
            assertTrue(Inputs.spilled(directory) > 0, "the sorted rows are a run");
            operator.close();
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    /**
     * The rows of a query, each as text, and whether it spilled.
     *
     * @param rows    the rows
     * @param spilled whether a spill file was written
     */
    record Budgeted(List<String> rows, boolean spilled) {
    }

    // Blocking operators release what they hold

    /**
     * The sort {@link #testASortWithMoreRunsThanFileDescriptorsCompletes} runs in a child JVM: 300,000 rows at a
     * 1-byte threshold, about 293 runs, sorted under the spill directory {@code arguments[0]}. It writes {@code sorted
     * <rows> <first> <last>}, or {@code failed <error>}, to {@code arguments[1]}.
     */
    static final class Sorter {

        private Sorter() {
        }

        /**
         * Run the sort.
         *
         * @param arguments the spill directory and the file to write the outcome to
         * @throws IOException when the outcome cannot be written
         */
        static void main(final String[] arguments) throws IOException {
            final var n = 300_000;
            final var x = LongStream.range(0, n).map(i -> i * 7919 % n).boxed().toList();
            final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("x", DataType.INT64, x, false))),
                    new Schema(List.of(Field.of("x", DataType.INT64, false)))));
            final String outcome;
            try (var engine = engine(1, Path.of(arguments[0]))) {
                ok(engine.register("t", table));
                outcome = switch (engine.execute("SELECT x FROM t ORDER BY x",
                        ScanOptions.builder().maxRows(null).build())) {
                    case Ok<Table, ErrorDetails>(var value) -> {
                        final var column = value.column("x").value().orElseThrow().values();
                        yield "sorted " + value.size() + " " + column.getFirst() + " " + column.getLast();
                    }
                    case Err<Table, ErrorDetails>(var error) -> "failed " + error;
                };
            }
            Files.writeString(Path.of(arguments[1]), outcome);
        }
    }
}
