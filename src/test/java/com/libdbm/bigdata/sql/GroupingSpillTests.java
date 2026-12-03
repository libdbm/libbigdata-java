package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.MemoryManager;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.expression.Builtin;
import com.libdbm.bigdata.sql.internal.expression.Functions;
import com.libdbm.bigdata.sql.internal.expression.PhysicalAggregateExpression;
import com.libdbm.bigdata.sql.internal.expression.PhysicalColumnExpression;
import com.libdbm.bigdata.sql.internal.physical.PhysicalAggregate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.sql.SortSpillTests.files;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each grouping set's table spills under the budget through the aggregate's partitions and answers as
 * in memory, as the UNION ALL of one plain GROUP BY per set; the DISTINCT budget, the deadline and a cancelled stream
 * as the plain aggregate has them (in the style of {@link AggregateSpillTests}); and no file and no reservation after
 * close. Every engine spills under a {@link TempDir}, and every test that spills checks that no spill file is left.
 */
@Timeout(120)
class GroupingSpillTests {

    private static final int N = 20000;

    @TempDir
    Path directory;

    /**
     * {@code n} rows: {@code g} of 40 values (some NULL), {@code h} of 3,000, {@code s} of four and {@code v}.
     */
    private static Table table(final int n) {
        final var texts = List.of("a", "b", "é", "");
        final var rows = new ArrayList<Map<String, Object>>(n);
        for (var i = 0L; i < n; i++) {
            final var row = new HashMap<String, Object>();
            row.put("g", i % 19 == 0 ? null : i * 7 % 40);
            row.put("h", i * 7919 % 3000);
            row.put("s", texts.get((int) (i * 31 % 4)));
            row.put("v", i % 100);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * ROLLUP (k) by hand: the set of k, then the set of none, with the set's number.
     */
    private static PhysicalAggregate rollup(final PhysicalPlan input, final long threshold) {
        return new PhysicalAggregate(input, List.of(new PhysicalColumnExpression("k", DataType.INT64, null)),
                List.of(new PhysicalAggregateExpression("COUNT", null, false, null,
                        Builtin.Signature.of(DataType.INT64)),
                        new PhysicalAggregateExpression(Functions.GROUPING_SET,
                                null, false, null, Builtin.Signature.of(DataType.INT64))),
                List.of("c", "s"),
                List.of(List.of(0), List.of()), EngineOptions.builder().threshold(threshold).build());
    }

    /**
     * At a 1 KiB threshold the partitions hold a 1 MiB floor, which the sets of {@code h} pass.
     */
    private SQLEngine tight() {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1024).directory(directory).build()));
        ok(engine.register("t", table(N)));
        return engine;
    }

    @ParameterizedTest(name = "{0} spills and answers as a union of plain groupings")
    @CsvSource(delimiter = ';', value = {
            "ROLLUP (g, h); g, h; SELECT g, h, COUNT(*), SUM(v), 0 FROM t GROUP BY g, h UNION ALL "
                    + "SELECT g, NULL, COUNT(*), SUM(v), 1 FROM t GROUP BY g UNION ALL "
                    + "SELECT NULL, NULL, COUNT(*), SUM(v), 3 FROM t",
            "CUBE (g, h); g, h; SELECT g, h, COUNT(*), SUM(v), 0 FROM t GROUP BY g, h UNION ALL "
                    + "SELECT g, NULL, COUNT(*), SUM(v), 1 FROM t GROUP BY g UNION ALL "
                    + "SELECT NULL, h, COUNT(*), SUM(v), 2 FROM t GROUP BY h UNION ALL "
                    + "SELECT NULL, NULL, COUNT(*), SUM(v), 3 FROM t",
            "GROUPING SETS ((h, s), (h), ()); h, s; SELECT h, s, COUNT(*), SUM(v), 0 FROM t GROUP BY h, s UNION ALL "
                    + "SELECT h, NULL, COUNT(*), SUM(v), 1 FROM t GROUP BY h UNION ALL "
                    + "SELECT NULL, NULL, COUNT(*), SUM(v), 3 FROM t"})
    void testEachSetSpillsAndAnswersAsAUnionOfPlainGroupings(final String sets, final String keys,
            final String union) throws IOException {
        final var sql = "SELECT " + keys + ", COUNT(*), SUM(v), GROUPING(" + keys + ") FROM t GROUP BY " + sets;
        try (var roomy = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).build()));
                var engine = tight()) {
            ok(roomy.register("t", table(N)));
            final var want = GroupingPassTests.answer(roomy, union);
            assertEquals(want, GroupingPassTests.answer(roomy, sql), sets);
            try (var batches = engine.stream(sql)) {
                ok(batches.iterator().next());
                assertTrue(files(directory) > 0, "the sets' partitions are on disk while they are aggregated");
            }
            assertEquals(0, files(directory));
            assertEquals(want, GroupingPassTests.answer(engine, sql), sets + ", spilled");
        }
        assertEquals(0, files(directory));
    }

    /**
     * The tables of keys share a partition's groups and bytes: 4,000 keys, or 300 keys of 1,000
     * characters, fit one table, but not two sharing it.
     */
    @Test
    void testTheSetsTablesShareAPartition() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 4000; i++) {
            rows.add(Map.of("k", i, "w", (i < 300 ? "w" : "v").repeat(1000) + i % 300));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1024).memory(1L << 34)
                .directory(directory).build()))) {
            ok(engine.register("t", ok(Table.rows("t", rows))));
            for (final var key : List.of("k", "w")) {
                final var filter = key.equals("w") ? " WHERE k < 300" : "";
                try (var batches = engine.stream("SELECT " + key + ", COUNT(*) AS n FROM t" + filter + " GROUP BY "
                        + key)) {
                    ok(batches.iterator().next());
                    assertEquals(0, files(directory), "one table holds them");
                }
                try (var batches = engine.stream("SELECT " + key + ", COUNT(*) AS n FROM t" + filter + " GROUP BY "
                        + "GROUPING SETS ((" + key + "), (" + key + "))")) {
                    ok(batches.iterator().next());
                    assertTrue(files(directory) > 0, "two tables sharing a partition do not hold them");
                }
                assertEquals(0, files(directory));
            }
        }
    }

    @Test
    void testADISTINCTAggregateOverSpilledSetsAnswersAsInMemory() throws IOException {
        final var sql = "SELECT g, h, COUNT(DISTINCT s) AS d, MAX(v) AS m FROM t GROUP BY ROLLUP (g, h) "
                + "HAVING GROUPING(g, h) < 3";
        try (var roomy = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).build()));
                var engine = tight()) {
            ok(roomy.register("t", table(N)));
            assertEquals(GroupingPassTests.answer(roomy, sql), GroupingPassTests.answer(engine, sql));
        }
        assertEquals(0, files(directory));
    }

    /**
     * One DISTINCT budget across every set's table, as across a plain aggregate's groups and partitions.
     */
    @Test
    void testTheDistinctBudgetHoldsAcrossTheSets() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(100L).directory(directory)
                .build()))) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 60; i++) {
                rows.add(Map.of("c", i % 2, "x", i));
            }
            ok(engine.register("t", ok(Table.rows("t", rows))));
            // 60 values in one set fit; the same 60 in each of two sets do not.
            ok(engine.execute("SELECT c, COUNT(DISTINCT x) AS d FROM t GROUP BY c, x"));
            ok(engine.execute("SELECT c, COUNT(DISTINCT x) AS d FROM t GROUP BY GROUPING SETS ((c))"));
            failsWith(engine.execute("SELECT c, COUNT(DISTINCT x) AS d FROM t GROUP BY ROLLUP (c)"), Kind.LIMIT,
                    "An aggregate holds more than maxOutputRows=100 values across all groups");
        }
    }

    @Test
    void testACancelledStreamOfSpilledSetsLeavesNoSpillFiles() throws IOException {
        try (var engine = tight()) {
            try (var batches = engine.stream("SELECT g, h, COUNT(*) AS n FROM t GROUP BY CUBE (g, h)")) {
                ok(batches.iterator().next());
                assertTrue(files(directory) > 0, "the partitions are on disk while they are aggregated");
            }
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testATimedOutSpillingAggregateOfSetsLeavesNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).unbounded(true)
                .threshold(1 << 16).build()))) {
            ok(engine.register("b", ok(Table.of("b", List.of(ok(IntegerColumn.of("v", DataType.INT64,
                    LongStream.range(0, 2_000_000).map(i -> i * 7919 % 2000003).boxed().toList(), false))),
                    new Schema(List.of(Field.of("v", DataType.INT64, true)))))));
            failsWith(engine.execute("SELECT v, v % 7 AS w, COUNT(*) AS n FROM b GROUP BY CUBE (v, v % 7)",
                    new ScanOptions(null, null, null, null, null), Duration.ofMillis(300)), Kind.TIMEOUT);
            // The caller is answered at the deadline; the aggregate may still be unwinding. The next query waits.
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, files(directory));
        }
    }

    @Test
    void testAFailingInputLeavesNoReservationAndNoFileAfterClose() {
        final var manager = new MemoryManager(1L << 30, false);
        final var schema = Inputs.schema("k", false);
        // More keys than the set's table holds past the 1 MiB floor.
        final var plan = rollup(Inputs.failing(schema, Inputs.batch(schema, LongStream.range(0, 20000).boxed()
                .toList())), 20000);
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            failsWith(Malformed.caught(operator::next), Kind.IO, Inputs.FAILED);
            assertTrue(manager.used() > 0, "the groups are reserved");
            assertTrue(Inputs.spilled(directory) > 0, "the groups past the table's cap are spilled");
            operator.close();
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    @Test
    void testADrainedAggregateOfSetsLeavesNoReservationAndNoFileAfterClose() {
        final var manager = new MemoryManager(1L << 30, false);
        final var plan = rollup(Inputs.feed(0, 20, 1000), 20000);
        Inputs.run(directory, manager, () -> {
            final var operator = plan.execute();
            // Every key once in its set, and one row for the set of none.
            assertEquals(20001L, ok(Inputs.drain(operator)));
            operator.close();
            assertEquals(0, manager.used());
            assertEquals(0, Inputs.spilled(directory));
            return null;
        });
    }

    /**
     * The exit code and outcome of {@code sql} in a child JVM under {@code ulimit -n limit}.
     */
    private String child(final String sql, final int limit) throws IOException, InterruptedException {
        final var java = ProcessHandle.current().info().command().orElseThrow();
        final var path = Stream.of(System.getProperty("java.class.path", ""),
                System.getProperty("jdk.module.path", ""))
                .flatMap(entries -> Arrays.stream(entries.split(File.pathSeparator)))
                .filter(entry -> !entry.isEmpty()).collect(Collectors.joining(File.pathSeparator));
        final var outcome = directory.resolve("outcome-" + limit + ".txt");
        Files.deleteIfExists(outcome);
        final var spill = Files.createDirectories(directory.resolve("spill-" + limit));
        final var script = "ulimit -n " + limit + " && exec \"$0\" -cp \"$1\" \"$2\" \"$3\" \"$4\" \"$5\"";
        final var log = directory.resolve("log-" + limit + ".txt");
        final var process = new ProcessBuilder("sh", "-c", script, java, path, Child.class.getName(),
                spill.toString(), outcome.toString(), sql).redirectErrorStream(true).redirectOutput(log.toFile())
                .start();
        final var code = process.waitFor();
        return code + " " + (Files.exists(outcome) ? Files.readString(outcome) : Files.readString(log));
    }

    @Test
    @Timeout(300)
    void testACUBEThatSpillsEverySetAnswersUnderALimitOfOpenFiles() throws IOException, InterruptedException {
        final var sql = "SELECT a, b, c, d, COUNT(*) AS n FROM t GROUP BY CUBE (a, b, c, d)";
        // 15 keyed sets: 240 spill files open at once when each set opens its 16.
        final var unlimited = child(sql, 65536);
        assertTrue(unlimited.startsWith("0 rows "), unlimited);
        assertEquals(unlimited, child(sql, 128));
    }

    // The sets of a spilling CUBE share one spill, so its open files do not grow with the sets

    /**
     * A query over four keys of 5,000 values, run in a child JVM: the spill directory, the outcome file, the SQL.
     */
    static final class Child {

        private Child() {
        }

        static void main(final String[] arguments) throws IOException {
            final var n = 40_000;
            final var names = List.of("a", "b", "c", "d");
            final var columns = names.stream().map(name -> (Column) ok(IntegerColumn.of(name, DataType.INT64,
                    LongStream.range(0, n).map(i -> i * (name.charAt(0) * 31L) % 5000).boxed().toList(), false)))
                    .toList();
            final var table = ok(Table.of("t", columns, new Schema(names.stream()
                    .map(name -> Field.of(name, DataType.INT64, false)).toList())));
            final String outcome;
            try (var engine = SortSpillTests.engine(1, Path.of(arguments[0]))) {
                ok(engine.register("t", table));
                outcome = switch (engine.execute(arguments[2], ScanOptions.builder().maxRows(null).build())) {
                    case Ok<Table, ErrorDetails>(var value) -> "rows " + value.size() + " sum " + value.rows().stream()
                            .mapToLong(row -> (Long) row.get("n")).sum();
                    case Err<Table, ErrorDetails>(var error) -> "failed " + error;
                };
            }
            Files.writeString(Path.of(arguments[1]), outcome);
        }
    }
}
