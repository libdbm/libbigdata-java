package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.JoinResidualTests.numbers;
import static com.libdbm.bigdata.sql.JoinResidualTests.side;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The mark join's spill, in the style of {@link JoinSpillTests}: IN, NOT IN (with NULLs on both sides) and EXISTS,
 * correlated or not, past the spill threshold give the rows they give in memory, through the partitions by key, the
 * partitions by value, the re-partitions, the blocks of a hot group and the spilled right side of a mark that compares
 * every pair; each leaves no spill file. A mark stops at the deadline, keeps maxSpillBytes and maxJoinPairs, and,
 * giving one row per input row, is not held to maxOutputRows.
 */
class MarkJoinSpillTests {

    /**
     * The thresholds a mark is compared at against spilling off: 1 byte, 2,048 bytes, and the default.
     */
    private static final List<Long> THRESHOLDS = List.of(1L, 2048L, EngineOptions.THRESHOLD);
    // Keys 40 to 49 and values 30 to 59 of l are in no row of r, so a mark is FALSE or NULL as well as TRUE.
    private final Random random = new Random(5);
    private final Table l = side("l", numbers(random, 3000, 50, 7), numbers(random, 3000, 60, 7), 0);
    private final Table r = side("r", numbers(random, 2000, 40, 9), numbers(random, 2000, 30, 9), 10000);
    @TempDir
    Path directory;

    private static Table ints(final String name, final List<List<Long>> values, final List<Boolean> nullable) {
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        final var names = List.of("k", "v");
        for (var i = 0; i < names.size(); i++) {
            columns.add(ok(IntegerColumn.of(names.get(i), DataType.INT64, values.get(i), nullable.get(i))));
            fields.add(Field.of(names.get(i), DataType.INT64, nullable.get(i)));
        }
        return ok(Table.of(name, columns, new Schema(fields)));
    }

    /**
     * {@code n} rows of a key {@code i % mod} and a value {@code i}.
     */
    private static Table keyed(final int n, final int mod) {
        return ints("t", List.of(LongStream.range(0, n).map(i -> i % mod).boxed().toList(),
                LongStream.range(0, n).boxed().toList()), List.of(false, false));
    }

    /**
     * The rows of {@code sql} over {@code tables} at {@code threshold}, each as text, sorted.
     */
    private List<String> rows(final long threshold, final Map<String, Table> tables, final String sql) {
        try (var engine = SortSpillTests.engine(threshold, directory)) {
            for (final var entry : tables.entrySet()) {
                ok(engine.register(entry.getKey(), entry.getValue()));
            }
            final var out = new ArrayList<>(ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
            Collections.sort(out);
            return out;
        }
    }

    /**
     * The rows of {@code sql} over l and r at {@code threshold}, each as text, in the order given.
     */
    private List<String> ordered(final long threshold, final String sql) {
        try (var engine = SortSpillTests.engine(threshold, directory)) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            return ok(engine.execute(sql)).rows().stream().map(Object::toString).toList();
        }
    }

    /**
     * Assert {@code sql} gives its in-memory rows at every one of {@code thresholds}, leaving no spill file.
     */
    private void matches(final Map<String, Table> tables, final String sql, final List<Long> thresholds)
            throws IOException {
        final var memory = rows(0, tables, sql);
        for (final var threshold : thresholds) {
            assertEquals(memory, rows(threshold, tables, sql), threshold + ": " + sql);
            assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
        }
    }

    private void matches(final String sql) throws IOException {
        matches(Map.of("l", l, "r", r), sql, THRESHOLDS);
    }

    @Test
    void testAnUncorrelatedINAndNOTINWithNULLsOnBothSidesMatchInMemory() throws IOException {
        matches("SELECT l.id, l.v IN (SELECT r.v FROM r) AS m FROM l");
        matches("SELECT l.id, l.v NOT IN (SELECT r.v FROM r) AS m FROM l");
        matches("SELECT l.id, l.v NOT IN (SELECT r.v FROM r WHERE r.v IS NOT NULL) AS m FROM l");
    }

    @Test
    void testACorrelatedINAndNOTINMatchInMemory() throws IOException {
        matches("SELECT l.id, l.v IN (SELECT r.v FROM r WHERE r.k = l.k) AS m FROM l");
        matches("SELECT l.id, l.v NOT IN (SELECT r.v FROM r WHERE r.k = l.k) AS m FROM l");
        matches("SELECT l.id FROM l WHERE l.v NOT IN (SELECT r.v FROM r WHERE r.k = l.k)");
    }

    @Test
    void testEXISTSMatchesInMemory() throws IOException {
        matches("SELECT l.id, EXISTS (SELECT 1 FROM r WHERE r.k = l.k) AS m FROM l");
        matches("SELECT l.id, NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v) AS m FROM l");
        matches("SELECT l.id FROM l WHERE l.v = 3 OR EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v)");
    }

    @Test
    void testAMarkInONORDERBYAndGROUPBYMatchesInMemory() throws IOException {
        // A subquery in ON, ORDER BY and GROUP BY is marked as in WHERE.
        matches("SELECT l.id, r.id AS rid FROM l JOIN r ON l.k = r.k AND l.v IN (SELECT v FROM r WHERE r.k = l.k) "
                + "WHERE r.id < 10100");
        matches("SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k AND r.v NOT IN (SELECT v FROM l) "
                + "WHERE l.id < 300");
        final var sorted = "SELECT l.id, l.v FROM l ORDER BY l.v IN (SELECT r.v FROM r WHERE r.k = l.k), l.id";
        matches(sorted);
        assertEquals(ordered(0, sorted), ordered(1, sorted));
        matches("SELECT l.k, COUNT(*) AS n FROM l GROUP BY l.k ORDER BY l.k NOT IN (SELECT r.k FROM r), l.k");
        matches("SELECT l.v IN (SELECT r.v FROM r WHERE r.k = l.k) AS g, COUNT(*) AS n FROM l GROUP BY "
                + "l.v IN (SELECT r.v FROM r WHERE r.k = l.k)");
    }

    @Test
    void testAMarkThatComparesEveryPairMatchesInMemory() throws IOException {
        // No equality relates the two sides: the right side is buffered or spilled to one run and read per batch.
        final var small = Map.of("l", side("l", numbers(random, 500, 40, 7), numbers(random, 500, 60, 7), 0),
                "r", side("r", numbers(random, 400, 40, 9), numbers(random, 400, 60, 9), 10000));
        matches(small, "SELECT l.id, EXISTS (SELECT 1 FROM r WHERE r.v > l.v + 50) AS m FROM l", THRESHOLDS);
    }

    @Test
    void testAHotGroupAtTheRepartitionCapIsMarkedInBlocksAndMatchesInMemory() throws IOException {
        // About 1.28 MB under one key, past the 1 MB partition floor: re-partitioned to the cap, then marked in blocks.
        final var probe = ints("t", List.of(Arrays.asList(0L, 0L, 5L, null), List.of(100L, 79_990L, 101L, 102L)),
                List.of(true, false));
        final var tables = Map.of("l", probe, "r", keyed(80000, 1));
        final var thresholds = List.of(256L << 10);
        matches(tables, "SELECT l.k, l.v, EXISTS (SELECT 1 FROM r WHERE r.k = l.k AND r.v > l.v) AS m FROM l",
                thresholds);
        matches(tables, "SELECT l.k, l.v, l.v NOT IN (SELECT r.v FROM r WHERE r.k = l.k) AS m FROM l", thresholds);
        matches(tables, "SELECT l.k, l.v, l.v IN (SELECT r.v + 1 FROM r) AS m FROM l", thresholds);
    }

    @Test
    @Timeout(60)
    void testAMarkStopsAtItsDeadlineLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .unbounded(true).build()))) {
            ok(engine.register("l", keyed(2_000_000, 1000)));
            ok(engine.register("r", keyed(2_000_000, 1000)));
            failsWith(engine.execute("SELECT COUNT(*) FROM l WHERE l.v < 0 OR l.v IN (SELECT r.v FROM r WHERE "
                    + "r.k = l.k)", new ScanOptions(null, null, null, null, null), Duration.ofMillis(300)),
                    Kind.TIMEOUT);
            // The caller is answered at the deadline; the mark may still be unwinding. The next query waits for it.
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    void testAMarkKeepsMaxSpillBytesLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT l.id, l.v IN (SELECT r.v FROM r WHERE r.k = l.k) AS m FROM l"),
                    Kind.LIMIT, "maxSpillBytes=4096");
            failsWith(engine.execute("SELECT l.id, EXISTS (SELECT 1 FROM r WHERE r.v > l.v) AS m FROM l"),
                    Kind.LIMIT, "maxSpillBytes=4096");
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    void testAMarkThatComparesEveryPairKeepsMaxJoinPairs() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxJoinPairs(1000L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT l.id, EXISTS (SELECT 1 FROM r WHERE r.v > l.v) AS m FROM l"),
                    Kind.LIMIT, "A join compared more than 1000 pairs against its ON condition (maxJoinPairs)");
        }
    }

    @Test
    void testAMarkGivesOneRowPerInputRowPastMaxOutputRows() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(10L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            final var counted = ok(engine.execute("SELECT COUNT(*) AS n FROM l WHERE l.v IN (SELECT r.v FROM r WHERE "
                    + "r.k = l.k) OR l.v IS NULL"));
            final var expected = ok(engine.execute("SELECT COUNT(*) AS n FROM l WHERE l.v IS NULL OR EXISTS (SELECT 1 "
                    + "FROM r WHERE r.k = l.k AND r.v = l.v)"));
            assertEquals(expected.rows(), counted.rows());
        }
    }

    @Test
    void testAMarkOverBothSidesOfAnONMatchesInMemoryStreamed() throws IOException {
        // A subquery of a LEFT JOIN's ON that reads both sides is marked, or its scalar value
        // joined, over each batch of pairs as the join is read, so a stream, which reads outside the spill session,
        // must still spill under it.
        for (final var sql : List.of("SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k AND l.v + r.v IN "
                + "(SELECT x.v FROM r x) WHERE l.id < 300",
                "SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k "
                        + "AND l.v < (SELECT MAX(x.v) FROM r x WHERE x.k = r.v) WHERE l.id < 300")) {
            final var memory = rows(0, Map.of("l", l, "r", r), sql);
            try (var engine = SortSpillTests.engine(1, directory)) {
                ok(engine.register("l", l));
                ok(engine.register("r", r));
                final var streamed = new ArrayList<String>();
                try (var batches = engine.stream(sql)) {
                    batches.forEach(batch -> ok(batch).rows().forEach(row -> streamed.add(row.toString())));
                }
                Collections.sort(streamed);
                assertEquals(memory, streamed, sql);
            }
            assertEquals(0, SortSpillTests.files(directory), sql);
        }
    }
}
