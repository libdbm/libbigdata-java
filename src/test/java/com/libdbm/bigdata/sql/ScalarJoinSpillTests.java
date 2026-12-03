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
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.JoinResidualTests.numbers;
import static com.libdbm.bigdata.sql.JoinResidualTests.side;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A correlated scalar subquery's LEFT join of its groups and the marks of an outer, semi
 * or anti join's ON condition reading both sides, in the style of {@link MarkJoinSpillTests}: past the spill threshold
 * each gives the rows it gives in memory and leaves no spill file; each stops at the deadline and keeps maxSpillBytes.
 */
class ScalarJoinSpillTests {

    /**
     * The thresholds compared against spilling off: 1 byte, 2,048 bytes, and the default.
     */
    private static final List<Long> THRESHOLDS = List.of(1L, 2048L, EngineOptions.THRESHOLD);
    // Keys 40 to 49 of l are in no row of r, so a group is missing as well as found.
    private final Random random = new Random(7);
    private final Table l = side("l", numbers(random, 3000, 50, 7), numbers(random, 3000, 60, 7), 0);
    private final Table r = side("r", numbers(random, 2000, 40, 9), numbers(random, 2000, 30, 9), 10000);
    @TempDir
    Path directory;

    /**
     * {@code n} rows of a key {@code i % mod} and a value {@code i}.
     */
    private static Table keyed(final int n, final int mod) {
        final var columns = new ArrayList<Column>();
        columns.add(ok(IntegerColumn.of("k", DataType.INT64, LongStream.range(0, n).map(i -> i % mod).boxed()
                .toList(), false)));
        columns.add(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, n).boxed().toList(), false)));
        return ok(Table.of("t", columns, new Schema(List.of(Field.of("k", DataType.INT64, false),
                Field.of("v", DataType.INT64, false)))));
    }

    /**
     * The rows of {@code sql} over {@code left} and {@code right} at {@code threshold}, each as text, sorted.
     */
    private List<String> rows(final long threshold, final Table left, final Table right, final String sql) {
        try (var engine = SortSpillTests.engine(threshold, directory)) {
            ok(engine.register("l", left));
            ok(engine.register("r", right));
            final var out = new ArrayList<>(ok(engine.execute(sql)).rows().stream().map(Object::toString).toList());
            Collections.sort(out);
            return out;
        }
    }

    /**
     * Assert {@code sql} gives its in-memory rows at every threshold, leaving no spill file.
     */
    private void matches(final Table left, final Table right, final String sql) throws IOException {
        final var memory = rows(0, left, right, sql);
        for (final var threshold : THRESHOLDS) {
            assertEquals(memory, rows(threshold, left, right, sql), threshold + ": " + sql);
            assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
        }
    }

    @Test
    void testACorrelatedScalarSubqueryMatchesInMemory() throws IOException {
        matches(l, r, "SELECT l.id, (SELECT MAX(r.v) FROM r WHERE r.k = l.k) AS m FROM l");
        // A group missing is COUNT's 0.
        matches(l, r, "SELECT l.id, (SELECT COUNT(*) + 1 FROM r WHERE r.k = l.k AND r.v > 3) AS m FROM l");
        // No aggregate: a group's one value, NULL for none.
        matches(l, r, "SELECT l.id, (SELECT s.v FROM l AS s WHERE s.id = l.id) AS m FROM l");
        matches(l, r, "SELECT l.id FROM l WHERE l.v < (SELECT AVG(r.v) FROM r WHERE r.k = l.k)");
    }

    @Test
    void testAnONSubqueryReadingBothSidesOfAnOuterSemiOrAntiJoinMatchesInMemory() throws IOException {
        final var left = side("l", numbers(random, 400, 20, 7), numbers(random, 400, 60, 7), 0);
        final var right = side("r", numbers(random, 300, 20, 9), numbers(random, 300, 60, 9), 10000);
        matches(left, right, "SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k AND l.v + r.v IN "
                + "(SELECT v FROM r WHERE k < 5)");
        matches(left, right, "SELECT l.id, r.id AS rid FROM l FULL JOIN r ON l.k = r.k AND l.v + r.v NOT IN "
                + "(SELECT v FROM r WHERE k < 5)");
        matches(left, right, "SELECT l.id FROM l ANTI JOIN r ON l.k = r.k AND EXISTS (SELECT 1 FROM r AS s WHERE "
                + "s.k = l.k AND s.v = r.v + 1)");
        matches(left, right, "SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k AND l.v < (SELECT MAX(s.v) "
                + "FROM r AS s WHERE s.k = l.k AND s.id = r.id)");
    }

    @Test
    @Timeout(60)
    void testAScalarJoinStopsAtItsDeadlineLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .unbounded(true).build()))) {
            ok(engine.register("l", keyed(2_000_000, 1000)));
            ok(engine.register("r", keyed(2_000_000, 1000)));
            // The query takes about 155 ms warm, 400 cold (which brought it under 300).
            failsWith(engine.execute("SELECT COUNT(*) FROM l WHERE l.v < (SELECT MAX(r.v) FROM r WHERE r.k = l.k)",
                    new ScanOptions(null, null, null, null, null), Duration.ofMillis(50)), Kind.TIMEOUT);
            // The caller is answered at the deadline; the join may still be unwinding. The next query waits for it.
            ok(engine.execute("SELECT 1 AS one"));
            assertEquals(0, SortSpillTests.files(directory));
        }
    }

    @Test
    void testAScalarJoinAndAnONMarkKeepMaxSpillBytesLeavingNoSpillFiles() throws IOException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            ok(engine.register("l", l));
            ok(engine.register("r", r));
            failsWith(engine.execute("SELECT l.id, (SELECT s.v FROM l AS s WHERE s.id = l.id) AS m FROM l"),
                    Kind.LIMIT, "maxSpillBytes=4096");
            failsWith(engine.execute("SELECT l.id, r.id AS rid FROM l LEFT JOIN r ON l.k = r.k AND l.v + r.v IN "
                    + "(SELECT v FROM r WHERE k < 5)"), Kind.LIMIT, "maxSpillBytes=4096");
            assertEquals(0, SortSpillTests.files(directory));
        }
    }
}
