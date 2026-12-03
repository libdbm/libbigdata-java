package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Set operations' partitioned spill: each operation spilled, a decimal scale reconciliation that survives a spill,
 * the ALL forms (INTERSECT ALL and EXCEPT ALL), whose counts must hold across partitions, and the outcomes for
 * thresholds too small for a key. Every engine spills under a {@link TempDir},
 * and every test that spills checks that no spill file is left. Each operation is compared with the same operation
 * in memory at a few KB and at the default threshold.
 */
class SetOperationSpillTests {

    /**
     * The thresholds an operation is compared at against spilling off: 2,048 bytes, 4 KB and the default.
     */
    private static final List<Long> THRESHOLDS = List.of(2048L, 4096L, EngineOptions.THRESHOLD);

    @TempDir
    Path directory;

    /**
     * A table of {@code a} (mod {@code mod}), {@code b} (one of seven) and {@code c} (NULL on about one row
     * in thirteen), from a linear congruential sequence seeded with {@code seed}.
     */
    private static Table data(final String name, final int n, final long seed, final int mod) {
        final var a = new ArrayList<Long>(n);
        final var b = new ArrayList<String>(n);
        final var c = new ArrayList<Long>(n);
        var x = seed;
        for (var i = 0; i < n; i++) {
            x = x * 1103515245 + 12345 & 0x7fffffff;
            a.add(x % mod);
            b.add("v_" + x % 7);
            c.add(x % 13 == 0 ? null : x % 50);
        }
        return table(name, a, b, c);
    }

    private static Table table(final String name, final List<Long> a, final List<String> b, final List<Long> c) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("a", DataType.INT64, a, false)),
                ok(StringColumn.of("b", b, false)), ok(IntegerColumn.of("c", DataType.INT64, c, true))),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.STRING, false),
                        Field.of("c", DataType.INT64, true)))));
    }

    private static Map<String, Table> inputs() {
        return Map.of("t1", data("t1", 6000, 7919, 800), "t2", data("t2", 6000, 104729, 800));
    }

    private static String sql(final String operation) {
        return "SELECT a, b, c FROM t1 " + operation + " SELECT a, b, c FROM t2";
    }

    /**
     * A table of {@code n} rows of only {@code variants} distinct rows.
     */
    private static Table dup(final String name, final int n, final int variants) {
        final var a = LongStream.range(0, n).map(i -> i % variants).boxed().toList();
        return table(name, a, a.stream().map(i -> "v_" + i).toList(), a);
    }

    /**
     * 3,000 rows of {@code v}, {@code i % mod}.
     */
    private static Table numbers(final String name, final int mod) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, 3000)
                .map(i -> i % mod).boxed().toList(), false))), new Schema(List.of(Field.of("v", DataType.INT64,
                        false)))));
    }

    // set operations / spill

    private static void register(final SQLEngine engine, final Map<String, Table> tables) {
        for (final var entry : tables.entrySet()) {
            ok(engine.register(entry.getKey(), entry.getValue()));
        }
    }

    private static Table decimals(final String name, final List<Long> unscaled, final int scale) {
        return ok(Table.of(name, List.of(ok(ListColumn.of("d", DataType.DECIMAL,
                unscaled.stream().map(BigInteger::valueOf).toList(), false))),
                new Schema(List.of(Field.decimal("d", 10, scale).withNullable(false)))));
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
     * Assert {@code sql} gives its in-memory rows at each of {@code thresholds}, leaving no spill file.
     */
    private void matches(final Map<String, Table> tables, final String sql, final List<Long> thresholds)
            throws IOException {
        final var memory = rows(0, tables, sql);
        for (final var threshold : thresholds) {
            assertEquals(memory, rows(threshold, tables, sql), threshold + ": " + sql);
            assertEquals(0, SortSpillTests.files(directory), "spill dir not clean: " + sql);
        }
    }

    @Test
    void testUNIONDistinctSpillsAndMatchesMemory() throws IOException {
        matches(inputs(), sql("UNION"), THRESHOLDS);
    }

    @Test
    void testUNIONALLStreamsNoSpillAndMatchesMemory() throws IOException {
        matches(inputs(), sql("UNION ALL"), THRESHOLDS);
    }

    @Test
    void testINTERSECTSpillsAndMatchesMemory() throws IOException {
        matches(inputs(), sql("INTERSECT"), THRESHOLDS);
    }

    @Test
    void testEXCEPTSpillsAndMatchesMemory() throws IOException {
        matches(inputs(), sql("EXCEPT"), THRESHOLDS);
    }

    @Test
    void testDuplicateHeavyUNIONINTERSECTEXCEPTStayBoundedAndCorrect() throws IOException {
        // Many rows, few distinct ones: a partition holds one key per distinct row, so it stays small.
        final var tables = Map.of("t1", dup("t1", 20000, 3), "t2", dup("t2", 20000, 5));
        for (final var operation : List.of("UNION", "INTERSECT", "EXCEPT")) {
            matches(tables, sql(operation), List.of(512L));
        }
    }

    @Test
    void testHighCardinalityUNIONForcesRecursiveRePartition() throws IOException {
        final var tables = Map.of("t1", data("t1", 6000, 7919, 100000), "t2", data("t2", 6000, 104729, 100000));
        matches(tables, sql("UNION"), List.of(1024L));
    }

    @Test
    void testTheALLFormsKeepTheirCountsAcrossPartitions() throws IOException {
        // min(m, n) and max(m - n, 0) copies, each row's copies in one partition.
        final var tables = Map.of("t1", dup("t1", 20000, 3), "t2", dup("t2", 9000, 5));
        for (final var operation : List.of("INTERSECT ALL", "EXCEPT ALL")) {
            matches(tables, sql(operation), List.of(512L, 2048L));
            matches(inputs(), sql(operation), THRESHOLDS);
        }
        assertEquals(5400, rows(512, tables, sql("INTERSECT ALL")).size()); // 1,800 copies of each of 3 rows
        assertEquals(20000 - 5400, rows(512, tables, sql("EXCEPT ALL")).size());
    }

    @Test
    void testAThresholdTooSmallForAKeyAnswers() throws IOException {
        // The aggregate and the semi and anti joins hold at least 1 MiB in a partition, so every threshold answers.
        final var tables = Map.of("a", numbers("a", 1000), "b", numbers("b", 700));
        try (var engine = SortSpillTests.engine(1, directory)) {
            register(engine, tables);
            assertEquals(9000, ok(engine.execute("SELECT v FROM a JOIN b USING (v)")).size());
            assertEquals(2100, ok(engine.execute("SELECT v FROM a WHERE v IN (SELECT v FROM b)")).size());
        }
        for (final var threshold : List.of(1L, 64L, 200L, 512L, 2048L)) {
            try (var engine = SortSpillTests.engine(threshold, directory)) {
                register(engine, tables);
                assertEquals(1000, ok(engine.execute("SELECT v FROM a UNION SELECT v FROM b")).size());
                assertEquals(700, ok(engine.execute("SELECT v FROM a INTERSECT SELECT v FROM b")).size());
                assertEquals(300, ok(engine.execute("SELECT v FROM a EXCEPT SELECT v FROM b")).size());
            }
        }
        assertEquals(0, SortSpillTests.files(directory));
    }

    // set operations / decimal scale reconciliation

    @Test
    void testAFailureOrACancelledStreamLeavesNoSpillFiles() throws IOException {
        // An operation that fails on the spill cap, or a stream closed part way, deletes its
        // files. The distinct forms are the aggregate's and the joins', whose partitions hold 1 MiB, so these inputs
        // spill only in the ALL forms.
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(2048).directory(directory)
                .maxSpillBytes(4096L).build()))) {
            register(engine, inputs());
            failsWith(engine.execute(sql("EXCEPT ALL")), Kind.LIMIT, "maxSpillBytes=4096");
            assertEquals(0, SortSpillTests.files(directory));
        }
        try (var engine = SortSpillTests.engine(2048, directory)) {
            register(engine, inputs());
            for (final var operation : List.of("INTERSECT ALL", "EXCEPT ALL")) {
                try (var batches = engine.stream(sql(operation))) {
                    ok(batches.iterator().next());
                    assertTrue(SortSpillTests.files(directory) > 0, "the partitions are held while read");
                }
                assertEquals(0, SortSpillTests.files(directory), operation);
            }
        }
    }

    @Test
    void testTheReconciliationSurvivesASpill() throws IOException {
        // t: 1.5, 2.5 (scale 1); u: 1.50, 0.25 (scale 2). Only 1.5 is common, at the wider scale.
        try (var engine = SortSpillTests.engine(256, directory)) {
            ok(engine.register("t", decimals("t", List.of(15L, 25L), 1)));
            ok(engine.register("u", decimals("u", List.of(150L, 25L), 2)));
            final var result = ok(engine.execute("SELECT d FROM t INTERSECT SELECT d FROM u"));
            assertEquals(List.of(BigInteger.valueOf(150)), result.column("d").value().orElseThrow().values());
            assertEquals(2, result.schema().field("d").orElseThrow().scale());
        }
        assertEquals(0, SortSpillTests.files(directory));
    }
}
