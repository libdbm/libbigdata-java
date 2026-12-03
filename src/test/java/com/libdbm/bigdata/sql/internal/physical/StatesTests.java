package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.Kernels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The state each aggregate keeps across a table's groups. COUNT, SUM, AVG,
 * MIN and MAX keep typed state, and a DISTINCT call, one with an ORDER BY, any other
 * function and every global aggregate an accumulator per group. Each answer is the boxed accumulators' answer, which a
 * global aggregate over the group's rows gives: the same values and types, a float sum added in the same order,
 * NaN, -0.0, text past ASCII and an int64 sum past 2^63 as they give them.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class StatesTests {

    private static final int N = 20_000;

    private static final Schema SCHEMA = new Schema(List.of(Field.of("g", DataType.INT64),
            Field.of("i", DataType.INT64), Field.of("n", DataType.INT32), Field.of("f", DataType.FLOAT64),
            Field.of("r", DataType.FLOAT32), Field.of("m", DataType.DECIMAL).withDecimal(9, 2),
            Field.of("w", DataType.DECIMAL).withDecimal(20, 2), Field.of("s", DataType.STRING),
            Field.of("d", DataType.DATE), Field.of("t", DataType.TIMESTAMP), Field.of("b", DataType.BOOLEAN),
            Field.of("z", DataType.FLOAT64)));

    /**
     * Every typed aggregate over every column type it reads.
     */
    private static final String TYPED = "COUNT(*) AS c, COUNT(f) AS cf, SUM(i) AS si, SUM(n) AS sn, SUM(f) AS sf, "
            + "SUM(r) AS sr, SUM(m) AS sm, SUM(w) AS sw, SUM(b) AS sb, AVG(n) AS an, AVG(f) AS af, AVG(m) AS am, "
            + "MIN(n) AS ln, MAX(n) AS hn, MIN(f) AS lf, MAX(f) AS hf, MIN(r) AS lr, MAX(r) AS hr, MIN(s) AS ls, "
            + "MAX(s) AS hs, MIN(d) AS ld, MAX(d) AS hd, MIN(t) AS lt, MAX(t) AS ht, MIN(m) AS lm, MAX(m) AS hm, "
            + "MIN(w) AS lw, MAX(w) AS hw, MIN(b) AS lb, MAX(b) AS hb, COUNT(*) FILTER (WHERE n > 3) AS fc, "
            + "SUM(f) FILTER (WHERE n > 3) AS fs, MIN(z) AS lz, MAX(z) AS hz";

    @TempDir
    Path directory;

    private static Table table() {
        final var random = new Random(7);
        final var floats = List.of(Double.NaN, -0.0, 0.0, 1.5, -2.25, Double.POSITIVE_INFINITY, 1e300, -1e-300);
        final var texts = List.of("a", "é", "😀", "Z", "aé", "a😀", "ｚ");
        final var day = Instant.parse("2024-03-01T00:00:00Z");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var k = 0; k < N; k++) {
            final var row = new HashMap<String, Object>();
            row.put("g", random.nextInt(13) == 0 ? null : (long) random.nextInt(6));
            row.put("i", Long.MAX_VALUE - random.nextInt(1000));
            row.put("n", random.nextInt(9) == 0 ? null : (long) random.nextInt(10) - 5);
            // -0.0 before 0.0 in most groups, so MIN and MAX keep the first of two equal values.
            row.put("f", random.nextInt(9) == 0 ? null : k < 12 ? -0.0 : floats.get(random.nextInt(floats.size()))
                    * (random.nextInt(4) + 1) + (random.nextInt(3) == 0 ? random.nextDouble() : 0));
            row.put("r", random.nextInt(9) == 0 ? null : random.nextFloat() * 100 - 50);
            row.put("m", random.nextInt(9) == 0 ? null : BigInteger.valueOf(random.nextInt(2_000_000) - 1_000_000));
            row.put("w", random.nextInt(9) == 0 ? null : BigInteger.TEN.pow(19).add(BigInteger.valueOf(k)));
            row.put("s", random.nextInt(9) == 0 ? null : texts.get(random.nextInt(texts.size())));
            row.put("d", random.nextInt(9) == 0 ? null : day.plus(Duration.ofDays(random.nextInt(400) - 200)));
            row.put("t", random.nextInt(9) == 0 ? null : day.plusNanos(random.nextLong(1L << 50) * 1000));
            row.put("b", random.nextInt(9) == 0 ? null : random.nextBoolean());
            // Ties of -0.0 and 0.0, which MIN and MAX answer with the first met.
            row.put("z", random.nextBoolean() ? -0.0 : 0.0);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, SCHEMA));
    }

    /**
     * The accumulators' choices while {@code sql} runs on {@code engine}, and its result.
     */
    private static List<Choice> choices(final SQLEngine engine, final String sql, final List<Table> out) {
        return Choice.watch(() -> out.add(ok(engine.execute(sql)))).stream()
                .filter(choice -> choice.operator().equals("accumulator")).toList();
    }

    /**
     * Each row of {@code result}, grouped by {@code g} with the aggregates {@code list}, against the global aggregate
     * of {@code list} over the group's rows, which the boxed accumulators answer: the values and the types.
     */
    private static void agrees(final SQLEngine engine, final Table result, final String list) {
        for (final var row : result.rows()) {
            final var key = row.get("g");
            final var where = key == null ? "g IS NULL" : "g = " + key;
            final var reference = ok(engine.execute("SELECT " + list + " FROM t WHERE " + where));
            final var want = reference.rows().getFirst();
            want.forEach((name, value) -> assertEquals(value, row.get(name), name + " of " + key));
            for (final var field : reference.schema().fields()) {
                final var got = result.schema().fields().stream().filter(other -> other.name().equals(field.name()))
                        .findFirst().orElseThrow();
                assertEquals(field.withQualifier(null), got.withQualifier(null), field.name());
            }
        }
    }

    /**
     * {@code state} and one accumulator a group, from {@code make}, fed the same batches, each of whose rows is in
     * group {@code row % (groups - 16)} (none when its index is a multiple of 7), so the last 16 groups have no
     * value: the column of the first is the column of the second's results.
     */
    private static void feeds(final States state, final Supplier<Accumulator> make,
            final DataType type, final int groups, final List<Column> batches) {
        final var accumulators = new ArrayList<Accumulator>();
        for (var g = 0; g < groups; g++) {
            accumulators.add(make.get());
        }
        state.grow(groups);
        for (final var batch : batches) {
            final var n = batch.size();
            final var ids = new int[n];
            for (var i = 0; i < n; i++) {
                ids[i] = i % 7 == 0 ? -1 : i % (groups - 16);
                if (ids[i] >= 0) {
                    accumulators.get(ids[i]).add(batch.value(i));
                }
            }
            state.update(ids, batch, null, null, n);
        }
        final var want = new ArrayList<Object>();
        for (final var accumulator : accumulators) {
            want.add(ok(accumulator.result()));
        }
        final var got = ok(state.column("x", type, groups));
        assertEquals(ok(Kernels.values("x", type, want)).values(), got.values());
        assertEquals(type, got.type());
    }

    @Test
    void testCOUNTSUMAVGMINAndMAXKeepTypedStateAndAnswerAsTheAccumulators() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table()));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT g, " + TYPED + " FROM t GROUP BY g", out);
            final var typed = seen.stream().filter(Choice::typed).toList();
            assertEquals(34, typed.size(), seen.toString());
            assertTrue(typed.stream().allMatch(choice -> choice.reason().endsWith(" has typed state")),
                    typed.toString());
            // A decimal past 18 digits and a boolean have no buffer the states read: a value at a time.
            assertEquals(List.of(new Choice("accumulator", false, "a decimal batch is read boxed"),
                    new Choice("accumulator", false, "a boolean batch is read boxed"),
                    new Choice("accumulator", false, "a decimal batch is read boxed"),
                    new Choice("accumulator", false, "a decimal batch is read boxed"),
                    new Choice("accumulator", false, "a boolean batch is read boxed"),
                    new Choice("accumulator", false, "a boolean batch is read boxed")),
                    seen.stream().filter(choice -> !choice.typed()).toList());
            assertEquals(7, out.getFirst().size());
            agrees(engine, out.getFirst(), TYPED);
        }
    }

    @Test
    void testDISTINCTOrderedOtherAndGlobalAggregatesAreBoxed() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table()));
            final var out = new ArrayList<Table>();
            final var list = "STRING_AGG(s, ',' ORDER BY s) AS j, STDDEV(f) AS e, BOOL_AND(b) AS a, "
                    + "SUM(DISTINCT n) AS u, COUNT(DISTINCT s) AS q, MIN(n) AS l";
            final var seen = choices(engine, "SELECT g, " + list + " FROM t GROUP BY g", out);
            assertTrue(seen.contains(new Choice("accumulator", false, "STRING_AGG with extras or an ORDER BY is "
                    + "boxed")), seen.toString());
            assertTrue(seen.contains(new Choice("accumulator", false, "STDDEV is boxed")), seen.toString());
            assertTrue(seen.contains(new Choice("accumulator", false, "BOOL_AND is boxed")), seen.toString());
            assertTrue(seen.contains(new Choice("accumulator", false, "a DISTINCT SUM is boxed")), seen.toString());
            assertTrue(seen.contains(new Choice("accumulator", true, "MIN has typed state")), seen.toString());
            agrees(engine, out.getFirst(), list);
            // A global COUNT, SUM and AVG have typed state; a global MIN is boxed.
            final var global = choices(engine, "SELECT COUNT(*) AS c, SUM(n) AS s, MIN(n) AS l FROM t", out);
            assertEquals(List.of(new Choice("accumulator", true, "COUNT has typed state"),
                    new Choice("accumulator", true, "SUM has typed state"),
                    new Choice("accumulator", false, "a global aggregate is boxed")), global);
        }
    }

    @Test
    void testSpilledGroupsKeepTypedStateAndAnswerAsInMemory() {
        final var table = table();
        final var sql = "SELECT g, " + TYPED + " FROM t GROUP BY g";
        final Table memory;
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table));
            memory = ok(engine.execute(sql));
        }
        // A budget that holds three groups of 34 aggregates beside the 4 KiB of the key's first direct index:
        // the rest spill and each partition is aggregated alone.
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(12288L)
                .directory(directory).build()))) {
            ok(engine.register("t", table));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, sql, out);
            // The table's states, then each spilled partition's, every one typed.
            final var typed = seen.stream().filter(Choice::typed).count();
            assertTrue(typed > 34 && typed % 34 == 0, seen.toString());
            final var sorted = "SELECT * FROM r ORDER BY g NULLS FIRST";
            try (var check = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(check.register("r", memory));
                final var want = ok(check.execute(sorted)).rows();
                ok(check.register("r", out.getFirst()));
                assertEquals(want, ok(check.execute(sorted)).rows());
            }
        }
    }

    @Test
    void testAnExactSumPast38DigitsFailsAsTheAccumulatorFails() {
        final var schema = new Schema(List.of(Field.of("g", DataType.INT64),
                Field.of("w", DataType.DECIMAL).withDecimal(38, 0)));
        final var huge = BigInteger.TEN.pow(38).subtract(BigInteger.ONE);
        final var rows = List.<Map<String, Object>>of(Map.of("g", 1L, "w", huge), Map.of("g", 1L, "w", huge));
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", ok(Table.rows("t", rows, schema))));
            final var message = failsWith(engine.execute("SELECT SUM(w) AS s FROM t"), Kind.INVALID).message();
            assertEquals(message, failsWith(engine.execute("SELECT g, SUM(w) AS s FROM t GROUP BY g"),
                    Kind.INVALID).message());
        }
    }

    @Test
    void testTypedSumsAndCountsBuildTheColumnsTheAccumulatorsGive() {
        final var random = new Random(11);
        final var doubles = new ArrayList<Double>();
        final var longs = new ArrayList<Long>();
        final var wide = new ArrayList<Object>();
        for (var i = 0; i < 500; i++) {
            doubles.add(i % 5 == 0 ? null : random.nextDouble() * 100 - 50);
            longs.add(i % 6 == 0 ? null : Long.MAX_VALUE - random.nextInt(1000));
            wide.add(i % 4 == 0 ? null : BigInteger.TEN.pow(20).add(BigInteger.valueOf(i)));
        }
        final Column floats = ok(FloatColumn.of("x", DataType.FLOAT64, doubles));
        final Column ints = ok(IntegerColumn.of("x", DataType.INT64, longs));
        final var decimals = ok(Kernels.values("x", DataType.DECIMAL, wide));
        final var budget = new Accumulator.Budget(null, Long.MAX_VALUE);
        // Doubles alone: a float column, AVG and SUM.
        feeds(new States.Sums(false, 0), () -> new Accumulator.Sum(false, budget), DataType.FLOAT64, 64,
                List.of(floats));
        feeds(new States.Sums(true, 0), () -> new Accumulator.Average(false, budget, 0), DataType.FLOAT64, 64,
                List.of(floats));
        // Doubles, then integers past int64 and then boxed decimals: every group that had a double stays a float.
        feeds(new States.Sums(false, 0), () -> new Accumulator.Sum(false, budget), DataType.FLOAT64, 64,
                List.of(floats, ints, decimals));
        feeds(new States.Sums(true, 0), () -> new Accumulator.Average(false, budget, 0), DataType.FLOAT64, 64,
                List.of(floats, ints, decimals));
        // Integers alone, overflowing int64 into the exact decimal sum.
        feeds(new States.Sums(false, 0), () -> new Accumulator.Sum(false, budget), DataType.DECIMAL, 64,
                List.of(ints, ints, decimals));
        feeds(new States.Counts(true, false), () -> new Accumulator.Count(true, false, budget), DataType.INT64, 64,
                List.of(floats, ints));
        feeds(new States.Counts(false, false), () -> new Accumulator.Count(false, false, budget), DataType.INT64, 64,
                List.of(floats, ints, decimals));
    }

    @Test
    void testAGlobalCOUNTCountsItsArgumentsNULLBitmapAndAnswersAsTheRowsDo() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table()));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT COUNT(s) AS c, COUNT(f) AS d, COUNT(i) AS e, "
                    + "COUNT(s) FILTER (WHERE n > 3) AS k, COUNT(DISTINCT s) AS u FROM t", out);
            // COUNT(s), COUNT(f) and COUNT(i) read no value; the FILTER's and the DISTINCT's read each.
            assertEquals(3, seen.stream().filter(choice -> choice.equals(new Choice("accumulator", true,
                    "COUNT reads the NULL bitmap alone"))).count(), seen.toString());
            final var want = ok(engine.execute("SELECT (SELECT COUNT(*) FROM t WHERE s IS NOT NULL) AS c, "
                    + "(SELECT COUNT(*) FROM t WHERE f IS NOT NULL) AS d, (SELECT COUNT(*) FROM t) AS e, "
                    + "(SELECT COUNT(*) FROM t WHERE n > 3 AND s IS NOT NULL) AS k, "
                    + "(SELECT COUNT(*) FROM (SELECT DISTINCT s FROM t WHERE s IS NOT NULL)) AS u")).rows();
            assertEquals(want, out.getFirst().rows());
        }
    }

    @Test
    void testAGlobalCOUNTSUMAndAVGAnswerAsTheBoxedAccumulators() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table()));
            // Each typed call against the same call made boxed by an ORDER BY inside it, which orders nothing a
            // SUM, AVG or COUNT reads: an int64 sum past 2^63 (i), floats (f, r), decimals (m, w), booleans (b),
            // NULLs, a FILTER, and no rows.
            final var calls = List.of("SUM(i)", "SUM(n)", "SUM(f)", "SUM(r)", "SUM(m)", "SUM(w)", "SUM(b)", "AVG(n)",
                    "AVG(f)", "AVG(m)", "COUNT(f)", "COUNT(*)", "SUM(f) FILTER (WHERE n > 3)",
                    "COUNT(s) FILTER (WHERE n > 3)");
            for (final var where : List.of("", " WHERE g = 2", " WHERE g > 99")) {
                for (final var call : calls) {
                    final var boxed = call.contains("FILTER") ? call.replace(") FILTER", " ORDER BY g) FILTER")
                            : call.replace(")", " ORDER BY g)");
                    final var out = new ArrayList<Table>();
                    final var seen = choices(engine, "SELECT " + call + " AS v FROM t" + where, out);
                    assertTrue(seen.getFirst().typed(), call + ": " + seen);
                    final var want = ok(engine.execute("SELECT " + boxed + " AS v FROM t" + where));
                    assertEquals(want.rows(), out.getFirst().rows(), call + where);
                    assertEquals(want.schema().fields().getFirst().type(), out.getFirst().schema().fields()
                            .getFirst().type(), call + where);
                }
            }
        }
    }
}
