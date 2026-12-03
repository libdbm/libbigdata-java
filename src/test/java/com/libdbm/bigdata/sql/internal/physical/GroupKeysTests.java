package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path the aggregate takes for its keys. GROUP BY, DISTINCT and the inner
 * GROUP BY of COUNT(DISTINCT) take the key table for integer, date, timestamp, time, decimal of at most 18 digits and
 * text keys; float, boolean, longer decimal, binary and nested keys are boxed at plan
 * time; a batch with no lane form moves the groups to the map. Each answer is the one a boxed reference gives: its
 * groups in first-met order, NULL a group of its own, the key's type and nullability kept.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class GroupKeysTests {

    private static final int N = 3000;

    @TempDir
    Path directory;

    /**
     * The aggregate's choices while {@code sql} runs on {@code engine}, and its result.
     */
    private static List<Choice> choices(final SQLEngine engine, final String sql, final List<Table> out) {
        return Choice.watch(() -> out.add(ok(engine.execute(sql)))).stream()
                .filter(choice -> choice.operator().equals("aggregate")).toList();
    }

    /**
     * A value of {@code type} drawn from {@code random}, NULL about one row in nine.
     */
    private static Object value(final DataType type, final Random random) {
        if (random.nextInt(9) == 0) {
            return null;
        }
        final var pick = random.nextInt(25);
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> (long) pick - 12;
            case STRING -> List.of("a", "é", "", "zz", "😀", "A").get(pick % 6);
            case DATE -> Instant.ofEpochSecond(86_400L * pick);
            case TIMESTAMP -> Instant.ofEpochSecond(86_400L * pick + 7, 1000);
            case TIME -> Duration.ofSeconds(pick, 5000);
            case DECIMAL -> BigInteger.valueOf(pick * 125L - 1000);
            case FLOAT32, FLOAT64 -> List.of(Double.NaN, -0.0, 0.0, 1.5, (double) pick).get(pick % 5);
            case BOOLEAN -> pick % 2 == 0;
            case BINARY -> new byte[]{(byte) (pick % 4)};
            case LIST -> List.of((long) (pick % 3));
            default -> throw new IllegalArgumentException(type.toString());
        };
    }

    /**
     * A table {@code t} of one key column {@code k} of {@code field}, and its values.
     */
    private static Table table(final Field field, final List<Object> values) {
        final var random = new Random(field.type().ordinal());
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var value = value(field.type(), random);
            values.add(value);
            final var row = new HashMap<String, Object>();
            row.put("k", value);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(field))));
    }

    /**
     * Each group's count by the boxed keys, in first-met order: the reference.
     */
    private static Map<Key, Long> reference(final List<Object> values) {
        final var out = new LinkedHashMap<Key, Long>();
        for (final var value : values) {
            out.merge(new Key(Collections.singletonList(value)), 1L, Long::sum);
        }
        return out;
    }

    /**
     * {@code result}'s groups and counts, in its order.
     */
    private static Map<Key, Long> groups(final Table result) {
        final var out = new LinkedHashMap<Key, Long>();
        final var keys = result.column(0).values();
        final var counts = result.column(1).values();
        for (var i = 0; i < result.size(); i++) {
            out.put(new Key(Collections.singletonList(keys.get(i))), (Long) counts.get(i));
        }
        return out;
    }

    private static List<Field> typed() {
        return List.of(Field.of("k", DataType.INT8), Field.of("k", DataType.INT16), Field.of("k", DataType.INT32),
                Field.of("k", DataType.INT64), Field.of("k", DataType.STRING), Field.of("k", DataType.DATE),
                Field.of("k", DataType.TIMESTAMP), Field.of("k", DataType.TIME),
                Field.of("k", DataType.DECIMAL).withDecimal(9, 2), Field.of("k", DataType.DECIMAL).withDecimal(18, 0));
    }

    @Test
    void testEachKeyTypeWithALaneGroupsTypedAsTheBoxedReference() {
        for (final var field : typed()) {
            final var values = new ArrayList<Object>();
            final var table = table(field, values);
            try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(engine.register("t", table));
                final var out = new ArrayList<Table>();
                final var seen = choices(engine, "SELECT k, COUNT(*) AS c FROM t GROUP BY k", out);
                assertEquals(List.of(new Choice("aggregate", true, "every key has a lane")), seen, field.toString());
                final var result = out.getFirst();
                // The groups in first-met order, NULL one of them; the key of its own type, nullable as boxed.
                assertEquals(new ArrayList<>(reference(values).entrySet()),
                        new ArrayList<>(groups(result).entrySet()), field.toString());
                assertEquals(field.type(), result.column(0).type(), field.toString());
                assertTrue(result.column(0).nullable(), field.toString());
                assertEquals(field.type(), result.schema().fields().getFirst().type());
                assertEquals(field.scale(), result.schema().fields().getFirst().scale());
            }
        }
    }

    @Test
    void testFloatBooleanLongDecimalBinaryAndNestedKeysAreBoxedAtPlanTime() {
        for (final var field : List.of(Field.of("k", DataType.FLOAT64), Field.of("k", DataType.FLOAT32),
                Field.of("k", DataType.BOOLEAN), Field.of("k", DataType.DECIMAL).withDecimal(20, 2),
                Field.of("k", DataType.BINARY), Field.of("k", DataType.LIST))) {
            final var values = new ArrayList<Object>();
            final var table = table(field, values);
            try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(engine.register("t", table));
                final var out = new ArrayList<Table>();
                final var seen = choices(engine, "SELECT k, COUNT(*) AS c FROM t GROUP BY k", out);
                assertEquals(List.of(new Choice("aggregate", false, "a " + field.type() + " key has no lane")), seen,
                        field.toString());
                assertEquals(reference(values).size(), out.getFirst().size(), field.toString());
            }
        }
    }

    @Test
    void testAKeyOfALaneBesideAFloatIsBoxed() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("g", 1L, "f", 1.5), Map.of("g", 1L, "f",
                    1.5), Map.of("g", 2L, "f", 1.5))))));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT g, f, COUNT(*) AS c FROM t GROUP BY g, f", out);
            assertEquals(1, seen.size());
            assertFalse(seen.getFirst().typed());
            assertEquals(2, out.getFirst().size());
        }
    }

    @Test
    void testABatchWithNoLaneFormMovesTheGroupsToTheMap() {
        final var keys = new Schema(List.of(Field.of("m", DataType.DECIMAL).withDecimal(9, 2)));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100; i++) {
            final var row = new HashMap<String, Object>();
            row.put("m", BigInteger.valueOf(i % 4));
            rows.add(row);
        }
        final var tail = ok(ListColumn.of("m", DataType.DECIMAL, List.of(BigInteger.TEN.pow(20), BigInteger.ONE)));
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("h", ok(Table.rows("h", rows, keys))));
            ok(engine.register("b", ok(Table.of("b", List.of(tail), keys))));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT m, COUNT(*) AS c FROM (SELECT m FROM h UNION ALL SELECT m FROM b)"
                    + " q GROUP BY m", out);
            assertEquals(List.of(new Choice("aggregate", true, "every key has a lane"), new Choice("aggregate", false,
                    "a batch's key has no lane form")), seen);
            // The groups keep their first-met order across the move, the boxed key last.
            assertEquals(List.of(BigInteger.ZERO, BigInteger.ONE, BigInteger.TWO, BigInteger.valueOf(3),
                    BigInteger.TEN.pow(20)), out.getFirst().column(0).values());
            assertEquals(List.of(25L, 26L, 25L, 25L, 1L), out.getFirst().column(1).values());
        }
    }

    @Test
    void testDISTINCTAndCOUNTDISTINCTGroupOnTheTable() {
        final var values = new ArrayList<Object>();
        final var table = table(Field.of("k", DataType.STRING), values);
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("t", table));
            final var out = new ArrayList<Table>();
            final var distinct = choices(engine, "SELECT DISTINCT k FROM t", out);
            assertFalse(distinct.isEmpty());
            assertTrue(distinct.stream().allMatch(Choice::typed), distinct.toString());
            assertEquals(reference(values).size(), out.getFirst().size());
            final var counted = choices(engine, "SELECT COUNT(DISTINCT k) AS n FROM t", out);
            assertTrue(counted.stream().anyMatch(Choice::typed), counted.toString());
            assertEquals(reference(values).keySet().stream().filter(key -> key.parts().getFirst() != null).count(),
                    out.getLast().column(0).value(0));
        }
    }

    @Test
    void testADateNeverGroupsWithATimestampAndDecimalsGroupByTheirScale() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            final var midnight = Instant.parse("2024-01-02T00:00:00Z");
            ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("d", midnight, "s", midnight.plusSeconds(1),
                    "a", BigInteger.valueOf(15), "b", BigInteger.valueOf(150))), new Schema(
                            List.of(Field.of("d",
                                    DataType.DATE), Field.of("s", DataType.TIMESTAMP),
                                    Field.of("a", DataType.DECIMAL).withDecimal(
                                            9, 1),
                                    Field.of("b", DataType.DECIMAL).withDecimal(9, 2)))))));
            final var out = new ArrayList<Table>();
            final var times = choices(engine, "SELECT k, COUNT(*) AS c FROM (SELECT d AS k FROM t UNION ALL "
                    + "SELECT s AS k FROM t UNION ALL SELECT CAST(d AS TIMESTAMP) AS k FROM t) q GROUP BY k", out);
            assertTrue(times.getFirst().typed());
            assertEquals(List.of(2L, 1L), out.getFirst().column(1).values());
            final var scales = choices(engine, "SELECT k, COUNT(*) AS c FROM (SELECT a AS k FROM t UNION ALL "
                    + "SELECT b AS k FROM t) q GROUP BY k", out);
            assertTrue(scales.getFirst().typed());
            assertEquals(List.of(2L), out.getLast().column(1).values());
        }
    }

    @Test
    void testSpilledGroupsAreTypedAgainAndAnswerAsInMemory() {
        for (final var field : typed()) {
            final var values = new ArrayList<Object>();
            final var table = table(field, values);
            // A budget that denies the second group: the rest spill and each partition is aggregated alone.
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(1L << 30).memory(1024L)
                    .directory(directory).build()))) {
                ok(engine.register("t", table));
                final var out = new ArrayList<Table>();
                final var seen = choices(engine, "SELECT k, COUNT(*) AS c FROM t GROUP BY k", out);
                // The table, then each spilled partition's, all typed.
                assertTrue(seen.size() > 1, field + " " + seen);
                assertTrue(seen.stream().allMatch(Choice::typed), field + " " + seen);
                final var want = reference(values);
                final var got = groups(out.getFirst());
                assertEquals(want, got, field.toString());
            }
        }
    }
}
