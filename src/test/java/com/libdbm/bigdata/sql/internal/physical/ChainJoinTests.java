package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path the hash join takes for its keys. The join chains its build rows
 * on the key kernel for integer, float, text, date, timestamp, time and composite keys,
 * for every join type and either build side, with or without a residual and when spilled; a decimal key, an
 * integer against a float and a key with no lane hash the boxed keys; a probe batch with no lane form probes the boxed
 * table. Each answer is the one a nested loop over the boxed keys gives.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ChainJoinTests {

    private static final String SQL = "SELECT x.id AS l, y.id AS r FROM a x %s JOIN b y ON x.k = y.k";

    @TempDir
    Path directory;

    /**
     * The join's choices while {@code sql} runs on {@code engine}, and its result.
     */
    private static List<Choice> choices(final SQLEngine engine, final String sql, final List<Table> out) {
        return Choice.watch(() -> out.add(ok(engine.execute(sql)))).stream()
                .filter(choice -> choice.operator().equals("join")).toList();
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
            case FLOAT32 -> List.of(-0.0, 0.0, 1.5, (double) pick).get(pick % 4);
            case FLOAT64 -> List.of(Double.NaN, -0.0, 0.0, 1.5, (double) pick).get(pick % 5);
            case BOOLEAN -> pick % 2 == 0;
            default -> throw new IllegalArgumentException(type.toString());
        };
    }

    /**
     * A table of {@code n} rows: {@code id}, and a key column {@code k} of {@code field}.
     */
    private static Table table(final String name, final Field field, final int n, final long seed) {
        final var random = new Random(seed);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < n; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("k", value(field.type(), random));
            rows.add(row);
        }
        return ok(Table.rows(name, rows, new Schema(List.of(Field.of("id", DataType.INT64), field))));
    }

    /**
     * The pairs {@code l|r} of the join of {@code a} and {@code b} on {@code k}, by a nested loop over boxed keys.
     */
    private static List<String> reference(final String type, final Table a, final Table b) {
        final var left = a.column("k").value().orElseThrow().values();
        final var right = b.column("k").value().orElseThrow().values();
        final var out = new ArrayList<String>();
        final var matched = new boolean[right.size()];
        for (var i = 0; i < left.size(); i++) {
            var hit = false;
            for (var j = 0; j < right.size(); j++) {
                if (left.get(i) != null && right.get(j) != null && key(left.get(i)).equals(key(right.get(j)))) {
                    out.add(i + "|" + j);
                    hit = true;
                    matched[j] = true;
                }
            }
            if (!hit && (type.equals("LEFT") || type.equals("FULL"))) {
                out.add(i + "|-");
            }
        }
        for (var j = 0; j < right.size(); j++) {
            if (!matched[j] && (type.equals("RIGHT") || type.equals("FULL"))) {
                out.add("-|" + j);
            }
        }
        return out.stream().sorted().toList();
    }

    private static Key key(final Object value) {
        return new Key(Collections.singletonList(value));
    }

    private static List<String> pairs(final Table table) {
        final var out = new ArrayList<String>();
        for (var k = 0; k < table.size(); k++) {
            out.add(Objects.toString(table.column(0).value(k), "-") + "|"
                    + Objects.toString(table.column(1).value(k), "-"));
        }
        return out.stream().sorted().toList();
    }

    private static List<Field> typed() {
        return List.of(Field.of("k", DataType.INT8), Field.of("k", DataType.INT16), Field.of("k", DataType.INT32),
                Field.of("k", DataType.INT64), Field.of("k", DataType.FLOAT32), Field.of("k", DataType.FLOAT64),
                Field.of("k", DataType.STRING), Field.of("k", DataType.DATE), Field.of("k", DataType.TIMESTAMP),
                Field.of("k", DataType.TIME));
    }

    @Test
    void testEachKeyTypeWithALaneChainsForEveryJoinType() {
        final var chained = List.of(new Choice("join", true, "every key has a lane"));
        for (final var field : typed()) {
            final var a = table("a", field, 400, 1);
            final var b = table("b", field, 900, 2);
            try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(engine.register("a", a));
                ok(engine.register("b", b));
                for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                    final var out = new ArrayList<Table>();
                    final var sql = String.format(SQL, type);
                    assertEquals(chained, choices(engine, sql, out), field + " " + type);
                    assertEquals(reference(type, a, b), pairs(out.getFirst()), field + " " + type);
                }
                // INNER above builds on the smaller left side; here on the right, and then with a residual.
                final var out = new ArrayList<Table>();
                assertEquals(chained, choices(engine, "SELECT x.id AS l, y.id AS r FROM b y JOIN a x ON x.k = y.k",
                        out), field.toString());
                assertEquals(reference("INNER", a, b), pairs(out.getFirst()), field.toString());
                assertEquals(chained, choices(engine, "SELECT x.id AS l, y.id AS r FROM a x LEFT JOIN b y ON x.k = y.k"
                        + " AND x.id < y.id", out), field.toString());
            }
        }
    }

    @Test
    void testACompositeAndANullSafeKeyChain() {
        final var a = table("a", Field.of("k", DataType.STRING), 300, 3);
        final var b = table("b", Field.of("k", DataType.STRING), 300, 4);
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("a", a));
            ok(engine.register("b", b));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT x.id AS l, y.id AS r FROM a x JOIN b y ON x.k = y.k "
                    + "AND x.id = y.id", out);
            assertEquals(List.of(new Choice("join", true, "every key has a lane")), seen);
            final var safe = choices(engine, "SELECT COUNT(*) AS c FROM a x JOIN b y ON x.k IS NOT DISTINCT FROM y.k",
                    out);
            assertEquals(List.of(new Choice("join", true, "every key has a lane")), safe);
            var count = 0L;
            final var left = a.column("k").value().orElseThrow().values();
            final var right = b.column("k").value().orElseThrow().values();
            for (final var x : left) {
                for (final var y : right) {
                    if (Objects.equals(x, y)) {
                        count++;
                    }
                }
            }
            assertEquals(count, out.getLast().column(0).value(0));
        }
    }

    @Test
    void testADecimalKeyAnIntegerAgainstAFloatAndABooleanKeyAreBoxed() {
        final var decimal = Field.of("k", DataType.DECIMAL).withDecimal(9, 2);
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("a", table("a", decimal, 200, 5)));
            ok(engine.register("b", table("b", decimal, 200, 6)));
            ok(engine.register("i", table("i", Field.of("k", DataType.INT64), 200, 7)));
            ok(engine.register("f", table("f", Field.of("k", DataType.FLOAT64), 200, 8)));
            ok(engine.register("p", table("p", Field.of("k", DataType.BOOLEAN), 50, 9)));
            ok(engine.register("q", table("q", Field.of("k", DataType.BOOLEAN), 50, 10)));
            final var out = new ArrayList<Table>();
            assertEquals(List.of(new Choice("join", false, "a decimal key")), choices(engine, String.format(SQL,
                    "INNER"), out));
            assertEquals(List.of(new Choice("join", false, "a decimal key")), choices(engine,
                    "SELECT COUNT(*) AS c FROM i x JOIN a y ON x.k = y.k", out));
            assertEquals(List.of(new Choice("join", false, "an integer against a float")), choices(engine,
                    "SELECT COUNT(*) AS c FROM i x JOIN f y ON x.k = y.k", out));
            assertEquals(List.of(new Choice("join", false, "a " + DataType.BOOLEAN + " key has no lane")),
                    choices(engine, "SELECT COUNT(*) AS c FROM p x JOIN q y ON x.k = y.k", out));
        }
    }

    @Test
    void testAProbeBatchWithNoLaneFormProbesTheBoxedTable() {
        // A date build probed by timestamps: a batch whose timestamps are all midnights reads as dates, one with a
        // time of day has no date lane, so it probes the boxed table, made once.
        final var midnight = Instant.parse("2024-01-01T00:00:00Z");
        final var dates = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 10; i++) {
            dates.add(Map.of("id", (long) i, "k", midnight.plus(Duration.ofDays(i))));
        }
        final var times = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 20; i++) {
            times.add(Map.of("id", (long) i, "k", midnight.plus(Duration.ofDays(i / 2)).plus(Duration.ofHours(
                    i % 2 == 0 ? 0 : 6))));
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("d", ok(Table.rows("d", dates, new Schema(List.of(Field.of("id", DataType.INT64),
                    Field.of("k", DataType.DATE)))))));
            ok(engine.register("t", ok(Table.rows("t", times, new Schema(List.of(Field.of("id", DataType.INT64),
                    Field.of("k", DataType.TIMESTAMP)))))));
            final var out = new ArrayList<Table>();
            final var seen = choices(engine, "SELECT y.id AS l, x.id AS r FROM t y JOIN d x ON y.k = x.k", out);
            assertEquals(List.of(new Choice("join", true, "every key has a lane"), new Choice("join", false,
                    "a probe batch has no lane form")), seen);
            // The midnights match their dates, the others nothing.
            final var want = new ArrayList<String>();
            for (var i = 0; i < 20; i += 2) {
                want.add(i + "|" + i / 2);
            }
            assertEquals(want.stream().sorted().toList(), pairs(out.getFirst()));
        }
    }

    @Test
    void testSpilledPartitionsChainAndAnswerAsInMemory() {
        final var field = Field.of("k", DataType.INT64);
        final var a = table("a", field, 3000, 11);
        final var b = table("b", field, 6000, 12);
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build()))) {
            ok(engine.register("a", a));
            ok(engine.register("b", b));
            for (final var type : List.of("INNER", "FULL")) {
                final var out = new ArrayList<Table>();
                final var seen = choices(engine, String.format(SQL, type), out);
                // Each partition's build is chained.
                assertTrue(seen.size() > 1, seen.toString());
                assertTrue(seen.stream().allMatch(Choice::typed), seen.toString());
                assertEquals(reference(type, a, b), pairs(out.getFirst()), type);
            }
        }
    }
}
