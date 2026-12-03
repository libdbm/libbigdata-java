package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The membership a semi or anti join with no residual tests. One key, not
 * null-safe, at one scale on both sides, whose build is a column of integers or of a date, timestamp, time or decimal
 * held as integers, is tested on {@link Members} (a bitmap over a narrow range, else a hashed table);
 * a composite or null-safe key, scales that differ and a build of another form use the boxed
 * key set, as does a streamed batch of another form and a spilled partition. Each answer is the one the boxed keys
 * give.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class MembersTests {

    private static final List<String> FORMS = List.of("SELECT id FROM p WHERE k IN (SELECT k FROM b)",
            "SELECT id FROM p WHERE k NOT IN (SELECT k FROM b WHERE k IS NOT NULL)",
            "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k)",
            "SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k)");

    @TempDir
    Path directory;

    /**
     * The semi join's choices while {@code sql} runs on {@code engine}, and its result.
     */
    private static List<Choice> choices(final SQLEngine engine, final String sql, final List<Table> out) {
        return Choice.watch(() -> out.add(ok(engine.execute(sql)))).stream()
                .filter(choice -> choice.operator().equals("semi")).toList();
    }

    /**
     * A value of {@code type} drawn from {@code random}, NULL about one row in nine.
     */
    private static Object value(final DataType type, final Random random) {
        if (random.nextInt(9) == 0) {
            return null;
        }
        final var pick = random.nextInt(40);
        return switch (type) {
            case INT8, INT16, INT32, INT64 -> (long) pick - 12;
            case DATE -> Instant.ofEpochSecond(86_400L * pick);
            case TIMESTAMP -> Instant.ofEpochSecond(86_400L * pick + 7, 1000);
            case TIME -> Duration.ofSeconds(pick, 5000);
            case DECIMAL -> BigInteger.valueOf(pick * 125L - 1000);
            case STRING -> "s" + pick;
            case FLOAT64 -> pick / 2.0;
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
     * The ids of {@code p} each form keeps, by the boxed keys: the reference.
     */
    private static List<Object> reference(final String sql, final Table p, final Table b) {
        final var built = new HashSet<Key>();
        for (final var value : b.column("k").value().orElseThrow().values()) {
            if (value != null) {
                built.add(new Key(Collections.singletonList(value)));
            }
        }
        final var keys = p.column("k").value().orElseThrow().values();
        final var out = new ArrayList<Object>();
        for (var i = 0; i < keys.size(); i++) {
            final var key = keys.get(i);
            final var member = key != null && built.contains(new Key(Collections.singletonList(key)));
            final var kept = sql.contains("NOT IN") ? key != null && !member
                    : sql.contains("NOT EXISTS") != member;
            if (kept) {
                out.add((long) i);
            }
        }
        return out;
    }

    private static List<Object> sorted(final Table table) {
        final var out = new ArrayList<>(table.column(0).values());
        out.sort(null);
        return out;
    }

    @Test
    void testEachIntegerDomainIsTestedOnTheMembers() {
        for (final var field : List.of(Field.of("k", DataType.INT8), Field.of("k", DataType.INT32),
                Field.of("k", DataType.INT64), Field.of("k", DataType.DATE), Field.of("k", DataType.TIMESTAMP),
                Field.of("k", DataType.TIME), Field.of("k", DataType.DECIMAL).withDecimal(9, 2))) {
            final var p = table("p", field, 2000, 1);
            final var b = table("b", field, 300, 2);
            try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
                ok(engine.register("p", p));
                ok(engine.register("b", b));
                for (final var sql : FORMS) {
                    final var out = new ArrayList<Table>();
                    assertEquals(List.of(new Choice("semi", true, "one integer key")), choices(engine, sql, out),
                            field + ": " + sql);
                    assertEquals(reference(sql, p, b), sorted(out.getFirst()), field + ": " + sql);
                }
            }
        }
    }

    @Test
    void testAnIntegerProbeOfAnotherWidthIsTestedOnTheMembers() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            final var p = table("p", Field.of("k", DataType.INT16), 500, 3);
            final var b = table("b", Field.of("k", DataType.INT64), 100, 4);
            ok(engine.register("p", p));
            ok(engine.register("b", b));
            final var out = new ArrayList<Table>();
            assertEquals(List.of(new Choice("semi", true, "one integer key")), choices(engine, FORMS.getFirst(),
                    out));
            assertEquals(reference(FORMS.getFirst(), p, b), sorted(out.getFirst()));
        }
    }

    @Test
    void testACompositeOrNullSafeKeyScalesThatDifferAndAnotherBuildFormAreBoxed() {
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("p", table("p", Field.of("k", DataType.INT64), 200, 5)));
            ok(engine.register("b", table("b", Field.of("k", DataType.INT64), 50, 6)));
            ok(engine.register("s", table("s", Field.of("k", DataType.STRING), 50, 7)));
            ok(engine.register("f", table("f", Field.of("k", DataType.FLOAT64), 50, 8)));
            ok(engine.register("m", table("m", Field.of("k", DataType.DECIMAL).withDecimal(9, 2), 50, 9)));
            ok(engine.register("n", table("n", Field.of("k", DataType.DECIMAL).withDecimal(9, 1), 50, 10)));
            final var out = new ArrayList<Table>();
            assertEquals(List.of(new Choice("semi", false, "a composite key")), choices(engine,
                    "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.id = p.id)", out));
            assertEquals(List.of(new Choice("semi", false, "a null-safe key")), choices(engine,
                    "SELECT k FROM p INTERSECT SELECT k FROM b", out));
            assertEquals(List.of(new Choice("semi", false, "the sides' scales differ")), choices(engine,
                    "SELECT id FROM m WHERE k IN (SELECT k FROM n)", out));
            assertEquals(List.of(new Choice("semi", false, "the sides' scales differ")), choices(engine,
                    "SELECT id FROM p WHERE k IN (SELECT k FROM m)", out));
            assertEquals(List.of(new Choice("semi", false, "the build has no integer form")), choices(engine,
                    "SELECT id FROM s WHERE k IN (SELECT k FROM s)", out));
            assertEquals(List.of(new Choice("semi", false, "the build has no integer form")), choices(engine,
                    "SELECT id FROM f WHERE k IN (SELECT k FROM f)", out));
        }
    }

    @Test
    void testAProbeBatchOfAnotherFormIsTestedOnTheBoxedSet() {
        final var keys = new Schema(List.of(Field.of("k", DataType.INT64)));
        final var probe = new ArrayList<Object>();
        for (var i = 0; i < 60; i++) {
            probe.add(i % 9 == 0 ? null : (long) i);
        }
        final var midnight = Instant.parse("2024-01-01T00:00:00Z");
        try (var engine = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(engine.register("b", ok(Table.rows("b", List.of(Map.of("k", 3L), Map.of("k", 4L)), keys))));
            ok(engine.register("p", ok(Table.of("p", List.of(ok(ListColumn.of("k", DataType.INT64, probe))),
                    keys))));
            ok(engine.register("d", ok(Table.rows("d", List.of(Map.of("k", midnight)), new Schema(List.of(
                    Field.of("k", DataType.DATE)))))));
            ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("k", midnight), Map.of("k",
                    midnight.plusSeconds(1))), new Schema(List.of(Field.of("k", DataType.TIMESTAMP)))))));
            final var out = new ArrayList<Table>();
            final var boxed = List.of(new Choice("semi", true, "one integer key"), new Choice("semi", false,
                    "a probe batch of another form"));
            assertEquals(boxed, choices(engine, "SELECT k FROM p WHERE k IN (SELECT k FROM b)", out));
            assertEquals(List.of(3L, 4L), sorted(out.getFirst()));
            // A timestamp probe against a date build: another domain, so the boxed set, where a date equals its
            // midnight.
            assertEquals(boxed, choices(engine, "SELECT k FROM t WHERE k IN (SELECT k FROM d)", out));
            assertEquals(List.of(midnight), out.getLast().column(0).values());
        }
    }

    @Test
    void testASpilledPartitionTestsItsBoxedKeySet() {
        final var p = table("p", Field.of("k", DataType.INT64), 4000, 11);
        final var b = table("b", Field.of("k", DataType.INT64), 4000, 12);
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(4096).directory(directory).build()))) {
            ok(engine.register("p", p));
            ok(engine.register("b", b));
            for (final var sql : FORMS) {
                final var out = new ArrayList<Table>();
                final var seen = choices(engine, sql, out);
                assertFalse(seen.isEmpty(), sql);
                assertTrue(seen.stream().allMatch(choice -> choice.equals(new Choice("semi", false,
                        "a spilled partition's key set"))), sql + " " + seen);
                assertEquals(reference(sql, p, b), sorted(out.getFirst()), sql);
            }
        }
    }

    @Test
    void testANarrowRangeIsABitmapAndAWideOneAHashedTable() {
        final var random = new Random(198);
        for (final var spread : List.of(1L, 1000003L, Long.MAX_VALUE / 3)) {
            final var built = new ArrayList<Long>();
            for (var i = 0; i < 500; i++) {
                built.add(i % 23 == 0 ? null : (random.nextInt(600) - 300) * spread);
            }
            final var probed = new ArrayList<Long>();
            for (var i = 0; i < 2000; i++) {
                probed.add(i % 17 == 0 ? null : (random.nextInt(900) - 450) * spread);
            }
            final var members = Members.of(Members.view(ok(IntegerColumn.of("k", DataType.INT64, built))));
            assertEquals(spread == 1, members.dense(), "spread " + spread);
            final var view = Members.view(ok(IntegerColumn.of("k", DataType.INT64, probed)));
            final var set = new HashSet<Long>(built);
            for (final var semi : List.of(true, false)) {
                for (final var nulls : List.of(true, false)) {
                    final var rows = new int[probed.size()];
                    final var count = members.select(view.values(), view.nulls(), semi, nulls, rows);
                    final var want = new ArrayList<Integer>();
                    for (var i = 0; i < probed.size(); i++) {
                        final var value = probed.get(i);
                        if (value == null ? nulls : set.contains(value) == semi) {
                            want.add(i);
                        }
                    }
                    final var got = new ArrayList<Integer>();
                    for (var k = 0; k < count; k++) {
                        got.add(rows[k]);
                    }
                    assertEquals(want, got, "spread " + spread + " semi " + semi + " nulls " + nulls);
                }
            }
        }
        // A span past 2^62 overflows the subtraction: hashed.
        final var extremes = Members.of(Members.view(ok(IntegerColumn.of("k", DataType.INT64, List.of(Long.MIN_VALUE,
                Long.MAX_VALUE)))));
        assertFalse(extremes.dense());
        assertNull(Members.view(ok(FloatColumn.of("k", DataType.FLOAT64, List.of(1.0)))));
    }
}
