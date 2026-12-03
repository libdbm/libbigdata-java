package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * IN, NOT IN, EXISTS and NOT EXISTS over one integer, date or decimal key test a typed membership table (a bitmap for
 * a narrow key range, a hashed table otherwise) and answer as the boxed key set does. Each case draws its rows from a
 * seeded generator; the boxed engine is the reference.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SemiMembersTests {

    private SQLEngine fast;
    private SQLEngine slow;

    /**
     * The one column's values, sorted by their text.
     */
    private static List<Object> answer(final SQLEngine engine, final String sql) {
        final var values = new ArrayList<>(ok(engine.execute(sql)).column(0).values());
        values.sort(Comparator.comparing(String::valueOf));
        return values;
    }

    static Stream<Arguments> domains() {
        final var day = Instant.parse("2022-01-01T00:00:00Z");
        return Stream.of(
                Arguments.of("integers in a narrow range", DataType.INT64, (LongFunction<Object>) v -> v, false),
                Arguments.of("integers spread wide", DataType.INT64, (LongFunction<Object>) v -> v * 1000003
                        + (1L << 40), true),
                Arguments.of("dates", DataType.DATE, (LongFunction<Object>) v -> day.plus(Duration.ofDays(v)), false),
                Arguments.of("decimals", DataType.DECIMAL, (LongFunction<Object>) v -> BigInteger.valueOf(v * 25),
                        false));
    }

    @BeforeEach
    void setup() {
        fast = ok(SQLEngine.open(EngineOptions.unbounded()));
        slow = ok(SQLEngine.open(EngineOptions.unbounded()));
    }

    @AfterEach
    void teardown() {
        fast.close();
        slow.close();
    }

    /**
     * {@code rows} typed in {@code fast} and boxed in {@code slow}, as table {@code name}.
     */
    private void register(final String name, final List<Map<String, Object>> rows, final Schema schema) {
        final var typed = ok(Table.rows(name, rows, schema));
        ok(fast.register(name, typed));
        final var columns = new ArrayList<Column>();
        for (final var field : schema.fields()) {
            columns.add(ok(ListColumn.of(field.name(), field.type(), typed.column(field.name()).value().orElseThrow()
                    .values())));
        }
        ok(slow.register(name, ok(Table.of(name, columns, schema))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("domains")
    void testLabel(final String label, final DataType type, final LongFunction<Object> make, final boolean wide) {
        final var random = new Random(198);
        final var key = type == DataType.DECIMAL ? Field.of("k", type).withDecimal(12, 2) : Field.of("k", type);
        final var probes = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("k", i % 17 == 0 ? null : make.apply(random.nextInt(wide ? 500 : 900)));
            probes.add(row);
        }
        register("p", probes, new Schema(List.of(Field.of("id", DataType.INT64), key)));
        final var builds = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400; i++) {
            final var row = new HashMap<String, Object>();
            row.put("k", i % 23 == 0 ? null : make.apply(random.nextInt(wide ? 500 : 600)));
            builds.add(row);
        }
        register("b", builds, new Schema(List.of(key)));
        for (final var sql : List.of("SELECT id FROM p WHERE k IN (SELECT k FROM b)",
                "SELECT id FROM p WHERE k NOT IN (SELECT k FROM b WHERE k IS NOT NULL)",
                "SELECT id FROM p WHERE k NOT IN (SELECT k FROM b)",
                "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k)",
                "SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k)")) {
            assertEquals(answer(slow, sql), answer(fast, sql), label + ": " + sql);
        }
    }

    @Test
    void testAProbeOfAnotherFormThanTheBuildIsAnsweredBoxed() {
        // The build's key is typed, the probe's boxed: the membership table does not hold the probe's form, so the
        // boxed key set answers it.
        final var keys = new Schema(List.of(Field.of("k", DataType.INT64)));
        final var build = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50; i++) {
            build.add(Map.of("k", i * 3L));
        }
        ok(fast.register("b", ok(Table.rows("b", build, keys))));
        final var probe = new ArrayList<Object>();
        for (var i = 0; i < 200; i++) {
            probe.add(i % 9 == 0 ? null : (long) i);
        }
        ok(fast.register("p", ok(Table.of("p", List.of(ok(ListColumn.of("k", DataType.INT64, probe))), keys))));
        final var want = new ArrayList<Object>();
        for (var i = 0L; i < 150; i += 3) {
            if (i % 9 != 0) {
                want.add(i);
            }
        }
        want.sort(Comparator.comparing(String::valueOf));
        assertEquals(want, answer(fast, "SELECT k FROM p WHERE k IN (SELECT k FROM b)"));
    }
}
