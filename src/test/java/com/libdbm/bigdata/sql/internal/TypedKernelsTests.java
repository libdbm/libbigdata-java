package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.physical.Choice;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path the expression kernels take. A comparison of a date,
 * timestamp, time or decimal column held as integers with a literal or with another such column, decimal {@code +},
 * {@code -} and {@code *} over such columns, int64 columns and literals, and a one-branch CASE over columns or
 * literals of an int64, float or primitive type run on the integers; each answer (values, types, precision, scale and
 * nullability) is the one the same query gives over the same table held boxed.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class TypedKernelsTests {

    private static final int N = 2000;

    private static final long DAY = 86_400L;

    /**
     * The fields of {@link #table}.
     */
    private static final List<Field> FIELDS = List.of(Field.of("rn", DataType.INT64), Field.of("d", DataType.DATE),
            Field.of("e", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.of("tm", DataType.TIME),
            Field.of("tn", DataType.TIME), Field.of("a", DataType.DECIMAL).withDecimal(12, 2),
            Field.of("b", DataType.DECIMAL).withDecimal(18, 4), Field.of("i", DataType.INT64),
            Field.of("f", DataType.FLOAT64));

    /**
     * A value for field {@code name} drawn from {@code random}, NULL about one row in nine, negatives among them.
     */
    private static Object value(final String name, final Random random) {
        if (random.nextInt(9) == 0) {
            return null;
        }
        final var pick = random.nextInt(60) - 30;
        return switch (name) {
            case "d", "e" -> Instant.ofEpochSecond(DAY * (19_700 + pick));
            case "ts" -> Instant.ofEpochSecond(DAY * (19_700 + pick / 2) + 43_200 * (pick & 1), 1000L * pick * pick);
            case "tm", "tn" -> Duration.ofSeconds(3600L * Math.abs(pick % 24), 1000L * pick * pick);
            case "a" -> BigInteger.valueOf(125L * pick + random.nextInt(4));
            case "b" -> BigInteger.valueOf(12_500L * pick + random.nextInt(100));
            case "i" -> (long) pick;
            case "f" -> pick * 0.5;
            default -> throw new IllegalArgumentException(name);
        };
    }

    /**
     * A table {@code t} of {@link #FIELDS}, typed.
     */
    private static Table table() {
        final var random = new Random(8);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < N; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            for (final var field : FIELDS.subList(1, FIELDS.size())) {
                row.put(field.name(), value(field.name(), random));
            }
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(FIELDS)));
    }

    /**
     * {@code table} with every column boxed.
     */
    private static Table boxed(final Table table) {
        final var columns = new ArrayList<Column>();
        for (final var field : table.schema().fields()) {
            columns.add(ok(ListColumn.of(field.name(), field.type(), table.column(field.name()).value().orElseThrow()
                    .values())));
        }
        return ok(Table.of(table.name(), columns, table.schema()));
    }

    /**
     * Each column's values of {@code table}.
     */
    private static List<List<Object>> values(final Table table) {
        final var out = new ArrayList<List<Object>>();
        for (var i = 0; i < table.schema().fields().size(); i++) {
            out.add(table.column(i).values());
        }
        return out;
    }

    /**
     * Run each of {@code queries} over {@code table} typed and boxed: each answer is the boxed one, field for field and
     * value for value, and {@code operator}'s notes are typed on the typed table when {@code typed} (boxed otherwise)
     * and never typed on the boxed one.
     */
    private static void check(final Table table, final String operator, final boolean typed,
            final List<String> queries) {
        try (var fast = ok(SQLEngine.open(EngineOptions.unbounded()));
                var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(fast.register("t", table));
            ok(slow.register("t", boxed(table)));
            for (final var sql : queries) {
                final var out = new ArrayList<Table>();
                final var seen = Choice.watch(() -> out.add(ok(fast.execute(sql)))).stream()
                        .filter(choice -> choice.operator().equals(operator)).toList();
                final var reference = Choice.watch(() -> out.add(ok(slow.execute(sql)))).stream()
                        .filter(choice -> choice.operator().equals(operator)).toList();
                assertFalse(seen.isEmpty(), sql);
                assertTrue(seen.stream().allMatch(choice -> choice.typed() == typed), sql + ": " + seen);
                assertTrue(reference.stream().noneMatch(Choice::typed), sql + ": " + reference);
                assertEquals(out.get(1).schema(), out.getFirst().schema(), sql);
                assertEquals(values(out.get(1)), values(out.getFirst()), sql);
            }
        }
    }

    /**
     * {@code template} with {@code ?} replaced by each comparison operator in turn.
     */
    private static List<String> operators(final String template) {
        final var out = new ArrayList<String>();
        for (final var operator : List.of("=", "<>", "<", "<=", ">", ">=")) {
            out.add(template.replace("?", operator));
        }
        return out;
    }

    @Test
    void testAPrimitiveColumnComparesWithALiteralOnItsIntegers() {
        final var queries = new ArrayList<String>();
        for (final var template : List.of("d ? DATE '2023-12-20'", "DATE '2023-12-20' ? d",
                "d ? TIMESTAMP '2023-12-20 12:00:00'", "d ? TIMESTAMP '2023-12-20 00:00:00'",
                "ts ? TIMESTAMP '2023-12-20 12:00:00.000049'", "ts ? DATE '2023-12-20'",
                "tm ? TIME '05:00:00.000144'", "a ? 1.25", "a ? -1.255", "a ? 3", "a ? -0.5e0", "2.5 ? a",
                "b ? 12.5", "b ? -37.50001")) {
            for (final var condition : operators(template)) {
                queries.add("SELECT rn, " + condition + " AS c FROM t");
                queries.add("SELECT rn FROM t WHERE " + condition);
            }
        }
        check(table(), "compare", true, queries);
    }

    @Test
    void testTwoPrimitiveColumnsCompareOnTheirIntegers() {
        final var queries = new ArrayList<String>();
        for (final var template : List.of("d ? e", "d ? ts", "ts ? e", "tm ? tn", "a ? b", "b ? a", "a ? a")) {
            for (final var condition : operators(template)) {
                queries.add("SELECT rn, " + condition + " AS c FROM t");
            }
        }
        check(table(), "compare", true, queries);
    }

    @Test
    void testDecimalArithmeticRunsInInt64() {
        check(table(), "arithmetic", true, List.of("SELECT rn, a + b AS x, a - b AS y, a * b AS z FROM t",
                "SELECT rn, b - a AS x, b * a AS y, a * a AS z FROM t",
                "SELECT rn, a + i AS x, i - a AS y, i * a AS z, a * i AS w FROM t",
                "SELECT rn, a + 1 AS x, 1 - a AS y, a * 3 AS z, -2 * b AS w, a - 1.5 AS v FROM t",
                "SELECT SUM(a * 2 + b) AS s FROM t"));
    }

    @Test
    void testDecimalArithmeticPastEighteenDigitsTakesTheBigIntegerPath() {
        final var top = 999_999_999_999_999_999L;
        final var fields = List.of(Field.of("rn", DataType.INT64),
                Field.of("x", DataType.DECIMAL).withDecimal(18, 0), Field.of("y", DataType.DECIMAL).withDecimal(18, 0));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            row.put("x", i % 7 == 0 ? null : BigInteger.valueOf(i % 2 == 0 ? top - i : -(top - i)));
            row.put("y", BigInteger.valueOf(i % 2 == 0 ? i : -i));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, new Schema(fields)));
        // A sum that reaches 18 digits and no further is computed in int64.
        check(table, "arithmetic", true, List.of("SELECT rn, x + y AS s, y + x AS t FROM t"));
        // One that passes it, and a product past it, take the batch to BigInteger.
        check(table, "arithmetic", false, List.of("SELECT rn, x - 2 AS s FROM t", "SELECT rn, 2 - x AS s FROM t",
                "SELECT rn, x * y AS p FROM t", "SELECT rn, x * x AS p FROM t", "SELECT rn, x * 10 AS p FROM t"));
    }

    @Test
    void testDecimalsAtEveryScaleFromZeroToEighteen() {
        final var fields = new ArrayList<Field>();
        fields.add(Field.of("rn", DataType.INT64));
        for (var scale = 0; scale <= 18; scale++) {
            fields.add(Field.of("s" + scale, DataType.DECIMAL).withDecimal(18, scale));
        }
        final var random = new Random(18);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 300; i++) {
            final var row = new HashMap<String, Object>();
            row.put("rn", (long) i);
            for (var scale = 0; scale <= 18; scale++) {
                final var digits = random.nextInt(18) + 1;
                final var magnitude = random.nextLong(BigInteger.TEN.pow(digits).longValue());
                row.put("s" + scale, random.nextInt(11) == 0 ? null
                        : BigInteger.valueOf(random.nextBoolean() ? magnitude : -magnitude));
            }
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, new Schema(fields)));
        final var compared = new ArrayList<String>();
        final var added = new ArrayList<String>();
        for (var x = 0; x <= 18; x++) {
            for (var y = 0; y <= 18; y++) {
                compared.add("SELECT rn, s" + x + " < s" + y + " AS l, s" + x + " = s" + y + " AS e FROM t");
                if (Math.abs(x - y) <= 17) {
                    added.add("SELECT rn, s" + x + " + s" + y + " AS p, s" + x + " - s" + y + " AS m FROM t");
                }
            }
        }
        check(table, "compare", true, compared);
        // Sums of 18 random digits mostly pass 18 digits: whichever path a batch takes, the answer is the boxed one.
        try (var fast = ok(SQLEngine.open(EngineOptions.unbounded()));
                var slow = ok(SQLEngine.open(EngineOptions.unbounded()))) {
            ok(fast.register("t", table));
            ok(slow.register("t", boxed(table)));
            for (final var sql : added) {
                final var typed = ok(fast.execute(sql));
                final var reference = ok(slow.execute(sql));
                assertEquals(reference.schema(), typed.schema(), sql);
                assertEquals(values(reference), values(typed), sql);
            }
        }
    }

    @Test
    void testAnAlignmentPastSeventeenPlacesTakesTheBigIntegerPath() {
        final var fields = List.of(Field.of("x", DataType.DECIMAL).withDecimal(18, 0),
                Field.of("y", DataType.DECIMAL).withDecimal(18, 18));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 20; i++) {
            final var row = new HashMap<String, Object>();
            row.put("x", BigInteger.valueOf(i - 10));
            row.put("y", BigInteger.valueOf((i - 10) * 3L));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows, new Schema(fields)));
        check(table, "arithmetic", false, List.of("SELECT x + y AS s FROM t"));
        check(table, "compare", true, List.of("SELECT x < y AS l, y <> x AS u FROM t"));
    }

    @Test
    void testAOneBranchCaseIsChosenInOnePass() {
        check(table(), "case", true, List.of(
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN d ELSE e END AS x FROM t",
                "SELECT rn, CASE WHEN d < e THEN ts END AS x FROM t",
                "SELECT rn, CASE WHEN i > 0 THEN tm ELSE TIME '01:02:03.000004' END AS x FROM t",
                "SELECT rn, CASE WHEN f > 1 THEN a ELSE 0 END AS x FROM t",
                "SELECT rn, CASE WHEN f > 1 THEN -1.25 ELSE a END AS x FROM t",
                "SELECT rn, CASE WHEN a > 0 THEN i ELSE rn END AS x FROM t",
                "SELECT rn, CASE WHEN a > 0 THEN i ELSE 7 END AS x FROM t",
                "SELECT rn, CASE WHEN i IS NULL THEN 1.5e0 ELSE f END AS x FROM t",
                "SELECT rn, CASE WHEN rn > 5 THEN NULL ELSE f END AS x FROM t",
                "SELECT rn, CASE WHEN rn < 0 THEN f END AS x FROM t",
                "SELECT rn, CASE WHEN b > a THEN DATE '2024-02-29' ELSE d END AS x FROM t",
                "SELECT SUM(CASE WHEN f > 0 THEN i ELSE 0 END) AS s FROM t"));
    }

    @Test
    void testACaseOfAnotherShapeOrTypeIsBoxed() {
        check(table(), "case", false, List.of(
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN d WHEN rn % 3 = 1 THEN e END AS x FROM t",
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN i + 1 ELSE i END AS x FROM t",
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN 'a' ELSE 'b' END AS x FROM t",
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN a ELSE b END AS x FROM t",
                "SELECT rn, CASE WHEN rn % 3 = 0 THEN i ELSE f END AS x FROM t"));
    }
}
