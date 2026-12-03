package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Batch;
import com.libdbm.bigdata.sql.internal.BinaryOperator;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.sql.internal.Fixtures.bools;
import static com.libdbm.bigdata.sql.internal.Fixtures.decimals;
import static com.libdbm.bigdata.sql.internal.Fixtures.doubles;
import static com.libdbm.bigdata.sql.internal.Fixtures.ints;
import static com.libdbm.bigdata.sql.internal.Fixtures.strings;
import static com.libdbm.bigdata.sql.internal.Fixtures.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the column, literal and binary expressions over one batch, the columns an expression reads, and the
 * evaluation of a subset of rows. Every expected value over the batch is what reference expressions
 * return for the same batch, captured by running them.
 */
class PhysicalExpressionTests {

    private static final PhysicalColumnExpression A = new PhysicalColumnExpression("a", DataType.INT64, "t");
    private static final PhysicalColumnExpression B = new PhysicalColumnExpression("b", DataType.FLOAT64, null);
    private static final PhysicalColumnExpression D = new PhysicalColumnExpression("d", DataType.DECIMAL, null, 10,
            2, List.of());
    private static final PhysicalColumnExpression S = new PhysicalColumnExpression("s", DataType.STRING, null);
    private static final PhysicalColumnExpression F = new PhysicalColumnExpression("f", DataType.BOOLEAN, null);
    private static final PhysicalColumnExpression M = new PhysicalColumnExpression("m", DataType.INT64, null);
    private static final PhysicalLiteralExpression NULL = literal(null, DataType.NULL);

    private Batch batch;

    private static PhysicalLiteralExpression literal(final Object value, final DataType type) {
        return new PhysicalLiteralExpression(value, type);
    }

    private static PhysicalBinaryExpression binary(final PhysicalExpression left, final BinaryOperator operator,
            final PhysicalExpression right, final DataType type) {
        return new PhysicalBinaryExpression(left, operator, right, type);
    }

    private static PhysicalBinaryExpression test(final PhysicalExpression left, final BinaryOperator operator,
            final PhysicalExpression right) {
        return binary(left, operator, right, DataType.BOOLEAN);
    }

    /**
     * An int64 column reference.
     */
    private static PhysicalColumnExpression column(final String name) {
        return new PhysicalColumnExpression(name, DataType.INT64, null);
    }

    /**
     * {@code left + right}, as int64.
     */
    private static PhysicalBinaryExpression plus(final PhysicalExpression left, final PhysicalExpression right) {
        return binary(left, BinaryOperator.PLUS, right, DataType.INT64);
    }

    /**
     * The names {@code expression} reads, or empty when it cannot say.
     */
    private static Optional<Set<String>> names(final PhysicalExpression expression) {
        return expression.references().map(references -> references.stream().map(PhysicalColumnExpression::name)
                .collect(Collectors.toSet()));
    }

    /**
     * Int64 columns a, b and c over {@code rows} rows, a = i, b = 10 * i, c = 100 * i.
     */
    private static Batch numbers(final int rows) {
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (final var name : List.of("a", "b", "c")) {
            final var scale = name.equals("a") ? 1L : name.equals("b") ? 10L : 100L;
            columns.add(IntegerColumn.of(name, DataType.INT64, LongStream.range(0, rows).map(i -> i * scale).boxed()
                    .toList(), true).value());
            fields.add(Field.of(name, DataType.INT64, true));
        }
        return new Batch(columns, new Schema(fields), rows);
    }

    /**
     * The table {@code t}: {@code rows} rows of random values, NULLs among them.
     */
    private static Table table(final Random random, final int rows) {
        final var ints = new ArrayList<Long>();
        final var records = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < rows; i++) {
            ints.add(pick(random, null, 0L, 1L, -1L, 7L, 42L, -300L, 3037000500L, -9223372036854775807L));
        }
        for (var i = 0; i < rows; i++) {
            final var row = new HashMap<String, Object>();
            row.put("i", ints.get(i));
            row.put("j", ints.get(rows - 1 - i));
            row.put("d", pick(random, null, 0.0, -0.0, 1.5, -2.25, Double.NaN, 1e300, 0.1));
            row.put("s", pick(random, null, "", "a", "abc", "A%c", "x_y", "é", "12", "true"));
            row.put("m", pick(random, null, BigInteger.ZERO, BigInteger.valueOf(150), BigInteger.valueOf(-7),
                    BigInteger.ONE));
            row.put("b", pick(random, null, true, false));
            records.add(row);
        }
        // The values are drawn a row at a time.
        return ok(Table.rows("t", records, new Schema(List.of(Field.of("i", DataType.INT64), Field.of("j",
                DataType.INT64), Field.of("d", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.decimal("m",
                        18, 2),
                Field.of("b", DataType.BOOLEAN)))));
    }

    @SafeVarargs
    private static <T> T pick(final Random random, final T... choices) {
        return choices[random.nextInt(choices.length)];
    }

    /**
     * The same value, NaN equal to NaN and -0.0 to 0.0.
     */
    private static boolean same(final Object a, final Object b) {
        if (a instanceof Double x && b instanceof Double y) {
            return x.isNaN() && y.isNaN() || x.doubleValue() == y.doubleValue();
        }
        return Objects.equals(a, b);
    }

    /**
     * {@code expression} gives each row of {@code batch} the value it gives that row alone, and
     * fails on the batch exactly when it fails on a row.
     */
    private static void agree(final String sql, final PhysicalExpression expression, final Batch batch) {
        final var alone = new ArrayList<Object>();
        var failed = false;
        for (var i = 0; i < batch.rows(); i++) {
            final var slice = batch.slice(i, i + 1);
            final var row = Malformed.caught(() -> expression.column(slice));
            failed |= !row.ok();
            alone.add(row.ok() ? row.value().value(0) : null);
        }
        final var whole = Malformed.caught(() -> expression.column(batch));
        assertEquals(failed, !whole.ok(), () -> "failure differs for " + sql + ": " + (whole.ok() ? "" : whole
                .error().message()));
        if (!whole.ok()) {
            return;
        }
        for (var i = 0; i < batch.rows(); i++) {
            final var row = i;
            assertTrue(same(whole.value().value(row), alone.get(row)), () -> "row " + row + " of " + sql + ": "
                    + whole.value().value(row) + " vs " + alone.get(row));
        }
    }

    @BeforeEach
    void setup() {
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64), Field.of("b", DataType.FLOAT64),
                Field.decimal("d", 10, 2), Field.of("s", DataType.STRING), Field.of("f", DataType.BOOLEAN),
                Field.of("m", DataType.INT64)).stream().map(field -> field.withQualifier("t")).toList());
        batch = new Batch(List.of(ints(1L, 2L, null, 4L).withName("a"), doubles(0.5, 2.5, 1.0, null).withName("b"),
                decimals(150L, 200L, null, -25L).withName("d"),
                strings("apple", "banana", "avocado", null).withName("s"),
                bools(true, false, null, true).withName("f"),
                ints(Long.MAX_VALUE, 1L, 1L, 1L).withName("m")), schema, 4);
    }

    // The columns an expression reads, and a subset of rows. PhysicalExpression is sealed, and every kind it permits
    // says what it reads.

    @Test
    void testColumn() {
        assertEquals("int64[1,2,null,4]", text(A.column(batch)));
        assertEquals("TFNT", text(F.mask(batch)));
        final var missing = new PhysicalColumnExpression("zz", DataType.INT64, "u").column(batch);
        assertEquals("ERR Unknown column: u.zz", text(missing));
        assertEquals(Kind.INVALID, missing.error().kind());
        assertEquals(Optional.of(Set.of(A)), A.references());
    }

    @Test
    void testLiteral() {
        assertEquals("int64[7,7,7,7]", text(literal(7L, DataType.INT64).column(batch)));
        assertEquals("TTTT", text(literal(true, DataType.BOOLEAN).mask(batch)));
        assertEquals("NNNN", text(NULL.mask(batch)));
        assertEquals(Optional.of(Set.of()), NULL.references());
    }

    @Test
    void testArithmetic() {
        assertEquals("int64[2,3,null,5]",
                text(binary(A, BinaryOperator.PLUS, literal(1L, DataType.INT64), DataType.INT64).column(batch)));
        assertEquals("ERR division by zero",
                text(binary(A, BinaryOperator.DIVIDE, literal(0L, DataType.INT64), DataType.FLOAT64).column(batch)));
        assertEquals("ERR integer overflow in \"expr\": 9223372036854775807 + 1 exceeds the signed 64-bit range "
                + "(cast an operand to a wider/decimal type)",
                text(binary(M, BinaryOperator.PLUS, A, DataType.INT64).column(batch)));
        final var product = binary(D, BinaryOperator.TIMES, D, DataType.DECIMAL);
        assertEquals("decimal[big:22500,big:40000,null,big:625]", text(product.column(batch)));
        assertEquals(4, product.scale());
        assertEquals(38, product.precision());
        final var sum = binary(D, BinaryOperator.PLUS, A, DataType.DECIMAL);
        assertEquals("decimal[big:250,big:400,null,big:375]", text(sum.column(batch)));
        assertEquals(2, sum.scale());
        assertNull(binary(A, BinaryOperator.PLUS, A, DataType.INT64).scale());
    }

    @Test
    void testComparisons() {
        assertEquals("FTNT", text(test(A, BinaryOperator.GREATER, literal(1L, DataType.INT64)).mask(batch)));
        assertEquals("FFNT", text(test(literal(2L, DataType.INT64), BinaryOperator.LESS, A).mask(batch)));
        assertEquals("boolean[false,false,null,null]", text(test(A, BinaryOperator.EQUAL, B).column(batch)));
        assertEquals("FTNN", text(test(A, BinaryOperator.LESSEQUAL, B).mask(batch)));
        assertEquals("TFNF", text(test(D, BinaryOperator.EQUAL, literal(1.5, DataType.FLOAT64)).mask(batch)));
        assertEquals("FTNF", text(test(literal(2L, DataType.INT64), BinaryOperator.EQUAL, D).mask(batch)));
    }

    @Test
    void testLogic() {
        final var greater = test(A, BinaryOperator.GREATER, literal(1L, DataType.INT64));
        final var less = test(B, BinaryOperator.LESS, literal(2L, DataType.INT64));
        assertEquals("FFNN", text(test(greater, BinaryOperator.AND, less).mask(batch)));
        assertEquals("boolean[true,true,true,true]", text(test(greater, BinaryOperator.OR, less).column(batch)));
        assertEquals("NFNN", text(test(F, BinaryOperator.AND, NULL).mask(batch)));
        assertEquals(Optional.of(Set.of(A, B)), test(greater, BinaryOperator.AND, less).references());
    }

    @Test
    void testNullTests() {
        assertEquals("FFTF", text(test(A, BinaryOperator.ISNULL, NULL).mask(batch)));
        assertEquals("boolean[true,true,true,false]", text(test(S, BinaryOperator.NOTNULL, NULL).column(batch)));
    }

    @Test
    void testLike() {
        assertEquals("boolean[true,false,true,null]",
                text(test(S, BinaryOperator.LIKE, literal("a%", DataType.STRING)).column(batch)));
        assertEquals("TFTN", text(test(S, BinaryOperator.UNLIKE, literal("_a%", DataType.STRING)).mask(batch)));
        assertEquals("FTFN", text(test(S, BinaryOperator.LIKE, literal("%an%a", DataType.STRING)).mask(batch)));
        // `_` is one code point, so it matches a character outside the BMP.
        assertEquals("TTTT", text(test(literal("😀x", DataType.STRING), BinaryOperator.LIKE,
                literal("_x", DataType.STRING)).mask(batch)));
    }

    @Test
    void testEvaluateOneRow() {
        final var times = binary(A, BinaryOperator.TIMES, literal(10L, DataType.INT64), DataType.INT64);
        assertEquals(20L, times.evaluate(batch, 1).value());
        assertNull(times.evaluate(batch, 2).value());
    }

    @Test
    void testOfEachExpressionAreTheColumnsItReads() {
        final var a = column("a");
        final var b = column("b");
        final var c = column("c");
        assertEquals(Optional.of(Set.of("a")), names(a));
        assertEquals(Optional.of(Set.of()), names(literal(1L, DataType.INT64)));
        assertEquals(Optional.of(Set.of("a", "b")), names(plus(a, b)));
        final var abs = Functions.find("ABS").orElseThrow();
        assertEquals(Optional.of(Set.of("a", "c")), names(new PhysicalFunctionExpression("ABS", abs,
                List.of(plus(a, c)), new Builtin.Signature(DataType.INT64, null, null))));
        assertEquals(Optional.of(Set.of("c")),
                names(new PhysicalCastExpression(c, DataType.STRING, null, null, false)));
        assertEquals(Optional.of(Set.of("a", "b")), names(new PhysicalInExpression(a, List.of(b), false)));
        assertEquals(Optional.of(Set.of("a", "b")), names(new PhysicalCaseExpression(
                List.of(new PhysicalCaseExpression.When(a, b)), literal(0L, DataType.INT64), DataType.INT64)));
    }

    @Test
    void testGathersOnlyTheReferencedColumns() {
        final var picked = PhysicalExpression.subset(numbers(5), new int[]{1, 3}, plus(column("a"), column("c")))
                .value();
        assertEquals(2, picked.rows());
        assertEquals(List.of("a", "c"), picked.schema().names());
        assertEquals("int64[101,303]", text(plus(column("a"), column("c")).column(picked)));
    }

    /**
     * Random expression trees over {@link #table}'s columns, each of a known type, as SQL.
     */
    private record Trees(Random random) {

        private static final List<DataType> NUMERIC = List.of(DataType.INT64, DataType.FLOAT64, DataType.DECIMAL);

        private <T> T choose(final List<T> choices) {
            return choices.get(random.nextInt(choices.size()));
        }

        String any(final int depth) {
            return switch (random.nextInt(4)) {
                case 0 -> numeric(depth, null);
                case 1 -> bool(depth);
                case 2 -> text(depth);
                default -> when(depth, choose(List.of(DataType.INT64, DataType.STRING)));
            };
        }

        private String column(final DataType type) {
            return switch (type) {
                case INT64 -> choose(List.of("i", "j"));
                case FLOAT64 -> "d";
                case DECIMAL -> "m";
                case STRING -> "s";
                default -> "b";
            };
        }

        String numeric(final int depth, final DataType type) {
            final var kind = type != null ? type : choose(NUMERIC);
            if (depth <= 0 || random.nextInt(3) == 0) {
                return random.nextBoolean() ? column(kind) : kind == DataType.FLOAT64 ? "2.5" : "3";
            }
            return switch (random.nextInt(5)) {
                case 0 -> {
                    final var left = numeric(depth - 1, null);
                    final var right = numeric(depth - 1, null);
                    yield "(" + left + " " + choose(List.of("+", "-", "*", "/", "%")) + " " + right + ")";
                }
                case 1 -> choose(List.of("ABS", "ROUND", "FLOOR")) + "(" + numeric(depth - 1, null) + ")";
                case 2 -> "COALESCE(" + numeric(depth - 1, DataType.INT64) + ", " + numeric(depth - 1,
                        DataType.INT64) + ")";
                case 3 -> "CAST(" + text(depth - 1) + " AS BIGINT)";
                default -> when(depth, DataType.INT64);
            };
        }

        String bool(final int depth) {
            if (depth <= 0 || random.nextInt(4) == 0) {
                return column(DataType.BOOLEAN);
            }
            return switch (random.nextInt(4)) {
                case 0 -> {
                    final var type = choose(NUMERIC);
                    final var left = numeric(depth - 1, type);
                    yield "(" + left + " " + choose(List.of("<", "=", ">=", "<>")) + " " + numeric(depth - 1, type)
                            + ")";
                }
                case 1 -> "(" + bool(depth - 1) + " " + choose(List.of("AND", "OR")) + " " + bool(depth - 1) + ")";
                case 2 -> "(" + text(depth - 1) + " " + choose(List.of("LIKE", "NOT LIKE")) + " '"
                        + choose(List.of("a%", "%c", "_", "%")) + "')";
                default -> "(" + any(depth - 1) + " " + choose(List.of("IS NULL", "IS NOT NULL")) + ")";
            };
        }

        String text(final int depth) {
            if (depth <= 0 || random.nextInt(3) == 0) {
                return column(DataType.STRING);
            }
            return switch (random.nextInt(3)) {
                case 0 -> choose(List.of("UPPER", "LOWER", "TRIM")) + "(" + text(depth - 1) + ")";
                case 1 -> "CAST(" + numeric(depth - 1, null) + " AS VARCHAR)";
                default -> "CONCAT(" + text(depth - 1) + ", " + text(depth - 1) + ")";
            };
        }

        private String result(final int depth, final DataType type) {
            return type == DataType.STRING ? text(depth - 1) : numeric(depth - 1, type);
        }

        String when(final int depth, final DataType type) {
            final var out = new StringBuilder("CASE");
            for (var n = 1 + random.nextInt(2); n > 0; n--) {
                out.append(" WHEN ").append(bool(depth - 1)).append(" THEN ").append(result(depth, type));
            }
            if (random.nextBoolean()) {
                out.append(" ELSE ").append(result(depth, type));
            }
            return out.append(" END").toString();
        }
    }

    /**
     * 40 seeds, each 25 random expression trees of depth 3 over a random batch of 24 rows; each tree gives every row
     * of the batch the value it gives that row alone, and fails on the batch exactly when it fails on a row. Each tree
     * is written as SQL and planned, so it is typed by the planner's own rules, and run over the batch the table scan
     * gives. The seeds draw from {@link Random}.
     */
    @Nested
    class ABatchAgreesWithEachOfItsRowsAlone {

        static IntStream seeds() {
            return IntStream.range(0, 40);
        }

        @ParameterizedTest
        @MethodSource("seeds")
        void testSeed(final int seed) {
            final var random = new Random(seed);
            final var catalog = new Catalog();
            catalog.register("t", table(random, 24));
            final var planner = new QueryPlanner(catalog, EngineOptions.defaults());
            for (var n = 0; n < 25; n++) {
                final var sql = "SELECT " + new Trees(random).any(3) + " AS v FROM t";
                final var plan = (PhysicalProjection) ok(planner.plan(ok(new SQLParser().parse(sql))));
                final Batch batch;
                try (var scan = plan.input().execute()) {
                    batch = ok(scan.next()).orElseThrow();
                }
                agree(sql, plan.expressions().getFirst(), batch);
            }
        }
    }
}
