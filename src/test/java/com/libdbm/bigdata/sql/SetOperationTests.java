package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UNION, UNION ALL, INTERSECT and EXCEPT in memory: their schema binding, type promotion across branches, the case of
 * their keywords, and branches of different types.
 */
class SetOperationTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static Table one(final String name, final String column, final DataType type, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, type, values, false))),
                new Schema(List.of(Field.of(column, type, false)))));
    }

    private static Table floats(final String name, final String column, final List<Double> values) {
        return ok(Table.of(name, List.of(ok(FloatColumn.of(column, DataType.FLOAT64, values, false))),
                new Schema(List.of(Field.of(column, DataType.FLOAT64, false)))));
    }

    private static Table decimals(final String name, final List<Long> unscaled, final int precision,
            final int scale) {
        return ok(Table.of(name, List.of(ok(ListColumn.of("d", DataType.DECIMAL,
                unscaled.stream().map(BigInteger::valueOf).toList(), false))),
                new Schema(List.of(Field.of("d", DataType.DECIMAL, false).withDecimal(precision, scale)))));
    }

    private static Decimal decimal(final long unscaled, final int scale) {
        return new Decimal(BigInteger.valueOf(unscaled), scale);
    }

    // Non-null ids under a nullable field.
    private static Table single(final List<Long> values) {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("id", DataType.INT64)))));
    }

    private static String sum(final int terms) {
        return String.join(" + ", Collections.nCopies(terms, "1"));
    }

    private static Table keyed(final String name, final List<Long> keys, final List<String> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("k", DataType.INT64, keys, false)),
                ok(StringColumn.of("v", values, false))),
                new Schema(List.of(Field.of("k", DataType.INT64, false),
                        Field.of("v", DataType.STRING, false)))));
    }

    /**
     * The INT64 field {@code name}, nullable when {@code nullable}.
     */
    private static Field nullability(final String name, final boolean nullable) {
        return Field.of(name, DataType.INT64, nullable);
    }

    /**
     * Left sides that each yield a NULL, under each set operation; DuckDB's rows, NULL first.
     */
    static List<Arguments> sides() {
        final var sides = Map.of("CASE", Map.entry("SELECT CASE WHEN b = 2 THEN a ELSE 1 END AS c FROM t2", 1),
                "MAX over an empty table", Map.entry("SELECT MAX(a) AS c FROM empty", 1),
                "LEFT JOIN column", Map.entry("SELECT y.v AS c FROM x LEFT JOIN y ON x.k = y.k", 10));
        final var out = new ArrayList<Arguments>();
        for (final var name : List.of("CASE", "MAX over an empty table", "LEFT JOIN column")) {
            final long value = sides.get(name).getValue();
            final var empty = name.startsWith("MAX");
            out.add(Arguments.of(name, "UNION ALL", sides.get(name).getKey(), value, empty
                    ? Arrays.asList(null, value) : Arrays.asList(null, value, value)));
            out.add(Arguments.of(name, "UNION", sides.get(name).getKey(), value, Arrays.asList(null, value)));
            out.add(Arguments.of(name, "INTERSECT", sides.get(name).getKey(), value, empty ? List.of()
                    : List.of(value)));
            out.add(Arguments.of(name, "EXCEPT", sides.get(name).getKey(), value,
                    Collections.singletonList((Object) null)));
        }
        return out;
    }

    // chains: a = {1, 1, 2, 3}, b = {2, 3, 3, 4}, c = {3, 5, 5}, d = {1, 6, 6}, n = (i 7, f 1.5)

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> column(final String sql, final String name) {
        return query(sql).column(name).value().orElseThrow().values();
    }

    // The column's values in numeric order.
    private List<Object> sorted(final String sql, final String name) {
        final var out = new ArrayList<>(column(sql, name));
        out.sort(Comparator.comparing(value -> new BigDecimal(value.toString())));
        return out;
    }

    private void chains() {
        for (final var entry : Map.of("a", List.of(1L, 1L, 2L, 3L), "b", List.of(2L, 3L, 3L, 4L), "c",
                List.of(3L, 5L, 5L), "d", List.of(1L, 6L, 6L)).entrySet()) {
            final var rows = entry.getValue().stream().map(value -> row("v", value)).toList();
            ok(engine.register(entry.getKey(), ok(Table.rows(entry.getKey(), rows))));
        }
        ok(engine.register("n", ok(Table.rows("n", List.of(row("i", 7L, "f", 1.5))))));
    }

    @Test
    void testMixedChainsMatchDuckDB() {
        chains();
        final var a = "SELECT v FROM a";
        final var b = "SELECT v FROM b";
        final var c = "SELECT v FROM c";
        final var d = "SELECT v FROM d";
        final var expected = new LinkedHashMap<String, List<Long>>();
        expected.put(a + " UNION ALL " + b + " UNION " + c + " UNION ALL " + d, List.of(1L, 1L, 2L, 3L, 4L, 5L, 6L,
                6L));
        expected.put(a + " UNION " + b + " UNION ALL " + c, List.of(1L, 2L, 3L, 3L, 4L, 5L, 5L));
        expected.put(a + " UNION ALL " + b + " EXCEPT " + c + " UNION ALL " + d, List.of(1L, 1L, 2L, 4L, 6L, 6L));
        expected.put(a + " INTERSECT " + b + " UNION ALL " + c, List.of(2L, 3L, 3L, 5L, 5L));
        expected.put(a + " UNION ALL " + b + " INTERSECT " + c + " UNION " + d, List.of(1L, 2L, 3L, 6L));
        expected.put(a + " UNION ALL " + b + " UNION ALL " + c + " UNION ALL " + d,
                List.of(1L, 1L, 1L, 2L, 2L, 3L, 3L, 3L, 3L, 4L, 5L, 5L, 6L, 6L));
        expected.put(a + " UNION " + b + " UNION " + c + " UNION " + d, List.of(1L, 2L, 3L, 4L, 5L, 6L));
        for (final var entry : expected.entrySet()) {
            assertEquals(entry.getValue(), sorted(entry.getKey(), "v"), entry.getKey());
        }
    }

    // depth limits

    @Test
    void testBranchTypesReconcileAcrossTheWholeChain() {
        chains();
        check("SELECT 1 AS x UNION ALL SELECT 2.5 UNION ALL SELECT i FROM n", "decimal(20,1)",
                List.of(decimal(10, 1), decimal(25, 1), decimal(70, 1)));
        check("SELECT CAST(1 AS INTEGER) AS x UNION ALL SELECT i FROM n UNION ALL SELECT 1.25", "decimal(21,2)",
                List.of(decimal(100, 2), decimal(700, 2), decimal(125, 2)));
        check("SELECT f AS x FROM n UNION ALL SELECT i FROM n UNION SELECT 3", "float64(null,null)",
                List.of(1.5, 7.0, 3.0));
    }

    private void check(final String sql, final String type, final List<Object> values) {
        final var table = query(sql);
        final var field = table.schema().fields().getFirst();
        assertEquals(1, table.schema().size(), sql);
        assertEquals(type, field.type().label() + "(" + field.precision() + "," + field.scale() + ")", sql);
        assertEquals(values, table.rows().stream().map(row -> row.values().iterator().next()).toList(), sql);
    }

    @Test
    void testThousandsOfBranchesNeitherRecurseNorCrash() {
        chains();
        for (final var count : List.of(1000, 5000)) {
            final var all = String.join(" UNION ALL ", Collections.nCopies(count, "SELECT v FROM c"));
            assertEquals(List.of(count * 3L), column("SELECT COUNT(*) AS n FROM (" + all + ") u", "n"),
                    String.valueOf(count));
            final var distinct = String.join(" UNION ", Collections.nCopies(count, "SELECT v FROM c"));
            assertEquals(List.of(3L, 5L), sorted(distinct, "v"), String.valueOf(count));
        }
    }

    @Test
    void testASetOperationBranchReadsItsOwnFile(@TempDir final Path directory) {
        try (var files = ok(SQLEngine.open(EngineOptions.builder().directory(directory).external(true).build()))) {
            ok(files.register("t", single(List.of(1L, 2L))));
            final var path = CTETests.parquet(directory.resolve("f.parquet"), single(List.of(3L, 4L, 5L)));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), ok(files.execute("SELECT id FROM t UNION ALL SELECT id FROM '"
                    + path + "' ORDER BY id")).column("id").value().orElseThrow().values());
            // A file in a branch's IN subquery is registered too.
            final var other = CTETests.parquet(directory.resolve("g.parquet"), single(List.of(4L)));
            assertEquals(List.of(3L, 4L, 5L), ok(files.execute("SELECT id FROM '" + path + "' EXCEPT SELECT id FROM t "
                    + "WHERE id IN (SELECT id FROM '" + other + "') ORDER BY id")).column("id").value().orElseThrow()
                    .values());
        }
    }

    private void depth() {
        ok(engine.register("c", ok(Table.rows("c", List.of(row("v", 3L))))));
    }

    @Test
    void testAnExpressionAtTheDepthLimitRunsOneDeeperIsInvalid() {
        depth();
        assertEquals(List.of(4096L), column("SELECT " + sum(4096) + " AS x", "x"));
        failsWith(engine.execute("SELECT " + sum(4097) + " AS x"), Kind.INVALID, "4096");
        final var and = String.join(" AND ", Collections.nCopies(4097, "v = 3"));
        failsWith(engine.execute("SELECT v FROM c WHERE " + and), Kind.INVALID, "4096");
    }

    // t1 = {1, 2, 3}, t2 = {2, 3, 4}, dups = {1, 1, 2}

    // The deepest nesting the parser's limits allow plans and runs, on the statement's own deep stack.
    @Test
    void testTheDeepestNestingTheParserAllowsRuns() {
        depth();
        final var cases = "CASE WHEN v = 3 THEN ".repeat(256) + "1" + " END".repeat(256);
        assertEquals(List.of(1L), column("SELECT " + cases + " AS x FROM c", "x"));
        final var parentheses = "(".repeat(256) + sum(3800) + ")".repeat(256);
        assertEquals(List.of(3800L), column("SELECT " + parentheses + " AS x FROM c", "x"));
        final var and = String.join(" AND ", Collections.nCopies(2000, "v = 3"));
        assertEquals(List.of(3L), column("SELECT v FROM c WHERE " + and, "v"));
    }

    @Test
    void testNestedChainsCountTowardOneDepth() {
        depth();
        // Neither chain reaches the limit alone; nested, the tree is deeper.
        failsWith(engine.execute("SELECT (" + sum(3000) + ") * 1 + " + sum(1500) + " AS x"), Kind.INVALID, "4096");
    }

    @Test
    void testEXCEPTAndINTERSECTChainsAreLimitedTo2048Branches() {
        depth();
        for (final var keyword : List.of("EXCEPT", "INTERSECT")) {
            final var at = query(String.join(" " + keyword + " ", Collections.nCopies(2048, "SELECT v FROM c")));
            assertEquals(keyword.equals("EXCEPT") ? 0 : 1, at.size(), keyword);
            failsWith(engine.execute(String.join(" " + keyword + " ", Collections.nCopies(2049, "SELECT v FROM c"))),
                    Kind.INVALID, "2048");
        }
    }

    private void ids() {
        ok(engine.register("t1", one("t1", "id", DataType.INT64, List.of(1L, 2L, 3L))));
        ok(engine.register("t2", one("t2", "id", DataType.INT64, List.of(2L, 3L, 4L))));
        ok(engine.register("dups", one("dups", "id", DataType.INT64, List.of(1L, 1L, 2L))));
    }

    @Test
    void testUNIONALLKeepsDuplicates() {
        ids();
        assertEquals(List.of(1L, 2L, 2L, 3L, 3L, 4L), sorted("SELECT id FROM t1 UNION ALL SELECT id FROM t2", "id"));
    }

    @Test
    void testUNIONDeduplicates() {
        ids();
        assertEquals(List.of(1L, 2L, 3L, 4L), sorted("SELECT id FROM t1 UNION SELECT id FROM t2", "id"));
    }

    @Test
    void testUNIONDedupsWithinASingleSideToo() {
        ids();
        assertEquals(List.of(1L, 2L, 3L, 4L), sorted("SELECT id FROM dups UNION SELECT id FROM t2", "id"));
    }

    @Test
    void testOneColumnKeysKeepFirstOccurrencesAndNULLs() {
        register("n1", Arrays.asList(3L, null, 1L, 3L, null, 2L), Arrays.asList("c", null, "a", "c", null, "b"));
        register("n2", Arrays.asList(2L, null, 4L, 4L), Arrays.asList("b", null, "d", "d"));
        for (final var key : List.of("k", "s")) {
            final var ints = key.equals("k");
            assertEquals(ints ? Arrays.asList(3L, null, 1L, 2L, 4L) : Arrays.asList("c", null, "a", "b", "d"),
                    first("SELECT " + key + " FROM n1 UNION SELECT " + key + " FROM n2"), key);
            assertEquals(ints ? Arrays.asList(null, 2L) : Arrays.asList(null, "b"),
                    first("SELECT " + key + " FROM n1 INTERSECT SELECT " + key + " FROM n2"), key);
            assertEquals(ints ? List.of(3L, 1L) : List.of("c", "a"),
                    first("SELECT " + key + " FROM n1 EXCEPT SELECT " + key + " FROM n2"), key);
        }
    }

    private void register(final String name, final List<Long> keys, final List<String> texts) {
        ok(engine.register(name, ok(Table.of(name, List.of(ok(IntegerColumn.of("k", DataType.INT64, keys)),
                ok(StringColumn.of("s", texts))),
                new Schema(List.of(Field.of("k", DataType.INT64),
                        Field.of("s", DataType.STRING)))))));
    }

    private List<Object> first(final String sql) {
        return query(sql).column(0).values();
    }

    @Test
    void testINTERSECTKeepsCommonDistinctRows() {
        ids();
        assertEquals(List.of(2L, 3L), sorted("SELECT id FROM t1 INTERSECT SELECT id FROM t2", "id"));
    }

    @Test
    void testEXCEPTKeepsLeftOnlyDistinctRows() {
        ids();
        assertEquals(List.of(1L), sorted("SELECT id FROM t1 EXCEPT SELECT id FROM t2", "id"));
    }

    @Test
    void testChainedSetOperationsRightAssociative() {
        ids();
        ok(engine.register("t3", one("t3", "id", DataType.INT64, List.of(4L, 5L))));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L),
                sorted("SELECT id FROM t1 UNION SELECT id FROM t2 UNION SELECT id FROM t3", "id"));
    }

    // decimal scale reconciliation: t = {1.5, 2.5} (scale 1), u = {1.50, 0.25} (scale 2)

    @Test
    void testMultiColumnUNIONMatchesOnWholeRows() {
        ok(engine.register("a", keyed("a", List.of(1L, 2L), List.of("x", "y"))));
        ok(engine.register("b", keyed("b", List.of(2L, 2L), List.of("y", "z"))));
        final var rows = new HashSet<String>();
        for (final var row : query("SELECT k, v FROM a UNION SELECT k, v FROM b").rows()) {
            rows.add(row.get("k") + "-" + row.get("v"));
        }
        assertEquals(Set.of("1-x", "2-y", "2-z"), rows); // (2, y) deduped
    }

    // The output row cap holds only rows an operator makes past what it reads, so no set operation is held to it.
    @Test
    void testASetOperationIsNotHeldToMaxOutputRows() {
        engine.close();
        engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(1L).build()));
        ids();
        assertEquals(List.of(1L, 2L, 2L, 3L, 3L, 4L), sorted("SELECT id FROM t1 UNION ALL SELECT id FROM t2", "id"));
        assertEquals(List.of(1L, 2L, 3L, 4L), sorted("SELECT id FROM t1 UNION SELECT id FROM t2", "id"));
        assertEquals(List.of(2L, 3L), sorted("SELECT id FROM t1 INTERSECT SELECT id FROM t2", "id"));
        assertEquals(List.of(1L), sorted("SELECT id FROM t1 EXCEPT SELECT id FROM t2", "id"));
    }

    private void scales() {
        ok(engine.register("t", decimals("t", List.of(15L, 25L), 10, 1)));
        ok(engine.register("u", decimals("u", List.of(150L, 25L), 10, 2)));
    }

    private List<Object> ds(final String sql) {
        return query(sql).rows().stream().map(row -> row.get("d")).toList();
    }

    @Test
    void testINTERSECTMatchesByValueAcrossDifferingScales() {
        scales();
        // Only 1.5 is common, at the wider scale.
        assertEquals(List.of(decimal(150, 2)), ds("SELECT d FROM t INTERSECT SELECT d FROM u"));
    }

    @Test
    void testEXCEPTExcludesByValueAcrossDifferingScales() {
        scales();
        // 2.5 must not be dropped by a false match against 0.25 (both an unscaled 25).
        assertEquals(List.of(decimal(250, 2)), ds("SELECT d FROM t EXCEPT SELECT d FROM u"));
    }

    // set-operation schema binding

    @Test
    void testUNIONDedupsByValueAndYieldsOneScale() {
        scales();
        final var result = query("SELECT d FROM t UNION SELECT d FROM u");
        assertEquals(2, result.schema().fields().getFirst().scale());
        assertEquals(Set.of(decimal(25, 2), decimal(150, 2), decimal(250, 2)),
                new HashSet<>(result.rows().stream().map(row -> row.get("d")).toList()));
    }

    @Test
    void testReconciledPrecisionWidensForTheAddedDigits() {
        ok(engine.register("a", decimals("a", List.of(999L), 3, 1))); // 99.9, decimal(3,1)
        ok(engine.register("b", decimals("b", List.of(125L), 3, 2))); // 1.25, decimal(3,2)
        final var field = query("SELECT d FROM a UNION SELECT d FROM b").schema().fields().getFirst();
        assertEquals(2, field.scale());
        assertEquals(4, field.precision()); // decimal(3,2) cannot hold 99.90
    }

    private void binding() {
        ok(engine.register("one", one("x", "a", DataType.INT64, List.of(1L, 2L))));
        ok(engine.register("diff", one("x", "x", DataType.INT64, List.of(3L))));
        ok(engine.register("two", ok(Table.of("y", List.of(ok(IntegerColumn.of("a", DataType.INT64,
                List.of(9L), false)), ok(IntegerColumn.of("b", DataType.INT64, List.of(8L), false))),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.INT64, false)))))));
        ok(engine.register("wide", one("x", "a", DataType.INT32, List.of(7L))));
    }

    @Test
    void testMismatchedArityThrowsWasBSilentlyDiscarded() {
        binding();
        failsWith(engine.execute("SELECT a FROM one UNION ALL SELECT a, b FROM two"), Kind.SCHEMA);
    }

    @Test
    void testValidPositionalUnionWithDifferentNamesUsesLeftNames() {
        binding();
        final var result = query("SELECT a FROM one UNION ALL SELECT x FROM diff");
        assertEquals(List.of("a"), result.schema().names()); // the left name
        assertEquals(List.of(1L, 2L, 3L), sorted("SELECT a FROM one UNION ALL SELECT x FROM diff", "a"));
    }

    // set-operation type promotion

    @Test
    void testSameTypePositionalUnionWorks() {
        binding();
        assertEquals(List.of(1L, 2L, 3L), sorted("SELECT a FROM one UNION ALL SELECT x FROM diff", "a"));
    }

    @Test
    void testACrossWidthUnionPromotesToTheCommonType() {
        binding();
        final var result = query("SELECT a FROM wide UNION ALL SELECT a FROM one");
        assertEquals(DataType.INT64, result.schema().fields().getFirst().type());
        assertEquals(List.of(1L, 2L, 7L), sorted("SELECT a FROM wide UNION ALL SELECT a FROM one", "a"));
    }

    @Test
    void testInt32UNIONALLInt64PromotesToInt64() {
        ok(engine.register("a", one("x", "n", DataType.INT32, List.of(1L, 2L))));
        ok(engine.register("b", one("x", "n", DataType.INT64, List.of(1L << 40))));
        assertEquals(List.of(1L, 2L, 1L << 40), sorted("SELECT n FROM a UNION ALL SELECT n FROM b", "n"));
        assertEquals(DataType.INT64,
                query("SELECT n FROM a UNION ALL SELECT n FROM b").schema().fields().getFirst().type());
    }

    @Test
    void testIntUNIONFloatPromotesToFloat64() {
        ok(engine.register("a", one("x", "n", DataType.INT64, List.of(1L, 2L))));
        ok(engine.register("b", floats("x", "n", List.of(2.5))));
        assertEquals(List.of(1.0, 2.0, 2.5), sorted("SELECT n FROM a UNION SELECT n FROM b", "n"));
        assertEquals(DataType.FLOAT64,
                query("SELECT n FROM a UNION SELECT n FROM b").schema().fields().getFirst().type());
    }

    @Test
    void testAnInt64TooLargeForFloat64FailsLoudNotRounds() {
        ok(engine.register("a", one("x", "n", DataType.INT64, List.of(9007199254740993L)))); // 2^53 + 1
        ok(engine.register("b", floats("x", "n", List.of(0.5))));
        failsWith(engine.execute("SELECT n FROM a UNION ALL SELECT n FROM b"), Kind.INVALID);
    }

    @Test
    void testTheErrorNamesTheColumnAndTheValue() {
        ok(engine.register("a", one("x", "n", DataType.INT64, List.of(9007199254740993L))));
        ok(engine.register("b", floats("x", "n", List.of(0.5))));
        final var error = failsWith(engine.execute("SELECT n FROM a UNION ALL SELECT n FROM b"), Kind.INVALID);
        assertTrue(error.message().contains("n") && error.message().contains("9007199254740993"), error::message);
    }

    // cross-type UNION promotes

    @Test
    void testAnInt64ABOVE2To53ThatIsExactStillPromotes() {
        // 2^54 is exactly representable: only a real loss is refused.
        ok(engine.register("a", one("x", "n", DataType.INT64, List.of(18014398509481984L))));
        ok(engine.register("b", floats("x", "n", List.of(0.5))));
        assertEquals(List.of(0.5, 18014398509481984.0), sorted("SELECT n FROM a UNION ALL SELECT n FROM b", "n"));
    }

    // set-op keyword case: a = {1, 2, 3}, b = {2, 3, 4}

    @Test
    void test2To53ItselfPromotesTheBoundaryIsInclusive() {
        ok(engine.register("a", one("x", "n", DataType.INT64, List.of(9007199254740992L))));
        ok(engine.register("b", floats("x", "n", List.of(0.5))));
        assertTrue(column("SELECT n FROM a UNION ALL SELECT n FROM b", "n").contains(9007199254740992.0));
    }

    @Test
    void testIntColumnUNIONADecimalSUMPromotesToDecimalBigInt() {
        ok(engine.register("t", one("t", "n", DataType.INT64, List.of(5L, 6L))));
        // SUM(n) is decimal(38,0), so the int column promotes to a decimal.
        final var result = query("SELECT n FROM t UNION ALL SELECT SUM(n) FROM t");
        assertEquals(DataType.DECIMAL, result.schema().fields().getFirst().type());
        final var values = result.column("n").value().orElseThrow().values();
        assertTrue(values.stream().allMatch(BigInteger.class::isInstance));
        assertEquals(List.of(BigInteger.valueOf(5), BigInteger.valueOf(6), BigInteger.valueOf(11)),
                sorted("SELECT n FROM t UNION ALL SELECT SUM(n) FROM t", "n"));
    }

    private void keywords() {
        ok(engine.register("a", one("a", "n", DataType.INT64, List.of(1L, 2L, 3L))));
        ok(engine.register("b", one("b", "n", DataType.INT64, List.of(2L, 3L, 4L))));
    }

    @Test
    void testLowercaseUnionAllConcatenatesNotExcept() {
        keywords();
        assertEquals(6, column("SELECT n FROM a union all SELECT n FROM b", "n").size());
    }

    @Test
    void testLowercaseUnionDedups() {
        keywords();
        assertEquals(Set.of(1L, 2L, 3L, 4L), new HashSet<>(column("SELECT n FROM a union SELECT n FROM b", "n")));
    }

    // set-op heterogeneous branch types: t = {5, 10}

    @Test
    void testLowercaseIntersect() {
        keywords();
        assertEquals(Set.of(2L, 3L), new HashSet<>(column("SELECT n FROM a intersect SELECT n FROM b", "n")));
    }

    @Test
    void testLowercaseExcept() {
        keywords();
        assertEquals(Set.of(1L), new HashSet<>(column("SELECT n FROM a except SELECT n FROM b", "n")));
    }

    private void branches() {
        ok(engine.register("t", one("t", "n", DataType.INT64, List.of(5L, 10L))));
    }

    @Test
    void testLiteralUNIONColumnStaysNumericBothOrders() {
        branches();
        for (final var sql : List.of("SELECT 1 AS n FROM t UNION SELECT n FROM t",
                "SELECT n FROM t UNION SELECT 1 FROM t")) {
            assertEquals(DataType.INT64, query(sql).schema().fields().getFirst().type(), sql);
        }
    }

    @Test
    void testAliasedLiteralUNIONALLColumnStaysNumeric() {
        branches();
        final var sql = "SELECT 100 AS n FROM t UNION ALL SELECT n FROM t";
        assertEquals(DataType.INT64, query(sql).schema().fields().getFirst().type());
        assertEquals(List.of(5L, 10L, 100L, 100L), sorted(sql, "n"));
    }

    @Test
    void testCASTBranchUNIONColumnStaysNumeric() {
        branches();
        final var sql = "SELECT CAST(n AS INTEGER) AS n FROM t UNION SELECT n FROM t";
        assertEquals(DataType.INT64, query(sql).schema().fields().getFirst().type());
        assertEquals(Set.of(5L, 10L), new HashSet<>(column(sql, "n")));
    }

    @Test
    void testINTERSECTAndEXCEPTWithALiteralBranchStayNumeric() {
        branches();
        assertEquals(List.of(5L), column("SELECT 5 AS n FROM t INTERSECT SELECT n FROM t", "n"));
        assertEquals(List.of(10L), column("SELECT n FROM t EXCEPT SELECT 5 AS n FROM t", "n"));
    }

    // INTERSECT ALL and EXCEPT ALL: x = {1, 1, 2, 3, NULL, NULL}, y = {1, 2, 3, 3, 4, NULL},
    // z = {3, 5, 5, 1}. Every expected value is DuckDB's for the same statement.

    @Test
    void testSELECTOverAnExpressionGROUPBYWorksAsABranch() {
        branches();
        ok(engine.register("g", one("g", "n", DataType.INT64, List.of(1L, 2L, 3L, 4L))));
        // `SELECT *` there would need `n` grouped, so the key is selected.
        assertEquals(Set.of(0L, 1L, 5L, 10L), new HashSet<>(query("SELECT n % 2 FROM g GROUP BY n % 2 UNION SELECT n "
                + "FROM t").columns().getFirst().values()));
    }

    @Test
    void testAProjectedNOTLIKETypesAsBooleanInASetOpBranch() {
        branches();
        ok(engine.register("s", ok(Table.of("s", List.of(ok(StringColumn.of("v", List.of("xa", "yb"), false))),
                new Schema(List.of(Field.of("v", DataType.STRING, false)))))));
        final var result = query("SELECT v NOT LIKE 'x%' AS m FROM s UNION ALL SELECT n > 5 AS m FROM t");
        assertEquals(DataType.BOOLEAN, result.schema().fields().getFirst().type());
        assertEquals(List.of(false, true, false, true), result.column("m").value().orElseThrow().values());
    }

    private void multisets() {
        for (final var entry : Map.of("x", Arrays.asList(1L, 1L, 2L, 3L, null, null), "y",
                Arrays.asList(1L, 2L, 3L, 3L, 4L, null), "z", Arrays.asList(3L, 5L, 5L, 1L)).entrySet()) {
            ok(engine.register(entry.getKey(), ok(Table.of(entry.getKey(), List.of(ok(IntegerColumn.of("v",
                    DataType.INT64, entry.getValue()))), new Schema(List.of(Field.of("v", DataType.INT64)))))));
        }
    }

    // The values in order, NULLs last.
    private List<Object> multiset(final String sql) {
        final var out = new ArrayList<>(column(sql, "v"));
        out.sort(Comparator.nullsLast(Comparator.comparing(value -> (Long) value)));
        return out;
    }

    @Test
    void testINTERSECTALLKeepsTheFewerCopiesOfEachRow() {
        multisets();
        assertEquals(Arrays.asList(1L, 2L, 3L, null), multiset("SELECT v FROM x INTERSECT ALL SELECT v FROM y"));
        assertEquals(Arrays.asList(1L, 1L, 2L, 3L, null, null),
                multiset("SELECT v FROM x INTERSECT ALL SELECT v FROM x"));
        assertEquals(Arrays.asList(1L, 1L, 1L, 2L, 3L, 3L, null, null),
                multiset("SELECT v FROM x UNION ALL SELECT v FROM z INTERSECT ALL SELECT v FROM y"));
    }

    @Test
    void testEXCEPTALLKeepsTheCopiesTheRightDoesNotTake() {
        multisets();
        assertEquals(Arrays.asList(1L, null), multiset("SELECT v FROM x EXCEPT ALL SELECT v FROM y"));
        assertEquals(List.of(3L, 4L), multiset("SELECT v FROM y EXCEPT ALL SELECT v FROM x"));
        assertEquals(Collections.singletonList((Object) null),
                multiset("SELECT v FROM x EXCEPT ALL SELECT v FROM y EXCEPT ALL SELECT v FROM z"));
    }

    @Test
    void testDISTINCTAfterASetOperatorIsTheBareOperator() {
        multisets();
        assertEquals(List.of(5L),
                multiset("SELECT v FROM x UNION DISTINCT SELECT v FROM z EXCEPT DISTINCT SELECT v FROM y"));
        assertEquals(Arrays.asList(1L, 2L, 3L, null), multiset("SELECT v FROM x INTERSECT DISTINCT SELECT v FROM y"));
    }

    /**
     * A DOUBLE beside a decimal is a DOUBLE, as standard SQL and DuckDB give it.
     */
    @Test
    void testADecimalBesideADOUBLEIsADOUBLE() {
        chains();
        final var result = query("SELECT f FROM n UNION ALL SELECT 2.25");
        assertEquals(DataType.FLOAT64, result.schema().fields().getFirst().type());
        assertEquals(List.of(1.5, 2.25), result.column("f").value().orElseThrow().values());
        assertEquals(List.of(2.25, 1.5), column("SELECT 2.25 AS x UNION SELECT f FROM n", "x"));
        assertEquals(List.of(1.5), column("SELECT 1.5 AS x INTERSECT SELECT f FROM n", "x"));
    }

    /**
     * As standard SQL and DuckDB give it: a NULL branch beside a decimal one takes the decimal branch's type, so 1.5
     * reads as 1.5.
     */
    @Test
    void testANULLBranchTakesTheDecimalTypeOfTheOther() {
        for (final var sql : List.of("SELECT NULL AS x UNION ALL SELECT 1.5",
                "SELECT 1.5 AS x UNION ALL SELECT NULL")) {
            final var result = query(sql);
            final var field = result.schema().fields().getFirst();
            assertEquals(DataType.DECIMAL, field.type(), sql);
            assertEquals(1, field.scale(), sql);
            assertEquals(2, field.precision(), sql);
            assertEquals(Set.of(decimal(15, 1)),
                    new HashSet<>(result.rows().stream().map(row -> row.get("x")).filter(value -> value != null)
                            .toList()),
                    sql);
        }
    }

    /**
     * Each left side under each set operation (12 runs): a logical plan's nullability matches what its operators
     * produce, so a set operation never sees a NULL in a column declared non-nullable.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("sides")
    void testNameOp(final String name, final String operation, final String left, final long value,
            final List<Object> expected) {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", null);
            row.put("b", 2L);
            ok(engine.register("t2", ok(Table.rows("t2", List.of(row, Map.of("a", 5L, "b", 3L)),
                    new Schema(List.of(nullability("a", true), nullability("b", false)))))));
            ok(engine.register("empty", ok(Table.rows("empty", List.of(), new Schema(List.of(nullability("a",
                    false)))))));
            ok(engine.register("x", ok(Table.rows("x", List.of(Map.of("k", 1L), Map.of("k", 2L)),
                    new Schema(List.of(nullability("k", false)))))));
            ok(engine.register("y", ok(Table.rows("y", List.of(Map.of("k", 1L, "v", 10L)),
                    new Schema(List.of(nullability("k", false), nullability("v", false)))))));
            final var sql = left + " " + operation + " SELECT " + value;
            final var values = new ArrayList<>(ok(engine.execute(sql)).column("c").value().orElseThrow().values());
            values.sort(Comparator.nullsFirst(Comparator.comparingLong(item -> ((Number) item).longValue())));
            assertEquals(expected, values, sql);
        }
    }

    /**
     * The logical schemas of set operations over joins.
     */
    @Nested
    class LogicalSchemasOverJoins {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testASetOperationOverJoins() {
            final var join = "SELECT * FROM t JOIN u ON t.id = u.tid";
            assertEquals(6, JoinTests.values(fixture, join + " UNION ALL " + join).size());
        }
    }
}
