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
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Joins over registered tables: multi-key joins, decimal join keys, mixed int/decimal reconciliation (with its UNION
 * tests), the join build side and outer joins widening nullability, in memory, and the join's output naming, caps
 * and binding; then joins over Parquet files.
 */
class JoinTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    // Each row's values, in column order, sorted by their text.
    private static List<List<Object>> sorted(final Table table) {
        final var rows = new ArrayList<List<Object>>();
        for (final var row : table.rows()) {
            rows.add(new ArrayList<>(row.values()));
        }
        rows.sort(Comparator.comparing(Object::toString));
        return rows;
    }

    private static Field decimal(final String name, final int precision, final int scale) {
        return new Field(name, DataType.DECIMAL, false, Map.of(), null, List.of(), precision, scale, null);
    }

    private static Table decimals(final String name, final List<Long> unscaled, final int scale) {
        return ok(Table.of(name, List.of(ok(ListColumn.of("d", DataType.DECIMAL,
                unscaled.stream().map(BigInteger::valueOf).toList(), false))),
                new Schema(List.of(decimal("d", 10, scale)))));
    }

    private static Table ints(final String name, final String column, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64, values, false))),
                new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    private static List<List<Object>> values(final Table table) {
        final var out = new ArrayList<List<Object>>();
        for (final var row : table.rows()) {
            out.add(new ArrayList<>(row.values()));
        }
        return out;
    }

    // multi-key joins

    /**
     * An engine over the correctness tables: {@code t} (id and age int32, name, salary, dept; one row
     * NULL but its id) and {@code u} (id int64, tid int32, amount, tag), with {@code options}.
     */
    static SQLEngine correctness(final EngineOptions options) {
        final var engine = ok(SQLEngine.open(options));
        ok(engine.register("t", table("t", List.of(Field.of("id", DataType.INT32), Field.of("name", DataType.STRING),
                Field.of("age", DataType.INT32), Field.of("salary", DataType.FLOAT64),
                Field.of("dept", DataType.STRING)),
                List.of(Arrays.asList(1L, "Alice", 30L, 70000.0, "Eng"),
                        Arrays.asList(2L, "Bob", 9L, 80000.0, "Eng"), Arrays.asList(3L, "Carol", 100L, 600.5, "Sales"),
                        Arrays.asList(4L, null, null, null, null), Arrays.asList(10L, "Eve", 29L, 65000.0, "HR")))));
        ok(engine.register("u", table("u", List.of(Field.of("id", DataType.INT64), Field.of("tid", DataType.INT32),
                Field.of("amount", DataType.FLOAT64), Field.of("tag", DataType.STRING)),
                List.of(
                        Arrays.asList(100L, 1L, 5.0, "x"), Arrays.asList(101L, 1L, 7.0, "y"),
                        Arrays.asList(102L, 3L, 1.0, null), Arrays.asList(103L, null, 2.0, "x"),
                        Arrays.asList(104L, 99L, null, "z")))));
        return engine;
    }

    private static Table table(final String name, final List<Field> fields, final List<List<Object>> rows) {
        final var maps = new ArrayList<Map<String, Object>>();
        for (final var values : rows) {
            final var map = new HashMap<String, Object>();
            for (var i = 0; i < fields.size(); i++) {
                map.put(fields.get(i).name(), values.get(i));
            }
            maps.add(map);
        }
        return ok(Table.rows(name, maps, new Schema(fields)));
    }

    /**
     * The rows of {@code sql} over {@code fixture}, each as its values in column order.
     */
    static List<List<Object>> values(final SQLEngine fixture, final String sql) {
        return values(ok(fixture.execute(sql)));
    }

    /**
     * The cases, with DuckDB's rows: a USING key groups by its merged value for every join type.
     */
    static List<Arguments> grouped() {
        return List.of(Arguments.of("SELECT a, COUNT(*) AS n FROM x FULL JOIN y USING (a) GROUP BY a ORDER BY a",
                List.of(row("a", 1L, "n", 1L), row("a", 2L, "n", 1L), row("a", 3L, "n", 1L))),
                Arguments.of("SELECT a, b, COUNT(*) AS n FROM x FULL JOIN y USING (a, b) GROUP BY a, b ORDER BY a",
                        List.of(row("a", 1L, "b", 1L, "n", 1L), row("a", 2L, "b", 2L, "n", 1L), row("a", 3L, "b", 3L,
                                "n", 1L))),
                Arguments.of("SELECT a, COUNT(*) AS n FROM x LEFT JOIN y USING (a) GROUP BY a ORDER BY a",
                        List.of(row("a", 1L, "n", 1L), row("a", 2L, "n", 1L))),
                Arguments.of("SELECT a, COUNT(*) AS n FROM x RIGHT JOIN y USING (a) GROUP BY a ORDER BY a",
                        List.of(row("a", 2L, "n", 1L), row("a", 3L, "n", 1L))),
                Arguments.of("SELECT a, COUNT(*) AS n FROM x JOIN y USING (a) GROUP BY a ORDER BY a",
                        List.of(row("a", 2L, "n", 1L))),
                // A group key matches however its columns are written: quoted names are exact, unquoted and
                // qualifiers caseless.
                Arguments.of("SELECT (x1.A IS NULL) AS k, COUNT(*) AS n FROM x AS x1 GROUP BY (X1.\"a\" IS NULL)",
                        List.of(row("k", false, "n", 2L))),
                Arguments.of("SELECT x1.a AS k, COUNT(*) AS n FROM x AS X1 GROUP BY x1.A "
                        + "HAVING COUNT(DISTINCT x1.\"a\") IS NOT NULL ORDER BY k",
                        List.of(row("k", 1L, "n", 1L), row("k", 2L, "n", 1L))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Two FROM entries under one alias that both hold a column of one name are refused in DuckDB's words; two under
     * one alias with different columns answer.
     */
    @Test
    void testTwoFROMEntriesUnderOneAliasAreAmbiguous() {
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("x", 1L))))));
        failsWith(engine.execute("SELECT * FROM t, t"), Kind.INVALID, "Ambiguous reference to table \"t\" (duplicate "
                + "alias \"t\", explicitly alias one of the tables using \"AS my_alias\")");
        assertEquals("[[1, 2]]", values(engine, "SELECT * FROM (SELECT 1 AS a) q, (SELECT 2 AS b) q").toString());
    }

    // decimal join keys

    private void register(final String name, final List<Map<String, Object>> rows) {
        ok(engine.register(name, ok(Table.rows(name, rows))));
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private void keys() {
        register("o", List.of(row("a", 1L, "b", 10L, "v", "x"), row("a", 1L, "b", 20L, "v", "y"),
                row("a", 2L, "b", 10L, "v", "z")));
        register("p", List.of(row("a", 1L, "b", 10L, "w", "P"), row("a", 2L, "b", 10L, "w", "Q"),
                row("a", 1L, "b", 99L, "w", "R")));
    }

    @Test
    void testAnANDedONMatchesOnTheCompositeKey() {
        keys();
        // Only (1,10) and (2,10) exist on both sides; (1,20) and (1,99) must not cross-match on a single column.
        assertEquals(List.of(row("v", "x", "w", "P"), row("v", "z", "w", "Q")),
                query("SELECT o.v, p.w FROM o JOIN p ON o.a = p.a AND o.b = p.b").rows());
    }

    @Test
    void testAReversedANDedONBindsEachKeyToItsOwnSide() {
        keys();
        assertEquals(List.of(row("v", "x"), row("v", "z")),
                query("SELECT o.v FROM o JOIN p ON p.a = o.a AND p.b = o.b").rows());
    }

    @Test
    void testMultiColumnUSINGCoalescesTheSharedKeys() {
        keys();
        final var result = query("SELECT * FROM o JOIN p USING (a, b)");
        assertEquals(List.of("a", "b", "v", "w"), result.schema().names());
        assertEquals(List.of(row("a", 1L, "b", 10L, "v", "x", "w", "P"), row("a", 2L, "b", 10L, "v", "z", "w", "Q")),
                result.rows());
    }

    @Test
    void testALEFTJoinOnACompositeKeyNullsTheUnmatchedSide() {
        keys();
        assertEquals(List.of(row("v", "x", "w", "P"), row("v", "y", "w", null), row("v", "z", "w", "Q")),
                query("SELECT o.v, p.w FROM o LEFT JOIN p ON o.a = p.a AND o.b = p.b ORDER BY o.v").rows());
    }

    // mixed int/decimal reconciliation

    @Test
    void testANonEquiConditionBesideTheKeyJoinsOnlyThePairsItKeeps() {
        keys();
        // Only o (1, 20) against p (1, 10) has an equal a and a greater b.
        assertEquals(List.of(row("v", "y", "w", "P")),
                query("SELECT o.v, p.w FROM o JOIN p ON o.a = p.a AND o.b > p.b").rows());
    }

    private void scales() {
        // t: 1.5, 2.5 (scale 1); u: 1.50, 0.25 (scale 2). The only true match is 1.5 = 1.50.
        ok(engine.register("t", decimals("t", List.of(15L, 25L), 1)));
        ok(engine.register("u", decimals("u", List.of(150L, 25L), 2)));
    }

    @Test
    void testADecimalJoinMatchesByVALUEAcrossDifferingScales() {
        scales();
        final var result = query("SELECT t.d FROM t JOIN u ON t.d = u.d");
        assertEquals(1, result.size());
        assertEquals(List.of(BigInteger.valueOf(15)), result.column("d").value().orElseThrow().values());
        assertEquals(1, result.schema().field("d").orElseThrow().scale());
    }

    @Test
    void testDecimalColumnVsIntColumnComparesExactlyAbove2To53() {
        final var big = new BigInteger("9007199254740993"); // 2^53 + 1
        ok(engine.register("w", ok(Table.of("w", List.of(
                ok(ListColumn.of("d", DataType.DECIMAL, List.of(big, big.add(BigInteger.ONE)), false)),
                ok(IntegerColumn.of("i", DataType.INT64, List.of(big.longValue(), big.longValue()), false))),
                new Schema(List.of(decimal("d", 20, 0), Field.of("i", DataType.INT64, false)))))));
        // Only row 0 (d == i) matches; a lossy double path rounds 2^53 + 1 to 2^53 and matches neither.
        assertEquals(List.of(big), query("SELECT d FROM w WHERE d = i").column("d").value().orElseThrow().values());
    }

    @Test
    void testADecimalJoinDoesNotMatchUnequalValuesSharingABigInt() {
        scales();
        // 2.5 (25 at scale 1) must not match 0.25 (25 at scale 2).
        assertEquals(0, query("SELECT t.d FROM t JOIN u ON t.d = u.d WHERE t.d > 2").size());
    }

    @Test
    void testAnIntDecimalJoinMatchesByValueWasEveryMatchDropped() {
        ok(engine.register("a", ints("a", "d", List.of(5L, 6L))));
        ok(engine.register("b", decimals("b", List.of(500L), 2))); // 5.00
        assertEquals(List.of(row("d", 5L)), query("SELECT a.d FROM a JOIN b ON a.d = b.d").rows());
    }

    // join build side: small (3 rows) JOIN big (2000 rows) builds on small, the left side; the output is still the
    // left columns, then the right, with the shared key once.

    @Test
    void testADecimalIntJoinMatchesByValueWhicheverSideIsTheDecimal() {
        ok(engine.register("a", ints("a", "d", List.of(5L, 6L))));
        ok(engine.register("b", decimals("b", List.of(500L, 5L), 2))); // 5.00, 0.05
        final var result = query("SELECT b.d FROM b JOIN a ON b.d = a.d");
        assertEquals(List.of(BigInteger.valueOf(500)), result.column("d").value().orElseThrow().values());
    }

    @Test
    void testIntDecimalDoesNotFalselyMatchADifferentlyScaledValue() {
        ok(engine.register("a", ints("a", "d", List.of(5L))));
        ok(engine.register("b", decimals("b", List.of(5L), 2))); // 0.05, not 5
        assertEquals(0, query("SELECT a.d FROM a JOIN b ON a.d = b.d").size());
    }

    @Test
    void testIntUNIONDecimalKeepsDistinctValuesWas5And005Collided() {
        ok(engine.register("i", ints("i", "d", List.of(5L))));
        ok(engine.register("d", decimals("d", List.of(5L), 2))); // 0.05
        final var result = query("SELECT d FROM i UNION SELECT d FROM d");
        assertEquals(2, result.size());
        assertEquals(Set.of(new Decimal(BigInteger.valueOf(500), 2), new Decimal(BigInteger.valueOf(5), 2)),
                new HashSet<>(result.rows().stream().map(row -> row.get("d")).toList()));
    }

    // outer join widens nullability: each side is a table whose every field is declared non-nullable, as a Parquet
    // round trip of REQUIRED columns gives.

    @Test
    void testIntUNIONDecimalDedupsAnEqualValueToOneRow() {
        ok(engine.register("i", ints("i", "d", List.of(5L))));
        ok(engine.register("d", decimals("d", List.of(500L), 2))); // 5.00
        assertEquals(List.of(row("d", new Decimal(BigInteger.valueOf(500), 2))),
                query("SELECT d FROM i UNION SELECT d FROM d").rows());
    }

    @Test
    void testIntAbove2To24UNIONFloat32FailsLoudWasSilentTruncation() {
        ok(engine.register("i", ok(Table.of("i", List.of(ok(IntegerColumn.of("x", DataType.INT32,
                List.of(16777217L), false))), new Schema(List.of(Field.of("x", DataType.INT32, false)))))));
        ok(engine.register("f", ok(Table.of("f", List.of(ok(FloatColumn.of("x", DataType.FLOAT32, List.of(1.5),
                false))), new Schema(List.of(Field.of("x", DataType.FLOAT32, false)))))));
        failsWith(engine.execute("SELECT x FROM i UNION SELECT x FROM f"), Kind.INVALID);
    }

    private void sides() {
        register("small", List.of(row("k", 5L, "a", "a5"), row("k", 7L, "a", "a7"), row("k", 4000L, "a", "a4000")));
        final var big = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 2000; i++) {
            big.add(row("k", (long) (i / 2), "v", (long) i));
        }
        register("big", big);
    }

    @Test
    void testONKeepsEveryColumnInOrder() {
        sides();
        final var result = query("SELECT * FROM small s JOIN big b ON s.k = b.k");
        assertEquals(List.of("k", "a", "k_1", "v"), result.schema().names());
        assertEquals(List.of(List.of(5L, "a5", 5L, 10L), List.of(5L, "a5", 5L, 11L), List.of(7L, "a7", 7L, 14L),
                List.of(7L, "a7", 7L, 15L)), sorted(result));
    }

    @Test
    void testUSINGKeepsTheKeyOnceFromTheLeft() {
        sides();
        final var result = query("SELECT * FROM small JOIN big USING (k)");
        assertEquals(List.of("k", "a", "v"), result.schema().names());
        assertEquals(List.of(List.of(5L, "a5", 10L), List.of(5L, "a5", 11L), List.of(7L, "a7", 14L),
                List.of(7L, "a7", 15L)), sorted(result));
    }

    // Each join type over t and u, its rows in order and its output names.

    private void required(final String name, final String column, final List<Long> keys,
            final List<String> values) {
        ok(engine.register(name, ok(Table.of(name, List.of(ok(IntegerColumn.of("k", DataType.INT64, keys, false)),
                ok(StringColumn.of(column, values, false))),
                new Schema(List.of(Field.of("k", DataType.INT64, false),
                        Field.of(column, DataType.STRING, false)))))));
    }

    @Test
    void testLEFTJOINOverARequiredColumnReturnsTheUnmatchedRow() {
        required("a", "an", List.of(1L, 2L), List.of("x", "y"));
        required("b", "bn", List.of(1L), List.of("p"));
        final var result = query("SELECT * FROM a LEFT JOIN b ON a.k = b.k");
        // Both keys survive, numbered: the unmatched left row keeps its own.
        final var keyed = new HashMap<Object, Object>();
        for (final var row : result.rows()) {
            keyed.put(row.get("k"), row.get("bn"));
        }
        final var expected = new HashMap<Object, Object>();
        expected.put(1L, "p");
        expected.put(2L, null);
        assertEquals(expected, keyed);
        assertTrue(result.schema().field("bn").orElseThrow().nullable());
    }

    @Test
    void testRIGHTJOINWidensTheLeftSide() {
        required("a", "an", List.of(1L), List.of("x"));
        required("b", "bn", List.of(1L, 2L), List.of("p", "q"));
        final var result = query("SELECT * FROM a RIGHT JOIN b ON a.k = b.k");
        assertEquals(2, result.size());
        assertTrue(result.schema().field("an").orElseThrow().nullable());
    }

    @Test
    void testFULLJOINWidensBothSides() {
        required("a", "an", List.of(1L, 3L), List.of("x", "z"));
        required("b", "bn", List.of(1L, 2L), List.of("p", "q"));
        final var result = query("SELECT * FROM a FULL JOIN b ON a.k = b.k");
        assertEquals(3, result.size());
        assertTrue(result.schema().field("an").orElseThrow().nullable());
        assertTrue(result.schema().field("bn").orElseThrow().nullable());
    }

    @Test
    void testINNERJOINDoesNOTWidenNothingIsNullPadded() {
        required("a", "an", List.of(1L), List.of("x"));
        required("b", "bn", List.of(1L), List.of("p"));
        final var result = query("SELECT * FROM a INNER JOIN b ON a.k = b.k");
        assertEquals(1, result.size());
        assertFalse(result.schema().field("bn").orElseThrow().nullable());
        assertFalse(result.schema().field("an").orElseThrow().nullable());
    }

    private void pair() {
        register("t", List.of(row("id", 1L, "a", 10L, "s", "x"), row("id", 2L, "a", 20L, "s", "y"),
                row("id", 3L, "a", null, "s", "z")));
        register("u", List.of(row("id", 2L, "b", 200L, "s", "y"), row("id", 3L, "b", 300L, "s", "q"),
                row("id", 4L, "b", 400L, "s", "w"), row("id", null, "b", 500L, "s", "n")));
    }

    @Test
    void testEachJoinTypePairsItsRowsAndPadsTheUnmatchedSide() {
        pair();
        final var inner = query("SELECT * FROM t JOIN u ON t.id = u.id");
        // A bare name both sides output is written qualifier.name (Kernels.disambiguate); the others stay bare.
        assertEquals(List.of("id", "a", "s", "id_1", "b", "s_1"), inner.schema().names());
        assertEquals(List.of(List.of(2L, 20L, "y", 2L, 200L, "y"), Arrays.asList(3L, null, "z", 3L, 300L, "q")),
                values(inner));
        // The padded rows of a batch follow its matched ones.
        assertEquals(List.of(List.of(2L, 20L, "y", 2L, 200L, "y"), Arrays.asList(3L, null, "z", 3L, 300L, "q"),
                Arrays.asList(1L, 10L, "x", null, null, null)),
                values(query("SELECT * FROM t LEFT JOIN u ON t.id = u.id")));
        // A NULL key matches nothing, so u's NULL row is padded.
        assertEquals(List.of(List.of(2L, 20L, "y", 2L, 200L, "y"), Arrays.asList(3L, null, "z", 3L, 300L, "q"),
                Arrays.asList(null, null, null, 4L, 400L, "w"), Arrays.asList(null, null, null, null, 500L, "n")),
                values(query("SELECT * FROM t RIGHT JOIN u ON t.id = u.id")));
        assertEquals(List.of(List.of(2L, 20L, "y", 2L, 200L, "y"), Arrays.asList(3L, null, "z", 3L, 300L, "q"),
                Arrays.asList(1L, 10L, "x", null, null, null), Arrays.asList(null, null, null, 4L, 400L, "w"),
                Arrays.asList(null, null, null, null, 500L, "n")),
                values(query("SELECT * FROM t FULL JOIN u ON t.id = u.id")));
        assertEquals(12, query("SELECT * FROM t CROSS JOIN u").size());
    }

    /**
     * Within a batch a LEFT or FULL join emits its NULL-padded left rows after the matched ones, by hash, with a
     * residual or by nested loop; a FULL join's unmatched right rows come last.
     */
    @Test
    void testLEFTAndFULLJoinsEmitNULLPaddedRowsAfterTheMatchedOnes() {
        register("l", List.of(row("id", 1L), row("id", 2L), row("id", 3L), row("id", 4L)));
        register("r", List.of(row("rid", 4L), row("rid", 2L), row("rid", 5L)));
        final var left = List.<List<Object>>of(List.of(2L, 2L), List.of(4L, 4L), Arrays.asList(1L, null),
                Arrays.asList(3L, null));
        assertEquals(left, values(query("SELECT * FROM l LEFT JOIN r ON l.id = r.rid")));
        assertEquals(left, values(query("SELECT * FROM l LEFT JOIN r ON l.id = r.rid AND r.rid > 0")));
        final var full = new ArrayList<List<Object>>(left);
        full.add(Arrays.asList(null, 5L));
        assertEquals(full, values(query("SELECT * FROM l FULL JOIN r ON l.id = r.rid")));
        // A nested loop: no equality between the two inputs.
        assertEquals(left, values(query("SELECT * FROM l LEFT JOIN r ON l.id <= r.rid AND r.rid <= l.id")));
        assertEquals(full, values(query("SELECT * FROM l FULL JOIN r ON l.id <= r.rid AND r.rid <= l.id")));
    }

    @Test
    void testUSINGCoalescesTheKeyForEachJoinType() {
        pair();
        final var right = query("SELECT * FROM t RIGHT JOIN u USING (id)");
        assertEquals(List.of("id", "a", "s", "b", "s_1"), right.schema().names());
        // The one key column holds the right key for the rows only the right side has.
        assertEquals(List.of(List.of(2L, 20L, "y", 200L, "y"), Arrays.asList(3L, null, "z", 300L, "q"),
                Arrays.asList(4L, null, null, 400L, "w"), Arrays.asList(null, null, null, 500L, "n")), values(right));
        assertEquals(List.of(List.of(2L, 20L, "y", 200L, "y"), Arrays.asList(3L, null, "z", 300L, "q"),
                Arrays.asList(1L, 10L, "x", null, null), Arrays.asList(4L, null, null, 400L, "w"),
                Arrays.asList(null, null, null, 500L, "n")), values(query("SELECT * FROM t FULL JOIN u USING (id)")));
        // A qualified key reads its own side, NULL where that side has no row, as in PostgreSQL and DuckDB.
        assertEquals(List.of(List.of(2L, 2L), List.of(3L, 3L)),
                values(query("SELECT t.id, u.id FROM t JOIN u USING (id)")));
        assertEquals(List.of(List.of(2L, 2L, 2L), List.of(3L, 3L, 3L), Arrays.asList(4L, null, 4L),
                Arrays.asList(null, null, null)),
                values(query("SELECT id, t.id, u.id FROM t RIGHT JOIN u USING (id)")));
    }

    @Test
    void testUSINGPutsTheJoinColumnsFirstInTheListsOrder() {
        // As standard SQL has it: the USING columns first, once each, then the left side's others, then the right's.
        pair();
        final var single = query("SELECT * FROM t JOIN u USING (s)");
        assertEquals(List.of("s", "id", "a", "id_1", "b"), single.schema().names());
        assertEquals(List.of(List.of("y", 2L, 20L, 2L, 200L)), values(single));
        final var pair = query("SELECT * FROM t LEFT JOIN u USING (s, id)");
        assertEquals(List.of("s", "id", "a", "b"), pair.schema().names());
        assertEquals(List.of(List.of("y", 2L, 20L, 200L), Arrays.asList("x", 1L, 10L, null),
                Arrays.asList("z", 3L, null, null)), values(pair));
    }

    @Test
    void testAResidualKeepsOnlyThePairsItHoldsFor() {
        pair();
        // The matched pairs of each left batch come first, then its unmatched rows.
        assertEquals(List.of(Arrays.asList(3L, null, "z", 3L, 300L, "q"), Arrays.asList(1L, 10L, "x", null, null, null),
                Arrays.asList(2L, 20L, "y", null, null, null)),
                values(query("SELECT * FROM t LEFT JOIN u ON t.id = u.id AND u.b > 250")));
        assertEquals(List.of(List.of(2L, 20L, "y", 2L, 200L, "y")),
                values(query("SELECT * FROM t JOIN u ON t.id = u.id AND t.a < u.b")));
    }

    // USING columns and key types checked while planning.

    @Test
    void testAJoinWithNoEqualityComparesEveryPair() {
        pair();
        assertEquals(List.of(Arrays.asList(1L, 10L, "x", 2L, 200L, "y"), Arrays.asList(1L, 10L, "x", 3L, 300L, "q"),
                Arrays.asList(1L, 10L, "x", 4L, 400L, "w"), Arrays.asList(2L, 20L, "y", 3L, 300L, "q"),
                Arrays.asList(2L, 20L, "y", 4L, 400L, "w"), Arrays.asList(3L, null, "z", 4L, 400L, "w"),
                Arrays.asList(null, null, null, null, 500L, "n")),
                values(query("SELECT * FROM t RIGHT JOIN u ON t.id < u.id")));
        assertEquals(4, query("SELECT * FROM t JOIN u ON t.id = 2").size());
    }

    @Test
    void testAnOuterJoinWithAnEmptySidePadsTheOther() {
        pair();
        ok(engine.register("e", ints("e", "id", List.of())));
        for (final var on : List.of("t.id = e.id", "TRUE")) {
            final var result = query("SELECT * FROM t LEFT JOIN e ON " + on);
            assertEquals(List.of(Arrays.asList(1L, 10L, "x", null), Arrays.asList(2L, 20L, "y", null),
                    Arrays.asList(3L, null, "z", null)), values(result), on);
            assertTrue(result.schema().get(3).nullable(), on);
        }
    }

    // The caps.

    @Test
    void testJoinKeysAndConditionsAreBoundWithTheirMessages() {
        pair();
        failsWith(engine.execute("SELECT * FROM t JOIN u ON x.id = u.id"), Kind.INVALID, "Unknown column: x.id");
        failsWith(engine.execute("SELECT * FROM t JOIN u ON id = id"), Kind.INVALID,
                "Ambiguous column \"id\" (qualify it, e.g. alias.id)");
        failsWith(engine.execute("SELECT * FROM t JOIN u ON t.s = u.id"), Kind.INVALID,
                "Join key s (string) cannot match id (int64); CAST one side to the other's type");
        // Without aliases a self-join repeats every qualified name, refused in DuckDB's words.
        failsWith(engine.execute("SELECT * FROM t JOIN t ON t.id = t.id"), Kind.INVALID,
                "Ambiguous reference to table \"t\" (duplicate alias \"t\"");
        assertEquals(3, query("SELECT * FROM t x JOIN t y ON x.id = y.id").size());
    }

    @Test
    void testAGROUPBYOfANameBothSidesShareIsAmbiguous() {
        // The shared name is ambiguous, and any other bare GROUP BY name over the join runs.
        pair();
        failsWith(engine.execute("SELECT id FROM t CROSS JOIN u GROUP BY id"), Kind.INVALID,
                "Ambiguous column \"id\" (qualify it, e.g. alias.id)");
        assertEquals(List.of(List.of(10L, 4L), List.of(20L, 4L)),
                values(query("SELECT a, COUNT(*) AS n FROM t CROSS JOIN u WHERE a IS NOT NULL GROUP BY a ORDER BY a")));
    }

    // The correctness tables t and u.

    @Test
    void testAUSINGColumnMissingFromASideIsInvalid() {
        // INVALID while planning.
        pair();
        assertEquals("Unknown column: nope (for the string 'nope', use single quotes)",
                failsWith(engine.execute("SELECT * FROM t JOIN u USING (nope)"), Kind.INVALID).message());
        assertEquals("Unknown column: a (for the string 'a', use single quotes)",
                failsWith(engine.execute("SELECT * FROM t JOIN u USING (a)"), Kind.INVALID).message());
    }

    @Test
    void testAJoinKeyPairingTextOrABooleanWithANumberIsInvalid() {
        pair();
        register("f", List.of(row("id", "2", "flag", true)));
        failsWith(engine.execute("SELECT * FROM u JOIN f USING (id)"), Kind.INVALID,
                "Join key id (int64) cannot match id (string); CAST one side to the other's type");
        failsWith(engine.execute("SELECT * FROM u JOIN f ON u.id = f.flag"), Kind.INVALID,
                "Join key id (int64) cannot match flag (boolean); CAST one side to the other's type");
    }

    @Test
    void testAJoinPastTheOutputCapIsALimit() {
        engine.close();
        engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(3L).build()));
        pair();
        failsWith(engine.execute("SELECT * FROM t CROSS JOIN u"), Kind.LIMIT, "CROSS JOIN exceeds maxOutputRows=3");
        // A one-to-one join gives at most a row for each input row, which the cap does not hold.
        assertEquals(5, query("SELECT * FROM t FULL JOIN u ON t.id = u.id").size());
        assertEquals(2, query("SELECT * FROM t JOIN u ON t.id = u.id").size());
    }

    @Test
    void testComparingMoreThanMaxJoinPairsPairsIsALimit() {
        engine.close();
        engine = ok(SQLEngine.open(EngineOptions.builder().maxJoinPairs(11L).build()));
        pair();
        failsWith(engine.execute("SELECT * FROM t JOIN u ON t.id < u.id"), Kind.LIMIT,
                "A join compared more than 11 pairs against its ON condition (maxJoinPairs): add an equality between "
                        + "the inputs to the ON clause, or raise maxJoinPairs");
        engine.close();
        engine = ok(SQLEngine.open(EngineOptions.builder().maxJoinPairs(12L).build()));
        pair();
        assertEquals(6, query("SELECT * FROM t JOIN u ON t.id < u.id").size());
    }

    /**
     * A USING key groups by its merged value, each run named by its statement.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("grouped")
    void testAUSINGKeyGroupsByItsMergedValue(final String sql, final List<Map<String, Object>> rows) {
        register("x", List.of(row("a", 1L, "b", 1L), row("a", 2L, "b", 2L)));
        register("y", List.of(row("a", 2L, "b", 2L), row("a", 3L, "b", 3L)));
        assertEquals(rows, query(sql).rows());
    }

    /**
     * Clause keywords are never table aliases.
     */
    @Nested
    class ClauseKeywords {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testAnUnsupportedJoinWordFailsInsteadOfRunningAsINNER() {
            // INVALID while parsing, naming the join.
            for (final var word : List.of("ASOF", "POSITIONAL", "asof", "Positional")) {
                failsWith(fixture.execute("SELECT * FROM t " + word + " JOIN u ON age > tid"), Kind.INVALID,
                        "JOIN is not supported");
            }
        }

        @Test
        void testAClauseKeywordIsStillAnAliasWithASOrQuotes() {
            assertEquals(List.of(List.of(1L)), values(fixture, "SELECT semi.id FROM t AS semi WHERE semi.id = 1"));
            assertEquals(List.of(List.of(1L)),
                    values(fixture, "SELECT \"window\".id FROM t \"window\" WHERE \"window\".id = 1"));
        }

        @Test
        void testAnOrdinaryAliasWithoutASStillWorks() {
            assertEquals(List.of(List.of(1L)), values(fixture, "SELECT x.id FROM t x WHERE x.id = 1"));
            assertEquals(List.of(List.of(1L)), values(fixture, "SELECT s.id FROM (SELECT id FROM t) s WHERE s.id = 1"));
        }
    }

    /**
     * USING joins, in memory and spilled (1,024 bytes).
     */
    @Nested
    class UsingJoins {

        private static final String V = "(SELECT tid AS id, tag FROM u) v";

        @TempDir
        Path directory;

        private SQLEngine fixture(final long threshold) {
            return correctness(EngineOptions.builder().threshold(threshold).directory(directory).build());
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testSELECTListsTheKeyOnceInItsLeftPosition(final long threshold) {
            try (var fixture = fixture(threshold)) {
                final var table = ok(fixture.execute("SELECT * FROM t JOIN " + V + " USING (id) ORDER BY tag"));
                assertEquals(List.of("id", "name", "age", "salary", "dept", "tag"), table.schema().names());
                assertEquals(List.of(1L, 1L, 3L), table.rows().stream().map(row -> row.get("id")).toList());
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testAKeyOfAnotherTypeKeepsItsValues(final long threshold) {
            // t.id is int32 and u.id int64: the merged key is int64.
            try (var fixture = fixture(threshold)) {
                final var sql = "SELECT id, tag FROM t RIGHT JOIN u USING (id) ORDER BY id";
                final var table = ok(fixture.execute(sql));
                assertEquals(List.of(DataType.INT64, DataType.STRING),
                        table.schema().fields().stream().map(Field::type).toList());
                assertEquals(List.of(List.of(100L, "x"), List.of(101L, "y"), Arrays.asList(102L, null),
                        List.of(103L, "x"), List.of(104L, "z")), values(table));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testAQualifiedKeyKeepsItsOwnSide(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(1L, 1L, 1L), List.of(1L, 1L, 1L), Arrays.asList(2L, 2L, null),
                        List.of(3L, 3L, 3L), Arrays.asList(4L, 4L, null), Arrays.asList(10L, 10L, null),
                        Arrays.asList(99L, null, 99L), Arrays.asList(null, null, null)),
                        values(fixture, "SELECT id, t.id, v.id FROM t FULL JOIN " + V + " USING (id) ORDER BY id"));
                assertEquals(List.of(List.of(1L), List.of(1L), List.of(3L), Collections.singletonList((Object) null),
                        Collections.singletonList((Object) null)),
                        values(fixture, "SELECT t.id AS a FROM t RIGHT JOIN " + V + " USING (id) ORDER BY a"));
                assertEquals(List.of(List.of(1L, 1L), List.of(2L, 2L), List.of(3L, 3L), List.of(4L, 4L),
                        List.of(10L, 10L)),
                        values(fixture, "SELECT a.id, b.id FROM t a LEFT JOIN t b USING (id) ORDER BY a.id"));
            }
        }

        /**
         * A qualified key reads its own side wherever it is written (a later ON, WHERE, GROUP BY, {@code t.*}, a
         * chained or NATURAL join), the merged key takes a decimal's scale, and keys with no common type are refused
         * with their message.
         */
        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testAQualifiedKeyReadsItsOwnSideInEveryClause(final long threshold) {
            try (var fixture = fixture(threshold)) {
                final var v = " RIGHT JOIN " + V + " USING (id) ";
                assertEquals(List.of(List.of(1L, 100L), List.of(1L, 100L), List.of(1L, 101L), List.of(1L, 101L),
                        List.of(3L, 102L)),
                        values(fixture, "SELECT t.id, w.id FROM t" + v
                                + "JOIN u w ON t.id = w.tid ORDER BY w.id"));
                assertEquals(List.of(List.of(99L), Collections.singletonList((Object) null)),
                        values(fixture, "SELECT id FROM t" + v + "WHERE t.id IS NULL ORDER BY id"));
                assertEquals(List.of(List.of(1L, 2L), List.of(3L, 1L), Arrays.asList(null, 2L)),
                        values(fixture, "SELECT t.id, COUNT(*) AS n FROM t" + v + "GROUP BY t.id ORDER BY t.id"));
                assertEquals(List.of(List.of(1L, "Alice"), List.of(1L, "Alice"), List.of(3L, "Carol"),
                        Arrays.asList(null, null), Arrays.asList(null, null)),
                        values(fixture, "SELECT id, name FROM (SELECT t.* FROM t" + v + ") x ORDER BY id"));
                final var chained = "FROM (SELECT 1 AS id, 'a' AS x) a JOIN (SELECT 1 AS id, 'b' AS y) b USING (id) "
                        + "JOIN (SELECT 1 AS id, 'c' AS z) c USING (id)";
                final var star = ok(fixture.execute("SELECT * " + chained));
                assertEquals(List.of("id", "x", "y", "z"), star.schema().names());
                assertEquals(List.of(List.of(1L, "a", "b", "c")), values(star));
                assertEquals(List.of(List.of(1L, 1L, 1L)), values(fixture, "SELECT a.id, b.id, c.id " + chained));
                assertEquals(List.of(Arrays.asList(1L, 1L), Arrays.asList(1L, 1L), Arrays.asList(3L, 3L),
                        Arrays.asList(null, 99L), Arrays.asList(2L, null), Arrays.asList(4L, null),
                        Arrays.asList(10L, null), Arrays.asList(null, null)),
                        values(fixture, "SELECT t.id, v.id "
                                + "FROM t NATURAL FULL JOIN (SELECT tid AS id FROM u) v ORDER BY v.id, t.id"));
                final var decimal = ok(fixture.execute("SELECT id, t.id FROM t RIGHT JOIN (SELECT 1.5 AS id) d "
                        + "USING (id)"));
                assertEquals(List.of(Arrays.asList(new Decimal(BigInteger.valueOf(15), 1), null)), values(decimal));
                assertEquals(1, decimal.schema().fields().getFirst().scale());
                failsWith(fixture.execute("SELECT * FROM t JOIN (SELECT DATE '2024-01-01' AS id) d USING (id)"),
                        Kind.INVALID, "USING key id has no common type (int32 vs date); CAST one side to the other's "
                                + "type");
            }
        }
    }

    /**
     * A USING key group is the fields it joined, in memory and spilled (1,024 bytes).
     */
    @Nested
    class AUsingKeyGroupIsTheFieldsItJoined {

        private static final String JOINED = "FROM (SELECT 1 AS id) a JOIN (SELECT 1 AS id) b USING (id) "
                + "CROSS JOIN (SELECT 9 AS id) c";
        private static final String AMBIGUOUS = "Ambiguous column \"id\" (qualify it, e.g. alias.id)";
        @TempDir
        Path directory;

        private SQLEngine fixture(final long threshold) {
            return correctness(EngineOptions.builder().threshold(threshold).directory(directory).build());
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testALaterColumnOfTheSameNameIsListed(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(1L, 9L)), values(fixture, "SELECT * " + JOINED));
                assertEquals(List.of(List.of(1L, 9L, 0L)), values(fixture, "SELECT *, 0 AS k " + JOINED));
            }
        }

        /**
         * A bare key is the merged key, as in DuckDB.
         */
        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testABareKeyIsTheMergedKeyAsInDuckDB(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(1L, 9L)), values(fixture, "SELECT id, c.id " + JOINED));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testKeysWhoseNamesDifferInCaseAreOneColumn(final long threshold) {
            try (var fixture = fixture(threshold)) {
                final var table = ok(fixture.execute("SELECT * FROM (SELECT 1 AS id) a "
                        + "JOIN (SELECT 1 AS ID) b USING (id)"));
                assertEquals(List.of("id"), table.schema().names());
                assertEquals(List.of(List.of(1L)), values(table));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testAChainedUSINGKeyIsListedOnce(final long threshold) {
            try (var fixture = fixture(threshold)) {
                final var table = ok(fixture.execute("SELECT * FROM (SELECT 1 AS id, 'a' AS x) a "
                        + "JOIN (SELECT 1 AS id, 'b' AS y) b USING (id) JOIN (SELECT 1 AS id, 'c' AS z) c USING (id)"));
                assertEquals(List.of("id", "x", "y", "z"), table.schema().names());
                assertEquals(List.of(List.of(1L, "a", "b", "c")), values(table));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testABareKeyIsTheMergedKeyInEveryClause(final long threshold) {
            // A qualified name reads its own table, a bare one the merged key, in every clause.
            try (var fixture = fixture(threshold)) {
                final var named = ok(fixture.execute("SELECT a.id, b.id, c.id, id " + JOINED));
                assertEquals(List.of("id", "id_1", "id_2", "id_3"), named.schema().names());
                assertEquals(List.of(List.of(1L, 1L, 9L, 1L)), values(named));
                assertEquals(List.of(List.of(1L), List.of(1L), List.of(1L), List.of(1L), List.of(3L)), values(fixture,
                        "SELECT t.id FROM t JOIN (SELECT tid AS id, tag FROM u) v USING (id) JOIN u w ON w.tid = id "
                                + "ORDER BY t.id"));
                assertEquals(List.of(List.of(1L)), values(fixture, "SELECT a.id FROM (SELECT 1 AS id) a "
                        + "JOIN (SELECT 1 AS id) b USING (id) JOIN (SELECT 9 AS id) c ON c.id > id"));
                assertEquals(List.of(List.of(3L, "Carol", 100L, 600.5, "Sales", 9L)), values(fixture,
                        "SELECT t.*, c.id FROM t JOIN (SELECT tid AS id FROM u) v USING (id) "
                                + "CROSS JOIN (SELECT 9 AS id) c WHERE id = 3"));
                // `SELECT a.id, COUNT(*) ... GROUP BY id` is INVALID: `a.id` is not read as a member of the merged
                // key.
                failsWith(fixture.execute("SELECT a.id, COUNT(*) AS n " + JOINED + " GROUP BY id"), Kind.INVALID,
                        "Unknown column: a.id");
                assertEquals(List.of(List.of(1L, 1L)), values(fixture, "SELECT id, COUNT(*) AS n " + JOINED
                        + " GROUP BY id"));
                assertEquals(List.of(List.of(1L)), values(fixture, "SELECT a.id AS x " + JOINED + " ORDER BY id"));
                assertEquals(List.of(List.of(1L)), values(fixture, "SELECT a.id " + JOINED + " ORDER BY id"));
                assertEquals(List.of(List.of(1L)), values(fixture, "SELECT id " + JOINED + " WHERE id = 1"));
                // With no USING key of the name, a bare name two tables share is still ambiguous.
                failsWith(fixture.execute("SELECT id FROM (SELECT 1 AS id) a CROSS JOIN (SELECT 9 AS id) c"),
                        Kind.INVALID, AMBIGUOUS);
            }
        }
    }

    /**
     * NaN and -0.0 keys, in memory and spilled (1,024 bytes).
     */
    @Nested
    class NaNAndNegativeZeroKeys {

        @TempDir
        Path directory;

        /**
         * The correctness tables and n: y is NaN for every row of n, and z -0.0 for an even id, 0.0 otherwise.
         */
        private SQLEngine fixture(final long threshold) {
            final var fixture = correctness(EngineOptions.builder().threshold(threshold).directory(directory).build());
            final var rows = new ArrayList<Map<String, Object>>();
            for (final var id : List.of(1L, 2L, 3L, 4L, 10L)) {
                rows.add(Map.of("id", id, "y", Double.NaN, "z", id % 2 == 0 ? -0.0 : 0.0));
            }
            ok(fixture.register("n", ok(Table.rows("n", rows))));
            return fixture;
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testAHashJoinMatchesNaNWithNaN(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(25L)), values(fixture, "SELECT COUNT(*) FROM n a JOIN n b ON a.y = b.y"));
                assertEquals(List.of(List.of(25L)),
                        values(fixture, "SELECT COUNT(b.id) FROM n a LEFT JOIN n b ON a.y = b.y"));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testINAndNOTINMatchNaN(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(5L)),
                        values(fixture, "SELECT COUNT(*) FROM n WHERE y IN (SELECT y FROM n WHERE id = 1)"));
                assertEquals(List.of(List.of(0L)),
                        values(fixture, "SELECT COUNT(*) FROM n WHERE y NOT IN (SELECT y FROM n WHERE id = 1)"));
            }
        }

        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1024L})
        void testSingleAndCompositeKeysAgreeOn00AndNaN(final long threshold) {
            try (var fixture = fixture(threshold)) {
                assertEquals(List.of(List.of(25L)), values(fixture, "SELECT COUNT(*) FROM n a JOIN n b ON a.z = b.z"));
                assertEquals(List.of(List.of(25L)),
                        values(fixture, "SELECT COUNT(*) FROM n a JOIN n b ON a.z = b.z AND a.y = b.y"));
            }
        }
    }

    /**
     * SEMI and ANTI JOIN.
     */
    @Nested
    class SemiAndAnti {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testSEMIKeepsTheLeftRowsWithAMatchLeftColumnsOnly() {
            final var table = ok(fixture.execute("SELECT * FROM t SEMI JOIN u ON age > tid ORDER BY id"));
            assertEquals(List.of("id", "name", "age", "salary", "dept"), table.schema().names());
            assertEquals(List.of(1L, 2L, 3L, 10L), table.column("id").value().orElseThrow().values());
        }

        @Test
        void testANTIKeepsTheLeftRowsWithNoMatchAsNOTEXISTS() {
            assertEquals(List.of(List.of(4L)), values(fixture, "SELECT id FROM t ANTI JOIN u ON age > tid"));
        }

        @Test
        void testAnEqualitySEMIJOINWhoseRightSideIsNotVisible() {
            assertEquals(List.of(List.of(1L), List.of(3L)),
                    values(fixture, "SELECT id FROM t SEMI JOIN u ON t.id = u.tid ORDER BY id"));
            failsWith(fixture.execute("SELECT u.tag FROM t SEMI JOIN u ON t.id = u.tid"), Kind.INVALID,
                    "Unknown column: u.tag");
        }

        /**
         * An equality plans the hash semi and
         * anti joins, in memory and spilled, a residual beside it included; a NULL key never matches, so ANTI keeps
         * its row; USING and ON TRUE take the same paths; the right side stays out of WHERE and ORDER BY.
         */
        @ParameterizedTest
        @ValueSource(longs = {EngineOptions.THRESHOLD, 1L})
        void testSEMIAndANTIJoinOnKeysInMemoryAndSpilled(final long threshold, @TempDir final Path directory) {
            try (var spilled = correctness(EngineOptions.builder().threshold(threshold).directory(directory).build())) {
                final var cases = new LinkedHashMap<String, List<List<Object>>>();
                cases.put("SELECT id FROM t ANTI JOIN u ON t.id = u.tid ORDER BY id",
                        List.of(List.of(2L), List.of(4L), List.of(10L)));
                cases.put("SELECT tid FROM u SEMI JOIN t ON u.tid = t.id ORDER BY tid",
                        List.of(List.of(1L), List.of(1L), List.of(3L)));
                cases.put("SELECT id, tid FROM u ANTI JOIN t ON u.tid = t.id ORDER BY id",
                        List.of(Arrays.asList(103L, null), List.of(104L, 99L)));
                cases.put("SELECT id FROM t SEMI JOIN (SELECT tid AS id FROM u) v USING (id) ORDER BY id",
                        List.of(List.of(1L), List.of(3L)));
                cases.put("SELECT id FROM t ANTI JOIN (SELECT tid AS id FROM u) v USING (id) ORDER BY id",
                        List.of(List.of(2L), List.of(4L), List.of(10L)));
                cases.put("SELECT id FROM t SEMI JOIN u ON t.id = u.tid AND u.amount > 6 ORDER BY id",
                        List.of(List.of(1L)));
                cases.put("SELECT id FROM t ANTI JOIN u ON t.id = u.tid AND u.amount > 6 ORDER BY id",
                        List.of(List.of(2L), List.of(3L), List.of(4L), List.of(10L)));
                cases.put("SELECT id FROM t SEMI JOIN u ON t.id = u.tid SEMI JOIN u w ON t.id = w.tid ORDER BY id",
                        List.of(List.of(1L), List.of(3L)));
                cases.put("SELECT id FROM t SEMI JOIN u ON TRUE ORDER BY id",
                        List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L), List.of(10L)));
                cases.put("SELECT id FROM t ANTI JOIN u ON FALSE ORDER BY id",
                        List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L), List.of(10L)));
                for (final var entry : cases.entrySet()) {
                    assertEquals(entry.getValue(), values(spilled, entry.getKey()), entry.getKey());
                }
                assertEquals(List.of("id", "name", "age", "salary", "dept"), ok(spilled.execute(
                        "SELECT * FROM t SEMI JOIN (SELECT tid AS id FROM u) v USING (id)")).schema().names());
                for (final var sql : List.of("SELECT id FROM t SEMI JOIN u ON t.id = u.tid WHERE u.tag = 'x'",
                        "SELECT id FROM t SEMI JOIN u ON t.id = u.tid ORDER BY u.tag")) {
                    failsWith(spilled.execute(sql), Kind.INVALID, "Unknown column: u.tag");
                }
            }
        }

        @Test
        void testASOFAndPOSITIONALJOINAreNotSupported() {
            // A parse error at the word, with or without a condition or JOIN after it.
            for (final var word : List.of("ASOF", "POSITIONAL")) {
                for (final var tail : List.of(" JOIN u ON age > tid", " JOIN u", "")) {
                    assertEquals("SQL Parse Error: " + word + " JOIN is not supported",
                            failsWith(fixture.execute("SELECT * FROM t " + word + tail), Kind.INVALID).message());
                }
            }
            ok(fixture.execute("SELECT * FROM t AS asof"));
        }
    }

    /**
     * Joins over three Parquet files of {@link CTETests#t}: a over 1 to 3, b over 2 to 4, c over 3 to 5.
     */
    @Nested
    class Joins {

        @TempDir
        Path directory;

        private SQLEngine files;
        private String a;
        private String b;
        private String c;

        @BeforeEach
        void setup() {
            a = CTETests.parquet(directory.resolve("a.parquet"), CTETests.t(List.of(1L, 2L, 3L), "a"));
            b = CTETests.parquet(directory.resolve("b.parquet"), CTETests.t(List.of(2L, 3L, 4L), "b"));
            c = CTETests.parquet(directory.resolve("c.parquet"), CTETests.t(List.of(3L, 4L, 5L), "c"));
            files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        private Table query(final String sql) {
            return ok(files.execute(sql));
        }

        private List<Map<String, Object>> rows(final String sql) {
            return query(sql).rows();
        }

        // _unused

        @Test
        void testAMissingFileSurfacesFileSystemException() {
            failsWith(files.execute("SELECT * FROM '" + directory.resolve("missing.parquet") + "'"), Kind.MISSING);
        }

        @Test
        void testAMalformedFileSurfacesFormatException() throws IOException {
            final var bad = Files.write(directory.resolve("bad.parquet"), new byte[64]);
            failsWith(files.execute("SELECT * FROM '" + bad + "'"), Kind.CORRUPT);
        }

        // JOIN over file paths (#multi-file FROM)

        @Test
        void testQualifiedColumnsFromBothSidesResolveCorrectly() {
            final var result = query("SELECT a.name, b.name FROM '" + a + "' a JOIN '" + b + "' b ON a.id = b.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(List.of(row("name", "a2", "name_1", "b2"), row("name", "a3", "name_1", "b3")),
                    result.rows());
        }

        @Test
        void testSELECTStarKeepsBothONKeysAndNumbersCollisions() {
            final var result = query("SELECT * FROM '" + a + "' a JOIN '" + b + "' b ON a.id = b.id");
            assertEquals(List.of("id", "name", "id_1", "name_1"), result.schema().names());
            assertEquals(2, result.size());
        }

        @Test
        void testReversedONOrderGivesTheSameResult() {
            assertEquals(List.of(row("name", "a2"), row("name", "a3")),
                    rows("SELECT a.name FROM '" + a + "' a JOIN '" + b + "' b ON b.id = a.id"));
        }

        @Test
        void testWHEREOnTheLeftSideFiltersOnlyThatSide() {
            assertEquals(List.of(row("name", "a2")),
                    rows("SELECT a.name FROM '" + a + "' a JOIN '" + b + "' b ON a.id=b.id WHERE a.name='a2'"));
        }

        @Test
        void testABareAmbiguousColumnThrows() {
            failsWith(files.execute("SELECT name FROM '" + a + "' a JOIN '" + b + "' b ON a.id=b.id"), Kind.INVALID);
        }

        @Test
        void testLEFTJOINKeepsUnmatchedLeftRowsWithNullRightColumns() {
            final var names = new HashMap<Object, Object>();
            for (final var row : rows("SELECT a.id, b.name FROM '" + a + "' a LEFT JOIN '" + b + "' b ON a.id=b.id")) {
                names.put(row.get("id"), row.get("name"));
            }
            final var expected = new HashMap<Object, Object>();
            expected.put(1L, null);
            expected.put(2L, "b2");
            expected.put(3L, "b3");
            assertEquals(expected, names);
        }

        @Test
        void testSelfJoinOfOneFileAliasedTwice() {
            final var result = rows("SELECT a.name, b.name FROM '" + a + "' a JOIN '" + a + "' b ON a.id=b.id");
            assertEquals(3, result.size());
            assertEquals(row("name", "a1", "name_1", "a1"), result.getFirst());
        }

        @Test
        void testThreeWayJoinSharingTheKeyName() {
            assertEquals(List.of(row("name", "a3", "name_1", "b3", "name_2", "c3")),
                    rows("SELECT a.name, b.name, c.name FROM '" + a + "' a JOIN '" + b + "' b ON a.id=b.id JOIN '"
                            + c + "' c ON b.id=c.id"));
        }

        @Test
        void testTwoFilesSharingABasenameDifferentDirsJoinUnderAliases() throws IOException {
            final var first = CTETests.parquet(Files.createDirectory(directory.resolve("d1")).resolve("data.parquet"),
                    CTETests.t(List.of(1L, 2L, 3L), "x"));
            final var second = CTETests.parquet(Files.createDirectory(directory.resolve("d2")).resolve("data.parquet"),
                    CTETests.t(List.of(2L, 3L, 4L), "y"));
            final var result = query("SELECT p.name, q.name FROM '" + first + "' p JOIN '" + second
                    + "' q ON p.id = q.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(List.of(row("name", "x2", "name_1", "y2"), row("name", "x3", "name_1", "y3")),
                    result.rows());
        }

        @Test
        void testUSINGIdYieldsASingleKeyColumn() {
            final var result = query("SELECT * FROM '" + a + "' a JOIN '" + b + "' b USING (id)");
            assertEquals(1, result.schema().names().stream().filter("id"::equals).count());
            assertEquals(2, result.size());
        }

        // comma cross-join (#multi-file FROM)

        @Test
        void testCommaFROMIsACartesianProduct() {
            final var result = query("SELECT * FROM '" + a + "', '" + b + "'");
            assertEquals(9, result.size());
            assertEquals(List.of("id", "name", "id_1", "name_1"), result.schema().names());
        }

        @Test
        void testCommaFROMWithAWHEREBehavesLikeAnEquiJoin() {
            assertEquals(List.of(row("name", "a2", "name_1", "b2"), row("name", "a3", "name_1", "b3")),
                    rows("SELECT a.name, b.name FROM '" + a + "' a, '" + b + "' b WHERE a.id = b.id"));
        }

        // regression: single-table queries unchanged

        @Test
        void testSingleFileSELECTStarKeepsBareNames() {
            final var result = query("SELECT * FROM '" + a + "'");
            assertEquals(List.of("id", "name"), result.schema().names());
            assertEquals(3, result.size());
        }

        @Test
        void testSingleFileQualifiedAndBareRefsBothWork() {
            assertEquals(List.of(row("id", 2L, "name", "a2"), row("id", 3L, "name", "a3")),
                    rows("SELECT a.id, name FROM '" + a + "' a WHERE id > 1"));
        }
    }

    /**
     * {@code SELECT *} over a USING join lists the keys first, in USING order, then the left
     * input's other columns, then the right's.
     */
    @Nested
    class UsingOrder {

        @BeforeEach
        void setup() {
            register("a", List.of(row("x", 1L, "k1", 1L, "y", "a", "k2", 2L)));
            register("b", List.of(row("k2", 2L, "z", "b", "k1", 1L)));
        }

        @Test
        void testOneKey() {
            assertEquals(List.of("k1", "x", "y", "k2", "k2_1", "z"), query("SELECT * FROM a JOIN b USING (k1)")
                    .schema().names());
        }

        @Test
        void testTwoKeysInUSINGOrder() {
            final var table = query("SELECT * FROM a JOIN b USING (k2, k1)");
            assertEquals(List.of("k2", "k1", "x", "y", "z"), table.schema().names());
            assertEquals(row("k2", 2L, "k1", 1L, "x", 1L, "y", "a", "z", "b"), table.row(0));
        }
    }
}
