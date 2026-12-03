package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Decimals against literals and in per-row evaluation: decimal comparison and arithmetic against literals, per-row
 * evaluation and the threading of a decimal's scale.
 */
class DecimalsTests {

    private SQLEngine engine;

    private static Field decimal(final String name, final int scale, final boolean nullable) {
        return new Field(name, DataType.DECIMAL, nullable, Map.of(), null, List.of(), 10, scale, null);
    }

    private static List<BigInteger> big(final long... values) {
        return Arrays.stream(values).mapToObj(BigInteger::valueOf).toList();
    }

    private static Object single(final Table table) {
        assertEquals(1, table.rows().size());
        return table.column(0).value(0);
    }

    private static Field field(final Table table) {
        assertEquals(1, table.schema().fields().size());
        return table.schema().fields().getFirst();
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
     * A decimal(10, {@code scale}) column {@code v} holding {@code values} unscaled.
     */
    private void register(final String name, final List<BigInteger> values, final int scale) {
        ok(engine.register(name, ok(Table.of(name, List.of(ok(ListColumn.of("v", DataType.DECIMAL, values, false))),
                new Schema(List.of(decimal("v", scale, false)))))));
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    // decimal comparison and arithmetic against literals

    private List<Object> truth(final String sql) {
        return query(sql).column("r").value().orElseThrow().values();
    }

    private List<Object> kept(final String sql) {
        return query(sql).column("v").value().orElseThrow().values();
    }

    private void literals() {
        register("d", big(100, 250, 1000), 2);
    }

    @Test
    void testMatchesAFloatLiteralOfTheSameValue() {
        literals();
        assertEquals(List.of(true, false, false), truth("SELECT v = 1.00 AS r FROM d"));
        assertEquals(List.of(false, true, false), truth("SELECT v = 2.5 AS r FROM d"));
        assertEquals(List.of(false, false, true), truth("SELECT v = 10.0 AS r FROM d"));
    }

    @Test
    void testMatchesAnIntLiteralOfTheSameValue() {
        literals();
        assertEquals(List.of(true, false, false), truth("SELECT v = 1 AS r FROM d"));
        assertEquals(List.of(false, false, true), truth("SELECT v = 10 AS r FROM d"));
    }

    @Test
    void testIsTheInverseOf() {
        literals();
        assertEquals(List.of(false, true, true), truth("SELECT v <> 1.00 AS r FROM d"));
    }

    @Test
    void testALiteralFinerThanTheColumnScaleMatchesNothing() {
        literals();
        assertEquals(List.of(false, false, false), truth("SELECT v = 1.005 AS r FROM d"));
        assertEquals(List.of(true, true, true), truth("SELECT v <> 1.005 AS r FROM d"));
    }

    @Test
    void testOrderingWorksAgainstFloatLiterals() {
        literals();
        assertEquals(List.of(false, true, true), truth("SELECT v > 2.00 AS r FROM d"));
        assertEquals(List.of(true, true, false), truth("SELECT v < 3.00 AS r FROM d"));
        assertEquals(List.of(false, true, true), truth("SELECT v >= 2.50 AS r FROM d"));
        assertEquals(List.of(true, true, false), truth("SELECT v <= 2.50 AS r FROM d"));
    }

    @Test
    void testOrderingWorksAgainstIntLiterals() {
        literals();
        assertEquals(List.of(false, true, true), truth("SELECT v > 2 AS r FROM d"));
        assertEquals(List.of(true, false, false), truth("SELECT v <= 2 AS r FROM d"));
    }

    @Test
    void testOrderingAgainstAFinerLiteralRoundsTheRightWay() {
        literals();
        assertEquals(List.of(true, false, false), truth("SELECT v < 1.005 AS r FROM d"));
        assertEquals(List.of(false, true, true), truth("SELECT v > 1.005 AS r FROM d"));
        assertEquals(List.of(false, true, true), truth("SELECT v >= 1.005 AS r FROM d"));
        assertEquals(List.of(true, false, false), truth("SELECT v <= 1.005 AS r FROM d"));
    }

    @Test
    void testWHEREBETWEENINFilterCorrectly() {
        literals();
        assertEquals(big(100), kept("SELECT v FROM d WHERE v = 1.00"));
        assertEquals(big(100, 250), kept("SELECT v FROM d WHERE v BETWEEN 1.00 AND 3.00"));
        assertEquals(big(100, 250), kept("SELECT v FROM d WHERE v IN (1.00, 2.50)"));
        assertEquals(big(250, 1000), kept("SELECT v FROM d WHERE v NOT IN (1.00)"));
    }

    @Test
    void testArithmeticWithAFloatLiteralYieldsAFloat() {
        literals();
        final var t = query("SELECT v + CAST(1.5 AS DOUBLE) AS r FROM d");
        assertEquals(DataType.FLOAT64, t.schema().field("r").orElseThrow().type());
        assertEquals(List.of(2.5, 4.0, 11.5), t.column("r").value().orElseThrow().values());
    }

    @Test
    void testArithmeticWithAnIntLiteralStaysAnExactDecimal() {
        literals();
        final var t = query("SELECT v + 3 AS r FROM d");
        assertEquals(DataType.DECIMAL, t.schema().field("r").orElseThrow().type());
        assertEquals(big(400, 550, 1300), t.column("r").value().orElseThrow().values());
    }

    // decimal per-row evaluation

    @Test
    void testANULLDecimalStaysUNKNOWN() {
        literals();
        ok(engine.register("n", ok(Table.of("n", List.of(ok(ListColumn.of("v", DataType.DECIMAL,
                Arrays.asList(BigInteger.valueOf(100), null), true))), new Schema(List.of(decimal("v", 2, true)))))));
        assertEquals(Arrays.asList(true, null), truth("SELECT v = 1.00 AS r FROM n"));
        assertEquals(Arrays.asList(true, null), truth("SELECT v > 0.50 AS r FROM n"));
    }

    @Test
    void testTwoDecimalColumnsOfDifferentScalesCompareByValue() {
        literals();
        // e holds 1.0000 and 2.5000 at scale 4: the same values as d's first two.
        register("e", big(10000, 25000), 4);
        assertEquals(List.of(true, false), truth("SELECT d.v = e.v AS r FROM d, e WHERE d.v = 1.00"));
    }

    private void rows() {
        // a = 1.50 (150 at 2), b = 0.0025 (25 at 4), price = 1.50 (150 at 2)
        final List<Column> columns = List.of(ok(ListColumn.of("a", DataType.DECIMAL, big(150), false)),
                ok(ListColumn.of("b", DataType.DECIMAL, big(25), false)),
                ok(ListColumn.of("price", DataType.DECIMAL, big(150), false)));
        ok(engine.register("t", ok(Table.of("t", columns, new Schema(List.of(decimal("a", 2, false),
                decimal("b", 4, false), decimal("price", 2, false)))))));
    }

    @Test
    void testCrossScaleAdditionInsideCASEMatchesTheVectorizedPath() {
        rows();
        final var vectorized = query("SELECT a + b AS v FROM t");
        final var row = query("SELECT CASE WHEN price > 0 THEN a + b END AS v FROM t");
        assertEquals(BigInteger.valueOf(15025), single(vectorized));
        assertEquals(4, field(vectorized).scale());
        assertEquals(single(vectorized), single(row));
        assertEquals(4, field(row).scale());
    }

    @Test
    void testDecimalIntInsideCOALESCEEvaluatesWasATypeError() {
        rows();
        final var r = query("SELECT COALESCE(price * 2, 0) AS v FROM t");
        assertEquals(BigInteger.valueOf(300), single(r));
        assertEquals(2, field(r).scale());
    }

    @Test
    void testDecimalIntInsideCASEEvaluatesWasATypeError() {
        rows();
        final var r = query("SELECT CASE WHEN price > 0 THEN price + 1 END AS v FROM t");
        assertEquals(BigInteger.valueOf(250), single(r));
    }

    @Test
    void testMathFunctionsAcceptADecimalArgumentWasATypeError() {
        rows();
        // A decimal argument gives an exact DECIMAL.
        assertEquals("1.50", query("SELECT ABS(a) AS v FROM t").row(0).get("v").toString()); // keeps scale 2
        assertEquals("2", query("SELECT ROUND(price) AS v FROM t").row(0).get("v").toString());
        assertEquals("1", query("SELECT FLOOR(price) AS v FROM t").row(0).get("v").toString());
    }

    @Test
    void testABSOverSUMIntEvaluatesSUMSurfacesDecimal() {
        ok(engine.register("n", ok(Table.of("n", List.of(ok(IntegerColumn.of("x", DataType.INT64, List.of(-3L, -4L),
                false))), new Schema(List.of(Field.of("x", DataType.INT64, false)))))));
        assertEquals("7", query("SELECT ABS(SUM(x)) AS v FROM n").row(0).get("v").toString()); // exact
    }

    @Test
    void testMODOverDecimalsStaysExactDecimalAtTheWiderScale() {
        rows();
        final var r = query("SELECT MOD(a, b) AS v FROM t");
        assertEquals(DataType.DECIMAL, field(r).type());
        assertEquals(BigInteger.ZERO, single(r));
    }

    // decimal scale threading

    private void threading() {
        // Mixed int and float infers decimal(2,1): unscaled 15, 35, 20.
        final var rows = new ArrayList<Map<String, Object>>();
        for (final Object value : List.of(1.5, 3.5, 2L)) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("d", value);
            rows.add(row);
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    private Set<String> texts(final Table table, final String name) {
        return table.rows().stream().map(row -> String.valueOf(row.get(name))).collect(Collectors.toSet());
    }

    @Test
    void testHAVINGOverADecimalGroupKeyAgreesWithWHERE() {
        threading();
        // The same predicate must not depend on which operator binds it.
        assertEquals(2, query("SELECT d FROM t WHERE d > 1.5").size());
        assertEquals(2, query("SELECT d, COUNT(*) AS n FROM t GROUP BY d HAVING d > 1.5").size());
    }

    @Test
    void testGROUPBYKeepsTheDecimalScale() {
        threading();
        final var result = query("SELECT d, COUNT(*) AS n FROM t GROUP BY d");
        assertEquals(1, result.schema().field("d").orElseThrow().scale());
        assertEquals(Set.of("1.5", "3.5", "2.0"), texts(result, "d"));
    }

    @Test
    void testSELECTDISTINCTKeepsTheDecimalScale() {
        threading();
        final var result = query("SELECT DISTINCT d FROM t");
        assertEquals(1, result.schema().field("d").orElseThrow().scale());
        assertEquals(Set.of("1.5", "3.5", "2.0"), texts(result, "d"));
    }

    @Test
    void testCASTOffADecimalRespectsItsScale() {
        threading();
        final var result = query("SELECT CAST(d AS DOUBLE) AS c, CAST(d AS BIGINT) AS i, "
                + "CAST(d AS VARCHAR) AS s FROM t WHERE d = 1.5");
        assertEquals(1, result.rows().size());
        final var row = result.rows().getFirst();
        assertEquals(1.5, (Double) row.get("c"), 1e-9);
        // Rounds half away from zero, as DuckDB does.
        assertEquals(2L, row.get("i"));
        assertEquals("1.5", row.get("s"));
    }

    @Test
    void testCASEComparingADecimalToALiteralMatches() {
        threading();
        assertEquals(List.of("miss", "hit", "miss"),
                kept("SELECT CASE WHEN d = 3.5 THEN 'hit' ELSE 'miss' END AS v FROM t"));
    }

    @Test
    void testCASEOrderingADecimalAgainstALiteralDoesNotThrow() {
        threading();
        assertEquals(List.of("small", "big", "big"),
                kept("SELECT CASE WHEN d > 1.5 THEN 'big' ELSE 'small' END AS v FROM t"));
    }

    @Test
    void testANameCollidingJoinKeepsTheDecimalScale() {
        // Disambiguating a collision rewrites every field, so an untouched decimal column must keep its scale too.
        final var b = new LinkedHashMap<String, Object>();
        b.put("k", 1L);
        b.put("x", 9L);
        ok(engine.register("b", ok(Table.rows("b", List.of(b)))));
        final var rows = new ArrayList<Map<String, Object>>();
        for (final Object amount : List.of(1.5, 2L)) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("k", 1L);
            row.put("amt", amount);
            rows.add(row);
        }
        ok(engine.register("a", ok(Table.rows("a", rows))));
        final var result = query("SELECT * FROM a JOIN b ON a.k = b.k");
        assertEquals(List.of("k", "amt", "k_1", "x"), result.schema().names());
        assertEquals(1, result.schema().field("amt").orElseThrow().scale());
        assertEquals(List.of("1.5", "2.0"), result.rows().stream().map(row -> String.valueOf(row.get("amt"))).toList());
    }
}
