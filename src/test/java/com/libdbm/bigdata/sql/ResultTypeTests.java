package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The column types of numeric results, as DuckDB 1.5.5 and the Dart library give them: the corpus entries that
 * differed from DuckDB only in their types.
 */
class ResultTypeTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<String> types(final String sql) {
        return ok(engine.execute(sql)).schema().fields().stream().map(Corpora::type).toList();
    }

    /**
     * The first row of {@code sql}, each value in canonical form.
     */
    private List<Object> values(final String sql) {
        final var table = ok(engine.execute(sql));
        final var fields = table.schema().fields();
        final var out = new ArrayList<Object>();
        for (var column = 0; column < fields.size(); column++) {
            out.add(Corpora.canonical(fields.get(column), table.column(column).value(0)));
        }
        return out;
    }

    @Test
    void testRoundingADecimalKeepsItsPrecision() {
        assertEquals(List.of("decimal(4,2)", "decimal(2,0)", "decimal(9,3)", "decimal(2,1)"),
                types("SELECT ROUND(1.005, 2), ROUND(2.5), ROUND(1.23456789, 3), ROUND(1.5, 50)"));
        assertEquals(List.of("decimal(8,0)"), types("SELECT ROUND(1234.5678, -2)"));
    }

    @Test
    void testFLOORCEILAndTRUNCOfADecimalKeepItsPrecision() {
        assertEquals(List.of("decimal(2,0)", "decimal(2,0)", "decimal(2,0)", "decimal(3,0)"),
                types("SELECT FLOOR(-1.5), CEIL(-1.5), CEILING(1.2), TRUNC(1.75)"));
    }

    @Test
    void testABSOfADecimalKeepsItsPrecisionAndScale() {
        assertEquals(List.of("decimal(3,2)", "decimal(19,2)"),
                types("SELECT ABS(-1.50), ABS(-12345678901234567.25)"));
    }

    @Test
    void testADecimalLiteralsPrecisionCountsItsLeadingZeros() {
        assertEquals(List.of("decimal(4,3)", "decimal(2,1)", "decimal(4,1)", "decimal(1,1)"),
                types("SELECT 0.000, 0.5, 010.5, .5"));
    }

    @Test
    void testANegatedLiteralKeepsItsType() {
        assertEquals(List.of("decimal(2,1)", "int32", "int32", "int64", "float64"),
                types("SELECT -1.5, - -1, -(-(-2)), -2147483648, -2.5e0"));
        assertEquals(List.of("-1.5", "1", "-2", "-2147483648"),
                values("SELECT -1.5, - -1, -(-(-2)), -2147483648"));
    }

    @Test
    void testABSAndROUNDOfAnIntegerKeepItsType() {
        final var sql = "SELECT ABS(-5), ABS(-age), ROUND(5, 2), ROUND(15, -1), ROUND(-15, -1), ROUND(1250, -2), "
                + "ROUND(7, -5), ROUND(7) FROM t WHERE id = 1";
        assertEquals(List.of("int32", "int32", "int32", "int32", "int32", "int32", "int32", "int32"), types(sql));
        assertEquals(List.of("5", "30", "5", "20", "-20", "1300", "0", "7"), values(sql));
    }

    @Test
    void testABSAndROUNDOfNULLAreBIGINT() {
        assertEquals(List.of("int64", "int64"), types("SELECT ABS(NULL), ROUND(NULL, 1)"));
    }

    @Test
    void testAnIntegerABSOrROUNDPastItsTypeOverflows() {
        failsWith(engine.execute("SELECT ABS(CAST(-128 AS TINYINT))"), Kind.INVALID, "8-bit");
        failsWith(engine.execute("SELECT ABS(CAST(-2147483648 AS INTEGER))"), Kind.INVALID, "32-bit");
        failsWith(engine.execute("SELECT ROUND(2147483647, -1)"), Kind.INVALID, "32-bit");
    }

    @Test
    void testANULLOperandTakesTheOtherSidesType() {
        assertEquals(List.of("int32", "int32", "int64", "float64", "int32", "int32", "int32", "int32"),
                types("SELECT NULL + 1, 1 - NULL, NULL * NULL, NULL / 2, MOD(NULL, 1), MOD(age, NULL), NULL % 0, "
                        + "age * NULL FROM t"));
    }

    @Test
    void testVALUESUnifiesAnIntegerByItsWidth() {
        assertEquals(List.of("decimal(11,1)"), types("SELECT * FROM (VALUES (1), (2.5), (NULL)) v(x)"));
        assertEquals(List.of("decimal(20,1)"), types("SELECT * FROM (VALUES (2147483648), (2.5)) v(x)"));
    }
}
