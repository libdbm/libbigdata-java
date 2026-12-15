package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * CASE and COALESCE over decimals take the widest integer part and the widest scale, capped at 38 digits, and SQL
 * types decimals as DuckDB does.
 */
class DecimalHelpersTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var schema = new Schema(List.of(Field.of("d", DataType.DECIMAL).withDecimal(null, 2)));
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("d", new Decimal(BigInteger.valueOf(150), 2))),
                schema))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The precision, scale and values of the one column {@code sql} gives.
     */
    private List<Object> typed(final String sql) {
        final var table = ok(engine.execute(sql));
        final var field = table.schema().fields().getFirst();
        return Arrays.asList(field.precision(), field.scale(), table.columns().getFirst().values());
    }

    @Nested
    class DecimalUnion {

        @Test
        void testTakesTheWiderScaleAndIntegerPart() {
            assertEquals(List.of(12, 2), typed("SELECT CASE WHEN 1 = 1 THEN CAST(1 AS DECIMAL(5,2)) "
                    + "ELSE CAST(2 AS DECIMAL(10,0)) END AS c").subList(0, 2));
        }

        @Test
        void testPast38DigitsKeepsTheScaleAtPrecision38() {
            // DuckDB gives DECIMAL(38,8) here.
            assertEquals(List.of(38, 15), typed("SELECT COALESCE(CAST(1 AS DECIMAL(30,0)), "
                    + "CAST(2 AS DECIMAL(20,15))) AS c").subList(0, 2));
        }

        @Test
        void testAnUnknownPrecisionIsUnknown() {
            // A decimal column declared with no precision: the union's precision is unknown, so 38.
            assertEquals(List.of(38, 2), typed("SELECT COALESCE(d, CAST(7 AS DECIMAL(10,0))) AS c FROM t")
                    .subList(0, 2));
        }
    }

    @Nested
    class SQLTypesDecimalsAsDuckDBDoes {

        @Test
        void testABranchTypedByArithmeticKeepsItsDigits() {
            assertEquals(Arrays.asList(38, 3, List.of(BigInteger.ONE)),
                    typed("SELECT CASE WHEN 1 = 2 THEN 1.50 * 1 ELSE 0.001 END AS c"));
        }

        @Test
        void testCASEHoldsEveryBranch() {
            assertEquals(List.of(12, 2), typed("SELECT CASE WHEN 1 = 1 THEN CAST(1 AS DECIMAL(5,2)) "
                    + "ELSE CAST(2 AS DECIMAL(10,0)) END AS c").subList(0, 2));
        }

        @Test
        void testCOALESCEWithAnInteger() {
            assertEquals(List.of(11, 1), typed("SELECT COALESCE(CAST(1 AS DECIMAL(4,1)), CAST(7 AS INTEGER)) AS c")
                    .subList(0, 2));
        }

        @Test
        void testAnINSERTTakesAnIntegerInItsColumnRange() {
            try (var writing = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
                ok(writing.execute("CREATE TABLE t (b TINYINT)"));
                ok(writing.execute("INSERT INTO t VALUES (100)"));
                failsWith(writing.execute("INSERT INTO t VALUES (999)"), Kind.SCHEMA, "cannot be stored");
            }
        }
    }
}
