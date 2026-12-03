package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.planner.QueryPlanner;
import com.libdbm.bigdata.sql.parser.SQLParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The typing rules and the types of bound expressions. Types are resolved while the physical plan is built, so each
 * check of a typing rule is a query, planned and not run, whose output schema holds the type, precision and scale the
 * rule gives. An operand is a column of its type, or a {@code DECIMAL(38,s)} column, or a literal; casts the planner
 * inserts are not checked, only the result type they lead to.
 */
class TypingTests {

    /**
     * The tables {@code t} and {@code u}, each with no rows.
     */
    private static final Schema T = new Schema(List.of(Field.of("a", DataType.INT32), Field.of("b", DataType.INT64),
            Field.decimal("price", 10, 2), Field.of("name", DataType.STRING), Field.of("d", DataType.DATE),
            Field.of("flag", DataType.BOOLEAN)));

    private static final Schema U = new Schema(List.of(Field.of("x", DataType.INT32), Field.of("a", DataType.INT64)));

    /**
     * One column of each operand type the typing tests use, decimals among them.
     */
    private static final Schema OPERANDS = new Schema(List.of(Field.of("i8", DataType.INT8),
            Field.of("i32", DataType.INT32), Field.of("i64", DataType.INT64), Field.of("f64", DataType.FLOAT64),
            Field.decimal("n1", 38, 1), Field.decimal("n2", 38, 2), Field.decimal("n3", 38, 3),
            Field.of("s", DataType.STRING), Field.of("dt", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
            Field.of("tm", DataType.TIME), Field.of("bool", DataType.BOOLEAN)));

    private Catalog catalog;

    @BeforeEach
    void setup() {
        catalog = new Catalog();
        catalog.register("t", Table.empty("t", T));
        catalog.register("u", Table.empty("u", U));
        catalog.register("o", Table.empty("o", OPERANDS));
    }

    /**
     * The plan of {@code sql}, built and not run.
     *
     * @param sql the query
     * @return the plan, or the planning failure
     */
    private Result<PhysicalPlan, ErrorDetails> plan(final String sql) {
        final var parsed = ok(new SQLParser().parse(sql));
        return Malformed.caught(() -> new QueryPlanner(catalog, EngineOptions.defaults()).plan(parsed));
    }

    /**
     * Each output field of {@code sql}'s plan as {@code type(precision,scale)} for a decimal, or its type alone.
     *
     * @param sql the query
     * @return the fields' types
     */
    private List<String> typed(final String sql) {
        return ok(plan(sql)).schema().fields().stream().map(field -> field.type() == DataType.DECIMAL
                ? field.type() + "(" + field.precision() + "," + field.scale() + ")" : field.type().toString())
                .toList();
    }

    @Test
    @Timeout(60)
    void testA4096TermChainBindsWithoutOverflowingTheStack() {
        final var chain = String.join(" + ", Collections.nCopies(4096, "1"));
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            assertEquals(DataType.INT32, ok(engine.execute("SELECT " + chain + " AS c")).schema().fields()
                    .getFirst().type());
        }
    }

    @Nested
    class Literal {

        @Test
        void testTypesAnIntegerAsINTEGEROrBIGINTAsDuckDB() {
            assertEquals(List.of("int32", "int32", "int32", "int64", "int64", "float64", "boolean", "string", "null"),
                    typed("SELECT 5, 40000, -2147483648, 2147483648, 1099511627776, 1.5e0, TRUE, 'x', NULL"));
        }
    }

    @Nested
    class Binary {

        @Test
        void testArithmeticTakesTheWiderIntegerDecimalOrFloat64() {
            assertEquals(List.of("int32", "int64", "decimal(38,2)", "decimal(38,5)", "float64", "float64"),
                    typed("SELECT i8 + i32, i32 + i64, i32 + n2, n2 * n3, i64 / i64, n2 + f64 FROM o"));
        }

        @Test
        void testComparisonsAndLogicAreBoolean() {
            assertEquals(List.of("boolean", "boolean", "boolean", "boolean"),
                    typed("SELECT i32 = i64, i32 < i64, i32 > 0 AND i64 > 0, s LIKE s FROM o"));
            // AND and OR take booleans, as NOT does.
            failsWith(plan("SELECT i32 AND i64 FROM o"), Kind.INVALID,
                    "An operand of AND must be boolean, not int32");
        }

        @Test
        void testLIKETakesText() {
            failsWith(plan("SELECT i32 LIKE s FROM o"), Kind.INVALID, "LIKE takes text, not int32; CAST it to VARCHAR");
        }

        @Test
        void testDateArithmetic() {
            // An interval, as in DuckDB; a time less a time has none.
            assertEquals(List.of("date", "int64", "timestamp", "interval"), typed("SELECT dt + i32, dt - dt, dt + tm, "
                    + "ts - ts FROM o"));
            failsWith(plan("SELECT tm - tm FROM o"), Kind.INVALID, "DATE_DIFF");
        }
    }

    @Nested
    class Unified {

        @Test
        void testWidensBranchesDecimalAtTheWidestScale() {
            assertEquals(List.of("decimal(38,1)", "float64", "timestamp", "string"), typed("SELECT "
                    + "CASE WHEN bool THEN i32 ELSE n1 END, CASE WHEN bool THEN n2 ELSE f64 END, COALESCE(dt, ts), "
                    + "CASE WHEN bool THEN NULL ELSE s END FROM o"));
        }
    }

    @Nested
    class Merge {

        @Test
        void testASetOperationColumnTakesTheWiderScaleAndPrecision() {
            assertEquals(List.of("decimal(4,2)"), typed("SELECT CAST(n1 AS DECIMAL(3,1)) FROM o "
                    + "UNION ALL SELECT CAST(n2 AS DECIMAL(3,2)) FROM o"));
            assertEquals(List.of("decimal(12,2)"), typed("SELECT i32 FROM o UNION ALL "
                    + "SELECT CAST(n2 AS DECIMAL(5,2)) FROM o"));
            failsWith(plan("SELECT i32 FROM o UNION ALL SELECT s FROM o"), Kind.INVALID, "no common type");
        }
    }

    @Nested
    class Widest {

        @Test
        void testAVALUESDecimalColumnHoldsEveryCell() {
            assertEquals(List.of("decimal(21,2)"),
                    typed("SELECT * FROM VALUES (CAST(1.5 AS DECIMAL(4,2))), (CAST(1 AS TINYINT)) v(c)"));
        }
    }

    @Nested
    class Cast {

        @Test
        void testADecimalTargetKeepsItsExplicitOrTheSourceParameters() {
            // The rule keeps a decimal source's parameters when the target has none, which no SQL CAST reaches: a
            // bare DECIMAL is DECIMAL(18,3) when parsed.
            assertEquals(List.of("decimal(10,2)", "decimal(18,3)", "string"),
                    typed("SELECT CAST(i32 AS DECIMAL(10,2)), CAST(n3 AS DECIMAL), CAST(n3 AS VARCHAR) FROM o"));
        }
    }

    @Nested
    class Aggregate {

        @Test
        void testCOUNTSUMAVGMINAndMAX() {
            assertEquals(List.of("int64", "decimal(38,0)", "decimal(38,2)", "float64", "float64", "decimal(38,2)"),
                    typed("SELECT COUNT(*), sum(i32), SUM(n2), SUM(f64), AVG(i32), MAX(n2) FROM o"));
        }
    }

    @Nested
    class Function {

        @Test
        void testTimeFunctions() {
            assertEquals(List.of("int64", "float64", "date", "date", "string"), typed("SELECT YEAR(dt), "
                    + "DATE_PART('epoch', ts), DATE_TRUNC('month', dt), MAKE_DATE(i32, i32, i32), STRFTIME(dt, '%Y') "
                    + "FROM o"));
            failsWith(plan("SELECT YEAR(s) FROM o"), Kind.INVALID, "takes a DATE, TIMESTAMP or TIME");
            failsWith(plan("SELECT DATE_TRUNC('dayofweek', dt) FROM o"), Kind.INVALID, "cannot truncate");
        }
    }

    // The types of bound columns and expressions

    @Nested
    class Shift {

        @Test
        void testADateShiftedByATimeOfDayBecomesATimestamp() {
            assertEquals(List.of("date", "timestamp"),
                    typed("SELECT dt + INTERVAL '1 day', dt + INTERVAL '1 millisecond' FROM o"));
            failsWith(plan("SELECT tm + INTERVAL '1 month' FROM o"), Kind.INVALID, "A TIME can be shifted");
        }
    }

    @Nested
    class Columns {

        @Test
        void testAQualifiedOrUnambiguousBareNameBindsToItsField() {
            assertEquals(List.of("decimal(10,2)", "int32", "int64"), typed("SELECT t.price, x, u.a FROM t, u"));
        }
    }

    @Nested
    class Coercions {

        @Test
        void testACASEBranchOfAnotherTypeIsCastToTheUnifiedType() {
            // DECIMAL(11,1), as DuckDB types it: an INTEGER's 10 digits at scale 1.
            assertEquals(List.of("decimal(11,1)"), typed("SELECT CASE WHEN t.a > 1 THEN t.a ELSE 1.5 END FROM t"));
        }

        @Test
        void testIntegerWidthsAreUnifiedWithACast() {
            assertEquals(List.of("int64"), typed("SELECT CASE WHEN flag THEN t.a ELSE t.b END FROM t"));
        }

        @Test
        void testANULLBranchTakesTheUnifiedType() {
            assertEquals(List.of("int32"), typed("SELECT CASE WHEN flag THEN t.a ELSE NULL END FROM t"));
        }

        @Test
        void testACOALESCEArgumentOfAnotherTypeIsCast() {
            assertEquals(List.of("decimal(12,2)"), typed("SELECT COALESCE(t.a, price) FROM t"));
        }
    }
}
