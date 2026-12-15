package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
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

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * CAST: casts and ROUND match DuckDB, the CAST target types, and the cast rules and messages.
 */
class CastTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", Table.of("t",
                List.of(IntegerColumn.of("n", DataType.INT64, List.of(1L), false).value()),
                new Schema(List.of(Field.of("n", DataType.INT64, false)))).value()));
        ok(engine.register("u", Table.of("u", List.of(
                IntegerColumn.of("a", DataType.INT64, List.of(1L, 2L, 3L, 4L), false).value(),
                StringColumn.of("s", List.of("x", "y", "z", "w"), false).value()),
                new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("s", DataType.STRING, false))))
                .value()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Map<String, Object> row(final String sql) {
        final var result = ok(engine.execute(sql));
        assertEquals(1, result.size());
        return result.row(0);
    }

    private Table one(final String expression) {
        return ok(engine.execute("SELECT " + expression + " AS v FROM t"));
    }

    // casts and ROUND match DuckDB

    @Test
    void testROUNDDoesNotClampLargeValues() {
        final var r = row("SELECT ROUND(100000000000000000.0, 2) AS a, ROUND(1e300, 2) AS b, ROUND(2.345, 2) AS c, "
                + "ROUND(-2.5) AS d");
        // Decimal arguments round exactly as DECIMAL; a DOUBLE stays a DOUBLE.
        assertEquals("100000000000000000.0", r.get("a").toString());
        assertEquals(1e300, r.get("b"));
        assertEquals("2.35", r.get("c").toString());
        assertEquals("-3", r.get("d").toString());
    }

    @Test
    void testCASTToAnIntegerRoundsHalfAwayFromZero() {
        final var expected = new LinkedHashMap<String, Object>();
        expected.put("a", 3L);
        expected.put("b", -3L);
        expected.put("c", 3L);
        expected.put("d", -1L);
        expected.put("e", 3L);
        expected.put("f", -2L);
        assertEquals(expected, row("SELECT CAST(2.7 AS INTEGER) AS a, CAST(-2.5 AS INTEGER) AS b, "
                + "CAST(2.5 AS INTEGER) AS c, CAST(-0.5 AS INTEGER) AS d, "
                + "CAST(CAST(2.5 AS DECIMAL(5,1)) AS BIGINT) AS e, CAST(CAST(-2.45 AS DECIMAL(5,2)) AS BIGINT) AS f"));
    }

    @Test
    void testCASTToANarrowIntegerChecksItsRange() {
        final var r = ok(engine.execute("SELECT CAST(100 AS SMALLINT) AS s"));
        assertEquals(DataType.INT16, r.schema().field("s").orElseThrow().type());
        for (final var sql : List.of("SELECT CAST(100000 AS SMALLINT) AS s", "SELECT CAST(300 AS TINYINT) AS s",
                "SELECT CAST(3000000000 AS INTEGER) AS s")) {
            failsWith(engine.execute(sql), Kind.INVALID, "out of range");
        }
        failsWith(engine.execute("SELECT CAST(300 AS TINYINT) AS s"), Kind.INVALID,
                "CAST value 300 is out of range for int8");
    }

    @Test
    void testCASTToBOOLEAN() {
        final var expected = new LinkedHashMap<String, Object>();
        for (final var entry : List.of(Map.entry("a", true), Map.entry("b", false), Map.entry("c", true),
                Map.entry("d", true), Map.entry("e", true), Map.entry("f", false), Map.entry("g", false),
                Map.entry("h", true))) {
            expected.put(entry.getKey(), entry.getValue());
        }
        assertEquals(expected, row("SELECT CAST(2 AS BOOLEAN) AS a, CAST(0 AS BOOLEAN) AS b, "
                + "CAST('t' AS BOOLEAN) AS c, CAST('YES' AS BOOLEAN) AS d, CAST('y' AS BOOLEAN) AS e, "
                + "CAST('n' AS BOOLEAN) AS f, CAST('no' AS BOOLEAN) AS g, CAST(0.5 AS BOOLEAN) AS h"));
        // Unparsable text fails, as in standard SQL and DuckDB.
        failsWith(engine.execute("SELECT CAST('abc' AS BOOLEAN) AS i"), Kind.INVALID,
                "Could not convert 'abc' to boolean");
        failsWith(engine.execute("SELECT CAST('on' AS BOOLEAN) AS j"), Kind.INVALID,
                "Could not convert 'on' to boolean");
    }

    // CAST target types

    @Test
    void testCASTASDECIMALOfAnIntIsExactWasFloat64() {
        // float64 would round 9007199254740993 down to ...992.
        final var r = one("CAST(9007199254740993 AS DECIMAL(38,0))");
        assertEquals(DataType.DECIMAL, r.schema().fields().getFirst().type());
        assertEquals(new BigInteger("9007199254740993"), r.column("v").value().orElseThrow().value(0));
    }

    @Test
    void testCASTASDECIMALPSScalesStringDoubleIntExactly() {
        final var s = one("CAST('123.45' AS DECIMAL(10,2))");
        assertEquals(2, s.schema().fields().getFirst().scale());
        assertEquals(10, s.schema().fields().getFirst().precision());
        assertEquals(BigInteger.valueOf(12345), s.column("v").value().orElseThrow().value(0));
        assertEquals(BigInteger.valueOf(150),
                one("CAST(1.5 AS DECIMAL(10,2))").column("v").value().orElseThrow().value(0));
        assertEquals(BigInteger.valueOf(700),
                one("CAST(7 AS DECIMAL(10,2))").column("v").value().orElseThrow().value(0));
    }

    @Test
    void testCASTASNUMERICMapsToDecimalToo() {
        final var r = one("CAST(7 AS NUMERIC(5,1))");
        assertEquals(DataType.DECIMAL, r.schema().fields().getFirst().type());
        assertEquals(BigInteger.valueOf(70), r.column("v").value().orElseThrow().value(0));
    }

    @Test
    void testAValueWithMoreFractionalDigitsThanSRounds() {
        // Half away from zero, as DuckDB and PostgreSQL round.
        final var r = ok(engine.execute("SELECT CAST('1.235' AS DECIMAL(10,2)) AS v FROM t"));
        assertEquals(BigInteger.valueOf(124), r.column("v").value().orElseThrow().value(0));
    }

    @Test
    void testCASTASINTParses() {
        final var r = one("CAST('12' AS INT)");
        assertEquals(DataType.INT32, r.schema().fields().getFirst().type());
        assertEquals(12L, r.column("v").value().orElseThrow().value(0));
    }

    // The cast rules and messages

    @Test
    void testADecimalThatWouldDropDigitsRoundsAndOtherTextFails() {
        // Rounded half away from zero.
        assertEquals("{a=1.23, b=1.24, c=-1.23}", row("SELECT CAST(CAST(1.234 AS DOUBLE) AS DECIMAL(10,2)) AS a, "
                + "CAST('1.235' AS DECIMAL(10,2)) AS b, CAST(-1.234 AS DECIMAL(10,2)) AS c FROM t").toString());
        failsWith(engine.execute("SELECT CAST('abc' AS DECIMAL(10,2)) FROM t"), Kind.INVALID,
                "Could not convert 'abc' to decimal: CAST takes only text in the strict form of the type");
    }

    /**
     * A bare DECIMAL is DECIMAL(18,3) from any source, as in DuckDB.
     */
    @Test
    void testABareDECIMALIsDECIMAL183FromAnySource() {
        assertEquals("{a=1.500, b=1.000}", row("SELECT CAST(CAST(1.5 AS DOUBLE) AS DECIMAL) AS a, "
                + "CAST('1' AS DECIMAL) AS b FROM t").toString());
        final var r = ok(engine.execute("SELECT CAST(CAST(123.4 AS DECIMAL(6,3)) AS DECIMAL) AS a, "
                + "CAST(CAST(123.4 AS DECIMAL(6,3)) AS DECIMAL(8,4)) AS b FROM t"));
        assertEquals(List.of(18, 8), r.schema().fields().stream().map(Field::precision).toList());
        assertEquals(List.of(3, 4), r.schema().fields().stream().map(Field::scale).toList());
        assertEquals("{a=123.400, b=123.4000}", r.row(0).toString());
    }

    /**
     * A value out of the target type's range fails, as in standard SQL.
     */
    @Test
    void testAValueOutOfTheTargetsRangeIsInvalid() {
        failsWith(engine.execute("SELECT CAST(1e300 AS BIGINT) FROM t"), Kind.INVALID,
                "CAST value 1e+300 is out of range for int64");
        failsWith(engine.execute("SELECT CAST(CAST('NaN' AS DOUBLE) AS INT) FROM t"), Kind.INVALID,
                "CAST value NaN is out of range for int32");
        // The message for an infinity or NaN cast to a decimal.
        assertEquals("CAST value Infinity is out of range for decimal", failsWith(engine.execute(
                "SELECT CAST(CAST('Infinity' AS DOUBLE) AS DECIMAL(5,1)) FROM t"), Kind.INVALID).message());
        assertEquals("CAST value NaN is out of range for decimal", failsWith(engine.execute(
                "SELECT CAST(CAST('NaN' AS DOUBLE) AS NUMERIC(5)) FROM t"), Kind.INVALID).message());
        assertEquals("CAST value -Infinity is out of range for decimal",
                failsWith(engine.execute("SELECT CAST(CAST('-Infinity' AS DOUBLE) AS DECIMAL) FROM t"), Kind.INVALID)
                        .message());
        failsWith(engine.execute("SELECT CAST(123456 AS DECIMAL(5,1)) FROM t"), Kind.INVALID,
                "CAST value 123456 is out of range for DECIMAL(5,1)");
        failsWith(engine.execute("SELECT CAST(CAST(99999.9 AS DECIMAL(6,1)) AS DECIMAL(6,2)) FROM t"), Kind.INVALID,
                "CAST value 99999.9 is out of range for DECIMAL(6,2)");
        failsWith(engine.execute("SELECT CAST(CAST('12345678901234567890' AS DECIMAL(20,0)) AS BIGINT) FROM t"),
                Kind.INVALID, "CAST value 12345678901234567890 is out of range for int64");
        // Only the rows that hold such a value fail.
        assertEquals(List.of(2L), ok(engine.execute("SELECT CAST(CASE WHEN a = 2 THEN 2.0 ELSE 1e300 END AS BIGINT) "
                + "AS v FROM u WHERE a = 2")).column("v").value().orElseThrow().values());
        assertEquals("{a=1234.5, b=null}", row("SELECT CAST(CAST(1234.5 AS DECIMAL(5,1)) AS DECIMAL(5,1)) AS a, "
                + "CAST(NULL AS DECIMAL(2,1)) AS b FROM t").toString());
    }

    /**
     * A boolean casts to a number as PostgreSQL and DuckDB cast it: true 1, false 0.
     */
    @Test
    void testABooleanCastsToANumberAsOneOrZero() {
        final var r = ok(engine.execute("SELECT CAST(true AS INT) AS a, CAST(false AS BIGINT) AS b, "
                + "CAST(true AS TINYINT) AS c, CAST(true AS DOUBLE) AS d, CAST(false AS DOUBLE) AS e, "
                + "CAST(true AS DECIMAL) AS f, CAST(true AS DECIMAL(3,2)) AS g FROM t"));
        assertEquals("{a=1, b=0, c=1, d=1.0, e=0.0, f=1.000, g=1.00}", r.row(0).toString());
    }

    /**
     * A cast with no conversion, such as a time to a date or a date to a time, fails when the query is planned.
     */
    @Test
    void testACastWithNoConversionIsInvalidWhenPlanned() {
        failsWith(engine.execute("SELECT CAST(CAST('10:11' AS TIME) AS DATE) FROM t"), Kind.INVALID,
                "Cannot CAST a time to date: there is no conversion");
        failsWith(engine.execute("SELECT CAST(CAST('10:11' AS TIME) AS TIMESTAMP) FROM t"), Kind.INVALID,
                "Cannot CAST a time to timestamp: there is no conversion");
        failsWith(engine.execute("SELECT CAST(CAST('2024-01-02' AS DATE) AS TIME) FROM t"), Kind.INVALID,
                "Cannot CAST date to time");
        failsWith(engine.execute("SELECT CAST(CAST('2024-01-02' AS DATE) AS INT) FROM t"), Kind.INVALID,
                "Cannot CAST a date to int32: there is no conversion");
        failsWith(engine.execute("SELECT CAST(CAST('10:11' AS TIME) AS BOOLEAN) FROM t"), Kind.INVALID,
                "Cannot CAST a time to boolean: there is no conversion");
        // Planned, so a table with no rows fails too, and a filter on a date is not a condition.
        failsWith(engine.execute("SELECT CAST(CAST('10:11' AS TIME) AS DATE) FROM t WHERE n > 5"), Kind.INVALID,
                "Cannot CAST a time to date: there is no conversion");
        failsWith(engine.execute("SELECT n FROM t WHERE CAST('2024-01-02' AS DATE)"), Kind.INVALID,
                "A condition must be boolean, not date");
    }

    @Test
    void testValuesThatDoNotConvertAreNULL() {
        final var r = row("SELECT CAST(NULL AS INT) AS a, CAST(NULL AS DATE) AS b, CAST(NULL AS BOOLEAN) AS c FROM t");
        assertEquals(Arrays.asList(null, null, null), new ArrayList<>(r.values()));
        assertEquals(Arrays.asList(12L, 31L, 1.5, 1000.0), new ArrayList<>(row("SELECT CAST('  12 ' AS INT), "
                + "CAST('0x1F' AS INT), CAST(' 1.5 ' AS DOUBLE), CAST('1e3' AS DOUBLE) FROM t").values()));
    }

    /**
     * Text that does not parse fails, as in standard SQL and DuckDB.
     */
    @Test
    void testTextThatDoesNotParseIsInvalid() {
        failsWith(engine.execute("SELECT CAST(s AS INT) FROM u"), Kind.INVALID, "Could not convert 'x' to int32");
        failsWith(engine.execute("SELECT CAST('x' AS DOUBLE) FROM t"), Kind.INVALID,
                "Could not convert 'x' to float64");
        failsWith(engine.execute("SELECT CAST('x' AS DATE) FROM t"), Kind.INVALID, "Could not convert 'x' to date");
        failsWith(engine.execute("SELECT CAST('x' AS TIMESTAMP) FROM t"), Kind.INVALID,
                "Could not convert 'x' to timestamp");
        failsWith(engine.execute("SELECT CAST('25:00' AS TIME) FROM t"), Kind.INVALID,
                "Could not convert '25:00' to time");
        // Only the rows that hold such a value fail.
        assertEquals(List.of(2L), ok(engine.execute("SELECT CAST(CASE WHEN a = 2 THEN '2' ELSE s END AS INT) AS v "
                + "FROM u WHERE a = 2")).column("v").value().orElseThrow().values());
    }

    @Test
    void testCASTOfADecimalToTextKeepsItsScale() {
        assertEquals(Arrays.asList("1.50", "-0.05", "7.000"), new ArrayList<>(row("SELECT CAST(1.50 AS VARCHAR), "
                + "CAST(-0.05 AS VARCHAR), CAST(CAST(7 AS DECIMAL) AS VARCHAR) FROM t").values()));
    }

    @Test
    void testCASTToTextWritesValues() {
        assertEquals(Arrays.asList("1.5", "1e+21", "true", "1.0"), new ArrayList<>(row("SELECT CAST(1.5 AS VARCHAR), "
                + "CAST(CAST(1e21 AS DOUBLE) AS VARCHAR), CAST(true AS VARCHAR), CAST(CAST(1 AS DOUBLE) AS VARCHAR) "
                + "FROM t").values()));
    }

    @Test
    void testCASTToAndFromDatesAndTimes() {
        final var r = ok(engine.execute("SELECT CAST('2024-01-02' AS DATE), CAST('2024-01-02 10:11:12' AS TIMESTAMP), "
                + "CAST('10:11' AS TIME), CAST(CAST('10:11' AS TIME) AS VARCHAR), "
                + "CAST(CAST('2024-01-02 10:11:12' AS TIMESTAMP) AS VARCHAR), "
                + "CAST(CAST('2024-01-02' AS DATE) AS VARCHAR) FROM t"));
        assertEquals(List.of(DataType.DATE, DataType.TIMESTAMP, DataType.TIME, DataType.STRING, DataType.STRING,
                DataType.STRING), r.schema().fields().stream().map(Field::type).toList());
        // A timestamp's text is its shortest form.
        assertEquals(Arrays.asList(Instant.parse("2024-01-02T00:00:00Z"), Instant.parse("2024-01-02T10:11:12Z"),
                Duration.ofHours(10).plusMinutes(11), "10:11:00", "2024-01-02 10:11:12", "2024-01-02"),
                new ArrayList<>(r.row(0).values()));
        assertEquals(Arrays.asList(Duration.ofHours(10).plusMinutes(11).plusSeconds(12),
                Instant.parse("2024-01-02T00:00:00Z"), null),
                new ArrayList<>(row("SELECT "
                        + "CAST(CAST('2024-01-02 10:11:12' AS TIMESTAMP) AS TIME), "
                        + "CAST(CAST('2024-01-02 10:11:12' AS TIMESTAMP) AS DATE), CAST(NULL AS DATE) FROM t")
                        .values()));
    }

    @Test
    void testAConditionThatIsNotBooleanIsInvalid() {
        // A condition is not cast to BOOLEAN; an explicit CAST is.
        failsWith(engine.execute("SELECT a FROM u WHERE a"), Kind.INVALID,
                "A condition must be boolean, not int64; compare it (for example x <> 0)");
        failsWith(engine.execute("SELECT a FROM u WHERE CASE WHEN a > 1 THEN 'yes' ELSE 'no' END"), Kind.INVALID,
                "A condition must be boolean, not string");
        failsWith(engine.execute("SELECT a FROM u WHERE s"), Kind.INVALID, "A condition must be boolean, not string");
        assertEquals(List.of(2L, 3L, 4L), ok(engine.execute("SELECT a FROM u WHERE CAST(CASE WHEN a > 1 THEN 'yes' "
                + "ELSE 'no' END AS BOOLEAN)")).column("a").value().orElseThrow().values());
    }

    @Test
    void testACASTIsNamedExprAndTyped() {
        final var r = ok(engine.execute("SELECT CAST(a AS VARCHAR), CAST('3' AS INT), CAST(1.5 AS DECIMAL) FROM u"));
        assertEquals(List.of("expr", "expr_2", "expr_3"), r.schema().names());
        assertEquals(List.of(DataType.STRING, DataType.INT32, DataType.DECIMAL),
                r.schema().fields().stream().map(Field::type).toList());
        assertEquals(List.of(18, 3), List.of(r.schema().get(2).precision(), r.schema().get(2).scale()));
        assertEquals("{expr=1, expr_2=3, expr_3=1.500}", r.row(0).toString());
    }

    @Test
    void testADECIMALOrNUMERICCastTargetKeepsItsPrecisionAndScale() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            final var table = ok(fixture.execute("SELECT CAST(12.345 AS NUMERIC(10,2)) AS a, "
                    + "CAST(12.7 AS DECIMAL(5)) AS b"));
            assertEquals(List.of("decimal 10 2", "decimal 5 0"), table.schema().fields().stream()
                    .map(field -> field.type() + " " + field.precision() + " " + field.scale()).toList());
            assertEquals(List.of("12.35", "13"), table.row(0).values().stream().map(String::valueOf).toList());
        }
    }

    /**
     * The text form of dates and decimals.
     */
    @Nested
    class TextFormOfDatesAndDecimals {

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
        void testADateOrTimestampCastToText() {
            assertEquals(List.of(List.of("2024-01-15", "2024-01-15 10:30:00", "2024-01-15 10:30:00.5",
                    "0099-03-04 01:02:03.000123")), JoinTests.values(fixture,
                            "SELECT CAST(DATE '2024-01-15' AS VARCHAR), CAST(TIMESTAMP '2024-01-15 10:30:00' AS VARCHAR), "
                                    + "CAST(TIMESTAMP '2024-01-15 10:30:00.5' AS VARCHAR), "
                                    + "CAST(TIMESTAMP '0099-03-04 01:02:03.000123' AS VARCHAR)"));
        }

        @Test
        void testStringFunctionsReadDatesInTheSameForm() {
            assertEquals(List.of(List.of("d2024-01-15", "2024-01-15", 19L)), JoinTests.values(fixture,
                    "SELECT CONCAT('d', DATE '2024-01-15'), UPPER(CAST(DATE '2024-01-15' AS VARCHAR)), "
                            + "LENGTH(TIMESTAMP '2024-01-15 10:30:00')"));
        }

        /**
         * Binary and a time cast to text: binary as DuckDB writes a BLOB (a byte outside printable ASCII, and the
         * backslash and quotes, as {@code \xHH}), a time without trailing zeros.
         */
        @Test
        void testBinaryAndATimeCastToText() {
            ok(fixture.register("b", ok(Table.of("b", List.of(ok(ListColumn.of("x", DataType.BINARY,
                    List.of(new byte[]{1, 'a', (byte) 0xff, '\\', '\''}), false))),
                    new Schema(List.of(Field.of("x", DataType.BINARY, false)))))));
            assertEquals(List.of(List.of("\\x01a\\xFF\\x5C\\x27", "\\x01a\\xFF\\x5C\\x27b", "10:30:00.000123")),
                    JoinTests.values(fixture, "SELECT CAST(x AS VARCHAR), CONCAT(x, 'b'), "
                            + "CAST(TIME '10:30:00.000123' AS VARCHAR) FROM b"));
        }
    }

    /**
     * CAST to DECIMAL(p,s), over the correctness tables.
     */
    @Nested
    class CastToDecimal {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        /**
         * The one row of {@code sql}, each value as its text.
         */
        private List<String> texts(final String sql) {
            return JoinTests.values(fixture, sql).getFirst().stream().map(String::valueOf).toList();
        }

        @Test
        void testExtraFractionDigitsRoundHalfAwayFromZero() {
            assertEquals(List.of("1.24", "-1.24", "3", "1.235", "0.13"), texts("SELECT CAST(1.239 AS DECIMAL(4,2)), "
                    + "CAST(-1.235 AS DECIMAL(4,2)), CAST(2.5 AS DECIMAL(3,0)), CAST('1.2345' AS DECIMAL(5,3)), "
                    + "CAST(CAST(0.125 AS DOUBLE) AS DECIMAL(3,2))"));
            assertEquals(List.of("601"), texts("SELECT CAST(salary AS DECIMAL(10,0)) FROM t WHERE id = 3"));
        }

        @Test
        void testAValueWithTooManyIntegerDigitsIsAnError() {
            for (final var sql : List.of("SELECT CAST(12345 AS DECIMAL(4,0))", "SELECT CAST(99.995 AS DECIMAL(4,2))",
                    "SELECT CAST(salary AS DECIMAL(4,1)) FROM t WHERE id = 1",
                    "SELECT CAST('1000' AS DECIMAL(5,2))")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "out of range");
            }
            assertEquals(List.of("99.99"), texts("SELECT CAST(99.99 AS DECIMAL(4,2))"));
        }
    }

    /**
     * A timestamp is written in its shortest form wherever it is text, as DuckDB and PostgreSQL write it, with no
     * fractional-seconds precision tracked; a CAST to {@code TIMESTAMP(p)} still rounds to p, as DuckDB and
     * PostgreSQL do.
     */
    @Nested
    class FractionalSecondsPrecision {

        private List<Object> texts(final String sql) {
            return JoinTests.values(engine, sql).getFirst();
        }

        @Test
        void testATimestampIsWrittenInItsShortestForm() {
            assertEquals(List.of("2024-01-15 10:30:00.5", "2024-01-15 10:30:00", "2024-01-15 10:30:00.5",
                    "2024-01-15 00:00:00", "2024-01-15 10:30:00.123456"),
                    texts("SELECT CAST(TIMESTAMP "
                            + "'2024-01-15 10:30:00.50' AS VARCHAR), CAST(TIMESTAMP '2024-01-15 10:30:00' AS VARCHAR), "
                            + "CAST(CAST('2024-01-15 10:30:00.5' AS TIMESTAMP) AS VARCHAR), "
                            + "CAST(CAST(DATE '2024-01-15' AS TIMESTAMP) AS VARCHAR), "
                            + "CAST(TIMESTAMP '2024-01-15 10:30:00.123456' AS VARCHAR)"));
            final var schema = ok(engine.execute("SELECT TIMESTAMP '2024-01-15 10:30:00.50' AS a, "
                    + "CAST('2024-01-15' AS TIMESTAMP) AS b, CAST('2024-01-15' AS TIMESTAMP(3)) AS c")).schema();
            assertEquals(Arrays.asList(null, null, null), schema.fields().stream().map(Field::precision).toList());
        }

        @Test
        void testACASTToANamedPrecisionRoundsHalfAwayFromZero() {
            // Rounded, as DuckDB and PostgreSQL round.
            assertEquals(List.of("2024-01-15 10:30:00.5", "2024-01-15 10:30:00.124", "2024-01-15 10:30:01",
                    "1969-12-31 23:59:59.999"),
                    texts("SELECT "
                            + "CAST(CAST(TIMESTAMP '2024-01-15 10:30:00.5' AS TIMESTAMP(3)) AS VARCHAR), "
                            + "CAST(CAST(TIMESTAMP '2024-01-15 10:30:00.1235' AS TIMESTAMP(3)) AS VARCHAR), "
                            + "CAST(CAST(TIMESTAMP '2024-01-15 10:30:00.5' AS TIMESTAMP(0)) AS VARCHAR), "
                            + "CAST(CAST(TIMESTAMP '1969-12-31 23:59:59.9994' AS TIMESTAMP(3)) AS VARCHAR)"));
            assertEquals(List.of(Instant.parse("2024-01-15T10:30:01Z")),
                    texts("SELECT CAST(TIMESTAMP '2024-01-15 10:30:00.5' AS TIMESTAMP(0))"));
        }

        @Test
        void testAPrecisionPastSixIsSixAndAScaleIsInvalid() {
            // A precision past 6 is accepted and is 6, the microseconds the engine holds (PostgreSQL lowers it to 6).
            assertEquals(List.of("2024-01-15 10:30:00.123456", "2024-01-15 00:00:00"), texts("SELECT "
                    + "CAST(CAST('2024-01-15 10:30:00.123456' AS TIMESTAMP(9)) AS VARCHAR), "
                    + "CAST(CAST('2024-01-15' AS TIMESTAMP(7)) AS VARCHAR)"));
            failsWith(engine.execute("SELECT CAST('2024-01-15' AS TIMESTAMP(3,1))"), Kind.INVALID,
                    "Invalid TIMESTAMP(3,1): TIMESTAMP takes one precision");
        }

        /**
         * Only DECIMAL and NUMERIC take two numbers; any other type with a second is refused, as DuckDB refuses it,
         * in a CAST and a CREATE TABLE column alike.
         */
        @Test
        void testOnlyDECIMALAndNUMERICTakeTwoNumbers() {
            failsWith(engine.execute("SELECT CAST('abc' AS VARCHAR(3,1))"), Kind.INVALID,
                    "Invalid VARCHAR(3,1): VARCHAR takes one precision");
            failsWith(engine.execute("SELECT CAST(1 AS integer(3,1))"), Kind.INVALID,
                    "Invalid INTEGER(3,1): INTEGER takes one precision");
            assertEquals(List.of("1.50", "2.00", "abc"), texts("SELECT CAST(CAST(1.5 AS DECIMAL(10,2)) AS VARCHAR), "
                    + "CAST(CAST(2 AS NUMERIC(10,2)) AS VARCHAR), CAST('abc' AS VARCHAR(3))"));
            try (var writing = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
                failsWith(writing.execute("CREATE TABLE w (s VARCHAR(3,1))"), Kind.INVALID,
                        "Invalid VARCHAR(3,1): VARCHAR takes one precision");
                ok(writing.execute("CREATE TABLE w (d DECIMAL(10,2), s VARCHAR(3))"));
            }
        }

        @Test
        void testAColumnIsWrittenInTheShortestFormWhateverItsField() {
            ok(engine.register("ts", ok(Table.of("ts", List.of(ok(ListColumn.of("x", DataType.TIMESTAMP,
                    List.of(Instant.parse("2024-01-15T10:30:00.500Z")), false))),
                    new Schema(List.of(Field.of("x", DataType.TIMESTAMP, false)))))));
            assertEquals(List.of("2024-01-15 10:30:00.5"), texts("SELECT CAST(x AS VARCHAR) FROM ts"));
        }

        @Test
        void testCASECOALESCEAndSetOperationsKeepTheShortestForm() {
            assertEquals(List.of("2024-01-15 10:30:00.5", "2024-01-15 10:30:00.5"), texts("SELECT "
                    + "CAST(COALESCE(TIMESTAMP '2024-01-15 10:30:00.5', TIMESTAMP '2024-01-15 10:30:00.125') "
                    + "AS VARCHAR), CAST(CASE WHEN 1 = 1 THEN TIMESTAMP '2024-01-15 10:30:00.5' "
                    + "ELSE TIMESTAMP '2024-01-15 10:30:00.125' END AS VARCHAR)"));
            assertEquals(List.of(List.of("2024-01-15 10:30:00.5"), List.of("2024-01-15 10:30:00.25")),
                    JoinTests.values(engine, "SELECT CAST(x AS VARCHAR) FROM (SELECT TIMESTAMP "
                            + "'2024-01-15 10:30:00.5' AS x UNION ALL SELECT TIMESTAMP '2024-01-15 10:30:00.25') AS s"));
            assertEquals(List.of("2024-01-15 10:30:00.5"), texts("SELECT CAST(ts AS VARCHAR) FROM "
                    + "(SELECT TIMESTAMP '2024-01-15 10:30:00.5' AS ts) AS a JOIN "
                    + "(SELECT TIMESTAMP '2024-01-15 10:30:00.500' AS ts) AS b USING (ts)"));
        }

        @Test
        void testTheStringFunctionsKeepTheShortestForm() {
            assertEquals(List.of("d2024-01-15 10:30:00.5", 21L), texts("SELECT "
                    + "CONCAT('d', CAST('2024-01-15 10:30:00.5' AS TIMESTAMP)), "
                    + "LENGTH(CAST('2024-01-15 10:30:00.5' AS TIMESTAMP))"));
        }
    }
}
