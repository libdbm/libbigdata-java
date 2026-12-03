package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * CAST of text takes only the strict form of the target type, and text that does not convert is an error; a CAST with
 * no conversion is rejected when planned, over the {@code correctness()} tables. A temporal literal is a CAST of its
 * text, so it is as strict; CSV cells, partition timestamps and a string compared with a date keep the lenient
 * reading, and a partition date is {@code yyyy-MM-dd}.
 */
class StrictCastTests {

    private static final String STRICT = ": CAST takes only text in the strict form of the type";

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = JoinTests.correctness(EngineOptions.defaults());
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT CAST('abc' AS INT)", "SELECT CAST('1.5' AS INT)", "SELECT CAST('1e2' AS INT)",
            "SELECT CAST('abc' AS DOUBLE)", "SELECT CAST('1.2.3' AS DECIMAL(5,2))", "SELECT CAST('maybe' AS BOOLEAN)",
            "SELECT CAST('20240102' AS DATE)", "SELECT CAST('2024-1-5' AS DATE)",
            "SELECT CAST('2024-01-01T00:00:00+99:99' AS TIMESTAMP)", "SELECT CAST('25:00' AS TIME)",
            "SELECT CAST(TIME '01:02:03' AS DATE)", "SELECT CAST(DATE '2024-01-01' AS INT)",
            "SELECT CAST(DATE '2024-01-01' AS BOOLEAN)"})
    void testTextThatIsNotInTheStrictFormIsInvalid(final String sql) {
        failsWith(engine.execute(sql), Kind.INVALID);
    }

    @Test
    void testStrictFormsStillCastSurroundingSpacesIgnored() {
        assertEquals(List.of(List.of(12L, 5L, 16L, 2.5, Instant.parse("2024-01-02T00:00:00Z"),
                Instant.parse("2024-01-02T01:04:05Z"), true)), JoinTests.values(engine,
                        "SELECT CAST(' 12 ' AS INT) AS a, CAST('+5' AS INT) AS b, CAST('0x10' AS INT) AS c, "
                                + "CAST(' 2.5 ' AS DOUBLE) AS d, CAST(' 2024-01-02 ' AS DATE) AS e, "
                                + "CAST('2024-01-02T03:04:05+02:00' AS TIMESTAMP) AS f, CAST(' yes ' AS BOOLEAN) AS g"));
    }

    @Test
    void testADoubleRoundsHalfToEvenIntoAnIntegerADecimalHalfAway() {
        assertEquals(List.of(List.of(2L, 4L, -2L, 3L, -3L)), JoinTests.values(engine,
                "SELECT CAST(2.5e0 AS INT) AS a, CAST(3.5e0 AS INT) AS b, CAST(-2.5e0 AS INT) AS c, "
                        + "CAST(2.5 AS INT) AS d, CAST(-2.5 AS INT) AS e"));
    }

    // Further strict forms: compact, comma and spaced forms, offsets, and temporal literals.

    @Test
    void testTheCompactCommaAndSpacedFormsAndAnOffsetPast18AreInvalid() {
        for (final var text : List.of("2024-01-02T103000", "2024-01-02 10:30:00,5", "2024-01-02 10:30:00 +02:00",
                "2024-01-01 10:30:00+19:00", "2024-01-01 10:30:00z", "2024-01-01 10", "2024-01-02t10:30:00")) {
            assertEquals("Could not convert '" + text + "' to timestamp" + STRICT, failsWith(engine.execute(
                    "SELECT CAST('" + text + "' AS TIMESTAMP)"), Kind.INVALID).message(), text);
        }
        assertEquals("Could not convert '20240102' to date" + STRICT,
                failsWith(engine.execute("SELECT CAST('20240102' AS DATE)"), Kind.INVALID).message());
    }

    @Test
    void testAnOffsetUpTo18HoursAndTheShortOffsetFormsCast() {
        assertEquals(List.of(List.of(Instant.parse("2023-12-31T16:30:00Z"), Instant.parse("2023-12-31T16:00:00Z"),
                Instant.parse("2024-01-01T08:30:00Z"), Instant.parse("2024-01-01T08:30:00Z"),
                Instant.parse("2024-01-01T10:30:00Z"))), JoinTests.values(engine,
                        "SELECT CAST('2024-01-01 10:30:00+18:00' AS TIMESTAMP) AS a, "
                                + "CAST('2024-01-01 10:30:00+18:30' AS TIMESTAMP) AS b, "
                                + "CAST('2024-01-01 10:30:00+0200' AS TIMESTAMP) AS c, "
                                + "CAST('2024-01-01 10:30:00+02' AS TIMESTAMP) AS d, "
                                + "CAST('2024-01-01 10:30' AS TIMESTAMP) AS e"));
    }

    @Test
    void testATemporalLiteralIsAsStrictAsTheCAST() {
        assertEquals("Could not convert '20240102' to date" + STRICT,
                failsWith(engine.execute("SELECT DATE '20240102'"), Kind.INVALID).message());
        assertEquals("Could not convert '2024-01-01 10:30:00+19:00' to timestamp" + STRICT, failsWith(
                engine.execute("SELECT TIMESTAMP '2024-01-01 10:30:00+19:00'"), Kind.INVALID).message());
        // A field out of range is still refused when parsed.
        assertEquals("SQL Parse Error: Invalid DATE literal '2024-02-30'",
                failsWith(engine.execute("SELECT DATE '2024-02-30'"), Kind.INVALID).message());
    }

    @Test
    void testTextThatDoesNotConvertNamesTheStrictForm() {
        assertEquals("Could not convert '1.2.3' to decimal" + STRICT,
                failsWith(engine.execute("SELECT CAST('1.2.3' AS DECIMAL(5,2))"), Kind.INVALID).message());
        assertEquals("Could not convert '1e2' to decimal" + STRICT,
                failsWith(engine.execute("SELECT CAST('1e2' AS DECIMAL(5,2))"), Kind.INVALID).message());
        assertEquals("Could not convert 'abc' to int32" + STRICT,
                failsWith(engine.execute("SELECT CAST('abc' AS INT)"), Kind.INVALID).message());
        assertEquals("Could not convert 'inf' to float64" + STRICT,
                failsWith(engine.execute("SELECT CAST('inf' AS DOUBLE)"), Kind.INVALID).message());
        assertEquals("Could not convert 'maybe' to boolean" + STRICT,
                failsWith(engine.execute("SELECT CAST('maybe' AS BOOLEAN)"), Kind.INVALID).message());
        assertEquals("Could not convert '25:00' to time" + STRICT,
                failsWith(engine.execute("SELECT CAST('25:00' AS TIME)"), Kind.INVALID).message());
    }

    @Test
    void testABooleansSpacesAreTrimmedInACASTOnly() {
        assertEquals(List.of(List.of(true, true, false)), JoinTests.values(engine,
                "SELECT CAST(' true ' AS BOOLEAN) AS a, CAST(' yes ' AS BOOLEAN) AS b, CAST('F' AS BOOLEAN) AS c"));
        failsWith(engine.execute("SELECT id FROM t WHERE (id = 1) = ' true '"), Kind.INVALID,
                "Cannot compare a boolean with ' true '");
    }

    @Test
    void testACastWithNoConversionKeepsItsMessage() {
        assertEquals("Cannot CAST a time to date: there is no conversion",
                failsWith(engine.execute("SELECT CAST(TIME '01:02:03' AS DATE)"), Kind.INVALID).message());
        assertEquals("Cannot CAST a date to int32: there is no conversion",
                failsWith(engine.execute("SELECT CAST(DATE '2024-01-01' AS INT)"), Kind.INVALID).message());
        assertEquals("Cannot CAST a timestamp to float64: there is no conversion",
                failsWith(engine.execute("SELECT CAST(TIMESTAMP '2024-01-01' AS DOUBLE)"), Kind.INVALID).message());
        assertEquals("Cannot CAST a time to boolean: there is no conversion",
                failsWith(engine.execute("SELECT CAST(TIME '10:11' AS BOOLEAN)"), Kind.INVALID).message());
        assertEquals("Cannot CAST a int32 to date: there is no conversion; a date or time is made from text or by "
                + "MAKE_DATE, MAKE_TIMESTAMP and TO_TIMESTAMP",
                failsWith(engine.execute("SELECT CAST(5 AS DATE)"), Kind.INVALID).message());
    }

    @Test
    void testCSVCellsPartitionTimestampsAndComparisonsKeepTheLenientForms() {
        final var schema = new Schema(List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP)));
        final var table = ok(new CSVReader(CSVOptions.builder().schema(schema).build())
                .read("d,ts\n20240102,2024-01-02 10:30:00 +02:00\n", ScanOptions.defaults()));
        assertEquals(Instant.parse("2024-01-02T00:00:00Z"), table.row(0).get("d"));
        assertEquals(Instant.parse("2024-01-02T08:30:00Z"), table.row(0).get("ts"));
        failsWith(Partitions.decode("20240102", DataType.DATE, 0, "d"), Kind.CORRUPT,
                "Malformed partition value \"20240102\" for column \"d\" (declared type date)");
        assertEquals(Instant.parse("2023-12-31T15:30:00Z"),
                ok(Partitions.decode("2024-01-01T10:30:00+19:00", DataType.TIMESTAMP, 0, "ts")));
        ok(engine.register("s", table));
        assertEquals(List.of(List.of(Instant.parse("2024-01-02T00:00:00Z"))),
                JoinTests.values(engine, "SELECT d FROM s WHERE d = '20240102' AND ts > '2024-01-02T080000'"));
    }
}
