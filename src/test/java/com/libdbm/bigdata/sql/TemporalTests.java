package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Temporal literals, casts to temporal types, and comparisons of temporal values with strings.
 */
class TemporalTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false)),
                ok(ListColumn.of("ts", DataType.TIMESTAMP, List.of(Instant.parse("2024-05-31T23:00:00Z"),
                        Instant.parse("2024-06-01T12:00:00Z"), Instant.parse("2024-07-01T00:00:00Z")), false)),
                ok(ListColumn.of("d", DataType.DATE, List.of(Instant.parse("2024-05-31T00:00:00Z"),
                        Instant.parse("2024-06-01T00:00:00Z"), Instant.parse("2024-07-01T00:00:00Z")), false))),
                new Schema(List.of(Field.of("id", DataType.INT64), Field.of("ts", DataType.TIMESTAMP),
                        Field.of("d", DataType.DATE)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> ids(final String where) {
        return ok(engine.execute("SELECT id FROM t WHERE " + where + " ORDER BY id")).column("id").value().orElseThrow()
                .values();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    // cast to temporal types

    @Test
    void testCAST20240101ASDATEIsADateValue() {
        final var t = query("SELECT CAST('2024-01-01' AS DATE) AS d");
        assertEquals(DataType.DATE, t.schema().fields().getFirst().type());
        assertEquals(Instant.parse("2024-01-01T00:00:00Z"), t.column("d").value().orElseThrow().value(0));
    }

    @Test
    void testCASTOfATimestampStringToDATEKeepsTheDay() {
        final var t = query("SELECT CAST('2024-03-05T22:15:00' AS DATE) AS d");
        assertEquals(Instant.parse("2024-03-05T00:00:00Z"), t.column("d").value().orElseThrow().value(0));
    }

    @Test
    void testCASTToTIMESTAMPReadsAZoneLessStringAsUTC() {
        final var t = query("SELECT CAST('2024-01-01 10:30:00' AS TIMESTAMP) AS ts, "
                + "CAST('2024-01-01T10:30:00+02:00' AS TIMESTAMP) AS z");
        assertEquals(DataType.TIMESTAMP, t.schema().field("ts").orElseThrow().type());
        assertEquals(Instant.parse("2024-01-01T10:30:00Z"), t.column("ts").value().orElseThrow().value(0));
        assertEquals(Instant.parse("2024-01-01T08:30:00Z"), t.column("z").value().orElseThrow().value(0));
    }

    @Test
    void testAnUnparseableStringCastIsInvalid() {
        // CAST failures are INVALID, as in standard SQL.
        failsWith(engine.execute("SELECT CAST('nope' AS DATE) AS d"), Kind.INVALID, "Could not convert 'nope' to date");
        failsWith(engine.execute("SELECT CAST('nope' AS TIMESTAMP) AS ts"), Kind.INVALID,
                "Could not convert 'nope' to timestamp");
        failsWith(engine.execute("SELECT CAST('nope' AS INTEGER) AS n"), Kind.INVALID,
                "Could not convert 'nope' to int32");
    }

    @Test
    void testCASTToTIMEIsATimeOfDay() {
        final var t = query("SELECT CAST('10:30:00' AS TIME) AS t");
        assertEquals(Duration.ofHours(10).plusMinutes(30), t.row(0).get("t"));
    }

    // temporal literals and string comparison

    @Test
    void testATIMESTAMPLiteralAndAStringCompareTheSameWay() {
        assertEquals(List.of(2L, 3L), ids("ts > TIMESTAMP '2024-06-01'"));
        assertEquals(List.of(2L, 3L), ids("ts > '2024-06-01'"));
        assertEquals(List.of(2L, 3L), ids("'2024-06-01' < ts"));
    }

    @Test
    void testADATELiteralAndAStringCompareWithADateColumn() {
        assertEquals(List.of(2L), ids("d = DATE '2024-06-01'"));
        assertEquals(List.of(2L, 3L), ids("d >= '2024-06-01'"));
    }

    @Test
    void testADATELiteralSelectsAsADateValue() {
        final var t = query("SELECT DATE '2024-02-29' AS x");
        assertEquals(DataType.DATE, t.schema().fields().getFirst().type());
        assertEquals(Instant.parse("2024-02-29T00:00:00Z"), t.column("x").value().orElseThrow().value(0));
    }

    @Test
    void testAnUnparseableTemporalLiteralOrStringThrows() {
        failsWith(engine.execute("SELECT DATE 'soon' AS x"), Kind.INVALID);
        failsWith(engine.execute("SELECT id FROM t WHERE ts > 'soon'"), Kind.INVALID,
                "Cannot compare a timestamp with 'soon'");
    }

    @Test
    void testAnOutOfRangeTemporalLiteralIsInvalidNotRolledOver() {
        for (final var literal : List.of("DATE '2024-13-45'", "DATE '2023-02-29'",
                "TIMESTAMP '2024-01-01 25:00:00'")) {
            failsWith(engine.execute("SELECT " + literal + " AS x"), Kind.INVALID);
        }
        failsWith(engine.execute("SELECT id FROM t WHERE ts > '2024-13-01'"), Kind.INVALID);
        // CAST failures are INVALID.
        failsWith(engine.execute("SELECT CAST('2024-02-30' AS DATE) AS x"), Kind.INVALID,
                "Could not convert '2024-02-30' to date");
    }

    @Test
    void testAColumnNamedDateStillParses() {
        assertEquals(3,
                query("SELECT d AS date FROM t ORDER BY id").column("date").value().orElseThrow().values().size());
    }
}
