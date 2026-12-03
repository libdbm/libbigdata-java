package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.DeltaSQLTests.row;
import static com.libdbm.bigdata.sql.DeltaSQLTests.table;
import static com.libdbm.bigdata.sql.DeltaSQLTests.writable;
import static com.libdbm.bigdata.sql.DeltaSQLTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Statement parameters, {@code $1} and {@code ?}, bound to typed values that never take part in parsing; then the
 * Java types a value may be.
 */
@Timeout(60)
class ParametersTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static List<List<Object>> values(final Table table) {
        final var out = new ArrayList<List<Object>>();
        for (var i = 0; i < table.size(); i++) {
            final var index = i;
            out.add(Arrays.asList(IntStream.range(0, table.columns().size())
                    .mapToObj(k -> table.column(k).value(index)).toArray()));
        }
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var third = new HashMap<String, Object>();
        third.put("id", 3L);
        third.put("name", null);
        ok(engine.register("t", ok(Table.rows("t", List.of(Map.of("id", 1L, "name", "a"), Map.of("id", 2L,
                "name", "b'; DROP TABLE t; --"), third), new Schema(
                        List.of(Field.of("id", DataType.INT64, true),
                                Field.of("name", DataType.STRING, true)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The result of {@code sql} run with {@code parameters}, under the library's caps.
     */
    private Table run(final String sql, final Object... parameters) {
        return ok(engine.execute(sql, Arrays.asList(parameters), ScanOptions.defaults(), null));
    }

    /**
     * The rows {@code sql} gives with {@code parameters}, each as its values in order.
     */
    private List<List<Object>> rows(final String sql, final Object... parameters) {
        return values(run(sql, parameters));
    }

    @Test
    void testNBindsByNumberAndMayRepeat() {
        assertEquals(List.of(List.of(2L)), rows("SELECT id FROM t WHERE id > $1 AND id < $2 ORDER BY id", 1, 3));
        assertEquals(List.of(List.of(40L)), rows("SELECT $1 + $1 AS v", 20));
    }

    @Test
    void testBindsInTheOrderWritten() {
        assertEquals(List.of(List.of(1L), List.of(3L)),
                rows("SELECT id FROM t WHERE name = ? OR id = ? ORDER BY id", "a", 3));
    }

    @Test
    void testAParameterIsAValueNeverSQL() {
        assertEquals(List.of(List.of(2L)), rows("SELECT id FROM t WHERE name = ?", "b'; DROP TABLE t; --"));
        assertEquals(List.of(List.of(3L)), rows("SELECT COUNT(*) FROM t"));
    }

    @Test
    void testValuesKeepTheirTypes() {
        final var at = Instant.parse("2024-01-02T03:04:05Z");
        final var result = run("SELECT ? a, ? b, ? c, ? d, ? e, ? f, ? g, ? h", 7, 1.5, "x", true, at,
                new Decimal(BigInteger.valueOf(12345), 2), new Interval(0, 2, 0), null);
        assertEquals(List.of(DataType.INT32, DataType.FLOAT64, DataType.STRING, DataType.BOOLEAN, DataType.TIMESTAMP,
                DataType.DECIMAL, DataType.INTERVAL, DataType.NULL),
                result.schema().fields().stream().map(Field::type).toList());
        assertEquals(2, result.schema().fields().get(5).scale());
        final var row = result.row(0);
        assertEquals("123.45", String.valueOf(row.get("f")));
        assertEquals(at, row.get("e"));
        assertEquals(List.of(List.of(Instant.parse("2024-02-01T00:00:00Z"))),
                rows("SELECT CAST($1 AS DATE) + 1 AS d", "2024-01-31"));
    }

    @Test
    void testAParameterInLIMITInASubqueryAndInDMLFreeForms() {
        assertEquals(List.of(List.of(1L), List.of(2L)), rows("SELECT id FROM t ORDER BY id LIMIT $1", 2));
        assertEquals(List.of(List.of(2L), List.of(3L)),
                rows("SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE id >= ?) ORDER BY id", 2));
        try (var stream = engine.stream("SELECT id FROM t WHERE id = ?", List.of(3), null)) {
            final var ids = stream.flatMap(batch -> ok(batch).rows().stream()).map(each -> each.get("id")).toList();
            assertEquals(List.of(3L), ids);
        }
    }

    @Test
    void testParametersInUPDATEAndINSERTOnADeltaTable() {
        final var path = directory.resolve("d").toString();
        write(path, table(List.of(Field.of("id", DataType.INT64, true), Field.of("name", DataType.STRING, true)),
                row(1L, "a"), row(2L, "b")));
        try (var writer = writable()) {
            ok(writer.execute("UPDATE '" + path + "' SET name = ? WHERE id = ?", List.of("z", 2),
                    ScanOptions.defaults(), null));
            ok(writer.execute("INSERT INTO '" + path + "' VALUES (?, ?)", List.of(3, "c'"), ScanOptions.defaults(),
                    null));
            assertEquals(List.of(List.of(1L, "a"), List.of(2L, "z"), List.of(3L, "c'")),
                    values(ok(writer.execute("SELECT id, name FROM '" + path + "' ORDER BY id"))));
        }
    }

    @Test
    void testACountMismatchAMixOfFormsAndAnUnbindableValueAreInvalid() {
        failsWith(engine.execute("SELECT $1, $2", List.of(1), ScanOptions.defaults(), null), Kind.INVALID,
                "2 parameters");
        failsWith(engine.execute("SELECT 1", List.of(1), ScanOptions.defaults(), null), Kind.INVALID,
                "0 parameters");
        failsWith(engine.execute("SELECT ?"), Kind.INVALID, "1 parameter");
        failsWith(engine.execute("SELECT ?, $1", List.of(1, 2), ScanOptions.defaults(), null), Kind.INVALID, "$n");
        failsWith(engine.execute("SELECT $0", List.of(1), ScanOptions.defaults(), null), Kind.INVALID);
        failsWith(engine.execute("SELECT ?", List.of(List.of(1, 2)), ScanOptions.defaults(), null), Kind.INVALID,
                "List");
    }

    @Test
    void testEachJavaTypeTakesItsSQLType() {
        final var at = Instant.parse("2024-01-02T03:04:05Z");
        final var values = Arrays.asList(7, 3_000_000_000L, 1.5, "x", true, at,
                new Decimal(BigInteger.valueOf(5), 3), new Interval(0, 2, 0), Duration.ofMinutes(62),
                new byte[]{1, 2}, null);
        final var types = new ArrayList<String>();
        for (final var value : values) {
            types.add((String) run("SELECT TYPEOF($1)", value).column(0).value(0));
        }
        assertEquals(List.of("INTEGER", "BIGINT", "DOUBLE", "VARCHAR", "BOOLEAN", "TIMESTAMP", "DECIMAL(4,3)",
                "INTERVAL", "TIME", "BINARY", "\"NULL\""), types);
        assertEquals(List.of(List.of(Duration.ofMinutes(62))), rows("SELECT ? AS t", Duration.ofMinutes(62)));
    }

    @Test
    void testMessagesForAValueNoSQLTypeTakes() {
        final var message = "A parameter cannot be a Duration: bind a Boolean, Integer, Long, Double, String, "
                + "Decimal, Instant, Duration within a day, Interval, UUID or byte[]";
        assertEquals(message, failsWith(engine.execute("SELECT $1", List.of(Duration.ofDays(1)),
                ScanOptions.defaults(), null), Kind.INVALID).message());
        failsWith(engine.execute("SELECT $1", List.of(Duration.ofHours(-1)), ScanOptions.defaults(), null),
                Kind.INVALID, "cannot be a Duration");
        failsWith(engine.execute("SELECT $1", List.of(new Decimal(new BigInteger("1".repeat(39)), 0)),
                ScanOptions.defaults(), null), Kind.INVALID, "A DECIMAL parameter has at most 38 digits, not 39");
        // A value is checked whether or not the plan reads it.
        failsWith(engine.execute("SELECT 1 WHERE $2 > 0", List.of(Duration.ofDays(1), 1), ScanOptions.defaults(),
                null), Kind.INVALID, "cannot be a Duration");
    }

    @Test
    void testMessagesForTheCountTheFormsAndTheNumbering() {
        assertEquals("The statement takes 2 parameters, not 1", failsWith(engine.execute("SELECT $1, $2",
                List.of(1), ScanOptions.defaults(), null), Kind.INVALID).message());
        assertEquals("The statement takes 1 parameter, not 0", failsWith(engine.execute("SELECT ?"),
                Kind.INVALID).message());
        assertEquals("A statement takes $n parameters or ? parameters, not both", failsWith(engine.execute(
                "SELECT ?, $1", List.of(1, 2), ScanOptions.defaults(), null), Kind.INVALID).message());
        assertEquals("SQL Parse Error: A parameter is numbered from $1, not $0", failsWith(engine.execute(
                "SELECT $00", List.of(1), ScanOptions.defaults(), null), Kind.INVALID).message());
        // A number past int64 names the range a parameter is numbered in.
        assertEquals("SQL Parse Error: A parameter is numbered from $1 to $9223372036854775807, not "
                + "$99999999999999999999999",
                failsWith(engine.execute(
                        "SELECT $99999999999999999999999", List.of(1), ScanOptions.defaults(), null), Kind.INVALID)
                        .message());
        // `$n` counts to its highest number, so `$2` alone takes two.
        assertEquals(List.of(List.of(2L)), rows("SELECT $2", 1, 2));
        assertEquals("The statement takes 1 parameter, not 2", failsWith(engine.execute("SELECT $1",
                List.of(1, 2), ScanOptions.defaults(), null), Kind.INVALID).message());
    }

    @Test
    void testAViewTakesNoParametersACREATETABLEQueryDoesAndAQuotedMarkIsNone() {
        try (var writer = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
            assertEquals("A view cannot take parameters", failsWith(writer.execute("CREATE VIEW v AS SELECT $1 AS a",
                    List.of(1), ScanOptions.defaults(), null), Kind.INVALID).message());
        }
        // A CREATE TABLE's query takes parameters.
        try (var writer = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
            ok(writer.execute("CREATE TABLE c AS SELECT $1 AS a", List.of(5), ScanOptions.defaults(), null));
            assertEquals(5L, ok(writer.execute("SELECT a FROM c")).column(0).value(0));
        }
        assertEquals(List.of(List.of("?", 1L)), rows("SELECT '?' AS q, ? AS p", 1));
        assertEquals(List.of(List.of(1L)), rows("SELECT ? AS p -- ?", 1));
        // A value holding a quote, a comment and a semicolon is one string, read as written.
        assertEquals(List.of(List.of("x'; -- ; /* y")), rows("SELECT ? AS s", "x'; -- ; /* y"));
    }

    @Test
    void testAParameterIsBoundInDISTINCTONAWindowAndAnAggregatesORDERBY() {
        assertEquals(List.of(List.of(1L)), rows("SELECT DISTINCT ON (?) id FROM t ORDER BY 1", 1));
        assertEquals(3, rows("SELECT id, ROW_NUMBER() OVER (PARTITION BY ? ORDER BY id) FROM t", 1).size());
        assertEquals(List.of(List.of("a,b'; DROP TABLE t; --")),
                rows("SELECT STRING_AGG(name, ',' ORDER BY id + ?) FROM t", 0));
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM (VALUES (?, ?)) v(a, b)", 1, "x"));
        assertEquals(List.of(List.of(2L)), rows("SELECT id FROM t WHERE id = ANY (SELECT ?)", 2));
        assertEquals(List.of(List.of(2L)), rows("SELECT id FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY id) = ?", 2));
        assertEquals(List.of(List.of(5L)), rows("WITH w AS (SELECT ? AS x) SELECT x FROM w", 5));
        assertEquals(List.of(List.of(1L)), rows("SELECT $1 FROM t LIMIT $1", 1));
    }
}
