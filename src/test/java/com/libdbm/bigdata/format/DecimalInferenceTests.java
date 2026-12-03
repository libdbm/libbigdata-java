package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONScan;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exact decimal inference in CSV and JSON: a number with more significant digits than a double
 * holds infers an exact DECIMAL of up to 38 digits, and a wider one, or one longer than 48 characters, a double, on
 * every read path, and valid numbers still read exactly. DuckDB reads these as DOUBLE; this library keeps their value.
 */
class DecimalInferenceTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private static Table csv(final String text) {
        return ok(new CSVReader(CSVOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    private static Table json(final String text) {
        return ok(new JSONReader(JSONOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    private static DataType type(final Table table, final String name) {
        return table.schema().field(name).orElseThrow().type();
    }

    private static List<Map<String, Object>> batches(final JSONReader reader, final Location location) {
        final var rows = new ArrayList<Map<String, Object>>();
        try (var batches = reader.batches(LOCAL, location, 100, ScanOptions.defaults(), null)) {
            batches.forEach(batch -> rows.addAll(ok(batch).rows()));
        }
        return rows;
    }

    private Location file(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Test
    void testADecimalLongerThanADoubleHoldsReadsBackExactly() {
        final var table = csv("x\n12345678901234567890123456789.123456789\n1.5\n");
        assertEquals(DataType.DECIMAL, type(table, "x"));
        assertEquals("12345678901234567890123456789.123456789", String.valueOf(table.rows().getFirst().get("x")));
    }

    @Test
    void testAShortDecimalIsStillADouble() {
        assertEquals(DataType.FLOAT64, type(csv("x\n1.50\n2.25\n"), "x"));
    }

    @Test
    void testAnInferredDecimalIsAtMostDECIMAL38() {
        final var wide = "1" + "0".repeat(39) + ".5";
        final var table = csv("n\n1\n" + wide + "\n");
        assertEquals(DataType.FLOAT64, type(table, "n"));
        assertNull(table.schema().field("n").orElseThrow().precision());
        final var fits = csv("n\n1\n12345.678\n");
        assertEquals(DataType.DECIMAL, type(fits, "n"));
        assertTrue(fits.schema().field("n").orElseThrow().precision() <= 38);
        assertEquals(DataType.FLOAT64, type(json("[{\"n\":1},{\"n\":" + wide + "}]"), "n"));
    }

    @Test
    @Timeout(10)
    void testAVeryLongNumberReadsAsADoubleFast() {
        final var huge = "9".repeat(200_000);
        final var start = System.nanoTime();
        final var table = csv("n\n" + huge + "\n1\n");
        final var parsed = json("[{\"n\":" + huge + "},{\"n\":1}]");
        assertTrue(System.nanoTime() - start < 2_000_000_000L);
        assertEquals(DataType.FLOAT64, type(table, "n"));
        assertEquals(DataType.FLOAT64, type(parsed, "n"));
        assertEquals(Double.POSITIVE_INFINITY, table.column("n").value().orElseThrow().values().getFirst());
    }

    @Test
    void testDecimalsReadBackExactlyByEveryJSONReadPath() {
        final var wide = new Decimal(new BigInteger("12345678901234567890123456789123456789"), 9);
        final var schema = new Schema(List.of(Field.decimal("x", 38, 9), Field.decimal("y", 10, 2),
                Field.of("s", DataType.STRING)));
        final var table = ok(Table.rows("t", List.of(Map.of("x", wide, "y", new Decimal(BigInteger.valueOf(150), 2),
                "s", "\u0000ab:1.5")), schema));
        for (final var lines : List.of(false, true)) {
            final var options = JSONOptions.builder().lines(lines).build();
            final var location = file(lines ? "t.jsonl" : "t.json");
            ok(new JSONWriter(options).write(LOCAL, location, table));
            final var reader = new JSONReader(JSONOptions.defaults());
            final var text = ok(new JSONWriter(options).text(table));
            final var reads = List.of(ok(reader.read(LOCAL, location, ScanOptions.defaults())).rows(),
                    batches(reader, location),
                    ok(new JSONReader(options).read(text, ScanOptions.defaults())).rows());
            for (final var rows : reads) {
                // A double would round x; it reads as its exact decimal. y, which a double holds, reads as the
                // double 1.5, as DuckDB reads it.
                assertEquals(wide.toString(), String.valueOf(rows.getFirst().get("x")), "lines: " + lines);
                assertEquals(1.5, rows.getFirst().get("y"));
                assertEquals("\u0000ab:1.5", rows.getFirst().get("s"));
            }
        }
    }

    @Test
    void testValidNumbersStillReadExactly() {
        final var row = json("[{\"big\":12345678901234567890123,\"a\":-0.5e3,\"b\":0,\"c\":-9223372036854775809}]")
                .row(0);
        assertEquals(-500.0, row.get("a"));
        assertEquals(0L, row.get("b"));
        assertEquals("-9223372036854775809", String.valueOf(row.get("c")));
    }

    // The other read paths, and the widths at the edges.

    @Test
    void testEveryCSVReadPathInfersTheSameExactDecimal() {
        final var location = file("d.csv");
        ok(LOCAL.publish(location, "x\n1234567890123456.25\n1\n".getBytes()));
        final var whole = ok(new CSVReader(CSVOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(Field.decimal("x", 18, 2), whole.schema().fields().getFirst());
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(LOCAL, location, 1, ScanOptions.defaults())) {
            batches.forEach(batch -> assertEquals(whole.schema(), ok(batch).schema()));
        }
        final var scanned = ok(CSVScan.builder(LOCAL, location).build().read(ScanOptions.defaults()));
        assertEquals(whole.rows(), scanned.rows());
        assertEquals("1234567890123456.25", String.valueOf(scanned.rows().getFirst().get("x")));
    }

    @Test
    void testAnIntegerPast38DigitsIsADoubleAndOneWithin38ADecimal() {
        final var within = "1".repeat(25);
        final var past = "1".repeat(45);
        assertEquals(Field.decimal("n", 25, 0), csv("n\n" + within + "\n").schema().fields().getFirst());
        assertEquals(DataType.FLOAT64, type(csv("n\n" + past + "\n"), "n"));
        // A double, as DuckDB reads it.
        final var parsed = json("[{\"n\":" + past + "}]");
        assertEquals(DataType.FLOAT64, type(parsed, "n"));
        assertEquals(1.1111111111111111e44, parsed.row(0).get("n"));
        assertEquals(DataType.FLOAT64, type(json("[{\"n\":" + "1".repeat(60) + "}]"), "n"));
    }

    @Test
    void testAJSONDecimalADoubleWouldRoundReadsExactlyOnEveryPath() {
        final var text = "{\"d\":0.12345678901234567890}\n{\"d\":0.5}\n";
        final var location = file("d.jsonl");
        ok(LOCAL.publish(location, text.getBytes()));
        final var reader = new JSONReader(JSONOptions.defaults());
        final var whole = ok(reader.read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(Field.decimal("d", 20, 20), whole.schema().fields().getFirst());
        assertEquals("0.12345678901234567890", String.valueOf(whole.rows().getFirst().get("d")));
        assertEquals(whole.rows(), batches(reader, location));
        assertEquals(whole.rows(), ok(JSONScan.of(LOCAL, location, JSONOptions.defaults())
                .read(ScanOptions.defaults())).rows());
        assertEquals(Field.decimal("d", 21, 20), json("[{\"d\":1.10000000000000000001}]").schema().fields().getFirst());
    }

    @Test
    void testAnIntegerPastALongBesideADoubleKeepsItsValueAtTheColumnScale() {
        // The integer keeps its value at scale 1, not its digits taken unscaled (1844674407370955161.5).
        final var table = json("[{\"n\":18446744073709551615},{\"n\":0.5}]");
        assertEquals(Field.decimal("n", 21, 1), table.schema().fields().getFirst());
        assertEquals(List.of("18446744073709551615.0", "0.5"), table.rows().stream()
                .map(row -> String.valueOf(row.get("n"))).toList());
    }

    @Test
    void testAStreamedFieldPastDECIMAL38IsADoubleOfItsValues() {
        // The record the type was inferred from reads too, as a double.
        final var location = file("wide.jsonl");
        ok(LOCAL.publish(location, ("{\"n\":1" + "0".repeat(39) + ".5}\n{\"n\":1}\n").getBytes()));
        final var rows = batches(new JSONReader(JSONOptions.defaults()), location);
        assertEquals(List.of(1e39, 1.0), rows.stream().map(row -> row.get("n")).toList());
    }

    @Test
    @Timeout(30)
    void testAMillionDigitNumberIsReadWithoutExactArithmetic() {
        // Reading it exactly would take seconds (11 s for a JSON integer).
        final var huge = "7".repeat(1_000_000) + ".5";
        final var start = System.nanoTime();
        assertEquals(DataType.FLOAT64, type(csv("n\n" + huge + "\n1\n"), "n"));
        assertEquals(DataType.FLOAT64, type(json("[{\"n\":" + huge + "},{\"n\":1}]"), "n"));
        assertTrue(System.nanoTime() - start < 2_000_000_000L, "took " + (System.nanoTime() - start) / 1_000_000
                + " ms");
    }
}
