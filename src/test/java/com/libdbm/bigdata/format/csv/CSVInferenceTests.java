package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CSV null tokens, special floats and type inference as DuckDB has them.
 * Only an unquoted empty cell is null by default, {@code nan} and {@code inf} are doubles, a zip code keeps its zeros,
 * {@code t}/{@code f} is a boolean, a blank line in a one-column file is a NULL row, and generated names are
 * {@code column0}.
 */
class CSVInferenceTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private static Table read(final String text) {
        return ok(new CSVReader(CSVOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    private static DataType type(final Table table, final String name) {
        return table.schema().field(name).orElseThrow().type();
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    /**
     * One column {@code x} of {@code type}, read from {@code text} with {@code nulls} as the null tokens.
     */
    private static List<Object> read(final String text, final DataType type, final Set<String> nulls) {
        final var options = CSVOptions.builder().schema(new Schema(List.of(Field.of("x", type)))).nulls(nulls)
                .build();
        return values(ok(new CSVReader(options).read(text, ScanOptions.defaults())), "x");
    }

    @Test
    void testOnlyAnEmptyCellIsNullByDefault() {
        final var table = read("country,n\nNA,1\nUS,2\nn/a,3\nNULL,4\nNaN,5\n,6\n");
        assertEquals(DataType.STRING, type(table, "country"));
        assertEquals(Arrays.asList("NA", "US", "n/a", "NULL", "NaN", null), values(table, "country"));
    }

    @Test
    void testAConfiguredTokenIsStillNull() {
        final var table = ok(new CSVReader(CSVOptions.builder().nulls(Set.of("", "NA")).build()).read("x\nNA\nUS\n",
                ScanOptions.defaults()));
        assertEquals(Arrays.asList(null, "US"), values(table, "x"));
    }

    @Test
    void testNanInfAndInfinityAreDoublesInAnyCase() {
        final var table = read("x\n1.5\ninf\n-Infinity\nNaN\nnan\n+INF\n");
        assertEquals(DataType.FLOAT64, type(table, "x"));
        final var values = values(table, "x");
        assertEquals(List.of(1.5, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), values.subList(0, 3));
        assertTrue(((Double) values.get(3)).isNaN());
        assertTrue(((Double) values.get(4)).isNaN());
        assertEquals(Double.POSITIVE_INFINITY, values.get(5));
    }

    /**
     * A column of only special floats is DOUBLE, as DuckDB infers {@code nan} and {@code inf}.
     */
    @Test
    void testAColumnOfOnlySpecialFloatsIsADouble() {
        final var table = read("x\ninf\nnan\n");
        assertEquals(DataType.FLOAT64, type(table, "x"));
        assertEquals(Double.POSITIVE_INFINITY, values(table, "x").getFirst());
        assertTrue(((Double) values(table, "x").getLast()).isNaN());
        assertEquals(DataType.FLOAT64, type(read("x\nNaN\n"), "x"));
    }

    @Test
    void testADeclaredDoubleColumnReadsTheSpecialForms() {
        final var schema = new Schema(List.of(Field.of("x", DataType.FLOAT64)));
        final var table = ok(new CSVReader(CSVOptions.builder().schema(schema).build()).read("x\ninf\n-inf\n",
                ScanOptions.defaults()));
        assertEquals(List.of(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY), values(table, "x"));
    }

    @Test
    void testALeadingZeroKeepsTheText() {
        final var table = read("zip,f,n,z\n0001,00.5,-01,0\n0234,1.5,2,1\n");
        assertEquals(DataType.STRING, type(table, "zip"));
        assertEquals(List.of("0001", "0234"), values(table, "zip"));
        assertEquals(DataType.STRING, type(table, "f"));
        assertEquals(DataType.INT64, type(table, "n"));
        assertEquals(DataType.INT64, type(table, "z"));
    }

    @Test
    void testTAndFAreBooleans() {
        final var table = read("x\nt\nF\nTRUE\nf\n");
        assertEquals(DataType.BOOLEAN, type(table, "x"));
        assertEquals(List.of(true, false, true, false), values(table, "x"));
    }

    @Test
    void testAOneColumnTablesNULLRowReadsBack() {
        final var second = new HashMap<String, Object>();
        second.put("x", null);
        final var table = ok(Table.rows("t", List.of(Map.of("x", 1L), second, Map.of("x", 3L)),
                new Schema(List.of(Field.of("x", DataType.INT64)))));
        final var location = Location.file(directory.resolve("one.csv").toString());
        ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, location, table));
        final var reader = new CSVReader(CSVOptions.defaults());
        assertEquals(Arrays.asList(1L, null, 3L), values(ok(reader.read(LOCAL, location, ScanOptions.defaults())),
                "x"));
        final var rows = new ArrayList<Object>();
        try (var batches = reader.batches(LOCAL, location, 2, ScanOptions.defaults())) {
            batches.forEach(batch -> rows.addAll(values(ok(batch), "x")));
        }
        assertEquals(Arrays.asList(1L, null, 3L), rows);
        // With two columns a blank line is still skipped.
        assertEquals(2, read("x,y\n1,2\n\n3,4\n").size());
    }

    @Test
    void testCSVNamesGeneratedColumnsColumn0AsDuckDBDoes() {
        final var headerless = ok(new CSVReader(CSVOptions.builder().header(false).build()).read("1,2\n",
                ScanOptions.defaults()));
        assertEquals(List.of("column0", "column1"), headerless.schema().names());
        assertEquals(List.of("a", "column1", "c"), read("a,,c\n1,2,3\n").schema().names());
    }

    /**
     * Booleans in base-39 named columns; a blank line in a one-column file is a NULL.
     */
    @Test
    void testABooleanReadsInAnyCaseAndOtherTextFails() {
        final var schema = new Schema(List.of(Field.of("x", DataType.BOOLEAN)));
        final var reader = new CSVReader(CSVOptions.builder().schema(schema).build());
        assertEquals(List.of(true, false, true, false, true, false), values(ok(reader.read(
                "x\nTRUE\nfalse\nTrue\nFaLsE\n1\n0\n", ScanOptions.defaults())), "x"));
        final var tokens = new CSVReader(CSVOptions.builder().schema(schema).nulls(Set.of("", "NULL")).build());
        assertEquals(Arrays.asList(true, null, null), values(ok(tokens.read("x\ntrue\n\nNULL\n",
                ScanOptions.defaults())), "x"));
        for (final var bad : List.of("yes", "truex", "tru", "2", "fals")) {
            failsWith(reader.read("x\n" + bad + "\n", ScanOptions.defaults()), Kind.CORRUPT, "\"" + bad + "\"");
        }
    }

    /**
     * A double reads correctly rounded, as {@code Double.parseDouble} reads it; the random decimals are Java's
     * {@code Random(7)}.
     */
    @Test
    void testADoubleReadsAsDoubleParseReadsIt() {
        final var random = new Random(7);
        final var values = new ArrayList<String>();
        for (var i = 0; i < 20000; i++) {
            final var digits = new StringBuilder();
            for (var j = 0; j < 1 + random.nextInt(17); j++) {
                digits.append(random.nextInt(10));
            }
            final var at = random.nextInt(digits.length() + 2);
            final var text = at > digits.length() ? digits.toString()
                    : digits.substring(0, at) + "." + digits.substring(at);
            values.add(List.of("", "-", "+").get(random.nextInt(3)) + text);
        }
        values.addAll(List.of(".5", "+.5", "-.5", "5.", "+5", "-0.0", "0.1", "00.10", "123456789012345",
                "1234567890123456", "0.000000000000001", "1e5", "1.5E-3", "NaN", "Infinity", "-Infinity"));
        final var got = read("x\n" + String.join("\n", values) + "\n", DataType.FLOAT64, Set.of(""));
        for (var index = 0; index < values.size(); index++) {
            final var value = values.get(index);
            final var expected = Double.parseDouble(value);
            final var actual = (Double) got.get(index);
            if (Double.isNaN(expected)) {
                assertTrue(actual.isNaN(), value);
            } else {
                assertEquals(Double.doubleToLongBits(expected), Double.doubleToLongBits(actual), value);
            }
        }
    }

    @Test
    void testNullTokensReadAsNullNumericOnesToo() {
        assertEquals(Arrays.asList(1.5, null, null, 2.0), read("x\n1.5\n-1\nNA\n2\n", DataType.FLOAT64,
                Set.of("-1", "NA")));
        assertEquals(Arrays.asList(null, null, "abc"), read("x\nNULL\nnull\nabc\n", DataType.STRING,
                Set.of("", "NULL", "null")));
        assertEquals(List.of("NULLx"), read("x\nNULLx\n", DataType.STRING, CSVOptions.defaults().nulls()));
    }

    /**
     * Records long enough that a quoted field with line breaks in it crosses the chunks of a file read.
     */
    @Test
    void testAQuotedRecordSpanningStorageChunksIsOneRecord() throws IOException {
        final var cell = "line\n".repeat(30000);
        final var rows = new ArrayList<String>();
        for (var i = 0; i < 5; i++) {
            rows.add(i + ",\"" + cell + i + "\"");
        }
        final var path = directory.resolve("t.csv");
        Files.writeString(path, "n,s\n" + String.join("\n", rows) + "\n", StandardCharsets.UTF_8);
        final var location = Location.file(path.toString());
        final var reader = new CSVReader(CSVOptions.defaults());
        final var table = ok(reader.read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), values(table, "n"));
        assertEquals(cell + "4", values(table, "s").getLast());
        try (var batches = reader.batches(LOCAL, location, 2, ScanOptions.defaults())) {
            assertEquals(List.of(2, 2, 1), batches.map(batch -> ok(batch).size()).toList());
        }
    }

    // Further inference cases.

    @Test
    void testADeclaredBooleanColumnReadsTAndF() {
        final var schema = new Schema(List.of(Field.of("x", DataType.BOOLEAN)));
        final var table = ok(new CSVReader(CSVOptions.builder().schema(schema).build()).read("x\nt\nF\n1\nfalse\n",
                ScanOptions.defaults()));
        assertEquals(List.of(true, false, true, false), values(table, "x"));
    }

    @Test
    void testALeadingZeroBesideOtherNumbersAndASignedOneStay() {
        assertEquals(DataType.STRING, type(read("x\n0.5\n00\n"), "x"));
        assertEquals(DataType.INT64, type(read("x\n-01\n+02\n"), "x"));
        assertEquals(DataType.DECIMAL, type(read("x\n0.5\n0\n1.25\n"), "x"));
        assertEquals(DataType.STRING, type(read("x\nt\n1\n"), "x"));
    }

    @Test
    void testABlankLineInAOneColumnFileIsANullRowOnEveryPath() {
        final var location = Location.file(directory.resolve("blank.csv").toString());
        ok(LOCAL.publish(location, "x\na\n\nb\n".getBytes(StandardCharsets.UTF_8)));
        assertEquals(Arrays.asList("a", null, "b"), values(read("x\na\n\nb\n"), "x"));
        final var scan = CSVScan.builder(LOCAL, location).build();
        assertEquals(Arrays.asList("a", null, "b"), values(ok(scan.read(ScanOptions.defaults())), "x"));
    }
}
