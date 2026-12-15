package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Text;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link CSVWriter}: writer options, round trips of CSV values, null sentinels, streaming exports, writes
 * through Storage, writer failures reported as an Err, and the fidelity of each written type.
 */
class CSVWriterTests {

    @RegisterExtension
    final Stores stores = new Stores();
    private final LocalStorage local = new LocalStorage();
    @TempDir
    Path directory;

    private static Table rows(final List<Map<String, Object>> rows) {
        return Table.rows("t", rows).value();
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static List<Object> column(final Table table, final String name) {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(table.row(i).get(name));
        }
        return values;
    }

    private static Table two(final String a, final String b) {
        final var x = Columns.of(Field.of(a, DataType.INT64, false), List.of(1L)).value();
        final var y = Columns.of(Field.of(b, DataType.INT64, false), List.of(2L)).value();
        return Table.of("t", List.of(x, y), new Schema(List.of(Field.of(a, DataType.INT64, false),
                Field.of(b, DataType.INT64, false)))).value();
    }

    private static Table typed(final Field field, final Object value) {
        final Column column = Columns.of(field, Collections.singletonList(value)).value();
        return Table.of("t", List.of(column), new Schema(List.of(field))).value();
    }

    // CSV values

    private static String cell(final CSVOptions options, final Field field, final Object value) {
        return new CSVWriter(options.toBuilder().header(false).build()).text(typed(field, value)).value();
    }

    // CSV Writing Tests

    private static Table single(final String... values) {
        final var field = Field.of("x", DataType.STRING);
        final Column column = Columns.of(field, Arrays.asList((Object[]) values)).value();
        return Table.of("t", List.of(column), new Schema(List.of(field))).value();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private String write(final CSVOptions options, final Table table, final String name) throws IOException {
        assertTrue(new CSVWriter(options).write(local, at(name), table).ok());
        return Files.readString(directory.resolve(name));
    }

    private Table back(final CSVOptions options, final String name) {
        return new CSVReader(options).read(local, at(name), ScanOptions.defaults()).value();
    }

    @Test
    void testValuesWriteAsCASTTextWithTheOptionsApplied() {
        final var fields = List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.of("t", DataType.TIME), Field.of("x", DataType.DECIMAL).withDecimal(10, 2));
        final var table = Table.of("t", List.of(
                Columns.of(fields.getFirst(), List.of(Instant.parse("2024-01-02T00:00:00Z"))).value(),
                Columns.of(fields.get(1), List.of(Instant.parse("2024-01-02T03:04:05.678Z"))).value(),
                Columns.of(fields.get(2), List.of(Duration.parse("PT1H2M3.004S"))).value(),
                Columns.of(fields.get(3), List.of(BigInteger.valueOf(150))).value()), new Schema(fields)).value();
        assertEquals("d,ts,t,x\n2024-01-02,2024-01-02 03:04:05.678,01:02:03.004,1.50",
                new CSVWriter(CSVOptions.defaults()).text(table).value());
        final var options = CSVOptions.builder().delimiter(";").decimal(",").date("dd/MM/yyyy")
                .timestamp("yyyy-MM-dd HH:mm").build();
        assertEquals("d;ts;t;x\n02/01/2024;2024-01-02 03:04;01:02:03.004;1,50",
                new CSVWriter(options).text(table).value());
    }

    // A value or header name holding the comment text is quoted, so it reads back as a value, not a comment.
    @Test
    void testAValueHoldingTheCommentIsQuoted() throws IOException {
        final var options = CSVOptions.builder().comment("#").build();
        final var content = write(options, rows(List.of(row("k", "#x", "v#", 1L), row("k", "y", "v#", 2L))),
                "c.csv");
        assertEquals("k,\"v#\"\n\"#x\",1\ny,2", content);
        final var back = back(options, "c.csv");
        assertEquals(List.of("#x", "y"), back.column("k").value().orElseThrow().values());
        assertEquals(List.of(1L, 2L), back.column("v#").value().orElseThrow().values());
    }

    @Test
    void testWritesBasicCSVFile() throws IOException {
        final var content = write(CSVOptions.defaults(), rows(List.of(row("id", 1L, "name", "Alice", "age", 30L),
                row("id", 2L, "name", "Bob", "age", 25L), row("id", 3L, "name", "Charlie", "age", 35L))), "o.csv");
        assertTrue(content.contains("id,name,age"));
        assertTrue(content.contains("1,Alice,30"));
        assertTrue(content.contains("2,Bob,25"));
        assertTrue(content.contains("3,Charlie,35"));
    }

    // writer options

    @Test
    void testWritesCSVWithACustomDelimiter() throws IOException {
        final var content = write(CSVOptions.builder().delimiter("|").build(),
                rows(List.of(row("id", 1L, "value", 100.5), row("id", 2L, "value", 200.75))), "o.csv");
        assertTrue(content.contains("id|value"));
        assertTrue(content.contains("1|100.5"));
        assertTrue(content.contains("2|200.75"));
    }

    // CSV values (the writer round trips)

    @Test
    void testWritesCSVWithQuotesWhenNeeded() throws IOException {
        final var content = write(CSVOptions.defaults(), rows(List.of(
                row("name", "John, Doe", "description", "Has \"quotes\" here"),
                row("name", "Jane Smith", "description", "Normal text"))), "o.csv");
        assertTrue(content.contains("\"John, Doe\""));
        assertTrue(content.contains("\"Has \"\"quotes\"\" here\""));
    }

    @Test
    void testWritesCSVWithNullValues() throws IOException {
        final var content = write(CSVOptions.defaults(), rows(List.of(row("id", 1L, "name", "Alice", "value", 100L),
                row("id", 2L, "name", null, "value", 200L), row("id", 3L, "name", "Charlie", "value", null))),
                "o.csv");
        final var lines = content.strip().split("\n");
        assertEquals("2,,200", lines[2]);
        assertEquals("3,Charlie,", lines[3]);
    }

    @Test
    void testWritesCSVWithoutAHeader() throws IOException {
        final var content = write(CSVOptions.builder().header(false).build(),
                rows(List.of(row("id", 1L, "name", "Alice"), row("id", 2L, "name", "Bob"))), "o.csv");
        assertFalse(content.contains("id,name"));
        assertEquals("1,Alice", content.split("\n")[0]);
        assertTrue(content.startsWith("1,Alice"));
    }

    // #3 CSV lossless null vs empty string (opt-in sentinel)

    @Test
    void testPreservesDataTypesInARoundTrip() throws IOException {
        write(CSVOptions.defaults(), rows(List.of(row("int", 42L, "float", 3.14, "bool", true, "string", "hello"),
                row("int", -100L, "float", 2.718, "bool", false, "string", "world"))), "o.csv");
        final var table = back(CSVOptions.defaults(), "o.csv");
        assertEquals(42L, table.row(0).get("int"));
        assertEquals(3.14, table.row(0).get("float"));
        assertEquals(true, table.row(0).get("bool"));
        assertEquals("world", table.row(1).get("string"));
    }

    @Test
    void testALineTerminatorWritesCRLFAndRoundTrips() throws IOException {
        final var text = write(CSVOptions.builder().terminator("\r\n").build(),
                rows(List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", "b"))), "o.csv");
        assertTrue(text.contains("\r\n"));
        assertFalse(text.replace("\r\n", "").contains("\n"));
        final var table = back(CSVOptions.defaults(), "o.csv");
        assertEquals(List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", "b")),
                List.of(table.row(0), table.row(1)));
    }

    @Test
    void testACustomEscapeCharacterIsItselfEscapedOnWrite() {
        final var options = CSVOptions.builder().escape("\\").build();
        final var table = rows(List.of(row("v", "a\\b,c"), row("v", "x,\\")));
        final var text = new CSVWriter(options).text(table).value();
        final var read = new CSVReader(options).read(text, ScanOptions.defaults()).value();
        assertEquals(List.of("a\\b,c", "x,\\"), column(read, "v"));
    }

    // CSV null sentinel correctness

    @Test
    void testAStringEqualToANullTokenSurvivesARoundTrip() {
        final var table = rows(List.of(row("c", "NA", "n", "null"), row("c", "x", "n", "NaN")));
        final var text = new CSVWriter(CSVOptions.defaults()).text(table).value();
        final var read = new CSVReader(CSVOptions.defaults()).read(text, ScanOptions.defaults()).value();
        assertEquals(List.of(row("c", "NA", "n", "null"), row("c", "x", "n", "NaN")), List.of(read.row(0),
                read.row(1)));
    }

    @Test
    void testTheDecimalColumnRoundTripsThroughTheWriter() throws IOException {
        final var table = new CSVReader(CSVOptions.defaults()).read("v\n1\n2.25\n", ScanOptions.defaults()).value();
        assertTrue(write(CSVOptions.defaults(), table, "o.csv").contains("2.25"));
    }

    // #6 CSV bounded / streaming export

    @Test
    void testNullEmptyStringAndSingleColumnRowsAllRoundTrip() throws IOException {
        final var options = CSVOptions.builder().sentinel("\\N").build();
        write(options, rows(List.of(row("s", null), row("s", ""), row("s", "x"))), "n.csv");
        final var read = back(options, "n.csv");
        assertEquals(3, read.size());
        assertEquals(Arrays.asList(null, "", "x"), column(read, "s"));
    }

    // #9 CSV streaming schema freeze + options validation

    @Test
    void testWithoutASentinelANullIsAnEmptyField() throws IOException {
        final var text = write(CSVOptions.defaults(), rows(List.of(row("a", 1L, "b", null))), "d.csv");
        final var lines = text.strip().split("\n");
        assertEquals("1,", lines[lines.length - 1]);
    }

    @Test
    void testWithoutASentinelNullAndTheEmptyStringRoundTrip() throws IOException {
        final var text = write(CSVOptions.defaults(), rows(List.of(row("a", 1L, "s", ""), row("a", 2L, "s", null))),
                "e.csv");
        final var lines = text.strip().split("\n");
        assertEquals("1,\"\"", lines[lines.length - 2]);
        assertEquals(Arrays.asList("", null), column(back(CSVOptions.defaults(), "e.csv"), "s"));
    }

    @Test
    void testASentinelContainingASpecialCharacterIsRejected() {
        // The writer is made, and the write is an Err of INVALID.
        final var table = rows(List.of(row("a", 1L)));
        for (final var sentinel : List.of("a,b", "x\"y", "")) {
            failsWith(new CSVWriter(CSVOptions.builder().sentinel(sentinel).build()).text(table), Kind.INVALID,
                    "CSVOptions.sentinel \"" + sentinel + "\" must be non-empty and contain no delimiter, quote, "
                            + "escape, comment, or newline character");
        }
    }

    // CSV through Storage (the writes), against a memory store and any S3 store

    @Test
    void testARealValueEqualToTheSentinelRoundTripsAsAString() throws IOException {
        final var options = CSVOptions.builder().sentinel("\\N").build();
        write(options, rows(List.of(row("s", null), row("s", "\\N"), row("s", "x"))), "s.csv");
        assertEquals(Arrays.asList(null, "\\N", "x"), column(back(options, "s.csv"), "s"));
    }

    @Test
    void testAnExportStreamsAndRoundTripsALargeResult() throws IOException {
        final var many = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 5000; i++) {
            many.add(row("id", (long) i, "name", "row-" + i));
        }
        write(CSVOptions.defaults(), rows(many), "o.csv");
        final var read = new CSVReader(CSVOptions.defaults()).read(local, at("o.csv"),
                ScanOptions.builder().maxRows(null).build()).value();
        assertEquals(5000, read.size());
        assertEquals(0L, read.row(0).get("id"));
        assertEquals(4999L, read.row(4999).get("id"));
    }

    @Test
    void testAReorderedLaterBatchIsRejected() {
        final var sink = new ByteArrayOutputStream();
        final var result = new CSVWriter(CSVOptions.defaults()).write(sink,
                Stream.of(Result.ok(two("a", "b")), Result.ok(two("b", "a"))));
        assertEquals(Kind.SCHEMA, result.error().kind());
    }

    // writer boundaries report failures as Err

    @Test
    void testAnEmptyDelimiterIsRejected() {
        // The writer is made, and the write is an Err of INVALID.
        failsWith(new CSVWriter(CSVOptions.builder().delimiter("").build()).text(rows(List.of(row("a", 1L)))),
                Kind.INVALID, "CSVOptions.delimiter must be exactly one character (got \"\")");
    }

    // writer type fidelity

    @ParameterizedTest
    @MethodSource(Stores.NONLOCAL)
    void testAStreamedWriteReadsBackEagerlyAndInBatches(final String name) {
        final var storage = stores.storage(name);
        final var location = stores.root(name).child("t.csv").value();
        final var batches = new ArrayList<Result<Table, ErrorDetails>>();
        for (var start = 0; start < 1000; start += 250) {
            final var chunk = new ArrayList<Map<String, Object>>();
            for (var i = start; i < start + 250; i++) {
                chunk.add(row("id", (long) i, "name", "n," + i));
            }
            batches.add(Result.ok(rows(chunk)));
        }
        assertTrue(new CSVWriter(CSVOptions.defaults()).write(storage, location, batches.stream()).ok());
        final var table = new CSVReader(CSVOptions.defaults()).read(storage, location, ScanOptions.defaults())
                .value();
        assertEquals(1000, table.size());
        assertEquals("n,999", table.row(999).get("name"));
        try (var read = new CSVReader(CSVOptions.defaults()).batches(storage, location, 250,
                ScanOptions.defaults())) {
            assertEquals(List.of(250, 250, 250, 250), read.map(batch -> batch.value().size()).toList());
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NONLOCAL)
    void testAFailedWriteLeavesThePreviousObjectIntact(final String name) {
        final var storage = stores.storage(name);
        final var location = stores.root(name).child("t.csv").value();
        final var writer = new CSVWriter(CSVOptions.defaults());
        assertTrue(writer.write(storage, location, rows(List.of(row("id", 0L), row("id", 1L)))).ok());
        final var failed = writer.write(storage, location, Stream.of(Result.ok(rows(List.of(row("id", 9L)))),
                Result.fail(Kind.IO, "the query failed")));
        assertEquals(Kind.IO, failed.error().kind());
        final var table = new CSVReader(CSVOptions.defaults()).read(storage, location, ScanOptions.defaults())
                .value();
        assertEquals(List.of(0L, 1L), column(table, "id"));
    }

    // Value text captured from the reference writer

    @Test
    void testAnUnwritableDestinationIsIOAndLeavesNoFile() throws IOException {
        Files.createDirectories(directory.resolve("out/inner"));
        final var result = new CSVWriter(CSVOptions.defaults()).write(local, at("out"), rows(List.of(row("id", 1L))));
        assertEquals(Kind.IO, result.error().kind());
        try (var files = Files.list(directory)) {
            assertEquals(List.of(), files.filter(path -> path.toString().endsWith(".tmp")).toList());
        }
    }

    @Test
    void testTheCSVWriterEmitsAScaledDecimal() throws IOException {
        final var ts = Field.of("ts", DataType.TIMESTAMP, false);
        final var decimal = Field.of("dec", DataType.DECIMAL, false).withDecimal(10, 2);
        final var table = Table.of("t", List.of(
                Columns.of(ts, List.of(Instant.parse("2021-03-15T10:30:15Z"))).value(),
                Columns.of(decimal, List.of(BigInteger.valueOf(12345))).value()), new Schema(List.of(ts, decimal)))
                .value();
        final var csv = write(CSVOptions.defaults(), table, "o.csv");
        assertTrue(csv.contains("123.45"));
        assertFalse(csv.contains("12345"));
        assertTrue(csv.contains("2021-03-15 10:30:15"));
    }

    /**
     * Each type's text, by {@code Text.of} and by the writer, whose pipe delimiter and no null tokens quote none.
     */
    @Test
    void testTextWritesEachTypeAsCASTASVARCHARDoes() {
        final var item = Field.of("v", DataType.DATE);
        final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                Field.of("b", DataType.STRING)));
        final var map = Field.nested("v", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING), Field.of("value", DataType.DECIMAL).withDecimal(null, 2)))));
        final var decimal = Field.of("v", DataType.DECIMAL).withDecimal(null, 2);
        final var timestamp = Field.of("v", DataType.TIMESTAMP);
        final var time = Field.of("v", DataType.TIME);
        final var members = new LinkedHashMap<String, Object>();
        members.put("a", 1L);
        members.put("b", null);
        final List<List<Object>> cases = List.of(
                List.of(BigInteger.valueOf(150), decimal, "1.50"),
                List.of(BigInteger.valueOf(-5), decimal, "-0.05"),
                List.of(Instant.parse("2024-01-02T00:00:00Z"), Field.of("v", DataType.DATE), "2024-01-02"),
                List.of(Instant.parse("0099-01-02T00:00:00Z"), Field.of("v", DataType.DATE), "0099-01-02"),
                List.of(Instant.parse("2024-01-02T03:04:05.678Z"), timestamp, "2024-01-02 03:04:05.678"),
                List.of(Instant.parse("2024-01-02T03:04:05.000001Z"), timestamp, "2024-01-02 03:04:05.000001"),
                List.of(Instant.parse("1969-12-31T23:00:00Z"), timestamp, "1969-12-31 23:00:00"),
                List.of(Duration.parse("PT1H2M3.004S"), time, "01:02:03.004"),
                List.of(Duration.ofHours(1), time, "01:00:00"),
                List.of(new byte[]{1, (byte) 0xff, 0x61, 0x5c, 0x27, 0x22}, Field.of("v", DataType.BINARY),
                        "\\x01\\xFFa\\x5C\\x27\\x22"),
                List.of(2.0, Field.of("v", DataType.FLOAT64), "2.0"),
                List.of(Double.NaN, Field.of("v", DataType.FLOAT64), "NaN"),
                List.of(true, Field.of("v", DataType.BOOLEAN), "true"),
                List.of(42L, Field.of("v", DataType.INT64), "42"),
                List.of("x", Field.of("v", DataType.STRING), "x"),
                List.of(Arrays.asList(Instant.parse("2024-01-02T00:00:00Z"), null),
                        Field.nested("v", DataType.LIST, List.of(item)), "[2024-01-02, NULL]"),
                List.of(members, struct, "{'a': 1, 'b': NULL}"),
                List.of(Map.of("k", BigInteger.valueOf(150)), map, "{k=1.50}"));
        final var options = CSVOptions.builder().delimiter("|").nulls(Set.of()).build();
        for (final var entry : cases) {
            final var field = (Field) entry.get(1);
            assertEquals(entry.get(2), Text.of(entry.getFirst(), field), entry.get(2).toString());
            assertEquals(entry.get(2), cell(options, field, entry.getFirst()), entry.get(2).toString());
        }
    }

    @Test
    void testDoublesAreWritten() {
        final var field = Field.of("f", DataType.FLOAT64);
        final Map<Double, String> cases = new HashMap<>();
        cases.put(1.0, "1.0");
        cases.put(0.5, "0.5");
        // NaN is no default null token, so it is written bare.
        cases.put(Double.NaN, "NaN");
        cases.put(Double.POSITIVE_INFINITY, "Infinity");
        cases.put(Double.NEGATIVE_INFINITY, "-Infinity");
        cases.put(-0.0, "-0.0");
        // DuckDB's shortest form: a signed two-digit exponent, from 1e16 too.
        cases.put(1e21, "1e+21");
        cases.put(1e-7, "1e-07");
        cases.put(1e20, "1e+20");
        cases.put(123456789.125, "123456789.125");
        cases.forEach((value, text) -> assertEquals(text, cell(CSVOptions.defaults(), field, value),
                String.valueOf(value)));
    }

    @Test
    void testTimestampsAreWrittenAsCASTText() {
        final var field = Field.of("t", DataType.TIMESTAMP);
        assertEquals("2024-01-01 10:00:00", cell(CSVOptions.defaults(), field,
                Instant.parse("2024-01-01T10:00:00Z")));
        assertEquals("2024-01-01 10:00:00.000123", cell(CSVOptions.defaults(), field,
                Instant.parse("2024-01-01T10:00:00.000123Z")));
        assertEquals("2024-01-01 10:00:00.005123", cell(CSVOptions.defaults(), field,
                Instant.parse("2024-01-01T10:00:00.005123Z")));
        assertEquals("0001-02-03 00:00:00", cell(CSVOptions.defaults(), field,
                Instant.parse("0001-02-03T00:00:00Z")));
        // A year outside 0 to 9999 as ISO 8601 writes it.
        assertEquals("+12345-01-01 00:00:00", cell(CSVOptions.defaults(), field,
                Instant.parse("+12345-01-01T00:00:00Z")));
        assertEquals("-0005-01-01 00:00:00", cell(CSVOptions.defaults(), field,
                Instant.parse("-0005-01-01T00:00:00Z")));
    }

    // binary and nested values as CAST text, never through toString

    @Test
    void testDatesAndTimesOfDay() {
        assertEquals("2024-03-05", cell(CSVOptions.defaults(), Field.of("d", DataType.DATE),
                Instant.parse("2024-03-05T00:00:00Z")));
        assertEquals("10:30:15", cell(CSVOptions.defaults(), Field.of("t", DataType.TIME),
                Duration.ofHours(10).plusMinutes(30).plusSeconds(15)));
    }

    @Test
    void testABinaryValueIsWrittenAsBLOBText() throws IOException {
        final var field = Field.of("b", DataType.BINARY);
        assertEquals("\\x01\\xFF", cell(CSVOptions.defaults(), field, new byte[]{1, (byte) 0xFF}));
        assertEquals("ab\\x5C\\x27\\x22 ~\\x7F", cell(CSVOptions.defaults(), field, "ab\\'\" ~\u007f".getBytes(
                StandardCharsets.US_ASCII)));
        final var bytes = Table.of("t", List.of(Columns.of(field, Arrays.asList(new byte[]{1, (byte) 0xFF},
                new byte[]{'a', ','})).value()), new Schema(List.of(field))).value();
        assertEquals("b\n\\x01\\xFF\n\"a,\"", write(CSVOptions.defaults(), bytes, "b.csv"));
        assertEquals(List.of("\\x01\\xFF", "a,"), column(back(CSVOptions.defaults(), "b.csv"), "b"));
    }

    @Test
    void testANestedValueIsWrittenAsItsCASTText() throws IOException {
        final var list = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64)));
        assertEquals("\"[1, NULL, 3]\"", cell(CSVOptions.defaults(), list, Arrays.asList(1L, null, 3L)));
        final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                Field.of("b", DataType.BINARY), Field.of("c", DataType.STRING)));
        final var members = new LinkedHashMap<String, Object>();
        members.put("a", 1L);
        members.put("b", new byte[]{(byte) 0xFF});
        members.put("c", null);
        assertEquals("\"{'a': 1, 'b': \\xFF, 'c': NULL}\"", cell(CSVOptions.defaults(), struct, members));
        final var map = Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING, false), Field.of("value", DataType.FLOAT64)))));
        final var entries = new LinkedHashMap<Object, Object>();
        entries.put("x", 1.0);
        entries.put("y", null);
        final var table = typed(map, entries);
        assertEquals("m\n\"{x=1.0, y=NULL}\"", write(CSVOptions.defaults(), table, "m.csv"));
        assertEquals(List.of("{x=1.0, y=NULL}"), column(back(CSVOptions.defaults(), "m.csv"), "m"));
    }

    // tokenized patterns

    @Test
    void testTheDecimalSeparatorAppliesToFloatsAndDecimals() {
        final var table = rows(List.of(row("b", true, "i", 5L, "f", 2.5, "s", "a,b")));
        assertEquals("b,i,f,s\ntrue,5,2.5,\"a,b\"", new CSVWriter(CSVOptions.defaults()).text(table).value());
        assertEquals("b;i;f;s\ntrue;5;2,5;a,b",
                new CSVWriter(CSVOptions.builder().decimal(",").delimiter(";").build()).text(table).value());
        final var decimal = Field.of("d", DataType.DECIMAL).withDecimal(10, 1);
        assertEquals("12,3", cell(CSVOptions.builder().decimal(",").delimiter(";").build(), decimal,
                BigInteger.valueOf(123)));
    }

    @Test
    void testAPatternIsTokenizedAsTheReaderTokenizesIt() {
        final var field = Field.of("t", DataType.TIMESTAMP);
        final var at = Instant.parse("2024-03-05T07:08:09.012Z");
        assertEquals("2024-03-05 07:08:09.012", cell(CSVOptions.builder().timestamp("yyyy-MM-dd HH:mm:ss.SSS")
                .build(), field, at));
        assertEquals("2024-03-05T07:08", cell(CSVOptions.builder().timestamp("yyyy-MM-ddTHH:mm").build(), field,
                at));
        assertEquals("5/3/24 7h", cell(CSVOptions.builder().timestamp("d/M/yy Hh").build(), field, at));
        // A run is one field at least as wide as the run.
        assertEquals("003", cell(CSVOptions.builder().date("MMM").build(), Field.of("d", DataType.DATE),
                Instant.parse("2024-03-05T00:00:00Z")));
    }

    // sinks

    @Test
    void testAPatternWrittenReadsBack() {
        final var options = CSVOptions.builder().date("dd/MM/yyyy").build();
        final var field = Field.of("d", DataType.DATE);
        final var text = new CSVWriter(options).text(typed(field, Instant.parse("2023-12-31T00:00:00Z"))).value();
        assertEquals("d\n31/12/2023", text);
        assertEquals(Instant.parse("2023-12-31T00:00:00Z"),
                new CSVReader(options).read(text, ScanOptions.defaults()).value().row(0).get("d"));
    }

    @Test
    void testAWriteToAStreamWritesTheBatchesAndAFailingStreamIsIO() {
        final var sink = new ByteArrayOutputStream();
        assertTrue(new CSVWriter(CSVOptions.defaults()).write(sink,
                Stream.of(Result.ok(rows(List.of(row("a", 1L)))), Result.ok(rows(List.of(row("a", 2L)))))).ok());
        assertEquals("a\n1\n2", sink.toString(StandardCharsets.UTF_8));
        final var broken = new OutputStream() {
            @Override
            public void write(final int b) throws IOException {
                throw new IOException("disk full");
            }
        };
        assertEquals(Kind.IO, new CSVWriter(CSVOptions.defaults()).write(broken,
                Stream.of(Result.ok(rows(List.of(row("a", 1L)))))).error().kind());
    }

    @Test
    void testWithTrimmingAValueWithSurroundingSpaceIsQuoted() {
        final var table = rows(List.of(row("v", " x "), row("v", "y")));
        assertEquals("v\n\" x \"\ny", new CSVWriter(CSVOptions.builder().trim(true).build()).text(table).value());
        assertEquals("v\n x \ny", new CSVWriter(CSVOptions.defaults()).text(table).value());
    }

    @Test
    void testAHeaderOnlyTableEndsWithTheTerminator() {
        final var empty = Table.empty("t", new Schema(List.of(Field.of("a", DataType.INT64))));
        assertEquals("a\n", new CSVWriter(CSVOptions.defaults()).text(empty).value());
    }

    // a NULL in a single-column table is a blank line, and a trailing one is closed by a terminator

    @Test
    void testAnotherEncodingIsWritten() throws IOException {
        assertTrue(new CSVWriter(CSVOptions.builder().encoding("latin1").build()).write(local, at("l.csv"),
                rows(List.of(row("name", "caf\u00e9")))).ok());
        assertEquals("name\ncaf\u00e9", new String(Files.readAllBytes(directory.resolve("l.csv")),
                StandardCharsets.ISO_8859_1));
    }

    @Test
    void testASingleColumnNULLRowRoundTripsThroughText() {
        final var writer = new CSVWriter(CSVOptions.defaults());
        final var reader = new CSVReader(CSVOptions.defaults());
        final var cases = new LinkedHashMap<String, Table>();
        cases.put("x\na\n\n", single("a", null));
        cases.put("x\na\n\nb", single("a", null, "b"));
        cases.put("x\n\n\n", single(null, null));
        cases.put("x\na\n\n\n", single("a", null, null));
        for (final var entry : cases.entrySet()) {
            final var text = writer.text(entry.getValue()).value();
            assertEquals(entry.getKey(), text);
            final var read = reader.read(text, ScanOptions.defaults()).value();
            assertEquals(column(entry.getValue(), "x"), column(read, "x"), text);
        }
    }

    @Test
    void testASingleColumnNULLRowRoundTripsThroughAFile() throws IOException {
        final var cases = List.of(single("a", null), single("a", null, "b"), single(null, null));
        for (var i = 0; i < cases.size(); i++) {
            final var name = "single" + i + ".csv";
            write(CSVOptions.defaults(), cases.get(i), name);
            assertEquals(column(cases.get(i), "x"), column(back(CSVOptions.defaults(), name), "x"));
        }
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/s.csv").value();
        final Stream<Result<Table, ErrorDetails>> batches = Stream.of(Result.ok(single("a", null)),
                Result.ok(single("b", null)));
        assertTrue(new CSVWriter(CSVOptions.defaults()).write(storage, location, batches).ok());
        final var read = new CSVReader(CSVOptions.defaults()).read(storage, location, ScanOptions.defaults());
        assertEquals(Arrays.asList("a", null, "b", null), column(read.value(), "x"));
    }
}
