package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVScan;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONScan;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CSV and JSON infer dates, timestamps and (in CSV) times as DuckDB infers them, in a read and in a written table. A
 * zoned timestamp is its UTC instant, a date that names no day stays text, and a column mixing dates and timestamps
 * is text.
 */
class TemporalTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String FIXTURES = "src/test/resources/com/libdbm/bigdata/format/infer/";

    @TempDir
    private Path directory;

    private static Map<String, DataType> types(final Table table) {
        final var types = new LinkedHashMap<String, DataType>();
        table.schema().fields().forEach(field -> types.put(field.name(), field.type()));
        return types;
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    private static Table csv(final String text) {
        return ok(new CSVReader(CSVOptions.defaults()).read(text, ScanOptions.defaults()));
    }

    private static Instant at(final String text) {
        return Instant.parse(text);
    }

    private static Table first(final JSONReader reader, final Location location) {
        try (var batches = reader.batches(LOCAL, location, 100, ScanOptions.defaults(), null)) {
            return ok(batches.findFirst().orElseThrow());
        }
    }

    private Location file(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Test
    void testCSVInfersDatesAndTimestampsAZonedOneAtItsInstant() {
        final var table = ok(new CSVReader(CSVOptions.defaults()).read(LOCAL,
                Location.file(FIXTURES + "temporal.csv"), ScanOptions.defaults()));
        final var expected = new LinkedHashMap<String, DataType>();
        expected.put("d", DataType.DATE);
        expected.put("ts", DataType.TIMESTAMP);
        expected.put("tz", DataType.TIMESTAMP);
        expected.put("n", DataType.FLOAT64);
        expected.put("s", DataType.STRING);
        // 2024-02-30 names no day: the column stays text.
        expected.put("bad", DataType.STRING);
        assertEquals(expected, types(table));
        assertEquals(List.of(at("2024-01-02T00:00:00Z"), at("2024-02-03T00:00:00Z")), values(table, "d"));
        assertEquals(List.of(at("2024-01-02T03:04:05Z"), at("2024-02-03T02:05:06Z")), values(table, "tz"));
        assertEquals(at("2024-02-03T04:05:06.123456Z"), values(table, "ts").getLast());
    }

    @Test
    void testAConfiguredFormatStillDecides() {
        final var table = ok(new CSVReader(CSVOptions.builder().date("dd/MM/yyyy").build())
                .read("d,e\n02/01/2024,2024-01-02\n", ScanOptions.defaults()));
        assertEquals(Map.of("d", DataType.DATE, "e", DataType.STRING), types(table));
    }

    @Test
    void testJSONInfersDatesAndTimestampsOnEveryReadPath() {
        final var location = Location.file(FIXTURES + "temporal.jsonl");
        final var expected = new LinkedHashMap<String, DataType>();
        expected.put("d", DataType.DATE);
        expected.put("ts", DataType.TIMESTAMP);
        expected.put("tz", DataType.TIMESTAMP);
        expected.put("s", DataType.STRING);
        expected.put("bad", DataType.STRING);
        final var reader = new JSONReader(JSONOptions.defaults());
        final var whole = ok(reader.read(LOCAL, location, ScanOptions.defaults()));
        assertEquals(expected, types(whole));
        assertEquals(expected, types(first(reader, location)));
        assertEquals(List.of(at("2024-01-02T03:04:05Z"), at("2024-02-03T04:05:06Z")), values(whole, "ts"));
        // A column of dates and timestamps together is text, as DuckDB reads it.
        final var mixed = ok(reader.read("[{\"t\":\"2024-01-02\"},{\"t\":\"2024-01-03 04:05:06\"}]",
                ScanOptions.defaults()));
        assertEquals(Map.of("t", DataType.STRING), types(mixed));
    }

    @Test
    void testAWrittenTableReadsBackWithItsTemporalTypes() {
        final var schema = new Schema(List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP)));
        final var second = new HashMap<String, Object>();
        second.put("d", null);
        second.put("ts", at("1999-12-31T23:59:59Z"));
        final var table = ok(Table.rows("t", List.of(Map.of("d", at("2024-01-02T00:00:00Z"), "ts",
                at("2024-01-02T03:04:05.000006Z")), second), schema));
        ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, file("t.csv"), table));
        ok(new JSONWriter(JSONOptions.defaults()).write(LOCAL, file("t.json"), table));
        ok(new JSONWriter(JSONOptions.ndjson()).write(LOCAL, file("t.jsonl"), table));
        final var json = new JSONReader(JSONOptions.defaults());
        for (final var back : List.of(
                ok(new CSVReader(CSVOptions.defaults()).read(LOCAL, file("t.csv"), ScanOptions.defaults())),
                ok(json.read(LOCAL, file("t.json"), ScanOptions.defaults())),
                ok(json.read(LOCAL, file("t.jsonl"), ScanOptions.defaults())))) {
            assertEquals(Map.of("d", DataType.DATE, "ts", DataType.TIMESTAMP), types(back));
            assertEquals(table.rows(), back.rows());
        }
    }

    @Test
    void testATimeOfDayIsATIME() {
        final var table = csv("t\n12:30:00\n01:02:03.5\n23:59\n");
        assertEquals(DataType.TIME, types(table).get("t"));
        assertEquals(List.of(Duration.ofHours(12).plusMinutes(30), Duration.ofHours(1).plusMinutes(2).plusSeconds(3)
                .plusMillis(500), Duration.ofHours(23).plusMinutes(59)), values(table, "t"));
    }

    @Test
    void testAWrittenTIMEColumnReadsBackAsATIME() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("t", DataType.TIME)));
        final var second = new HashMap<String, Object>();
        second.put("id", 2L);
        second.put("t", null);
        final var table = ok(Table.rows("t", List.of(Map.of("id", 1L, "t", Duration.ofHours(1).plusNanos(5_000)),
                second), schema));
        final var back = csv(ok(new CSVWriter(CSVOptions.defaults()).text(table)));
        assertEquals(DataType.TIME, types(back).get("t"));
        assertEquals(values(table, "t"), values(back, "t"));
    }

    @Test
    void testAMixOfDatesAndTimestampsIsText() {
        assertEquals(DataType.STRING, types(csv("x\n2024-01-01\n2024-01-01 10:00:00\n")).get("x"));
    }

    // The forms DuckDB and this library infer and those they leave as text, and the other read paths.

    @Test
    void testATimestampTakesAFractionOfUpToNineDigitsAndAnyOffsetForm() {
        final var table = csv("a,b\n2024-01-02 03:04:05.123456789,2024-01-02T03:04:05+0530\n"
                + "2024-01-02T03:04:05.5,2024-01-02T03:04:05-02\n");
        assertEquals(Map.of("a", DataType.TIMESTAMP, "b", DataType.TIMESTAMP), types(table));
        assertEquals(List.of(at("2024-01-02T03:04:05.123456Z"), at("2024-01-02T03:04:05.5Z")), values(table, "a"));
        assertEquals(List.of(at("2024-01-01T21:34:05Z"), at("2024-01-02T05:04:05Z")), values(table, "b"));
    }

    @Test
    void testTextNearATemporalFormStaysText() {
        for (final var text : List.of("2024-01-02 25:04:05", "10000-01-02", " 2024-01-02", "2024-1-2",
                "2024-01-02 03:04", "24:00:00", "1:02:03", "01:02:03.1234567", "12:60")) {
            assertEquals(DataType.STRING, types(csv("x\n" + text + "\n")).get("x"), text);
        }
    }

    @Test
    void testAnEmptyCellIsANullDateOrTime() {
        final var table = csv("d,t\n2024-01-02,12:00\n,\n");
        assertEquals(Map.of("d", DataType.DATE, "t", DataType.TIME), types(table));
        assertEquals(Arrays.asList(at("2024-01-02T00:00:00Z"), null), values(table, "d"));
        assertEquals(Arrays.asList(Duration.ofHours(12), null), values(table, "t"));
    }

    @Test
    void testEveryCSVReadPathInfersTheSameTypes() {
        final var location = Location.file(FIXTURES + "temporal.csv");
        final var whole = types(ok(new CSVReader(CSVOptions.defaults()).read(LOCAL, location,
                ScanOptions.defaults())));
        final var batched = new ArrayList<Map<String, DataType>>();
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(LOCAL, location, 1, ScanOptions.defaults())) {
            batches.forEach(batch -> batched.add(types(ok(batch))));
        }
        assertEquals(List.of(whole, whole), batched);
        final var scan = CSVScan.builder(LOCAL, location).build();
        assertEquals(whole, types(ok(scan.read(ScanOptions.defaults()))));
    }

    @Test
    void testAJSONScanAndAJSONArrayInferTheTemporalTypes() {
        final var location = Location.file(FIXTURES + "temporal.jsonl");
        final var scan = JSONScan.of(LOCAL, location, JSONOptions.defaults());
        final var read = ok(scan.read(ScanOptions.defaults()));
        assertEquals(DataType.DATE, types(read).get("d"));
        assertEquals(DataType.TIMESTAMP, ok(scan.schema()).orElseThrow().field("tz").orElseThrow().type());
        final var array = ok(new JSONReader(JSONOptions.defaults()).read(
                "[{\"d\":\"2024-01-02\",\"tz\":\"2024-01-02T03:04:05+02:00\"},{\"d\":null,\"tz\":null}]",
                ScanOptions.defaults()));
        assertEquals(Map.of("d", DataType.DATE, "tz", DataType.TIMESTAMP), types(array));
        assertEquals(Arrays.asList(at("2024-01-02T00:00:00Z"), null), values(array, "d"));
        assertEquals(Arrays.asList(at("2024-01-02T01:04:05Z"), null), values(array, "tz"));
    }

    @Test
    void testJSONLeavesATimeOfDayAndTextBesideANumberAsText() {
        // The JSON reader infers dates and timestamps only, not a TIME (DuckDB's read_json infers TIME too).
        final var table = ok(new JSONReader(JSONOptions.defaults()).read(
                "[{\"t\":\"12:30:00\",\"m\":\"2024-01-02\"},{\"t\":\"01:02:03\",\"m\":5}]", ScanOptions.defaults()));
        assertEquals(Map.of("t", DataType.STRING, "m", DataType.STRING), types(table));
    }

    @Test
    void testAStreamedValueThatNamesNoMomentIsSCHEMA() {
        final var location = file("late.jsonl");
        ok(LOCAL.publish(location, "{\"d\":\"2024-01-02\"}\n{\"d\":\"soon\"}\n".getBytes(StandardCharsets.UTF_8)));
        final var reader = new JSONReader(JSONOptions.builder().sample(1).build());
        try (var batches = reader.batches(LOCAL, location, 1, ScanOptions.defaults(), null)) {
            final var all = batches.toList();
            assertEquals(List.of(at("2024-01-02T00:00:00Z")), values(ok(all.getFirst()), "d"));
            final var error = failsWith(all.getLast(), Kind.SCHEMA);
            assertTrue(error.message().contains("column \"d\" is date"), error.message());
        }
    }
}
