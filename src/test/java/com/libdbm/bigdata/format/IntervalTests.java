package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An interval column in each format's writer: written, or refused as an Err naming it, never a throw. Parquet, Delta
 * and Iceberg write it.
 */
class IntervalTests {

    private static final LocalStorage LOCAL = new LocalStorage();
    private final Table table = ok(Table.rows("t", List.of(Map.of("x", new Interval(1, -2, 3)))));
    @TempDir
    private Path directory;

    private Location file(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @Test
    void testArrowWritesItAndRefusesMicrosPastItsNanoseconds() {
        ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, file("t.arrow"), table));
        final var wide = ok(Table.rows("t", List.of(Map.of("x", new Interval(0, 0, 9_223_372_036_854_776L)))));
        failsWith(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, file("w.arrow"), wide), Kind.CORRUPT,
                "The interval 2562047:47:16.854776 does not fit Arrow");
        ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, file("n.arrow"), ok(Table.rows("t",
                List.of(Map.of("x", new Interval(0, 0, -9_223_372_036_854_775L)))))));
    }

    @Test
    void testParquetAndIcebergWriteIt() {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, file("t.parquet"), table));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, file("i"), table));
    }

    @Test
    void testAvroRefusesItAndDeltaWritesIt() {
        failsWith(new AvroWriter(AvroOptions.defaults()).write(LOCAL, file("t.avro"), table), Kind.INVALID,
                "Column x is interval, which Avro cannot hold");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, file("d"), table));
    }

    @Test
    void testCSVAndJSONWriteItsTextAndReadItBackAsText() throws IOException {
        ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, file("t.csv"), table));
        ok(new JSONWriter(JSONOptions.defaults()).write(LOCAL, file("t.json"), table));
        assertEquals("x\n1 month -2 days 00:00:00.000003", Files.readString(directory.resolve("t.csv"),
                StandardCharsets.UTF_8));
        assertEquals("[{\"x\":\"1 month -2 days 00:00:00.000003\"}]", Files.readString(directory.resolve("t.json"),
                StandardCharsets.UTF_8));
        // Each reader infers the text a VARCHAR, which a CAST makes an interval again.
        final var text = "1 month -2 days 00:00:00.000003";
        for (final var read : List.of(
                new CSVReader(CSVOptions.defaults()).read(LOCAL, file("t.csv"), ScanOptions.defaults()),
                new JSONReader(JSONOptions.defaults()).read(LOCAL, file("t.json"), ScanOptions.defaults()))) {
            final var back = ok(read);
            assertEquals(DataType.STRING, back.schema().fields().getFirst().type());
            assertEquals(text, back.column(0).value(0));
        }
        // An INTERVAL schema is refused: CSV before reading, JSON at the value (INVALID, as the JSON reader says for
        // every type a pinned schema's value does not hold).
        final var schema = new Schema(List.of(Field.of("x", DataType.INTERVAL)));
        failsWith(new CSVReader(CSVOptions.builder().schema(schema).build()).read(LOCAL, file("t.csv"),
                ScanOptions.defaults()), Kind.INVALID, "A CSV column cannot be interval");
        final var batches = new JSONReader(JSONOptions.defaults()).batches(LOCAL, file("t.json"), 10,
                ScanOptions.defaults(), schema).toList();
        failsWith(batches.getLast(), Kind.INVALID, "Column \"x\" is interval but the value " + text
                + " is a String");
    }
}
