package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Values the CSV and JSON writers write as text. A year outside 0 to 9999 is written as ISO 8601 writes it
 * ({@code -0005-03-04}, {@code +10000-01-02}), and a float32 with the fewest digits that read back as it.
 */
class TextFormsTests {

    @Test
    void testAYearOutside0To9999HasOneFormInJSONAndCSV() {
        final var schema = new Schema(List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP)));
        final var table = ok(Table.rows("t", List.of(
                Map.of("d", Instant.parse("-0005-03-04T00:00:00Z"), "ts", Instant.parse("-0005-03-04T01:02:03Z")),
                Map.of("d", Instant.parse("+10000-01-02T00:00:00Z"), "ts", Instant.parse("0012-01-02T00:00:00Z"))),
                schema));
        assertEquals("[{\"d\":\"-0005-03-04\",\"ts\":\"-0005-03-04 01:02:03\"},"
                + "{\"d\":\"+10000-01-02\",\"ts\":\"0012-01-02 00:00:00\"}]",
                ok(new JSONWriter(JSONOptions.defaults()).text(table)));
        final var csv = ok(new CSVWriter(CSVOptions.defaults()).text(table));
        assertEquals("-0005-03-04,-0005-03-04 01:02:03", csv.split("\n")[1]);
        // And reads back.
        final var read = ok(new CSVReader(CSVOptions.builder().schema(table.schema()).build()).read(csv,
                ScanOptions.defaults()));
        assertEquals(List.of(Instant.parse("-0005-03-04T00:00:00Z"), Instant.parse("+10000-01-02T00:00:00Z")),
                read.column("d").value().orElseThrow().values());
    }

    @Nested
    class Float32ValuesAreWrittenWithFloat32Digits {

        private final Table table = table();

        private static Table table() {
            final var rows = Arrays.<Map<String, Object>>asList(new HashMap<>(Map.of("f", 0.1)),
                    new HashMap<>(Map.of("f", 1.5)), new HashMap<>());
            rows.get(2).put("f", null);
            return ok(Table.rows("t", rows, new Schema(List.of(Field.of("f", DataType.FLOAT32)))));
        }

        @Test
        void testInCSV() {
            final var text = ok(new CSVWriter(CSVOptions.defaults()).text(table));
            assertTrue(text.contains("0.1\n"), text);
            assertFalse(text.contains("0000001"), text);
        }

        @Test
        void testInJSON() {
            final var text = ok(new JSONWriter(JSONOptions.defaults()).text(table));
            assertTrue(text.contains("0.1"), text);
            assertFalse(text.contains("0000001"), text);
        }
    }

    /**
     * A leading U+FEFF is kept, in Parquet and Avro.
     */
    @Nested
    class ALeadingUFEFFIsKept {

        private static final String MARKED = "\uFEFFy";

        private static final MemoryStorage STORAGE = new MemoryStorage();

        private static Table table() {
            return ok(Table.rows("t", List.of(Map.of("s", MARKED))));
        }

        @Test
        void testInATable() {
            assertEquals(List.of(MARKED), table().column("s").value().orElseThrow().values());
        }

        @Test
        void testInJSON() {
            final var table = ok(new JSONReader(JSONOptions.defaults()).read("[{\"s\":\"\\ufeffy\"}]",
                    ScanOptions.defaults()));
            assertEquals(List.of(MARKED), table.column("s").value().orElseThrow().values());
        }

        @Test
        void testInParquet() {
            final var at = Location.parse("mem://test/t.parquet").value();
            ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, at, table()));
            assertEquals(List.of(MARKED), ok(new ParquetReader(ParquetOptions.defaults()).read(STORAGE, at,
                    ScanOptions.defaults())).column("s").value().orElseThrow().values());
        }

        @Test
        void testInAvro() {
            final var at = Location.parse("mem://test/t.avro").value();
            ok(new AvroWriter(AvroOptions.defaults()).write(STORAGE, at, table()));
            assertEquals(List.of(MARKED), ok(new AvroReader(AvroOptions.defaults()).read(STORAGE, at,
                    ScanOptions.defaults())).column("s").value().orElseThrow().values());
        }
    }
}
