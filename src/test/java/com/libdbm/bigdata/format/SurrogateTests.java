package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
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
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An unpaired UTF-16 surrogate, which UTF-8 cannot represent, is refused where text enters the column store. A string
 * column refuses one, INVALID naming the column and the row; a JSON escape of one and CSV text holding one are
 * CORRUPT. Text nested in a list or map is not checked when the column is built, so the Parquet, CSV, JSON and Arrow
 * writers check it: INVALID with the column's message, no file left behind.
 */
class SurrogateTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String LONE = "a\ud800b";

    private static final String PAIR = "a\ud83d\ude00b";

    private static final String MESSAGE = "Column \"s\" value at index 1 holds an unpaired UTF-16 surrogate, "
            + "which UTF-8 cannot represent";

    @TempDir
    Path directory;

    /**
     * A list column {@code s} whose second row holds a lone low surrogate inside its text.
     */
    private static Table nested() {
        final var values = new ArrayList<Object>();
        values.add(List.of("fine"));
        values.add(List.of("x", "c\udc00"));
        final var field = Field.nested("s", DataType.LIST, List.of(Field.of("element", DataType.STRING)));
        final List<Column> columns = List.of(ok(ListColumn.of("s", DataType.LIST, values)));
        return ok(Table.of("t", columns, ok(Schema.of(List.of(field)))));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private void refused(final Result<?, ErrorDetails> result, final String name) {
        failsWith(result, Kind.INVALID, MESSAGE);
        assertFalse(Files.exists(directory.resolve(name)), name);
    }

    @Test
    void testTheParquetWriterRefusesAnUnpairedSurrogate() {
        refused(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at("n.parquet"), nested()), "n.parquet");
    }

    @Test
    void testTheCSVWriterRefusesAnUnpairedSurrogate() {
        final var writer = new CSVWriter(CSVOptions.defaults());
        refused(writer.text(nested()), "none");
        refused(writer.write(LOCAL, at("n.csv"), Stream.of(Result.ok(nested()))), "n.csv");
    }

    @Test
    void testTheJSONWriterRefusesAnUnpairedSurrogate() {
        final var writer = new JSONWriter(JSONOptions.defaults());
        refused(writer.text(nested()), "none");
        refused(writer.write(LOCAL, at("n.json"), nested()), "n.json");
    }

    @Test
    void testTheArrowWriterRefusesAnUnpairedSurrogate() {
        final var writer = new ArrowWriter(ArrowOptions.defaults());
        refused(writer.bytes(nested()), "none");
        refused(writer.write(LOCAL, at("n.arrow"), nested()), "n.arrow");
    }

    @Test
    void testAColumnOfValuesRefusesAnUnpairedSurrogate() {
        for (final var text : List.of(LONE, "\udc00", "x\ud83d")) {
            final var error = failsWith(Table.rows("t", List.of(Map.of("s", text))), Kind.INVALID);
            assertTrue(error.message().contains("\"s\"") && error.message().contains("unpaired"), error.message());
        }
        failsWith(ListColumn.of("s", DataType.STRING, List.of("fine", LONE)), Kind.INVALID, MESSAGE);
    }

    @Test
    void testASurrogatePairIsKeptAndWrittenByEveryWriter() {
        final var table = ok(Table.rows("t", List.of(Map.of("s", PAIR))));
        assertEquals(List.of(PAIR), table.column("s").value().orElseThrow().values());
        final var schema = table.schema();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at("t.parquet"), table));
        ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, at("t.csv"), Stream.of(Result.ok(table))));
        ok(new JSONWriter(JSONOptions.defaults()).write(LOCAL, at("t.json"), table));
        ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, at("t.arrow"), table));
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, at("t.avro"), table));
        final var scan = ScanOptions.defaults();
        for (final var read : List.of(
                new ParquetReader(ParquetOptions.defaults()).read(LOCAL, at("t.parquet"), scan),
                new CSVReader(CSVOptions.defaults()).read(LOCAL, at("t.csv"), scan),
                new JSONReader(JSONOptions.defaults()).read(LOCAL, at("t.json"), scan),
                new ArrowReader(ArrowOptions.defaults()).read(LOCAL, at("t.arrow"), scan),
                new AvroReader(AvroOptions.defaults()).read(LOCAL, at("t.avro"), scan))) {
            assertEquals(List.of(PAIR), ok(read).column("s").value().orElseThrow().values(), schema.toString());
        }
    }

    @Test
    void testCSVTextHoldingAnUnpairedSurrogateIsAnError() {
        failsWith(new CSVReader(CSVOptions.defaults()).read("s\n" + LONE + "\n", ScanOptions.defaults()),
                Kind.CORRUPT, "Column \"s\" value at index 0 holds an unpaired UTF-16 surrogate, which UTF-8 cannot "
                        + "represent");
    }

    @Nested
    class JSON {

        @Test
        void testAnEscapedUnpairedSurrogateIsCorrupt() {
            final var reader = new JSONReader(JSONOptions.defaults());
            failsWith(reader.read("[{\"s\":\"a\\ud800b\"}]", ScanOptions.defaults()), Kind.CORRUPT,
                    "JSON string \"a\\ud800b\" holds an unpaired UTF-16 surrogate");
            failsWith(reader.read("[{\"s\":\"\\uDC00\"}]", ScanOptions.defaults()), Kind.CORRUPT,
                    "JSON string \"\\udc00\" holds an unpaired UTF-16 surrogate");
            failsWith(reader.read("[{\"a\\ud800\":1}]", ScanOptions.defaults()), Kind.CORRUPT,
                    "JSON string \"a\\ud800\" holds an unpaired UTF-16 surrogate");
            final var lines = new JSONReader(JSONOptions.builder().lines(true).build());
            failsWith(lines.read("{\"s\":\"x\"}\n{\"s\":\"a\\ud800b\"}\n", ScanOptions.defaults()), Kind.CORRUPT,
                    "Invalid JSON on line 2: JSON string \"a\\ud800b\" holds an unpaired UTF-16 surrogate");
        }

        @Test
        void testAnEscapedPairReadsAsItsCharacter() {
            final var table = ok(new JSONReader(JSONOptions.defaults()).read("[{\"s\":\"a\\ud83d\\ude00b\"}]",
                    ScanOptions.defaults()));
            assertEquals(List.of(PAIR), table.column("s").value().orElseThrow().values());
        }
    }
}
