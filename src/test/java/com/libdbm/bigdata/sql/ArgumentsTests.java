package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * Every format, lake, DataFrame and engine entry point that returns a {@link Result}, or a stream of them, reports a
 * bad batch size, a bad option or a bad argument combination as INVALID, and none throws. An Arrow batch size of 0
 * and a CSV delimiter that is empty are INVALID Errs of the calls that take them.
 */
class ArgumentsTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Table TABLE = ok(Table.rows("t", List.of(Map.of("a", 1L), Map.of("a", 2L))));

    @TempDir
    static Path directory;

    private static SQLEngine engine;

    private static Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @BeforeAll
    static void setup() {
        ok(new CSVWriter(CSVOptions.defaults()).write(LOCAL, at("t.csv"), TABLE));
        ok(new JSONWriter(JSONOptions.defaults()).write(LOCAL, at("t.json"), TABLE));
        ok(new JSONWriter(JSONOptions.builder().lines(true).build()).write(LOCAL, at("t.jsonl"), TABLE));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at("t.parquet"), TABLE));
        ok(new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, at("t.arrow"), TABLE));
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, at("t.avro"), TABLE));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, at("delta"), TABLE));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, at("iceberg"), TABLE));
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
    }

    @AfterAll
    static void teardown() {
        engine.close();
    }

    /**
     * The first element of {@code stream}, closing it.
     */
    private static <T> Result<T, ErrorDetails> first(final Stream<Result<T, ErrorDetails>> stream) {
        try (stream) {
            return stream.findFirst().orElseThrow();
        }
    }

    private static ScanOptions columns(final List<String> names) {
        return ScanOptions.builder().projection(names).build();
    }

    /**
     * The format entry points.
     */
    static List<Arguments> calls() {
        final var calls = new LinkedHashMap<String, Supplier<Result<?, ErrorDetails>>>();
        // CSV
        calls.put("CsvReader.readFile, bad delimiter", () -> new CSVReader(CSVOptions.builder().delimiter("||")
                .build()).read(LOCAL, at("t.csv"), ScanOptions.defaults()));
        calls.put("CsvReader.readString, bad quote", () -> new CSVReader(CSVOptions.builder().quote("''").build())
                .read("a\n1\n", ScanOptions.defaults()));
        calls.put("CsvReader.readBatches, batchSize 0", () -> first(new CSVReader(CSVOptions.defaults())
                .batches(LOCAL, at("t.csv"), 0, ScanOptions.defaults())));
        calls.put("DataFrameIO.readCsv, bad delimiter", () -> DataFrame.read(at("t.csv"), CSVOptions.builder()
                .delimiter(";;").build()));
        calls.put("DataFrameIO.readCsv, batchSize 0", () -> first(DataFrame.batches(at("t.csv"),
                CSVOptions.defaults(), 0)));
        calls.put("CsvReader.readBatches, bad encoding", () -> first(new CSVReader(CSVOptions.builder()
                .encoding("no-such-encoding").build()).batches(LOCAL, at("t.csv"), 10, ScanOptions.defaults())));
        calls.put("CsvWriter.writeTable, bad null sentinel", () -> new CSVWriter(CSVOptions.builder()
                .sentinel("a,b").build()).write(LOCAL, at("out_n.csv"), TABLE));
        calls.put("CsvWriter.writeFile, bad encoding", () -> new CSVWriter(CSVOptions.builder()
                .encoding("no-such-encoding").build()).write(LOCAL, at("out_e.csv"), TABLE));
        calls.put("CsvWriter.writeSink, bad escape", () -> new CSVWriter(CSVOptions.builder().escape("\\\\")
                .build()).write(new ByteArrayOutputStream(), Stream.of(Result.ok(TABLE))));
        // JSON
        calls.put("JsonReader.readFile, bad sample size", () -> new JSONReader(JSONOptions.builder().sample(0)
                .build()).read(LOCAL, at("t.json"), ScanOptions.defaults()));
        calls.put("JsonReader.readString, bad flatten depth", () -> new JSONReader(JSONOptions.builder().depth(-1)
                .build()).read("[]", ScanOptions.defaults()));
        calls.put("JsonReader.readBatches, batchSize 0", () -> first(new JSONReader(JSONOptions.defaults())
                .batches(LOCAL, at("t.jsonl"), 0, ScanOptions.defaults(), null)));
        calls.put("JsonReader.readBatches, bad record cap", () -> first(new JSONReader(JSONOptions.builder()
                .maxRecordBytes(0).build()).batches(LOCAL, at("t.jsonl"), 10, ScanOptions.defaults(), null)));
        // Parquet
        calls.put("ParquetReader.read, unknown column", () -> new ParquetReader(ParquetOptions.defaults())
                .read(LOCAL, at("t.parquet"), columns(List.of("nope"))));
        calls.put("ParquetReader.readBatches, batchSize 0", () -> first(new ParquetReader(ParquetOptions.defaults())
                .batches(LOCAL, at("t.parquet"), 0, ScanOptions.defaults())));
        calls.put("ParquetWriter.writeBatch, after close", () -> {
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, at("out_c.parquet"),
                    TABLE.schema()));
            ok(sink.close());
            return sink.write(TABLE);
        });
        // Arrow
        calls.put("ArrowReader.readBatches, batchSize 0", () -> first(new ArrowReader(ArrowOptions.defaults())
                .batches(LOCAL, at("t.arrow"), 0, ScanOptions.defaults())));
        calls.put("ArrowReader.readBatches, unknown column", () -> first(new ArrowReader(ArrowOptions.defaults())
                .batches(LOCAL, at("t.arrow"), 10, columns(List.of("nope")))));
        calls.put("ArrowWriter.writeBatches, no tables and no schema", () -> new ArrowWriter(ArrowOptions.defaults())
                .write(LOCAL, at("out_n.arrow"), null, Stream.empty()));
        calls.put("ArrowStreamWriter.add, another schema", () -> {
            final var sink = ok(new ArrowWriter(ArrowOptions.builder().stream(true).build()).open(LOCAL,
                    at("out_s.arrow"), new Schema(List.of(Field.of("b", DataType.STRING)))));
            return sink.write(TABLE);
        });
        // Avro
        calls.put("AvroReader.read, unknown column", () -> new AvroReader(AvroOptions.defaults()).read(LOCAL,
                at("t.avro"), columns(List.of("nope"))));
        calls.put("AvroReader.readBatches, batchSize 0", () -> first(new AvroReader(AvroOptions.defaults())
                .batches(LOCAL, at("t.avro"), 0, ScanOptions.defaults())));
        calls.put("AvroWriter.write, a name Avro does not allow", () -> new AvroWriter(AvroOptions.defaults())
                .write(LOCAL, at("out_a.avro"), ok(Table.rows("t", List.of(Map.of("a b", 1L))))));
        return calls.entrySet().stream().map(entry -> Arguments.of(entry.getKey(), entry.getValue())).toList();
    }

    /**
     * The lake tables, DataFrameIO and the SQL engine.
     */
    static List<Arguments> lake() {
        final var frame = DataFrame.of(TABLE);
        final var calls = new LinkedHashMap<String, Supplier<Result<?, ErrorDetails>>>();
        calls.put("DeltaTable.readBatches, batchSize 0", () -> first(new DeltaReader(DeltaOptions.defaults())
                .batches(LOCAL, at("delta"), 0, ScanOptions.defaults())));
        calls.put("DeltaTable.readBatches, unknown column", () -> first(new DeltaReader(DeltaOptions.defaults())
                .batches(LOCAL, at("delta"), 10, columns(List.of("nope")))));
        calls.put("DeltaWriter.write, unknown partition column", () -> new DeltaWriter(DeltaOptions.builder()
                .partitions(List.of("nope")).build()).write(LOCAL, at("delta2"), TABLE));
        calls.put("IcebergTable.readBatches, batchSize 0", () -> first(new IcebergReader(IcebergOptions.defaults())
                .batches(LOCAL, at("iceberg"), 0, ScanOptions.defaults())));
        calls.put("IcebergTable.readBatches, unknown column", () -> first(new IcebergReader(
                IcebergOptions.defaults()).batches(LOCAL, at("iceberg"), 10, columns(List.of("nope")))));
        calls.put("IcebergWriter.write, unknown partition column", () -> new IcebergWriter(IcebergOptions.builder()
                .partitions(List.of("nope")).build()).write(LOCAL, at("iceberg2"), TABLE));
        calls.put("IcebergWriter.expireSnapshots, retain 0", () -> new IcebergWriter(IcebergOptions.defaults())
                .expire(LOCAL, at("iceberg"), 0, null));
        calls.put("Dataset.readBatches, batchSize 0", () -> first(new DatasetReader(DatasetOptions.defaults())
                .batches(LOCAL, at("set"), 0, ScanOptions.defaults())));
        calls.put("DataFrameIO.readCsvBatches, batchSize 0", () -> first(DataFrame.batches(at("t.csv"),
                CSVOptions.defaults(), 0)));
        calls.put("DataFrameIO.readJsonBatches, batchSize 0", () -> first(DataFrame.batches(at("t.jsonl"),
                JSONOptions.defaults(), 0)));
        calls.put("DataFrameIO.readParquetBatches, batchSize 0", () -> first(DataFrame.batches(at("t.parquet"),
                ParquetOptions.defaults(), 0)));
        calls.put("DataFrameIO.readArrowBatches, batchSize 0", () -> first(DataFrame.batches(at("t.arrow"),
                ArrowOptions.defaults(), 0)));
        calls.put("DataFrameIO.readDatasetBatches, batchSize 0", () -> first(DataFrame.batches(at("set"),
                DatasetOptions.defaults(), 0)));
        calls.put("DataFrameIO.readParquet, unknown column", () -> ok(DataFrame.read(at("t.parquet"))).select(
                List.of("nope")).execute());
        calls.put("DataFrame.writeArrow, batchSize 0", () -> frame.write(at("out_f.arrow"), ArrowOptions.builder()
                .rows(0).build()));
        calls.put("DataFrame.writeArrowStream, batchSize 0", () -> frame.write(at("out_g.arrow"), ArrowOptions
                .builder().stream(true).rows(0).build()));
        calls.put("DataFrame.head, negative", () -> frame.head(-1));
        calls.put("DataFrame.tail, negative", () -> frame.tail(-1));
        calls.put("DataFrame.select, unknown column", () -> frame.select(List.of("nope")).execute());
        calls.put("SqlEngine.execute, unknown column", () -> engine.execute("SELECT nope FROM (SELECT 1 AS a) t"));
        calls.put("SqlEngine.execute, negative LIMIT", () -> engine.execute("SELECT 1 AS a LIMIT -1"));
        return calls.entrySet().stream().map(entry -> Arguments.of(entry.getKey(), entry.getValue())).toList();
    }

    @ParameterizedTest(name = "{0} is Err(invalid), not a throw")
    @MethodSource("calls")
    void testIsErrInvalidNotAThrow(final String name, final Supplier<Result<?, ErrorDetails>> call) {
        failsWith(assertDoesNotThrow(call::get, name), Kind.INVALID);
    }

    /**
     * The group's '$name is Err(invalid), not a throw'.
     */
    @ParameterizedTest(name = "{0} is Err(invalid), not a throw")
    @MethodSource("lake")
    void testLakeTablesDataFrameIOAndTheSQLEngineIsErrInvalidNotAThrow(final String name,
            final Supplier<Result<?, ErrorDetails>> call) {
        failsWith(assertDoesNotThrow(call::get, name), Kind.INVALID);
    }

    /**
     * A bad value given to a builder is an INVALID Err of the call that takes it.
     */
    @Test
    void testConstructorsAndPlainValueBuildersStillThrow() {
        failsWith(assertDoesNotThrow(() -> new ArrowWriter(ArrowOptions.builder().rows(0).build()).write(LOCAL,
                at("out_z.arrow"), TABLE)), Kind.INVALID);
        failsWith(assertDoesNotThrow(() -> new CSVWriter(CSVOptions.builder().delimiter("").build()).text(TABLE)),
                Kind.INVALID);
        ok(assertDoesNotThrow(() -> new CSVWriter(CSVOptions.builder().nulls(Set.of("")).build()).text(TABLE)));
    }
}
