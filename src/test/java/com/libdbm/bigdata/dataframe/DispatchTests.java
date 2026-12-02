package com.libdbm.bigdata.dataframe;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.Sink;
import com.libdbm.bigdata.scan.Source;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Tests that {@code DataFrame.read}, {@code batches} and {@code write} choose the format by the options record, and
 * refuse options of no format of the library. Each format's own read is tested by its IO tests ({@code IOTests},
 * {@code ParquetIOTests}, {@code AvroIOTests}, {@code ArrowIOTests}, {@code DeltaIOTests}, {@code IcebergIOTests},
 * {@code DatasetTests}), which all go through the one {@code read} and {@code batches}.
 */
class DispatchTests {

    private static final String MESSAGE = "No format of this library reads with "
            + "com.libdbm.bigdata.dataframe.DispatchTests$Foreign";
    @TempDir
    private Path directory;

    /**
     * Two frames of three rows in all.
     */
    private static Stream<Result<DataFrame, ErrorDetails>> frames() {
        return Stream.of(DataFrame.rows(List.of(Map.of("id", 1L), Map.of("id", 2L))),
                DataFrame.rows(List.of(Map.of("id", 3L))));
    }

    @Test
    void testOptionsOfNoFormatAreUnsupportedForARead() {
        failsWith(DataFrame.read(new MemoryStorage(), Location.file("/a"), new Foreign(), ScanOptions.defaults()),
                Kind.UNSUPPORTED, MESSAGE);
    }

    @Test
    void testOptionsOfNoFormatAreUnsupportedAsTheOnlyBatch() {
        try (var batches = DataFrame.batches(new MemoryStorage(), Location.file("/a"), new Foreign(), 10,
                ScanOptions.defaults())) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.UNSUPPORTED, MESSAGE);
        }
    }

    @Test
    void testAWriteOfOptionsOfNoFormatIsUnsupported() {
        final var frame = ok(DataFrame.rows(List.of(Map.of("id", 1L))));
        failsWith(frame.write(new MemoryStorage(), Location.file("/a"), new Foreign()), Kind.UNSUPPORTED,
                "No format of this library writes with com.libdbm.bigdata.dataframe.DispatchTests$Foreign");
    }

    @Test
    void testAStreamOfFramesIsWrittenInEveryWriterFormat() {
        final var storage = new LocalStorage();
        final List<Map.Entry<String, Sink<?>>> sinks = List.of(Map.entry("f.csv", CSVOptions.defaults()),
                Map.entry("f.json", JSONOptions.defaults()), Map.entry("f.parquet", ParquetOptions.defaults()),
                Map.entry("f.avro", AvroOptions.defaults()), Map.entry("f.arrow", ArrowOptions.defaults()),
                Map.entry("f.arrows", ArrowOptions.defaults()), Map.entry("delta", DeltaOptions.defaults()),
                Map.entry("iceberg", IcebergOptions.defaults()));
        for (final var sink : sinks) {
            final var location = Location.file(directory.resolve(sink.getKey()).toString());
            ok(DataFrame.write(storage, location, frames(), sink.getValue()));
            final var source = (Source) sink.getValue();
            final var read = ok(ok(DataFrame.read(storage, location, source, ScanOptions.defaults())).execute());
            assertEquals(3, read.size(), sink.getKey());
        }
    }

    @Test
    void testATableGivenNoFrameIsInvalid() {
        final var location = Location.file(directory.resolve("empty").toString());
        failsWith(DataFrame.write(new LocalStorage(), location, Stream.empty(), DeltaOptions.defaults()),
                Kind.INVALID, "Nothing to write: no batch gives the table's schema");
    }

    @Test
    void testTextIsReadAndWrittenThroughAMemoryStorage() {
        final var memory = new MemoryStorage();
        final var in = Location.parse("mem://text/in.csv").value();
        final var out = Location.parse("mem://text/out.json").value();
        ok(memory.put(in, "id,name\n1,oslo\n2,rome\n"));
        final var frame = ok(DataFrame.read(memory, in, CSVOptions.defaults(), ScanOptions.defaults()));
        ok(frame.filter("id > 1").write(memory, out, JSONOptions.defaults()));
        assertEquals("[{\"id\":2,\"name\":\"rome\"}]", ok(memory.text(out)).strip());
    }

    @Test
    void testCSVAndJSONTextOfAFrameAreTheWritersDefaults() {
        final var frame = ok(DataFrame.rows(List.of(Map.of("id", 1L))));
        assertEquals("id\n1", ok(frame.csv()));
        assertEquals("[{\"id\":1}]", ok(frame.json()));
    }

    @Test
    void testCSVAndJSONTextAreReadAsTheReadersReadThem() {
        final var csv = ok(DataFrame.csv("id;name\n1;oslo\n2;rome\n", CSVOptions.builder().delimiter(";").build()));
        assertEquals(List.of(Map.of("id", 2L, "name", "rome")), ok(csv.filter("id > 1").rows()));
        final var json = ok(DataFrame.json("{\"id\":1}\n{\"id\":2}\n", JSONOptions.ndjson()));
        assertEquals(2L, ok(json.count()));
        failsWith(DataFrame.csv("a\n1\n", CSVOptions.builder().delimiter(";;").build()), Kind.INVALID,
                "CSVOptions.delimiter must be exactly one character (got \";;\")");
        failsWith(DataFrame.json("[]", JSONOptions.builder().sample(0).build()), Kind.INVALID,
                "JSONOptions.sample must be at least 1 (got 0)");
    }

    private record Foreign() implements Source, Sink<Void> {

        @Override
        public Result<Void, ErrorDetails> check() {
            return Result.ok(null);
        }
    }
}
