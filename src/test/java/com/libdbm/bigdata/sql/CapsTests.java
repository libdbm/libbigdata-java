package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The caps on output and on materialized results: the output guard, the eager caps, and the size guards of the CSV,
 * JSON and Parquet readers the engine reads files with, streamed and whole.
 */
class CapsTests {

    private final LocalStorage storage = new LocalStorage();
    @TempDir
    Path directory;

    // n non-null int64 values 0 to n - 1 in column v
    private static Table numbers(final String name, final String column, final int n) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64, LongStream.range(0, n).boxed()
                .toList(), false))), new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    private static SQLEngine engine(final EngineOptions options, final int rows) {
        final var engine = ok(SQLEngine.open(options));
        ok(engine.register("a", numbers("a", "v", rows)));
        ok(engine.register("b", numbers("b", "v", rows)));
        return engine;
    }

    private static ScanOptions caps(final Long rows, final Long bytes) {
        return ScanOptions.builder().maxRows(rows).maxBytes(bytes).build();
    }

    private Location write(final String name, final String text) throws IOException {
        return Location.file(Files.writeString(directory.resolve(name), text).toAbsolutePath().toString());
    }

    // The output guard

    @Test
    void testCROSSJOINPastMaxOutputRowsThrows() {
        try (var engine = engine(EngineOptions.builder().maxOutputRows(50L).build(), 20)) {
            failsWith(engine.execute("SELECT a.v FROM a, b"), Kind.LIMIT);
        }
    }

    @Test
    void testCROSSJOINUnderMaxOutputRowsSucceeds() {
        try (var engine = engine(EngineOptions.builder().maxOutputRows(1000L).build(), 20)) {
            assertEquals(400, ok(engine.execute("SELECT a.v FROM a, b")).size());
        }
    }

    @Test
    void testAProductUnderTheFailClosedDefaultSucceeds() {
        try (var engine = engine(EngineOptions.defaults(), 30)) {
            assertEquals(900, ok(engine.execute("SELECT a.v FROM a, b")).size());
        }
    }

    @Test
    void testUnboundedTrueOptsOutOfTheOutputRowCap() {
        try (var engine = engine(EngineOptions.unbounded(), 30)) {
            assertEquals(900, ok(engine.execute("SELECT a.v FROM a, b")).size());
        }
    }

    @Test
    void testASetOperationIsNotHeldToMaxOutputRows() {
        // A union passes on the rows it reads.
        try (var engine = engine(EngineOptions.builder().maxOutputRows(10L).build(), 20)) {
            assertEquals(40, ok(engine.execute("SELECT v FROM a UNION ALL SELECT v FROM b")).size());
        }
    }

    // The eager caps

    @Test
    void testDefaultMaxMaterializedRowsIsASaneNonNullCap() {
        assertTrue(Limits.ROWS > 0);
    }

    @Test
    void testThrowsPastMaxRowsReturnsFullResultWhenNull() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("t", numbers("t", "id", 100)));
            failsWith(engine.execute("SELECT * FROM t", caps(10L, Limits.BYTES)), Kind.LIMIT,
                    "query result exceeds maxRows=10; pass ScanOptions.builder().maxRows(null) to allow it");
            assertEquals(100, ok(engine.execute("SELECT * FROM t", caps(null, Limits.BYTES))).size());
        }
    }

    @Test
    void testThrowsPastMaxBytesMemoryCapIndependentOfRowCount() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            ok(engine.register("t", numbers("t", "id", 100)));
            failsWith(engine.execute("SELECT * FROM t", caps(Limits.ROWS, 64L)), Kind.LIMIT,
                    "query result exceeds maxBytes=64");
            assertEquals(100, ok(engine.execute("SELECT * FROM t", caps(Limits.ROWS, null))).size());
        }
    }

    @Test
    void testEagerReadOverheadFactorIsASaneGreaterThanOneMultiplier() {
        assertTrue(Limits.OVERHEAD > 1.0);
    }

    @Test
    void testCSVMaxBytesAppliesToTheOverheadAdjustedSize() throws IOException {
        final var file = write("n.csv", "id\n" + IntStream.range(0, 1000).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n")) + "\n");
        final var reader = new CSVReader(CSVOptions.defaults());
        final var memory = ok(reader.read(storage, file, caps(Limits.ROWS, null))).memory();
        // A cap above the raw size but below the raw size times the factor is refused.
        failsWith(reader.read(storage, file, caps(Limits.ROWS, (long) (memory * 1.5))), Kind.LIMIT);
        assertEquals(1000, ok(reader.read(storage, file, caps(Limits.ROWS, memory * 3))).size());
    }

    @Test
    void testJSONLinesIsBoundedByMaxRows() throws IOException {
        final var file = write("a.jsonl", IntStream.range(0, 100).mapToObj(i -> "{\"id\":" + i + "}")
                .collect(Collectors.joining("\n")));
        final var reader = new JSONReader(JSONOptions.ndjson());
        failsWith(reader.read(storage, file, caps(10L, Limits.BYTES)), Kind.LIMIT);
        assertEquals(100, ok(reader.read(storage, file, caps(null, Limits.BYTES))).size());
    }

    @Test
    void testAPlainJSONArrayIsStreamedAndBoundedByMaxRows() throws IOException {
        final var file = write("a.json", "[" + IntStream.range(0, 100).mapToObj(i -> "{\"id\":" + i + "}")
                .collect(Collectors.joining(",")) + "]");
        final var reader = new JSONReader(JSONOptions.defaults());
        failsWith(reader.read(storage, file, caps(10L, Limits.BYTES)), Kind.LIMIT);
        assertEquals(100, ok(reader.read(storage, file, caps(null, Limits.BYTES))).size());
    }

    @Test
    void testStreamingAPlainJSONArrayRoundTripsViaReadBatches() throws IOException {
        final var file = write("b.json", "[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":\"y\"},{\"a\":3,\"b\":\"z\"}]");
        try (var batches = new JSONReader(JSONOptions.defaults()).batches(storage, file, 2, ScanOptions.defaults(),
                null)) {
            final var rows = batches.flatMap(batch -> ok(batch).rows().stream()).toList();
            assertEquals(3, rows.size());
            assertEquals(List.of(1L, 2L, 3L), rows.stream().map(row -> row.get("a")).toList());
            assertEquals("z", rows.getLast().get("b"));
        }
    }

    @Test
    void testBoundedByMaxRowsByDefaultNullReadsAll() throws IOException {
        final var file = write("a.csv", "id\n" + IntStream.range(0, 100).mapToObj(Integer::toString)
                .collect(Collectors.joining("\n")) + "\n");
        final var reader = new CSVReader(CSVOptions.defaults());
        failsWith(reader.read(storage, file, caps(10L, Limits.BYTES)), Kind.LIMIT);
        assertEquals(100, ok(reader.read(storage, file, caps(null, null))).size());
    }

    @Test
    void testCustomTerminatorByteCapStillEnforced() throws IOException {
        final var file = write("crlf.csv", "id\r\n" + IntStream.range(0, 100).mapToObj(Integer::toString)
                .collect(Collectors.joining("\r\n")) + "\r\n");
        final var reader = new CSVReader(CSVOptions.builder().terminator("\r\n").build());
        failsWith(reader.read(storage, file, caps(Limits.ROWS, 8L)), Kind.LIMIT);
        assertEquals(100, ok(reader.read(storage, file, caps(null, null))).size());
    }

    // The streaming size guard

    // A CSV batch size of 0: the stream's only element is INVALID.
    @Test
    void testCSVReadBatchesBatchSize0IsAnErrAtTheCall() throws IOException {
        final var file = write("a.csv", "id\n1\n2\n");
        try (var batches = new CSVReader(CSVOptions.defaults()).batches(storage, file, 0, ScanOptions.defaults())) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
        }
    }

    // A JSON batch size of 0; the same rule.
    @Test
    void testJSONReadBatchesBatchSize0IsAnErrAtTheCall() throws IOException {
        final var file = write("a.jsonl", "{\"id\":1}\n{\"id\":2}\n");
        try (var batches = new JSONReader(JSONOptions.ndjson()).batches(storage, file, 0, ScanOptions.defaults(),
                null)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
        }
    }

    // A Parquet batch size of 0 or less; the same rule.
    @Test
    void testParquetReadBatchesBatchSize0IsAnErrAtTheCall() {
        final var path = Location.file(CTETests.parquet(directory.resolve("a.parquet"), numbers("t", "id", 2)));
        for (final var size : List.of(0, -5)) {
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(storage, path, size,
                    ScanOptions.defaults())) {
                failsWith(batches.toList().getFirst(), Kind.INVALID);
            }
        }
    }

    // Out of core: the CSV whole-file size guard

    // rows of id and v = 2 * id
    private Location big(final int rows) throws IOException {
        return write("big.csv", "id,v\n" + IntStream.range(0, rows).mapToObj(i -> i + "," + i * 2)
                .collect(Collectors.joining("\n")) + "\n");
    }

    @Test
    void testThrowsWhenTheFileExceedsMaxFileBytes() throws IOException {
        final var file = big(5000);
        final var size = Files.size(directory.resolve("big.csv"));
        failsWith(new CSVReader(CSVOptions.builder().maxFileBytes(size / 2).build()).read(storage, file,
                ScanOptions.defaults()), Kind.LIMIT);
    }

    @Test
    void testReadsNormallyWhenMaxFileBytesIsUnsetDefault() throws IOException {
        assertEquals(100, ok(new CSVReader(CSVOptions.defaults()).read(storage, big(100), ScanOptions.defaults()))
                .size());
    }

    @Test
    void testReadsNormallyWhenUnderMaxFileBytes() throws IOException {
        assertEquals(100, ok(new CSVReader(CSVOptions.builder().maxFileBytes(1L << 20).build()).read(storage,
                big(100), ScanOptions.defaults())).size());
    }
}
