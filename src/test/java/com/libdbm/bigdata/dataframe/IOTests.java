package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFilter;
import com.libdbm.bigdata.sql.internal.physical.PhysicalLimit;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The file entry points of the DataFrame: a lazy file source, IO through every storage (Delta and Iceberg tables,
 * Parquet and a dataset, Arrow files and streams), dataset batches, the options each reader takes (caps, time travel,
 * batch sizes), CSV projection and pushdown under the caps, type inference over all rows, and a writer's failures
 * reported as an Err.
 */
class IOTests {

    @RegisterExtension
    final Stores stores = new Stores();
    private final LocalStorage local = new LocalStorage();
    private final DataFrame frame = DataFrame.of(ok(Table.rows("t", List.of(row("id", 1L, "name", "a"),
            row("id", 2L, "name", "b")))));
    @TempDir
    private Path directory;

    private static List<Object> values(final Table table, final String column) {
        return table.column(column).value().orElseThrow().values();
    }

    private static ScanOptions rows(final Long cap) {
        return ScanOptions.builder().maxRows(cap).build();
    }

    /**
     * Each frame of {@code frames}, executed, and its rows.
     */
    private static List<Map<String, Object>> collect(final Stream<Result<DataFrame, ErrorDetails>> frames) {
        try (frames) {
            final var rows = new ArrayList<Map<String, Object>>();
            frames.forEach(frame -> rows.addAll(ok(ok(frame).execute()).rows()));
            return rows;
        }
    }

    /**
     * The streaming file scan at the bottom of a chain of projections, filters and limits, or null.
     */
    private static PhysicalFileScan scan(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalFileScan found -> found;
            case PhysicalProjection projection -> scan(projection.input());
            case PhysicalFilter filter -> scan(filter.input());
            case PhysicalLimit limit -> scan(limit.input());
            default -> null;
        };
    }

    private static List<Object> ids(final Result<DataFrame, ErrorDetails> read) {
        final var ids = new ArrayList<>(values(ok(ok(read).execute()), "id"));
        ids.sort(null);
        return ids;
    }

    // DataFrame IO through Storage

    private static Table cities() {
        return ok(Table.rows("t", List.of(row("id", 1L, "city", "oslo", "n", 10L),
                row("id", 2L, "city", "rome", "n", 20L), row("id", 3L, "city", "oslo", "n", 30L))));
    }

    /**
     * The one element of {@code batches}, which must be an Err of kind INVALID with {@code message}.
     */
    private static void invalid(final Stream<Result<DataFrame, ErrorDetails>> batches, final String message) {
        try (batches) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID, message);
        }
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private Location write(final String name, final String text) throws IOException {
        Files.writeString(directory.resolve(name), text);
        return at(name);
    }

    private Store store(final String name) {
        return new Store(stores.storage(name), stores.root(name));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testCSVRoundTrips(final String name) {
        final var store = store(name);
        ok(frame.write(store.storage(), store.at("t.csv"), CSVOptions.defaults()));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.csv"), CSVOptions.defaults(),
                ScanOptions.defaults())));
        // A maxFileBytes ceiling takes the eager whole-file read.
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.csv"),
                CSVOptions.builder().maxFileBytes(1L << 20).build(), ScanOptions.defaults())));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testJSONAndJSONLinesRoundTrip(final String name) {
        final var store = store(name);
        ok(frame.write(store.storage(), store.at("t.json"), JSONOptions.defaults()));
        ok(frame.write(store.storage(), store.at("t.jsonl"), JSONOptions.ndjson()));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.json"), JSONOptions.defaults(),
                ScanOptions.defaults())));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.jsonl"), JSONOptions.ndjson(),
                ScanOptions.defaults())));
    }

    // ParquetIOTests.testAFrameWritesAndReadsParquetThroughStorage is the Parquet half on memory storage; here both
    // halves run on every store.
    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testParquetAndADatasetRoundTrip(final String name) {
        final var store = store(name);
        ok(frame.write(store.storage(), store.at("d/p.parquet"), ParquetOptions.defaults()));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("d/p.parquet"))));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("d"), DatasetOptions.defaults(),
                ScanOptions.defaults())));
    }

    // Dataset batches yield frames like the other batch readers.
    @Test
    void testReadDatasetBatchesYieldsDataFramesLikeTheOtherBatchReaders() throws IOException {
        Files.createDirectories(directory.resolve("d"));
        ok(frame.write(at("d/a.parquet"), ParquetOptions.defaults()));
        try (var frames = DataFrame.batches(at("d"), DatasetOptions.defaults(), 10_000)) {
            final var all = frames.toList();
            assertEquals(1, all.size());
            assertInstanceOf(DataFrame.class, ok(all.getFirst()));
        }
    }

    // A write to a .arrows location writes the stream format, and a read finds the format by its magic.
    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testArrowFilesAndStreamsRoundTrip(final String name) {
        final var store = store(name);
        ok(frame.write(store.storage(), store.at("t.arrow"), ArrowOptions.defaults()));
        ok(frame.write(store.storage(), store.at("s.arrows"), ArrowOptions.defaults()));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.arrow"),
                ArrowOptions.defaults(), ScanOptions.defaults())));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("s.arrows"),
                ArrowOptions.defaults(), ScanOptions.defaults())));
        // A plain read of t.arrow, the format and the extension both found.
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("t.arrow"))));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testDeltaAndIcebergTablesRoundTrip(final String name) {
        final var store = store(name);
        ok(frame.write(store.storage(), store.at("delta"), DeltaOptions.defaults()));
        ok(frame.write(store.storage(), store.at("iceberg"), IcebergOptions.defaults()));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("delta"), DeltaOptions.defaults(),
                ScanOptions.defaults())));
        assertEquals(List.of(1L, 2L), ids(DataFrame.read(store.storage(), store.at("iceberg"),
                IcebergOptions.defaults(), ScanOptions.defaults())));
    }

    @Test
    void testALocationOfAnotherSchemeThanTheStorageIsInvalid() {
        failsWith(DataFrame.read(Location.parse("mem://lake/t.parquet").value(), ParquetOptions.defaults()),
                Kind.INVALID);
        failsWith(DataFrame.read(new MemoryStorage(), Location.file("/tmp/t.csv"), CSVOptions.defaults(),
                ScanOptions.defaults()), Kind.INVALID);
    }

    // The options each reader takes

    private Location csv() throws IOException {
        return write("t.csv", "id,city,n\n1,oslo,10\n2,rome,20\n3,oslo,30\n");
    }

    @Test
    void testFormatOptionsAndCapsAreNamedEverywhere() throws IOException {
        final var path = csv();
        final var options = CSVOptions.builder().header(true).build();
        assertEquals(3, ok(ok(DataFrame.read(path, options)).execute()).size());
        final var text = DataFrame.of(ok(new CSVReader(options).read("a\n1\n", ScanOptions.defaults())));
        final var writer = new CSVWriter(options);
        assertTrue(ok(text.execute(rows(10L), EngineOptions.defaults()).then(writer::text)).contains("a"));
        failsWith(text.execute(rows(0L), EngineOptions.defaults()).then(writer::text), Kind.LIMIT);
        ok(text.write(at("out.csv"), options));
        final var json = DataFrame.of(cities());
        ok(json.write(at("t.json"), JSONOptions.defaults()));
        ok(json.write(at("t.jsonl"), JSONOptions.ndjson()));
        final var executed = json.execute(rows(10L), EngineOptions.defaults());
        assertTrue(ok(executed.then(new JSONWriter(JSONOptions.defaults())::text)).contains("oslo"));
        assertTrue(ok(executed.then(new JSONWriter(JSONOptions.ndjson())::text)).contains("rome"));
        ok(DataFrame.read(at("t.json"), JSONOptions.defaults()));
    }

    // The extension chooses the format, so the stream is s.arrows.
    @Test
    void testEveryReaderTakesTheCaps() {
        final var frame = DataFrame.of(cities());
        ok(frame.write(at("t.json"), JSONOptions.defaults()));
        ok(frame.write(at("t.jsonl"), JSONOptions.ndjson()));
        ok(frame.write(at("t.arrow"), ArrowOptions.defaults()));
        ok(frame.write(at("s.arrows"), ArrowOptions.defaults()));
        // A lazy reader's caps bound the frame's result, so its terminal fails; an eager one fails at the call.
        final List<Supplier<Result<DataFrame, ErrorDetails>>> reads = List.of(
                () -> DataFrame.read(local, at("t.json"), JSONOptions.defaults(), rows(1L)),
                () -> DataFrame.read(local, at("t.jsonl"), JSONOptions.ndjson(), rows(1L)),
                () -> DataFrame.read(local, at("t.arrow"), ArrowOptions.defaults(), rows(1L)),
                () -> DataFrame.read(local, at("s.arrows"), ArrowOptions.defaults(), rows(1L)),
                () -> new CSVReader(CSVOptions.defaults()).read("a\n1\n2\n", rows(1L)).map(DataFrame::of),
                () -> new JSONReader(JSONOptions.defaults()).read("[{\"a\":1},{\"a\":2}]", rows(1L))
                        .map(DataFrame::of),
                () -> new JSONReader(JSONOptions.ndjson()).read("{\"a\":1}\n{\"a\":2}\n", rows(1L))
                        .map(DataFrame::of));
        for (final var read : reads) {
            failsWith(read.get().then(DataFrame::execute), Kind.LIMIT);
        }
    }

    // A Delta read as of an Instant.
    @Test
    void testDeltaTimeTravelIsAsOfAsForIceberg() {
        final var path = at("delta");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(local, path, cities()));
        final var later = DeltaOptions.builder().asOf(Instant.now().plusSeconds(60)).build();
        final var frame = ok(DataFrame.read(path, later));
        assertEquals(3, ok(frame.execute()).size());
        assertEquals(3, ok(new DeltaReader(later).read(local, path, ScanOptions.defaults())).size());
        assertEquals(List.of("id", "city", "n"), ok(new DeltaReader(later).schema(local, path)).names());
    }

    // The DataFrame, Parquet, Delta and readDatasetBatches parts: the CSV and JSON readers' own parts are the csv and
    // json modules', the Iceberg part is format.iceberg.ReadTests', and the Dataset reader's is
    // format.dataset.StreamingTests'.
    @Test
    void testEveryBatchReaderHonoursIt() throws IOException {
        ok(DataFrame.of(cities()).write(at("t.jsonl"), JSONOptions.ndjson()));
        try (var json = DataFrame.batches(at("t.jsonl"), JSONOptions.defaults(), 2)) {
            assertEquals(2, json.map(batch -> ok(batch)).toList().size());
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(local, at("t.parquet"), cities()));
        try (var parquet = new ParquetReader(ParquetOptions.defaults()).batches(local, at("t.parquet"), 2,
                ScanOptions.defaults())) {
            assertEquals(List.of(2, 1), parquet.map(batch -> ok(batch).size()).toList());
        }
        ok(new DeltaWriter(DeltaOptions.defaults()).write(local, at("delta"), cities()));
        try (var delta = new DeltaReader(DeltaOptions.defaults()).batches(local, at("delta"), 2,
                ScanOptions.defaults())) {
            assertEquals(List.of(2, 1), delta.map(batch -> ok(batch).size()).toList());
        }
        Files.createDirectories(directory.resolve("set"));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(local, at("set/a.parquet"), cities()));
        try (var frames = DataFrame.batches(at("set"), DatasetOptions.defaults(), 2)) {
            assertEquals(2, frames.map(batch -> ok(batch)).toList().size());
        }
    }

    // The Parquet and Delta parts: the batch size is checked before the file or table (which does not exist) is
    // opened, and is INVALID, the stream's only element. The CSV and JSON parts are
    // CapsTests' (sql), the Iceberg part is format.iceberg.ReadTests', and the Dataset part is
    // format.dataset.StreamingTests'.
    @Test
    void testABatchSizeBelow1ThrowsAtTheCallNotInTheStream() {
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(local, at("x.parquet"), 0,
                ScanOptions.defaults())) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID);
        }
        try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(local, at("none"), 0,
                ScanOptions.defaults())) {
            final var all = batches.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID);
        }
    }

    private Location numbered() throws IOException {
        return write("data.csv", "id,name\n" + IntStream.range(0, 20).mapToObj(i -> i + ",item_" + i)
                .collect(Collectors.joining("\n")));
    }

    private Result<DataFrame, ErrorDetails> read(final ScanOptions scan) throws IOException {
        return DataFrame.read(local, numbered(), CSVOptions.defaults(), scan);
    }

    // CSV projection guards and pushdown

    @Test
    void testAnOverCapResultThrowsMaxRows() throws IOException {
        final var path = write("o.csv", "a\n1\n2\n3\n");
        // The frame is lazy: its terminal fails.
        final var capped = ok(DataFrame.read(local, path, CSVOptions.defaults(), rows(1L)));
        failsWith(capped.execute(), Kind.LIMIT);
        // Opt-out reads it all.
        final var frame = ok(DataFrame.read(local, path, CSVOptions.defaults(), rows(null)));
        assertEquals(3, ok(frame.execute(rows(null), EngineOptions.defaults())).size());
    }

    @Test
    void testAnUnwritableDestinationIsKindIOAndLeavesNoFile() throws IOException {
        // A directory where the file should go cannot be replaced by the write.
        Files.createDirectories(directory.resolve("out/inner"));
        failsWith(DataFrame.of(ok(Table.rows("t", List.of(row("id", 1L))))).write(at("out"), CSVOptions.defaults()),
                Kind.IO);
        try (var files = Files.list(directory)) {
            assertEquals(List.of(), files.filter(file -> file.toString().endsWith(".tmp")).toList());
        }
    }

    @Test
    void testALazyCSVReadPushesItsFilterProjectionAndLimitIntoTheScan() throws IOException {
        final var frame = ok(DataFrame.read(local, csv(), CSVOptions.defaults(), ScanOptions.defaults()));
        final var narrowed = frame.filter("n > 15").select(List.of("id")).limit(1);
        final var found = scan(ok(narrowed.plan()));
        assertNotNull(found, "a streaming file scan");
        assertNotNull(found.filter(), "the filter reaches the scan");
        assertEquals(List.of("id", "n"), found.projection());
        assertEquals(List.of(row("id", 2L)), ok(narrowed.execute()).rows());
    }

    // A CSV read with pushdown enforces the caps

    @Test
    void testReadChoosesTheFormatByExtensionAndIsLazy() throws IOException {
        final var path = csv();
        final var frame = ok(DataFrame.read(path));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of(1L, 3L), values(ok(frame.filter("city = 'oslo'").execute()), "id"));
        ok(DataFrame.of(cities()).write(at("t.jsonl"), JSONOptions.defaults()));
        assertEquals(List.of(1L, 2L, 3L), values(ok(ok(DataFrame.read(local, at("t.jsonl"))).execute()), "id"));
        failsWith(DataFrame.read(at("t.unknown")), Kind.UNSUPPORTED);
        failsWith(DataFrame.read(at("none.csv")), Kind.MISSING);
    }

    // Inference over all rows, not a 100-row sample

    @Test
    void testReadsTheScanCannotStreamAreMadeWhenCalled() throws IOException {
        // A maxFileBytes ceiling is checked by the whole-file read, when called.
        failsWith(DataFrame.read(csv(), CSVOptions.builder().maxFileBytes(10L).build()), Kind.LIMIT,
                "maxFileBytes");
        final var empty = ok(DataFrame.read(write("empty.csv", ""), CSVOptions.builder().header(false).build()));
        assertFalse(ok(empty.plan()) instanceof PhysicalFileScan, "read when called");
        assertEquals(0, ok(empty.execute()).size());
        final var json = ok(DataFrame.read(write("blank.jsonl", ""), JSONOptions.defaults()));
        assertFalse(ok(json.plan()) instanceof PhysicalFileScan, "read when called");
        assertEquals(0, ok(json.execute()).size());
        // expand needs the whole file, so the caps must be opted out of.
        final var expand = JSONOptions.builder().expand(true).build();
        final var arrays = write("a.json", "[{\"a\":[1,2]}]");
        failsWith(DataFrame.read(arrays, expand), Kind.UNSUPPORTED, "expand");
        final var expanded = ok(DataFrame.read(local, arrays, expand, new ScanOptions(null, null, null, null,
                null)));
        assertFalse(ok(expanded.plan()) instanceof PhysicalFileScan, "read when called");
        assertEquals(2, ok(expanded.execute()).size());
    }

    // A writer reports its failures as an Err

    @Test
    void testABatchReadTakesTheSelection() throws IOException {
        final var path = csv();
        assertEquals(List.of(row("city", "rome")), collect(DataFrame.batches(local, path, CSVOptions.defaults(), 2,
                ScanOptions.builder().projection(List.of("city")).filter(RowFilter.compare("id", FilterOp.EQ, 2L))
                        .build())));
    }

    private record Store(Storage storage, Location root) {

        Location at(final String name) {
            return root.child(name).value();
        }
    }

    // The entry points' own behaviour.

    @Nested
    class LazyFileSource {

        private Location path;

        @BeforeEach
        void setup() throws IOException {
            path = write("data.csv", "id\n" + IntStream.range(0, 100).mapToObj(Integer::toString)
                    .collect(Collectors.joining("\n")) + "\n");
        }

        // The format does not matter, so the file is CSV.
        @Test
        void testReadParquetFilterHeadNStreamsCorrectRows() {
            final var frame = ok(DataFrame.read(path, CSVOptions.defaults()));
            assertEquals(List.of(90L, 91L, 92L), values(ok(frame.filter("id >= 90").head(3)), "id"));
        }

        @Test
        void testCountStreamsTheLazySourceNoFullMaterialization() {
            final var frame = ok(DataFrame.read(path, CSVOptions.defaults()));
            assertEquals(100L, ok(frame.count()));
            assertEquals(10L, ok(frame.filter("id >= 90").count()));
        }

        @Test
        void testALazyReadParquetStillReadsFullyOnExecute() {
            final var frame = ok(DataFrame.read(path, CSVOptions.defaults()));
            assertEquals(100, ok(frame.execute()).size());
        }
    }

    @Nested
    class CSVTakesARowFilterAppliedExactlyToEachRow {

        private final RowFilter oslo = RowFilter.compare("city", FilterOp.EQ, "oslo");
        private final RowFilter both = RowFilter.and(List.of(oslo, RowFilter.compare("n", FilterOp.GT, 15L)));

        @Test
        void testReadCsvBatches() throws IOException {
            final var read = collect(DataFrame.batches(local, csv(), CSVOptions.defaults(), 1,
                    ScanOptions.builder().projection(List.of("id")).filter(both).build()));
            assertEquals(List.of(row("id", 3L)), read);
        }

        @Test
        void testReadCsv() throws IOException {
            final var filter = RowFilter.or(List.of(both, RowFilter.compare("id", FilterOp.EQ, 2L)));
            final var frame = ok(DataFrame.read(local, csv(), CSVOptions.defaults(),
                    ScanOptions.builder().projection(List.of("id")).filter(filter).build()));
            assertEquals(List.of(row("id", 2L), row("id", 3L)), ok(frame.execute()).rows());
        }
    }

    @Nested
    class ProjectionGuardsReadCsvPushdown {

        @Test
        void testCSVSelectOfAnUnknownColumnThrows() throws IOException {
            failsWith(read(ScanOptions.builder().projection(List.of("id", "nope")).build()), Kind.INVALID);
        }

        @Test
        void testAValidProjectionStillWorks() throws IOException {
            final var table = ok(ok(read(ScanOptions.builder().projection(List.of("id")).build())).execute());
            assertEquals(List.of("id"), table.schema().names());
            assertEquals(20, table.size());
        }

        @Test
        void testFilterPushdown() throws IOException {
            final var table = ok(ok(read(ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GT, 15L))
                    .build())).execute());
            assertEquals(4, table.size());
            assertEquals(16L, values(table, "id").getFirst());
        }

        @Test
        void testLimitPushdown() throws IOException {
            final var table = ok(ok(read(ScanOptions.builder().limit(5).build())).execute());
            assertEquals(5, table.size());
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), values(table, "id"));
        }
    }

    @Nested
    class InferenceOverAllRows {

        @Test
        void testAWideIntBeyondRow100IsNotTruncated() {
            final var rows = IntStream.range(0, 130).mapToObj(i -> row("v", i < 129 ? 1L : 1_000_000L)).toList();
            final var table = ok(ok(DataFrame.rows(rows)).execute());
            assertEquals(1_000_000L, values(table, "v").get(129));
        }

        @Test
        void testAFieldAppearingOnlyAfterRow100IsKept() {
            final var rows = IntStream.range(0, 150).mapToObj(i -> i < 120 ? row("a", (long) i)
                    : row("a", (long) i, "late", "x")).toList();
            final var table = ok(ok(DataFrame.rows(rows)).execute());
            assertTrue(table.schema().names().contains("late"));
        }

        @Test
        void testATypeThatChangesAfterTheSampleWidensToString() {
            final var rows = IntStream.range(0, 130).mapToObj(i -> row("v", i < 125 ? (Object) (long) i : "oops"))
                    .toList();
            final var table = ok(ok(DataFrame.rows(rows)).execute());
            assertEquals(DataType.STRING, table.column("v").value().orElseThrow().type());
        }
    }

    @Nested
    class ReadCsvEagerReadsTakeEveryOption {

        @Test
        void testMaxFileBytesFailsWithKindLimitOnEveryPath() throws IOException {
            final var location = write("in.csv", "a,b\n1,x\n2,y\n");
            for (final var terminator : List.of("\n", "|")) {
                final var options = CSVOptions.builder().maxFileBytes(4L).terminator(terminator).build();
                final var filter = RowFilter.compare("a", FilterOp.GE, 2L);
                final Map<String, Supplier<Result<DataFrame, ErrorDetails>>> reads = Map.of(
                        "none", () -> DataFrame.read(local, location, options, ScanOptions.defaults()),
                        "limit", () -> DataFrame.read(local, location, options, ScanOptions.builder().limit(1)
                                .build()),
                        "filter", () -> DataFrame.read(local, location, options, ScanOptions.builder().filter(filter)
                                .build()),
                        "columns", () -> DataFrame.read(local, location, options, ScanOptions.builder()
                                .projection(List.of("a")).build()),
                        "all", () -> DataFrame.read(local, location, options, ScanOptions.builder().filter(filter)
                                .projection(List.of("a")).limit(1).build()));
                reads.forEach((name, read) -> {
                    final var error = failsWith(read.get(), Kind.LIMIT);
                    assertTrue(error.message().contains("maxFileBytes"), name + " " + terminator);
                });
            }
            failsWith(new CSVReader(CSVOptions.builder().maxFileBytes(4L).build()).read(local, location,
                    ScanOptions.defaults()), Kind.LIMIT);
        }
    }

    @Nested
    class ReaderCaps {

        private DataFrame capped() throws IOException {
            return ok(DataFrame.read(local, csv(), CSVOptions.defaults(), rows(2L)));
        }

        @Test
        void testAReaderCapOnTheOtherSideOfAJoinBoundsTheResult() throws IOException {
            final var joined = DataFrame.of(cities()).join(capped().select(List.of("id")), "id");
            failsWith(joined.execute(), Kind.LIMIT, "maxRows=2");
            assertEquals(2, ok(DataFrame.of(cities()).join(capped().select(List.of("id")).limit(2), "id")
                    .execute()).size());
        }

        @Test
        void testAReaderCapOnTheOtherSideOfAUnionBoundsTheResult() throws IOException {
            final var single = DataFrame.of(ok(Table.rows("s", List.of(row("id", 9L, "city", "x", "n", 0L)))));
            failsWith(single.union(capped()).execute(), Kind.LIMIT, "maxRows=2");
            assertEquals(2, ok(single.union(capped().limit(1)).execute()).size());
        }
    }

    // A bad argument is INVALID, not a throw.
    @Nested
    class InvalidInputIsAnErr {

        private static final String DELIMITER = "CSVOptions.delimiter must be exactly one character (got \";;\")";
        private static final String SIZE = "The batch size must be at least 1: 0";
        private static final String SAMPLE = "JSONOptions.sample must be at least 1 (got 0)";
        private final CSVOptions bad = CSVOptions.builder().delimiter(";;").build();
        private final JSONOptions sampled = JSONOptions.builder().sample(0).build();

        @Test
        void testReadWithInvalidCSVOptions() {
            // The file is absent, so an Err of kind MISSING would mean the read was attempted.
            final var path = at("absent.csv");
            failsWith(DataFrame.read(path, bad), Kind.INVALID, DELIMITER);
            failsWith(DataFrame.read(local, path, bad, ScanOptions.defaults()), Kind.INVALID, DELIMITER);
            // The eager forms check them as well.
            failsWith(DataFrame.read(local, path, bad.toBuilder().maxFileBytes(1L << 20).build(),
                    ScanOptions.defaults()), Kind.INVALID, DELIMITER);
            failsWith(DataFrame.read(local, path, CSVOptions.builder().date("'yyyy").build(), ScanOptions.defaults()),
                    Kind.INVALID, "CSVOptions.date has an unterminated quote: 'yyyy");
        }

        @Test
        void testBatchesWithInvalidInput() throws IOException {
            final var absent = at("absent.csv");
            invalid(DataFrame.batches(absent, bad, 2), DELIMITER);
            invalid(DataFrame.batches(local, absent, bad, 2, ScanOptions.defaults()), DELIMITER);
            invalid(DataFrame.batches(csv(), CSVOptions.defaults(), 0), SIZE);
            ok(DataFrame.of(cities()).write(at("t.jsonl"), JSONOptions.ndjson()));
            invalid(DataFrame.batches(at("t.jsonl"), JSONOptions.ndjson(), 0), SIZE);
            invalid(DataFrame.batches(local, at("t.jsonl"), JSONOptions.ndjson(), 0, ScanOptions.defaults()), SIZE);
        }

        @Test
        void testParseWithInvalidCSVOptions() {
            failsWith(new CSVReader(bad).read("a\n1\n", ScanOptions.defaults()), Kind.INVALID, DELIMITER);
        }

        @Test
        void testWriteAndTextWithInvalidCSVOptions() {
            // The frame fails when run, so INVALID shows a write checks the options before it runs the frame.
            final var failing = DataFrame.of(cities()).filter("nope = 1");
            failsWith(failing.write(at("bad.csv"), bad), Kind.INVALID, DELIMITER);
            failsWith(failing.write(local, at("bad.csv"), bad), Kind.INVALID, DELIMITER);
            failsWith(new CSVWriter(bad).text(cities()), Kind.INVALID, DELIMITER);
            assertFalse(Files.exists(directory.resolve("bad.csv")));
        }

        @Test
        void testReadAndParseWithInvalidJSONOptions() {
            // The file is absent, so an Err of kind MISSING would mean the read was attempted.
            final var path = at("absent.json");
            failsWith(DataFrame.read(path, sampled), Kind.INVALID, SAMPLE);
            failsWith(DataFrame.read(local, path, sampled, ScanOptions.defaults()), Kind.INVALID, SAMPLE);
            // The eager forms check them as well.
            final var uncapped = ScanOptions.builder().maxRows(null).maxBytes(null).build();
            failsWith(DataFrame.read(local, path, sampled, uncapped), Kind.INVALID, SAMPLE);
            failsWith(DataFrame.read(local, path, sampled.toBuilder().expand(true).build(), ScanOptions.defaults()),
                    Kind.INVALID, SAMPLE);
            failsWith(new JSONReader(sampled).read("[{\"a\":1}]", ScanOptions.defaults()), Kind.INVALID, SAMPLE);
        }

        @Test
        void testBatchesWithInvalidJSONOptions() {
            final var path = at("absent.json");
            invalid(DataFrame.batches(path, sampled, 2), SAMPLE);
            invalid(DataFrame.batches(local, path, sampled, 2, ScanOptions.defaults()), SAMPLE);
            invalid(DataFrame.batches(local, path, sampled, 2, ScanOptions.builder().projection(List.of("id"))
                    .build()), SAMPLE);
        }

        @Test
        void testWriteAndTextWithInvalidJSONOptions() {
            // The frame fails when run, so INVALID shows a write checks the options before it runs the frame.
            final var failing = DataFrame.of(cities()).filter("nope = 1");
            failsWith(failing.write(at("bad.json"), sampled), Kind.INVALID, SAMPLE);
            failsWith(failing.write(local, at("bad.json"), sampled), Kind.INVALID, SAMPLE);
            failsWith(new JSONWriter(sampled).text(cities()), Kind.INVALID, SAMPLE);
            assertFalse(Files.exists(directory.resolve("bad.json")));
        }
    }
}
