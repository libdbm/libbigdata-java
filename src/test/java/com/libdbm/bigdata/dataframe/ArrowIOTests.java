package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowCompression;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.sql.internal.physical.PhysicalProjection;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Arrow entry points of the DataFrame: the read, batches and write overloads taking {@link ArrowOptions}, over
 * the IPC file and stream formats. The format is found by its magic on read and by the extension on write; the
 * file-format write materializes the result under the caps and the stream-format write streams it.
 */
@Timeout(60)
class ArrowIOTests {

    private static final byte[] END = {-1, -1, -1, -1, 0, 0, 0, 0};

    private final LocalStorage local = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids and names n0 to n999, written by a frame in the file format, 100 rows a batch.
     */
    private Location path;

    private static DataFrame frame(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < count; i++) {
            rows.add(DataFrameTests.row("id", i, "name", "n" + i));
        }
        return ok(DataFrame.rows(rows));
    }

    private static List<Object> values(final Table table, final String column) {
        return table.column(column).value().orElseThrow().values();
    }

    private static byte[] bytes(final Location location) throws IOException {
        return Files.readAllBytes(Path.of(location.path()));
    }

    /**
     * Whether {@code location} holds the stream format: no leading magic, the end-of-stream marker last.
     */
    private static boolean stream(final Location location) throws IOException {
        final var bytes = bytes(location);
        final var head = new String(bytes, 0, 6, StandardCharsets.ISO_8859_1);
        if (head.equals("ARROW1")) {
            return false;
        }
        assertArrayEquals(END, Arrays.copyOfRange(bytes, bytes.length - 8, bytes.length));
        return true;
    }

    /**
     * The streaming file scan under the projection at the top of {@code plan}.
     */
    private static PhysicalFileScan scan(final PhysicalPlan plan) {
        return switch (plan) {
            case PhysicalFileScan found -> found;
            case PhysicalProjection projection -> scan(projection.input());
            default -> null;
        };
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @BeforeEach
    void setup() {
        path = at("d.arrow");
        ok(frame(1000).write(path, ArrowOptions.builder().rows(100).build()));
    }

    // A stream-format write streams the frame and reads back whole.
    @Test
    void testWriteArrowStreamStreamsAndRoundTrips() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var numbers = IntStream.range(0, 100).mapToObj(i -> DataFrameTests.row("n", (long) i)).toList();
            ok(engine.register("b", ok(Table.rows("b", numbers))));
            final var frame = ok(engine.sql("SELECT * FROM b"));
            final var location = at("s.arrows");
            ok(frame.write(location, ArrowOptions.builder().stream(true).rows(16).build()));
            final var back = ok(DataFrame.read(location, ArrowOptions.defaults()));
            assertEquals(100, ok(back.execute()).size());
        }
    }

    // A file-format write takes the materialization caps, publishing nothing past them.
    @Test
    void testLakeWritesTakeTheMaterializationCaps() {
        final var frame = ok(DataFrame.rows(List.of(DataFrameTests.row("a", 1L), DataFrameTests.row("a", 2L))));
        final var location = at("t.arrow");
        failsWith(frame.write(local, location, ArrowOptions.defaults(), ScanOptions.builder().maxRows(1L).build()),
                Kind.LIMIT);
        assertFalse(Files.exists(Path.of(location.path())));
    }

    @ParameterizedTest
    @ValueSource(strings = {"t.arrow", "t.feather", "t.arrows"})
    void testReadChoosesArrowByTheExtensionAndIsLazy(final String name) {
        final var location = at(name);
        ok(frame(1000).write(location, ArrowOptions.defaults()));
        final var frame = ok(DataFrame.read(location));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        assertEquals(List.of(998L, 999L), values(ok(frame.filter("id >= 998").execute()), "id"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTheReadIsLazyInBothFormats(final boolean stream) throws IOException {
        final var location = at(stream ? "lazy.arrows" : "lazy.arrow");
        ok(frame(10).write(location, ArrowOptions.defaults()));
        assertEquals(stream, stream(location));
        final var frame = ok(DataFrame.read(location, ArrowOptions.defaults()));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        // The batches are read when a terminal runs, not before.
        Files.delete(Path.of(location.path()));
        failsWith(frame.execute(), Kind.MISSING);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testASelectDecodesOnlyItsColumns(final boolean stream) {
        final var location = at(stream ? "select.arrows" : "select.arrow");
        ok(frame(1000).write(location, ArrowOptions.defaults()));
        final var selected = ok(DataFrame.read(location, ArrowOptions.defaults())).select(List.of("id"));
        final var found = scan(ok(selected.plan()));
        assertEquals(List.of("id"), found.projection());
        final var table = ok(selected.execute());
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(1000, table.size());
    }

    @Test
    void testTheWriteChoosesTheFormatByTheExtension() throws IOException {
        final var options = ArrowOptions.defaults();
        final var streamed = ArrowOptions.builder().stream(true).build();
        final var frame = frame(10);
        ok(frame.write(at("a.arrows"), options));
        assertTrue(stream(at("a.arrows")));
        ok(frame.write(at("A.ARROWS"), options));
        assertTrue(stream(at("A.ARROWS")));
        ok(frame.write(at("a.arrow"), streamed));
        assertFalse(stream(at("a.arrow")));
        ok(frame.write(at("a.feather"), streamed));
        assertFalse(stream(at("a.feather")));
        // Another extension takes the options' format.
        ok(frame.write(at("a.ipc"), streamed));
        assertTrue(stream(at("a.ipc")));
        ok(frame.write(at("b.ipc"), options));
        assertFalse(stream(at("b.ipc")));
        for (final var name : List.of("a.arrows", "a.arrow", "a.feather", "a.ipc", "b.ipc")) {
            assertEquals(10, ok(ok(DataFrame.read(at(name), options)).execute()).size(), name);
        }
    }

    @Test
    void testTheStreamWriteTakesNoCapAndTheFileWriteTakesTheCaps() {
        // The reader's cap bounds the materialized result, so the file-format write fails with nothing published,
        // while the stream-format write streams the whole result.
        final var capped = ok(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build()));
        failsWith(capped.write(at("out.arrow"), ArrowOptions.defaults()), Kind.LIMIT);
        assertFalse(Files.exists(Path.of(at("out.arrow").path())));
        ok(capped.write(at("out.arrows"), ArrowOptions.defaults()));
        assertEquals(1000, ok(ok(DataFrame.read(at("out.arrows"), ArrowOptions.defaults())).execute()).size());
        // The caps of the overload apply to the file format, null opting out.
        final var frame = frame(100);
        failsWith(frame.write(local, at("t.arrow"), ArrowOptions.defaults(), ScanOptions.builder().maxRows(99L)
                .build()), Kind.LIMIT);
        ok(frame.write(local, at("t.arrow"), ArrowOptions.defaults(), ScanOptions.builder().maxRows(null)
                .maxBytes(null).build()));
        ok(frame.write(local, at("t.arrows"), ArrowOptions.defaults(), ScanOptions.builder().maxRows(1L).build()));
        assertEquals(100, ok(ok(DataFrame.read(at("t.arrows"), ArrowOptions.defaults())).execute()).size());
    }

    @Test
    void testTheWriteTakesTheOptionsRowsAndCompression() throws IOException {
        final var location = at("z.arrow");
        ok(ok(DataFrame.read(path)).write(location, ArrowOptions.builder().rows(250)
                .compression(ArrowCompression.LZ4).build()));
        try (var batches = new ArrowReader(ArrowOptions.defaults()).batches(local, location, 1000,
                ScanOptions.defaults())) {
            assertEquals(List.of(250, 250, 250, 250), batches.map(batch -> ok(batch).size()).toList());
        }
        final var plain = at("p.arrow");
        ok(ok(DataFrame.read(path)).write(plain, ArrowOptions.builder().rows(250).build()));
        assertNotEquals(bytes(plain).length, bytes(location).length);
        assertEquals(values(ok(ok(DataFrame.read(plain)).execute()), "name"),
                values(ok(ok(DataFrame.read(location)).execute()), "name"));
    }

    @Test
    void testTheSelectionProjectsAndTheLimitKeepsTheFirstRowsAndTheFilterPrunesNothing() {
        final var scan = ScanOptions.builder().projection(List.of("id")).limit(3).build();
        final var table = ok(ok(DataFrame.read(local, path, ArrowOptions.defaults(), scan)).execute());
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(List.of(0L, 1L, 2L), values(table, "id"));
        // Arrow has no statistics: every row comes back, as an Avro read does.
        final var whole = ok(ok(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.EQ, 550L)).build())).execute());
        assertEquals(1000, whole.size());
    }

    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalidWhenTheFrameRuns() {
        final var scan = ScanOptions.builder().filter(RowFilter.compare("ghost", FilterOp.EQ, 1L)).build();
        final var frame = ok(DataFrame.read(local, path, ArrowOptions.defaults(), scan));
        failsWith(frame.execute(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        try (var batches = DataFrame.batches(local, path, ArrowOptions.defaults(), 10, scan)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
    }

    @Test
    void testTheCapsBoundTheLazyFrame() {
        final var frame = ok(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build()));
        failsWith(frame.execute(), Kind.LIMIT);
        assertEquals(5, ok(frame.head(5)).size());
        // maxBytes is also the block cap, as the read passes it to the scan: a batch over it is refused
        // before it is read, even by a terminal that streams and so sets no result cap.
        final var blocked = ok(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .maxBytes(64L).build()));
        failsWith(blocked.count(), Kind.LIMIT, "exceeds maxBytes=64");
        assertEquals(1000L, ok(ok(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build())).count()));
    }

    @Test
    void testBatchesTakeTheSizeAndTheSelection() {
        try (var batches = DataFrame.batches(path, ArrowOptions.defaults(), 64)) {
            final var sizes = batches.map(batch -> ok(ok(batch).execute()).size()).toList();
            assertEquals(1000, sizes.stream().mapToInt(Integer::intValue).sum());
            assertEquals(64, sizes.stream().mapToInt(Integer::intValue).max().orElseThrow());
        }
        final var scan = ScanOptions.builder().projection(List.of("name")).limit(150).build();
        try (var batches = DataFrame.batches(local, path, ArrowOptions.defaults(), 64, scan)) {
            final var names = new ArrayList<Object>();
            batches.forEach(batch -> names.addAll(values(ok(ok(batch).execute()), "name")));
            assertEquals(IntStream.range(0, 150).mapToObj(i -> "n" + i).toList(), names);
        }
        // The scan's maxBytes is the block cap of the batches.
        try (var batches = DataFrame.batches(local, path, ArrowOptions.defaults(), 64, ScanOptions.builder()
                .maxBytes(64L).build())) {
            failsWith(batches.toList().getFirst(), Kind.LIMIT, "exceeds maxBytes=64");
        }
    }

    @Test
    void testAFrameWritesAndReadsArrowThroughStorage() {
        final var storage = new MemoryStorage();
        for (final var name : List.of("t.arrow", "t.arrows")) {
            final var location = Location.parse("mem://test/" + name).value();
            ok(ok(DataFrame.read(path)).filter("id < 3").write(storage, location, ArrowOptions.defaults()));
            final var back = ok(ok(DataFrame.read(storage, location)).execute());
            assertEquals(List.of(0L, 1L, 2L), values(back, "id"));
            assertEquals(List.of("n0", "n1", "n2"), values(back, "name"));
        }
    }

    @Test
    void testOptionsThatFailTheirCheckAreInvalidBeforeTheFileIsRead() {
        // A missing file would be MISSING: INVALID shows the options are checked before storage is opened.
        final var bad = ArrowOptions.builder().rows(0).build();
        final var message = "ArrowOptions.rows must be at least 1 (got 0)";
        final var missing = at("none.arrow");
        failsWith(DataFrame.read(missing, bad), Kind.INVALID, message);
        failsWith(DataFrame.read(local, path, bad, ScanOptions.defaults()), Kind.INVALID, message);
        try (var batches = DataFrame.batches(missing, bad, 10)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, message);
        }
        try (var batches = DataFrame.batches(local, path, bad, 10, ScanOptions.defaults())) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, message);
        }
    }

    @Test
    void testInvalidInputIsAnErr() throws IOException {
        final var bad = ArrowOptions.builder().rows(0).build();
        final var missing = at("none.arrow");
        failsWith(DataFrame.read(missing, ArrowOptions.defaults()), Kind.MISSING);
        failsWith(DataFrame.read(local, path, ArrowOptions.defaults(), ScanOptions.builder()
                .projection(List.of("ghost")).build()), Kind.INVALID, "Unknown column(s) in projection: ghost");
        try (var batches = DataFrame.batches(path, ArrowOptions.defaults(), 0)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        // Options that fail their check are INVALID before the frame runs, in either format, with nothing published.
        final var copy = at("copy.arrow");
        ok(ok(DataFrame.read(path)).write(copy, ArrowOptions.defaults()));
        final var gone = ok(DataFrame.read(copy));
        Files.delete(Path.of(copy.path()));
        failsWith(gone.write(at("gone.arrow"), bad), Kind.INVALID);
        failsWith(gone.write(at("gone.arrows"), bad), Kind.INVALID);
        failsWith(gone.write(at("gone.arrow"), ArrowOptions.defaults()), Kind.MISSING);
        for (final var name : List.of("out.arrow", "out.arrows")) {
            final var out = at(name);
            failsWith(ok(DataFrame.read(path)).write(out, bad), Kind.INVALID,
                    "ArrowOptions.rows must be at least 1 (got 0)");
            assertFalse(Files.exists(Path.of(out.path())));
        }
    }

    // The IPC stream format
    @Nested
    class IPCStreamFormat {

        /**
         * A frame of ids 0 to 4 and names n0 to n4.
         */
        private final DataFrame five = frame(5);

        @Test
        void testWriteArrowStreamWritesTheStreamFormatAndReadsBack() throws IOException {
            final var location = at("t.arrows");
            ok(five.write(local, location, ArrowOptions.builder().stream(true).rows(2)
                    .compression(ArrowCompression.ZSTD).build()));
            // No ARROW1 magic; ends with the end-of-stream marker.
            assertTrue(stream(location));
            final var read = ok(DataFrame.read(location, ArrowOptions.defaults()));
            assertEquals(List.of("n0", "n1", "n2", "n3", "n4"), values(ok(read.execute()), "name"));
        }

        @Test
        void testAnEmptyStreamKeepsItsSchema() {
            final var location = at("e.arrows");
            ok(five.filter("id > 99").write(location, ArrowOptions.defaults()));
            final var read = ok(ok(DataFrame.read(location, ArrowOptions.defaults())).execute());
            assertEquals(0, read.size());
            assertEquals(List.of("id", "name"), read.schema().names());
        }

        @Test
        void testReadArrowStreamAlsoReadsTheFileFormat() {
            final var location = at("t.arrow");
            ok(five.write(location, ArrowOptions.defaults()));
            final var read = ok(DataFrame.read(location, ArrowOptions.defaults()));
            assertEquals(5, ok(read.execute()).size());
        }

        @Test
        void testAStreamOverTheRowCapIsALimit() {
            final var location = at("t.arrows");
            ok(five.write(location, ArrowOptions.builder().stream(true).rows(2).build()));
            // The read is lazy, so its terminal fails.
            final var read = DataFrame.read(local, location, ArrowOptions.defaults(), ScanOptions.builder()
                    .maxRows(3L).build());
            failsWith(read.then(DataFrame::execute), Kind.LIMIT);
        }

        @Test
        void testReadArrowBatchesHonoursBatchSize() {
            final var location = at("t.arrow");
            ok(five.write(location, ArrowOptions.builder().rows(5).build()));
            try (var batches = DataFrame.batches(location, ArrowOptions.defaults(), 2)) {
                assertEquals(List.of(2, 2, 1), batches.map(batch -> ok(ok(batch).execute()).size()).toList());
            }
        }
    }
}
