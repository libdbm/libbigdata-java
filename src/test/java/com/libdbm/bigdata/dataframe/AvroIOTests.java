package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Avro entry points of the DataFrame, as {@link ParquetIOTests} tests Parquet's: the read, batches
 * and write overloads taking {@link AvroOptions}, and a plain read of a {@code .avro} file.
 */
class AvroIOTests {

    private final LocalStorage local = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids and names n0 to n999, written by a frame.
     */
    private Location path;

    private static List<Object> values(final Table table, final String column) {
        return table.column(column).value().orElseThrow().values();
    }

    // The record counts of the blocks of the file at location, from its framing.
    private static List<Long> blocks(final Location location) throws IOException {
        final var cursor = new Cursor(Files.readAllBytes(Path.of(location.path())));
        Header.read(cursor);
        final var counts = new ArrayList<Long>();
        while (!cursor.atEnd()) {
            counts.add(cursor.readLong());
            cursor.readFixed(cursor.readLong());
            cursor.readFixed(16);
        }
        return counts;
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    @BeforeEach
    void setup() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0L; i < 1000; i++) {
            rows.add(DataFrameTests.row("id", i, "name", "n" + i));
        }
        path = at("d.avro");
        ok(ok(DataFrame.rows(rows)).write(path, AvroOptions.defaults()));
    }

    @Test
    void testReadChoosesAvroByTheExtensionAndIsLazy() {
        final var frame = ok(DataFrame.read(path));
        assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()));
        assertEquals(List.of("id", "name"), frame.schema().orElseThrow().names());
        assertEquals(List.of(998L, 999L), values(ok(frame.filter("id >= 998").execute()), "id"));
    }

    @Test
    void testTheSelectionProjectsAndTheLimitKeepsTheFirstRowsAndTheFilterPrunesNothing() {
        final var scan = ScanOptions.builder().projection(List.of("id")).limit(3).build();
        final var table = ok(ok(DataFrame.read(local, path, AvroOptions.defaults(), scan)).execute());
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(List.of(0L, 1L, 2L), values(table, "id"));
        // Avro has no statistics: every record comes back, as a Parquet row group kept comes back whole.
        final var whole = ok(ok(DataFrame.read(local, path, AvroOptions.defaults(), ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.EQ, 550L)).build())).execute());
        assertEquals(1000, whole.size());
    }

    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalidWhenTheFrameRuns() {
        final var scan = ScanOptions.builder().filter(RowFilter.compare("ghost", FilterOp.EQ, 1L)).build();
        final var frame = ok(DataFrame.read(local, path, AvroOptions.defaults(), scan));
        failsWith(frame.execute(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        try (var batches = DataFrame.batches(local, path, AvroOptions.defaults(), 10, scan)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID, "Unknown column(s) in filter: ghost");
        }
    }

    @Test
    void testTheCapsBoundTheLazyFrame() {
        final var frame = ok(DataFrame.read(local, path, AvroOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build()));
        failsWith(frame.execute(), Kind.LIMIT);
        assertEquals(5, ok(frame.head(5)).size());
    }

    @Test
    void testBatchesTakeTheSizeAndTheSelection() {
        try (var batches = DataFrame.batches(path, AvroOptions.defaults(), 64)) {
            final var sizes = batches.map(batch -> ok(ok(batch).execute()).size()).toList();
            assertEquals(1000, sizes.stream().mapToInt(Integer::intValue).sum());
            assertEquals(64, sizes.stream().mapToInt(Integer::intValue).max().orElseThrow());
        }
        final var scan = ScanOptions.builder().projection(List.of("name")).limit(150).build();
        try (var batches = DataFrame.batches(local, path, AvroOptions.defaults(), 64, scan)) {
            final var names = new ArrayList<Object>();
            batches.forEach(batch -> names.addAll(values(ok(ok(batch).execute()), "name")));
            assertEquals(IntStream.range(0, 150).mapToObj(i -> "n" + i).toList(), names);
        }
    }

    @Test
    void testAFrameWritesAndReadsAvroThroughStorage() {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/t.avro").value();
        final var options = AvroOptions.builder().codec(AvroCodec.SNAPPY).build();
        ok(ok(DataFrame.read(path)).filter("id < 3").write(storage, location, options));
        final var back = ok(ok(DataFrame.read(storage, location)).execute());
        assertEquals(List.of(0L, 1L, 2L), values(back, "id"));
        assertEquals(List.of("n0", "n1", "n2"), values(back, "name"));
    }

    @Test
    void testTheWriteTakesTheOptionsCodec() throws IOException {
        final var out = at("s.avro");
        ok(ok(DataFrame.read(path)).write(out, AvroOptions.builder().codec(AvroCodec.SNAPPY).build()));
        assertTrue(new String(Files.readAllBytes(Path.of(out.path())), StandardCharsets.ISO_8859_1)
                .contains("snappy"));
        assertEquals(1000, ok(ok(DataFrame.read(out)).execute()).size());
    }

    @Test
    @Timeout(60)
    void testTheWriteStreamsTheResultPastTheReadersCap() {
        // The reader's cap bounds a materialized result, so a write that held the result whole would fail.
        final var capped = ok(DataFrame.read(local, path, AvroOptions.defaults(), ScanOptions.builder()
                .maxRows(10L).build()));
        failsWith(capped.execute(), Kind.LIMIT);
        final var out = at("streamed.avro");
        ok(capped.write(out, AvroOptions.defaults()));
        assertEquals(1000, ok(ok(DataFrame.read(out)).execute()).size());
        ok(capped.filter("id >= 500").write(out, AvroOptions.defaults()));
        assertEquals(500, ok(ok(DataFrame.read(out)).execute()).size());
    }

    @Test
    @Timeout(60)
    void testTheWriteWritesBlocksOfRows() throws IOException {
        final var out = at("blocks.avro");
        ok(ok(DataFrame.read(path)).write(out, AvroOptions.builder().rows(300).build()));
        assertEquals(List.of(300L, 300L, 300L, 100L), blocks(out));
        final var back = ok(ok(DataFrame.read(out)).execute());
        assertEquals(LongStream.range(0, 1000).boxed().toList(), values(back, "id"));
    }

    @Test
    @Timeout(60)
    void testAnEmptyResultWritesAHeaderOnlyFile() throws IOException {
        final var out = at("empty.avro");
        ok(ok(DataFrame.read(path)).filter("id < 0").write(out, AvroOptions.defaults()));
        assertEquals(List.of(), blocks(out));
        final var back = ok(ok(DataFrame.read(out)).execute());
        assertEquals(0, back.size());
        assertEquals(List.of("id", "name"), back.schema().names());
    }

    @Test
    void testInvalidOptionsAreAnErrBeforeTheFrameRuns() throws IOException {
        final var frame = ok(DataFrame.read(path));
        Files.delete(Path.of(path.path()));
        final var bad = AvroOptions.builder().records(-1L).build();
        failsWith(frame.write(at("out.avro"), bad), Kind.INVALID);
        failsWith(frame.write(at("out.avro"), AvroOptions.builder().rows(0).build()), Kind.INVALID,
                "AvroOptions.rows must be at least 1 (got 0)");
        failsWith(frame.write(at("out.avro"), AvroOptions.defaults()), Kind.MISSING);
    }

    @Test
    void testInvalidInputIsAnErr() {
        final var bad = AvroOptions.builder().bytes(-1L).build();
        final var missing = at("none.avro");
        failsWith(DataFrame.read(missing, bad), Kind.INVALID);
        failsWith(DataFrame.read(missing, AvroOptions.defaults()), Kind.MISSING);
        failsWith(DataFrame.read(local, path, AvroOptions.defaults(), ScanOptions.builder()
                .projection(List.of("ghost")).build()), Kind.INVALID, "Unknown column(s) in projection: ghost");
        try (var batches = DataFrame.batches(path, AvroOptions.defaults(), 0)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        try (var batches = DataFrame.batches(path, bad, 10)) {
            failsWith(batches.toList().getFirst(), Kind.INVALID);
        }
        final var out = at("out.avro");
        failsWith(ok(DataFrame.read(path)).write(out, bad), Kind.INVALID);
        // A column name Avro does not allow fails the write, with nothing published.
        failsWith(ok(DataFrame.rows(List.of(DataFrameTests.row("bad id", 1L)))).write(out, AvroOptions.defaults()),
                Kind.INVALID);
        assertFalse(Files.exists(Path.of(out.path())));
    }
}
