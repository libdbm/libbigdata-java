package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.internal.encoding.Encoder;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.OffsetIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * {@link ParquetOptions#split} cuts each column chunk into data pages of about that many bytes, a dictionary-encoded
 * column's included, and the offset index lists every one. A filtered read of the flat columns then decodes only the
 * pages of the rows it keeps (the reader prunes no pages when a nested column is projected), and the files read back
 * whole, here and in pyarrow and DuckDB. The default writes one page a chunk for these
 * rows, as before.
 */
class PageSplitTests {

    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());

    private static final int ROWS = 20_000;

    /**
     * The split the tests write with: several pages a chunk, even for a dictionary of one key.
     */
    private static final long SPLIT = 1024;

    /**
     * The rows: {@code id} DELTA, {@code z} PLAIN with NULLs, {@code s} a dictionary of 40 keys, {@code c} a
     * dictionary of one key, whose indices take no bits, and {@code l} a repeated dictionary column of up to three
     * elements a row.
     */
    private static final Table TABLE = table();

    private static Table table() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < ROWS; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("z", i % 7 == 0 ? null : (double) i / 2);
            row.put("s", "k" + i % 40);
            row.put("c", "x");
            row.put("l", Collections.nCopies(i % 4, "e" + i % 3));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("z", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.of("c", DataType.STRING),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.STRING)))))));
    }

    private static Location write(final Path file, final ParquetOptions options) {
        final var location = ok(Location.parse(file.toUri().toString()));
        ok(new ParquetWriter(options.toBuilder().rows(ROWS).build()).write(new LocalStorage(), location, TABLE));
        return location;
    }

    /**
     * Each column chunk of the file's one row group, with its offset index.
     */
    private static Map<ColumnChunk, List<OffsetIndex.Location>> indexes(final Path file) throws IOException {
        final var bytes = Files.readAllBytes(file);
        final var footer = ok(Footer.read(new LocalStorage(), ok(Location.parse(file.toUri().toString()))));
        final var indexes = new HashMap<ColumnChunk, List<OffsetIndex.Location>>();
        for (final var chunk : footer.groups().getFirst().columns()) {
            indexes.put(chunk, OffsetIndex.read(new CompactReader(bytes, chunk.offsetIndexOffset().intValue(),
                    chunk.offsetIndexLength())).pages());
        }
        return indexes;
    }

    private static List<OffsetIndex.Location> pages(final Map<ColumnChunk, List<OffsetIndex.Location>> indexes,
            final String name) {
        return indexes.entrySet().stream().filter(entry -> entry.getKey().metadata().path().getFirst().equals(name))
                .findFirst().orElseThrow().getValue();
    }

    /**
     * The last row of page {@code i}.
     */
    private static long last(final List<OffsetIndex.Location> pages, final int i) {
        return i + 1 < pages.size() ? pages.get(i + 1).first() - 1 : ROWS - 1;
    }

    /**
     * Whether page {@code i} holds a row from {@code from} to {@code to}.
     */
    private static boolean holds(final List<OffsetIndex.Location> pages, final int i, final long from,
            final long to) {
        return last(pages, i) >= from && pages.get(i).first() <= to;
    }

    private static boolean available(final String... command) {
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start()
                    .waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static String run(final List<String> command) throws IOException, InterruptedException {
        final var process = new ProcessBuilder(command).redirectErrorStream(true).start();
        final var out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        assertEquals(0, process.waitFor(), out);
        return out;
    }

    @Test
    void testASmallSplitWritesSeveralPagesAChunkEachInItsOffsetIndex(@TempDir final Path directory)
            throws IOException {
        final var file = directory.resolve("w.parquet");
        write(file, ParquetOptions.builder().split(SPLIT).build());
        final var indexes = indexes(file);
        assertEquals(5, indexes.size());
        for (final var entry : indexes.entrySet()) {
            final var metadata = entry.getKey().metadata();
            final var pages = entry.getValue();
            final var name = String.join(".", metadata.path());
            assertTrue(pages.size() > 1, name + ": " + pages.size() + " pages");
            // The pages run from the first data page to the chunk's end, one after another, with no gap.
            assertEquals(metadata.dataOffset(), pages.getFirst().offset(), name);
            assertEquals(0, pages.getFirst().first(), name);
            for (var i = 1; i < pages.size(); i++) {
                assertEquals(pages.get(i - 1).offset() + pages.get(i - 1).size(), pages.get(i).offset(), name);
                assertTrue(pages.get(i).first() > pages.get(i - 1).first(), name);
            }
            final var start = metadata.dictionaryOffset() != null ? metadata.dictionaryOffset()
                    : metadata.dataOffset();
            assertEquals(start + metadata.compressed(), pages.getLast().offset() + pages.getLast().size(), name);
        }
    }

    @Test
    void testTheDefaultSplitWritesOnePageAChunk(@TempDir final Path directory) throws IOException {
        final var file = directory.resolve("w.parquet");
        write(file, ParquetOptions.defaults());
        for (final var pages : indexes(file).values()) {
            assertEquals(1, pages.size());
        }
    }

    @Test
    void testAFilteredReadDecodesOnlyThePagesOfItsRows(@TempDir final Path directory) throws IOException {
        final var file = directory.resolve("w.parquet");
        final var location = write(file, ParquetOptions.builder().split(SPLIT).build());
        final var flat = List.of("id", "z", "s", "c");
        final var indexes = indexes(file);
        for (final var range : List.of(new long[]{12_345, 12_345}, new long[]{5_000, 5_100})) {
            final var filter = RowFilter.and(List.of(RowFilter.compare("id", FilterOp.GE, range[0]),
                    RowFilter.compare("id", FilterOp.LE, range[1])));
            // The read keeps the rows of the id pages that hold the range, and skips every page outside them.
            final var ids = pages(indexes, "id");
            var from = Long.MAX_VALUE;
            var to = -1L;
            for (var i = 0; i < ids.size(); i++) {
                if (holds(ids, i, range[0], range[1])) {
                    from = Math.min(from, ids.get(i).first());
                    to = Math.max(to, last(ids, i));
                }
            }
            var skipped = 0L;
            for (final var name : flat) {
                final var pages = pages(indexes, name);
                for (var i = 0; i < pages.size(); i++) {
                    if (!holds(pages, i, from, to)) {
                        skipped++;
                    }
                }
            }
            final var counters = new Counters();
            final var read = counters.measure(() -> ok(READER.read(new LocalStorage(), location,
                    ScanOptions.builder().maxRows(null).filter(filter).projection(flat).build())));
            assertEquals(ok(TABLE.where(filter::matches).select(flat)).rows(), read.where(filter::matches).rows(),
                    filter.toString());
            assertEquals(skipped, counters.pages.get(), filter.toString());
        }
    }

    @Test
    void testARepeatedColumnsPagesStartWhereARecordStarts() {
        // Records of three values; a page of one value, or of eight one-bit indices, would end inside one.
        final var values = new ArrayList<Object>();
        final var repetitions = new int[3000];
        for (var i = 0; i < repetitions.length; i++) {
            values.add((long) i % 2);
            repetitions[i] = i % 3 == 0 ? 0 : 1;
        }
        for (final var encoding : List.of(Encoding.PLAIN, Encoding.RLE_DICTIONARY)) {
            final var pages = Encoder.encode(ParquetType.INT64, encoding, values, repetitions, 1, null, 0, 1).stream()
                    .filter(page -> !page.dictionary()).toList();
            assertTrue(pages.size() > 1, encoding.toString());
            var at = 0;
            for (final var page : pages) {
                assertEquals(0, repetitions[at], encoding + " page at " + at);
                at += page.values();
            }
            assertEquals(values.size(), at, encoding.toString());
        }
    }

    @Test
    void testTheFilesReadBackWhole(@TempDir final Path directory) {
        for (final var split : List.of(1L, 64L, SPLIT, 1L << 20)) {
            final var file = directory.resolve("w" + split + ".parquet");
            final var location = write(file, ParquetOptions.builder().split(split).build());
            final var read = ok(READER.read(new LocalStorage(), location, ScanOptions.builder().maxRows(null)
                    .build()));
            assertEquals(TABLE.rows(), read.rows(), "split " + split);
        }
    }

    @Test
    void testASplitUnderOneIsInvalid(@TempDir final Path directory) {
        final var location = ok(Location.parse(directory.resolve("w.parquet").toUri().toString()));
        failsWith(new ParquetWriter(ParquetOptions.builder().split(0).build()).write(new LocalStorage(), location,
                TABLE), Kind.INVALID, "ParquetOptions.split must be at least 1 (got 0)");
    }

    @Test
    void testPyarrowReadsTheSplitPages(@TempDir final Path directory) throws IOException, InterruptedException {
        assumeTrue(available("python3", "-I", "-c", "import pyarrow.parquet"), "pyarrow not available");
        final var file = directory.resolve("w.parquet");
        write(file, ParquetOptions.builder().split(SPLIT).build());
        final var script = "import sys, pyarrow.parquet as pq, pyarrow.compute as pc\n"
                + "t = pq.read_table(sys.argv[1])\n"
                + "print(t.num_rows, pc.sum(t['id']).as_py(), len(t) - t['z'].null_count,"
                + " pc.sum(pc.equal(t['s'], 'k7')).as_py(), pc.sum(pc.list_value_length(t['l'])).as_py())";
        assertEquals("20000 199990000 17142 500 30000", run(List.of("python3", "-I", "-c", script,
                file.toString())));
    }

    @Test
    void testDuckDBReadsTheSplitPages(@TempDir final Path directory) throws IOException, InterruptedException {
        assumeTrue(available("duckdb", "--version"), "duckdb not available");
        final var file = directory.resolve("w.parquet");
        write(file, ParquetOptions.builder().split(SPLIT).build());
        final var sql = "SELECT count(*), sum(id), count(z), count(*) FILTER (s = 'k7'), sum(len(l)) FROM '" + file
                + "'; SELECT s, z, l FROM '" + file + "' WHERE id = 12345";
        assertEquals("20000|199990000|17142|500|30000\nk25|6172.5|[e0]", run(List.of("duckdb", "-list",
                "-noheader", "-c", sql)));
    }
}
