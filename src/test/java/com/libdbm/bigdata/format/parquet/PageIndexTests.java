package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.OffsetIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A column chunk's page indexes skip the pages of a row group that cannot hold a match.
 * The rows a pruned read keeps that match are the unpruned read's that do; the pages
 * skipped are counted; and each batch's first row is its place in the file, as Delta's deletion vectors need. The
 * files: parquet-testing's {@code alltypes_tiny_pages.parquet} and {@code alltypes_tiny_pages_plain.parquet}, one
 * row group of 7,300 rows in pages of a few rows, with page indexes on every column; and one pyarrow 24 wrote. A
 * damaged offset index is CORRUPT.
 */
class PageIndexTests {

    private static final ParquetReader READER = new ParquetReader(ParquetOptions.defaults());

    private static final List<String> FILES = List.of("alltypes_tiny_pages.parquet",
            "alltypes_tiny_pages_plain.parquet");
    /**
     * Each filter, and whether the page indexes skip pages for it.
     */
    private static final List<Map.Entry<RowFilter, Boolean>> CASES = List.of(
            Map.entry(compare("id", FilterOp.EQ, 4000), true),
            Map.entry(compare("id", FilterOp.LT, 10), true),
            Map.entry(RowFilter.and(List.of(compare("id", FilterOp.GE, 100), compare("id", FilterOp.LE, 200))), true),
            Map.entry(RowFilter.or(List.of(compare("id", FilterOp.EQ, 7), compare("id", FilterOp.EQ, 7000))), true),
            // A column without an order across pages: whatever the index keeps, the answer is the same.
            Map.entry(compare("int_col", FilterOp.EQ, 3), false),
            Map.entry(compare("string_col", FilterOp.EQ, "5"), false),
            Map.entry(RowFilter.or(List.of(compare("id", FilterOp.EQ, 7), compare("int_col", FilterOp.EQ, 3))),
                    false),
            Map.entry(RowFilter.and(List.of(compare("id", FilterOp.GT, 7000), compare("bigint_col", FilterOp.GT,
                    40L))), true),
            // Past the group's max: its statistics prune the whole group, no page is read.
            Map.entry(compare("id", FilterOp.EQ, 99999), false),
            Map.entry(RowFilter.nulls("id", false), false));

    private static byte[] resource(final String name) throws IOException {
        try (InputStream in = Objects.requireNonNull(PageIndexTests.class.getResourceAsStream(
                "parquet-testing/data/" + name), name)) {
            return in.readAllBytes();
        }
    }

    private static Location file(final MemoryStorage storage, final byte[] bytes) {
        final var location = ok(Location.parse("mem://b/f.parquet"));
        ok(storage.publish(location, bytes));
        return location;
    }

    private static RowFilter compare(final String column, final FilterOp operation, final Object value) {
        return RowFilter.compare(column, operation, value);
    }

    /**
     * One row group of 400,000 rows: each column in four pages of 131,072 values or fewer.
     */
    private static Table written() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400_000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("z", i % 5 == 0 ? null : (double) i / 2);
            row.put("s", "v" + (1_000_000 + i));
            // Only NULLs in the second page, so it is a null page; distinct values, so not a dictionary's one page.
            row.put("n", i >= 131_072 && i < 262_144 ? null : (long) i);
            rows.add(row);
        }
        return ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("z", DataType.FLOAT64), Field.of("s", DataType.STRING), Field.of("n", DataType.INT64)))));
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

    @Test
    void testAPageIndexSkipsThePagesItProvesHoldNoMatch() throws IOException {
        for (final var name : FILES) {
            final var bytes = resource(name);
            final var storage = new MemoryStorage();
            final var location = file(storage, bytes);
            final var all = ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).build()));
            for (final var entry : CASES) {
                final var filter = entry.getKey();
                final var counters = new Counters();
                final var read = counters.measure(() -> ok(READER.read(storage, location,
                        ScanOptions.builder().maxRows(null).filter(filter).build())));
                final var label = name + ": " + filter;
                assertEquals(all.where(filter::matches).rows(), read.where(filter::matches).rows(), label);
                if (entry.getValue()) {
                    assertTrue(counters.pages.get() > 0, label);
                    assertTrue(read.size() < all.size(), label);
                }
                // Projected to other columns than the filter's, and in batches: the same rows.
                final var projected = ok(READER.read(storage, location, ScanOptions.builder().maxRows(null)
                        .filter(filter).projection(List.of("string_col", "id", "bigint_col")).build()));
                assertEquals(ok(read.select(List.of("string_col", "id", "bigint_col"))).rows(), projected.rows(),
                        label);
            }
        }
    }

    @Test
    void testEachBatchStartsAtItsRowInTheFile() throws IOException {
        for (final var name : FILES) {
            final var bytes = resource(name);
            final var storage = new MemoryStorage();
            final var location = file(storage, bytes);
            final var ids = ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).build()))
                    .column("id").value().orElseThrow();
            for (final var entry : CASES) {
                final var filter = entry.getKey();
                final var spans = new ArrayList<Reader.Span>();
                try (var stream = Reader.spans(ok(storage.open(location)), null, ParquetOptions.defaults(), 7,
                        new ScanOptions(null, null, null, filter, null), null)) {
                    stream.forEach(span -> spans.add(ok(span)));
                }
                final var label = name + ": " + filter;
                var rows = 0L;
                for (final var span : spans) {
                    final var column = span.rows().column("id").value().orElseThrow();
                    for (var i = 0; i < span.rows().size(); i++) {
                        assertEquals(ids.value((int) span.first() + i), column.value(i), label);
                    }
                    rows += span.rows().size();
                }
                final var matched = ok(Table.concat(spans.stream().map(Reader.Span::rows).toList()));
                assertEquals(rows, matched.size(), label);
            }
        }
    }

    @Test
    void testAPyarrowFileSkipsPagesInEachRowGroup() throws IOException {
        // Four row groups of 5,000 rows, pages of about 2 KiB, snappy, NULLs in z and dictionary text in s.
        final byte[] bytes;
        try (InputStream in = Objects.requireNonNull(PageIndexTests.class.getResourceAsStream(
                "/com/libdbm/bigdata/format/pageindex/pyarrow_pages.parquet"))) {
            bytes = in.readAllBytes();
        }
        final var storage = new MemoryStorage();
        final var location = file(storage, bytes);
        final var all = ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).build()));
        for (final var filter : List.of(compare("id", FilterOp.EQ, 12345L), compare("z", FilterOp.LT, 300),
                compare("s", FilterOp.EQ, "k150"), compare("f", FilterOp.LT, 300.0),
                RowFilter.and(List.of(compare("id", FilterOp.GE, 4990L), compare("id", FilterOp.LT, 5010L))))) {
            final var counters = new Counters();
            final var read = counters.measure(() -> ok(READER.read(storage, location,
                    ScanOptions.builder().maxRows(null).filter(filter).build())));
            assertEquals(all.where(filter::matches).rows(), read.where(filter::matches).rows(), filter.toString());
            assertTrue(counters.pages.get() > 0, filter.toString());
        }
    }

    @Test
    void testADamagedOffsetIndexIsCorrupt() throws IOException {
        final var bytes = resource("alltypes_tiny_pages.parquet");
        final var source = new MemoryStorage();
        final var footer = Footer.read(ok(source.open(file(source, bytes))));
        final var chunk = footer.groups().getFirst().columns().getFirst();
        final var offset = chunk.offsetIndexOffset().intValue();
        final var length = chunk.offsetIndexLength();
        final var index = OffsetIndex.read(new CompactReader(bytes, offset, length));
        // The first rows of its second and third pages swapped: the same bytes, out of order.
        final var pages = new ArrayList<>(index.pages());
        final var second = pages.get(1);
        final var third = pages.get(2);
        pages.set(1, new OffsetIndex.Location(second.offset(), second.size(), third.first()));
        pages.set(2, new OffsetIndex.Location(third.offset(), third.size(), second.first()));
        final var writer = new CompactWriter();
        new OffsetIndex(pages).write(writer);
        final var damaged = writer.bytes();
        assertEquals(length, damaged.length);
        System.arraycopy(damaged, 0, bytes, offset, length);
        final var storage = new MemoryStorage();
        failsWith(READER.read(storage, file(storage, bytes), ScanOptions.builder()
                .filter(compare("id", FilterOp.EQ, 4000)).build()), Kind.CORRUPT,
                "The Parquet offset index of id is damaged");
    }

    /**
     * An offset index whose first page lies near 2^63: its end, checked as {@code offset + size}, wrapped negative and
     * passed. The index is moved after the data and the footer rewritten to point at it.
     */
    @Test
    void testAnOffsetIndexPageNearTheLongLimitIsCorrupt() throws IOException {
        final var bytes = resource("alltypes_tiny_pages.parquet");
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var before = FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
        final var group = before.groups().getFirst();
        final var chunk = group.columns().getFirst();
        final var index = OffsetIndex.read(new CompactReader(bytes, chunk.offsetIndexOffset().intValue(),
                chunk.offsetIndexLength()));
        final var pages = new ArrayList<>(index.pages());
        final var first = pages.getFirst();
        pages.set(0, new OffsetIndex.Location(Long.MAX_VALUE - 1, first.size(), first.first()));
        final var damaged = Chunks.serialize(new OffsetIndex(pages));
        final var columns = new ArrayList<>(group.columns());
        columns.set(0, new ColumnChunk(chunk.path(), chunk.offset(), chunk.metadata(), (long) start, damaged.length,
                chunk.columnIndexOffset(), chunk.columnIndexLength(), chunk.encrypted()));
        final var groups = new ArrayList<>(before.groups());
        groups.set(0, new RowGroup(columns, group.bytes(), group.rows(), group.sorting(), group.offset(),
                group.compressed(), group.ordinal()));
        final var footer = Chunks.serialize(new FileMetaData(before.version(), before.schema(), before.rows(), groups,
                before.metadata(), before.creator(), before.orders()));
        final var file = ByteBuffer.allocate(start + damaged.length + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN)
                .put(bytes, 0, start).put(damaged).put(footer).putInt(footer.length)
                .put("PAR1".getBytes(StandardCharsets.US_ASCII)).array();
        final var storage = new MemoryStorage();
        failsWith(READER.read(storage, file(storage, file), ScanOptions.builder()
                .filter(compare("id", FilterOp.EQ, 4000)).build()), Kind.CORRUPT,
                "The Parquet offset index of id is damaged");
    }

    @Test
    void testTheFilesWrittenSkipPagesAsTheyRead() {
        final var storage = new MemoryStorage();
        final var location = ok(Location.parse("mem://b/w.parquet"));
        final var table = written();
        ok(new ParquetWriter(ParquetOptions.builder().rows(400_000).build()).write(storage, location, table));
        final var plain = ok(Location.parse("mem://b/p.parquet"));
        ok(new ParquetWriter(ParquetOptions.builder().rows(400_000).indexes(false).build()).write(storage, plain,
                table));
        for (final var filter : List.of(compare("id", FilterOp.EQ, 300_000L), compare("z", FilterOp.LT, 1000.0),
                compare("s", FilterOp.GE, "v1390000"), RowFilter.nulls("n", true), RowFilter.nulls("n", false),
                RowFilter.or(List.of(compare("id", FilterOp.LT, 5L), compare("id", FilterOp.GT, 399_990L))))) {
            final var counters = new Counters();
            final var read = counters.measure(() -> ok(READER.read(storage, location,
                    ScanOptions.builder().maxRows(null).filter(filter).build())));
            assertEquals(table.where(filter::matches).rows(), read.where(filter::matches).rows(), filter.toString());
            // IS NULL skips the pages without a NULL, IS NOT NULL the null page.
            assertTrue(counters.pages.get() > 0, filter.toString());
            // Without page indexes, no page is skipped.
            final var whole = new Counters();
            whole.measure(() -> ok(READER.read(storage, plain, ScanOptions.builder().maxRows(null).filter(filter)
                    .build())));
            assertEquals(0, whole.pages.get(), filter.toString());
        }
    }

    @Test
    void testPyarrowFindsThePageIndexesWritten(@TempDir final Path directory) throws IOException,
            InterruptedException {
        assumeTrue(available("python3", "-I", "-c", "import pyarrow.parquet"), "pyarrow not available");
        final var file = directory.resolve("w.parquet");
        ok(new ParquetWriter(ParquetOptions.builder().rows(400_000).build()).write(new LocalStorage(),
                ok(Location.parse(file.toUri().toString())), written()));
        // Every chunk has both indexes, and pyarrow reads the file whole.
        final var script = "import sys, pyarrow.parquet as pq\n"
                + "f = pq.ParquetFile(sys.argv[1]); m = f.metadata\n"
                + "c = [m.row_group(0).column(i) for i in range(m.num_columns)]\n"
                + "print(all(x.has_offset_index and x.has_column_index for x in c), f.read().num_rows)";
        final var process = new ProcessBuilder("python3", "-I", "-c", script, file.toString())
                .redirectErrorStream(true).start();
        final var out = new String(process.getInputStream().readAllBytes()).strip();
        assertEquals(0, process.waitFor(), out);
        assertEquals("True 400000", out);
    }
}
