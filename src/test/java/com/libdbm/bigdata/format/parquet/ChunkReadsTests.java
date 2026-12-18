package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Budget;
import com.libdbm.bigdata.format.parquet.internal.reader.Pages;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Read each by itself (a {@link ParquetOptions#gap} of -1; CoalesceTests reads them merged), a column chunk read in
 * one storage read when it fits the page cap and the reader's read budget, and in none when it
 * lies in the file's last 64 KiB, which the footer's read reads too; and the read budget's own tests. Reads are
 * counted on a {@link MemoryStorage} whose fault counts {@link Fault.Operation#READ} while counting is on.
 */
@Timeout(60)
class ChunkReadsTests {

    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicBoolean counting = new AtomicBoolean();

    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        if (counting.get() && operation == Fault.Operation.READ) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    private Location file;

    /**
     * {@code count} rows of {@code a}, {@code b} and {@code c}.
     */
    private static Table table(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", (long) i);
            row.put("b", "text " + i);
            row.put("c", i * 1.5);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    @BeforeEach
    void setup() {
        reads.set(0);
        counting.set(false);
        file = ok(Location.parse("mem://b/x.parquet"));
        // Two row groups of three columns: six column chunks.
        ok(new ParquetWriter(ParquetOptions.builder().rows(15000).build()).write(storage, file, table(30000)));
    }

    /**
     * The reads {@code body} makes.
     */
    private int counted(final Runnable body) {
        reads.set(0);
        counting.set(true);
        try {
            body.run();
        } finally {
            counting.set(false);
        }
        return reads.get();
    }

    /**
     * The reads {@code body} makes, checking it gives {@code rows} rows.
     */
    private int counted(final long rows, final IntSupplier body) {
        return counted(() -> assertEquals(rows, body.getAsInt()));
    }

    /**
     * The storage reads of a read of the footer alone.
     */
    private int footer() {
        return counted(() -> ok(new ParquetReader(ParquetOptions.defaults()).schema(storage, file,
                ScanOptions.defaults())));
    }

    /**
     * The metadata of every column chunk of {@code location}, in file order.
     */
    private List<ColumnMetaData> chunks(final Location location) {
        return ok(Reader.footer(storage, location)).groups().stream()
                .flatMap(group -> group.columns().stream()).map(chunk -> chunk.metadata()).toList();
    }

    /**
     * The rows of the batches of {@code size} {@code reader} reads from {@code location}.
     */
    private int batches(final ParquetReader reader, final Location location, final int size) {
        try (var batches = reader.batches(storage, location, size, ScanOptions.defaults())) {
            return batches.mapToInt(batch -> ok(batch).size()).sum();
        }
    }

    @Test
    void testEachColumnChunkIsOneStorageRead() {
        final var metadata = footer();
        // The chunks wholly in the file's last 64 KiB come with the footer.
        final var length = ok(storage.open(file)).length();
        final var before = chunks(file).stream().filter(chunk -> {
            final var start = chunk.dictionaryOffset() != null ? chunk.dictionaryOffset() : chunk.dataOffset();
            return start < length - (64 << 10);
        }).count();
        assertTrue(before >= 1 && before <= 5, "some chunks in the tail: " + before);
        final var reader = new ParquetReader(ParquetOptions.builder().gap(-1).build());
        final List<IntSupplier> paths = List.of(() -> ok(reader.read(storage, file, UNCAPPED)).size(),
                () -> batches(reader, file, 1000));
        for (final var read : paths) {
            assertEquals(metadata + before, counted(30000, read), "the footer, then each chunk before the tail");
        }
    }

    @Test
    void testAChunkPastThePageCapIsReadAPageAtATime() {
        // One dictionary-encoded column: its chunk is a dictionary page and a data page, so a cap one byte below the
        // chunk still holds each page. The file is larger than the tail the footer's read reads. Uncompressed, so the
        // cap bounds a page's stored and decoded size alike.
        final var keys = ok(Location.parse("mem://b/k.parquet"));
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400000; i++) {
            rows.add(Map.of("k", "key " + i % 20));
        }
        ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE).rows(400000).build())
                .write(storage, keys, ok(Table.rows("t", rows))));
        final var size = chunks(keys).getFirst().compressed();
        final var whole = counted(400000, () -> ok(new ParquetReader(ParquetOptions.builder().page(size).build())
                .read(storage, keys, UNCAPPED)).size());
        final var paged = counted(400000, () -> ok(new ParquetReader(ParquetOptions.builder().page(size - 1).build())
                .read(storage, keys, UNCAPPED)).size());
        assertTrue(paged > whole, paged + " reads against " + whole);
    }

    @Test
    void testChunksPastTheReadBudgetAreReadAPageAtATime() {
        // Three uncompressed columns, two row groups: the budget is the page cap, which here holds the largest chunk
        // alone, so the other chunks of a group read in step with it are read page by page.
        final var wide = wide();
        final var sizes = chunks(wide).stream().map(ColumnMetaData::compressed).toList();
        final var largest = sizes.stream().mapToLong(Long::longValue).max().orElseThrow();
        assertTrue(sizes.getFirst() + sizes.get(1) + sizes.get(2) > largest);
        final var expected = new ArrayList<Map<String, Object>>();
        final var whole = counted(() -> rows(new ParquetReader(ParquetOptions.defaults()), wide, expected));
        final var rows = new ArrayList<Map<String, Object>>();
        final var paged = counted(() -> rows(new ParquetReader(ParquetOptions.builder().page(largest).build()), wide,
                rows));
        assertEquals(expected, rows);
        assertTrue(paged > whole, paged + " reads against " + whole);
    }

    /**
     * {@code w.parquet}: 40,000 rows of a, b and c, uncompressed, in row groups of 20,000.
     */
    private Location wide() {
        final var wide = ok(Location.parse("mem://b/w.parquet"));
        ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE).rows(20000).build())
                .write(storage, wide, table(40000)));
        return wide;
    }

    /**
     * Adds the rows of {@code reader}'s batches of 4,096 from {@code location} to {@code out}.
     */
    private void rows(final ParquetReader reader, final Location location, final List<Map<String, Object>> out) {
        try (var batches = reader.batches(storage, location, 4096, ScanOptions.defaults())) {
            batches.forEach(batch -> out.addAll(ok(batch).rows()));
        }
    }

    @Test
    void testEachChunkOfABatchReadIsGivenBackAtItsEnd() {
        // A budget of the largest chunk: the first group's c and the second's b do not fit beside the chunks read in
        // step with them, so each takes a header window and a body; the first group's chunks are given back before
        // the second's are read. 9 reads.
        final var wide = wide();
        final var largest = chunks(wide).stream().mapToLong(ColumnMetaData::compressed).max().orElseThrow();
        final var reader = new ParquetReader(ParquetOptions.builder().page(largest).gap(-1).build());
        assertEquals(9, counted(40000, () -> batches(reader, wide, 4096)));
    }

    @Test
    void testABudgetSharedByTheDecodeThreadsIsGivenBackWhole() {
        // Eight row groups decoded four at a time under a budget of the largest chunk: which chunks the threads read
        // whole depends on the schedule, but the table does not, and every byte comes back.
        final var location = ok(Location.parse("mem://b/groups.parquet"));
        ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE).rows(5000).build())
                .write(storage, location, table(40000)));
        final var largest = chunks(location).stream().mapToLong(ColumnMetaData::compressed).max().orElseThrow();
        final var serial = ParquetOptions.builder().page(largest).build();
        final var expected = ok(new ParquetReader(serial).read(storage, location, UNCAPPED)).rows();
        final var whole = counted(40000, () -> ok(new ParquetReader(serial).read(storage, location, UNCAPPED)).size());
        final var budget = new Budget(largest);
        final var pooled = ParquetOptions.builder().page(largest).concurrency(4).build();
        for (var round = 0; round < 10; round++) {
            assertEquals(expected, ok(Reader.read(storage, location, null, pooled, UNCAPPED, budget)).rows());
        }
        // A serial read under the same budget after them reads every chunk whole: the threads gave back all they
        // took.
        assertEquals(whole, counted(40000, () -> ok(Reader.read(storage, location, null, serial, UNCAPPED, budget))
                .size()));
    }

    @Test
    void testAStreamClosedMidChunkGivesBackItsBudget() {
        // A budget of the largest chunk: a batch stream holds its first group's chunks, all three in step.
        final var wide = wide();
        final var largest = chunks(wide).stream().mapToLong(ColumnMetaData::compressed).max().orElseThrow();
        final var options = ParquetOptions.builder().page(largest).build();
        final var whole = counted(40000, () -> ok(new ParquetReader(options).read(storage, wide, UNCAPPED)).size());
        final var reader = new ParquetReader(options);
        try (var batches = reader.batches(storage, wide, 100, ScanOptions.defaults())) {
            final var iterator = batches.iterator();
            assertEquals(100, ok(iterator.next()).size());
        }
        // The same reader reads as a fresh one: the closed stream gave back the chunks it held.
        assertEquals(whole, counted(40000, () -> ok(reader.read(storage, wide, UNCAPPED)).size()));
    }

    @Test
    void testALimitedReadSharesTheReadersBudget() {
        // A budget of the largest chunk, held by an open batch stream of the same reader: a limited read through that
        // reader cannot read its chunks whole beside it, so it makes more reads than a fresh reader's.
        final var wide = wide();
        final var largest = chunks(wide).stream().mapToLong(ColumnMetaData::compressed).max().orElseThrow();
        final var options = ParquetOptions.builder().page(largest).build();
        final var limited = ScanOptions.builder().limit(20000).maxRows(null).maxBytes(null).build();
        final var fresh = counted(20000, () -> ok(new ParquetReader(options).read(storage, wide, limited)).size());
        final var reader = new ParquetReader(options);
        try (var batches = reader.batches(storage, wide, 100, ScanOptions.defaults())) {
            final var iterator = batches.iterator();
            assertEquals(100, ok(iterator.next()).size());
            final var shared = counted(20000, () -> ok(reader.read(storage, wide, limited)).size());
            assertTrue(shared > fresh, shared + " reads against " + fresh);
        }
    }

    @Test
    void testAChunkLongerThanAnIntIsReadAPageAtATime() {
        // A chunk declaring more bytes than an array holds: never one read, its pages read one at a time until they
        // end.
        final var location = ok(Location.parse("mem://b/small.parquet"));
        ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE).build())
                .write(storage, location, table(10)));
        final var chunk = chunks(location).getFirst();
        final var start = chunk.dictionaryOffset() != null && chunk.dictionaryOffset() > 0 ? chunk.dictionaryOffset()
                : chunk.dataOffset();
        final var input = ok(storage.open(location));
        try (input) {
            final var pages = new Pages(input, start, (long) Integer.MAX_VALUE + 1, CompressionCodec.UNCOMPRESSED,
                    false, Long.MAX_VALUE);
            final var count = counted(() -> assertNotNull(pages.next()));
            assertEquals(2, count, "a header window and a body");
        }
    }
}
