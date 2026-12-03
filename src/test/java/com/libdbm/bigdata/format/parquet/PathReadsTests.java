package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The storage reads of a data file through every path that reads Parquet: a plain read, a scan (its schema, then its
 * read, the footer handed on with its tail), Delta's and Iceberg's file reads. Each case makes a fixed number of
 * storage reads, a small file one read on every path, and gives the same table or failure on every path. A row
 * group's chunks are read as one merged read ({@link ParquetOptions#gap}), unless a case turns merging off. Only the
 * reads of a data file are counted, not those of Delta's log or Iceberg's metadata.
 */
@Timeout(120)
class PathReadsTests {

    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final ScanOptions PROJECTED = ScanOptions.builder().maxRows(null).maxBytes(null)
            .projection(List.of("a")).build();

    private static final ScanOptions FILTERED = ScanOptions.builder().maxRows(null).maxBytes(null)
            .filter(RowFilter.compare("a", FilterOp.LT, 100L)).build();

    /**
     * How a fixture's files are written: row groups of 15,000.
     */
    private static final ParquetOptions WRITTEN = ParquetOptions.builder().rows(15000).build();

    private final AtomicInteger reads = new AtomicInteger();
    private final AtomicBoolean counting = new AtomicBoolean();

    /**
     * The gap the reads merge chunks under: the default, or -1 for a case that reads each chunk by itself.
     */
    private long gap = ParquetOptions.defaults().gap();

    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        final var name = location.toString();
        if (counting.get() && operation == Fault.Operation.READ && name.endsWith(".parquet")
                && !name.contains("_delta_log") && !name.contains("/metadata/")) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    /**
     * 100 rows of {@code id} from 0.
     */
    private static Table small() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100; i++) {
            rows.add(Map.of("id", (long) i));
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * 30,000 rows of {@code a}, {@code b} and {@code c}: two row groups, six chunks.
     */
    private static Table large() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 30000; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", (long) i);
            row.put("b", "text " + i);
            row.put("c", i * 1.5);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * 30,000 rows of an id, a list of longs (every seventh null) and a struct of two longs.
     */
    private static Table nested() {
        final var ids = new ArrayList<Object>();
        final var tags = new ArrayList<Object>();
        final var points = new ArrayList<Object>();
        for (var i = 0L; i < 30000; i++) {
            ids.add(i);
            tags.add(i % 7 == 0 ? null : Written.list(i, i + 1));
            points.add(Written.map("x", i, "y", i * 2));
        }
        return Written.nested(List.of(Field.of("id", DataType.INT64), Written.tags("tags"),
                Field.nested("point", DataType.STRUCT, List.of(Field.of("x", DataType.INT64),
                        Field.of("y", DataType.INT64)))),
                List.of(ids, tags, points), true);
    }

    /**
     * The table {@code path} reads from {@code location}, or batches of 1,000 when {@code batches}.
     */
    private Result<Table, ErrorDetails> read(final Storage storage, final Path path, final Location location,
            final ScanOptions scan, final int concurrency, final boolean batches) {
        final var parquet = ParquetOptions.builder().concurrency(concurrency).gap(gap).build();
        if (batches) {
            final Stream<Result<Table, ErrorDetails>> stream = switch (path) {
                case PLAIN -> new ParquetReader(parquet).batches(storage, location, 1000, scan);
                case SCAN -> {
                    final var made = scan(storage, location, parquet);
                    yield made.batches(1000, scan.projection(), scan.filter());
                }
                case DELTA -> new DeltaReader(DeltaOptions.builder().parquet(parquet).build()).batches(storage,
                        location, 1000, scan);
                case ICEBERG -> new IcebergReader(IcebergOptions.builder().parquet(parquet).build()).batches(storage,
                        location, 1000, scan);
            };
            try (stream) {
                final var tables = new ArrayList<Table>();
                for (final var batch : (Iterable<Result<Table, ErrorDetails>>) stream::iterator) {
                    if (!batch.ok()) {
                        return batch;
                    }
                    tables.add(batch.value());
                }
                return Table.concat(tables);
            }
        }
        return switch (path) {
            case PLAIN -> new ParquetReader(parquet).read(storage, location, scan);
            case SCAN -> scan(storage, location, parquet).read(scan);
            case DELTA -> new DeltaReader(DeltaOptions.builder().parquet(parquet).build()).read(storage, location,
                    scan);
            case ICEBERG -> new IcebergReader(IcebergOptions.builder().parquet(parquet).build()).read(storage,
                    location, scan);
        };
    }

    /**
     * A scan of {@code location} whose schema has been read, as a plan reads it before the rows.
     */
    private static ParquetScan scan(final Storage storage, final Location location, final ParquetOptions options) {
        final var made = ParquetScan.builder(storage, location).options(options).build();
        ok(made.schema());
        return made;
    }

    /**
     * All of {@code location}'s bytes.
     */
    private static byte[] whole(final Storage storage, final Location location) {
        try (var input = ok(storage.open(location))) {
            return ok(input.read(0, (int) input.length()));
        }
    }

    /**
     * Where {@code table} is written for {@code path}: the file, or the table's root.
     */
    private Location write(final Path path, final String name, final Table table) {
        final var location = ok(Location.parse("mem://b/" + name + (path.ordinal() < 2 ? ".parquet" : "")));
        switch (path) {
            case PLAIN, SCAN -> ok(new ParquetWriter(WRITTEN).write(storage, location, table));
            case DELTA -> ok(new DeltaWriter(DeltaOptions.builder().parquet(WRITTEN).build()).write(storage, location,
                    table));
            case ICEBERG -> ok(new IcebergWriter(IcebergOptions.builder().parquet(WRITTEN).build()).write(storage,
                    location, table));
        }
        return location;
    }

    /**
     * The data file of the table at {@code root}, or {@code root} itself for a file.
     */
    private Location data(final Storage storage, final Location root) {
        if (root.toString().endsWith(".parquet")) {
            return root;
        }
        try (var entries = storage.list(root, true)) {
            return entries.map(entry -> ok(entry).location()).filter(location -> {
                final var name = location.toString();
                return name.endsWith(".parquet") && !name.contains("_delta_log") && !name.contains("/metadata/");
            }).findFirst().orElseThrow();
        }
    }

    /**
     * The data-file reads {@code body} makes, and its result.
     */
    private Counted counted(final Supplier<Result<Table, ErrorDetails>> body) {
        reads.set(0);
        counting.set(true);
        try {
            final var result = body.get();
            return new Counted(reads.get(), result);
        } finally {
            counting.set(false);
        }
    }

    /**
     * The reads of {@code path} reading {@code location} with {@code scan}, checking it gives {@code rows} rows.
     */
    private int rows(final Path path, final Location location, final ScanOptions scan, final int concurrency,
            final boolean batches, final long rows) {
        final var counted = counted(() -> read(storage, path, location, scan, concurrency, batches));
        assertEquals(rows, ok(counted.result()).size(), path + " rows");
        return counted.reads();
    }

    @Test
    void testASmallFileIsOneReadOnEveryPath() {
        for (final var path : Path.values()) {
            final var location = write(path, "small-" + path, small());
            assertEquals(1, rows(path, location, UNCAPPED, 1, false, 100), path + " read");
            assertEquals(1, rows(path, location, UNCAPPED, 1, true, 100), path + " batches");
        }
    }

    @Test
    void testALargeFileReadsItsTailAndEachChunkBeforeIt() {
        // 3 reads: the tail, the first group's three chunks merged, and the second group's two chunks before the tail
        // merged; the trailing magic is in the tail. Each chunk by itself: the tail and the five chunks before it.
        for (final var path : Path.values()) {
            final var location = write(path, "large-" + path, large());
            for (final var concurrency : List.of(1, 4)) {
                assertEquals(3, rows(path, location, UNCAPPED, concurrency, false, 30000), path + " " + concurrency);
            }
            assertEquals(3, rows(path, location, UNCAPPED, 1, true, 30000), path + " batches");
            gap = -1;
            assertEquals(6, rows(path, location, UNCAPPED, 1, false, 30000), path + " apart");
            gap = ParquetOptions.defaults().gap();
        }
    }

    @Test
    void testAProjectionReadsOnlyItsChunks() {
        // 3 reads on every path: the tail and column a's two chunks.
        for (final var path : Path.values()) {
            final var location = write(path, "projected-" + path, large());
            assertEquals(3, rows(path, location, PROJECTED, 1, false, 30000), path + " read");
            assertEquals(3, rows(path, location, PROJECTED, 1, true, 30000), path + " batches");
        }
    }

    @Test
    void testAPrunedRowGroupIsNotRead() {
        // 2 reads a path: the tail and the kept group's three chunks merged.
        for (final var path : Path.values()) {
            final var location = write(path, "pruned-" + path, large());
            assertEquals(2, rows(path, location, FILTERED, 1, false, 15000), path + " read");
            assertEquals(2, rows(path, location, FILTERED, 1, true, 15000), path + " batches");
        }
    }

    @Test
    void testNestedColumnsReadEachChunkOnce() {
        for (final var path : Path.values()) {
            final var location = write(path, "nested-" + path, nested());
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, data(storage, location),
                    UNCAPPED));
            assertEquals(30000, table.size());
            // 3 reads a path: the tail and each group's chunks before it merged; each chunk by itself, the tail and
            // seven of the eight chunks.
            assertEquals(3, rows(path, location, UNCAPPED, 1, false, 30000), path + " read");
            assertEquals(3, rows(path, location, UNCAPPED, 4, false, 30000), path + " read on a pool");
            assertEquals(3, rows(path, location, UNCAPPED, 1, true, 30000), path + " batches");
            gap = -1;
            assertEquals(8, rows(path, location, UNCAPPED, 1, false, 30000), path + " apart");
            gap = ParquetOptions.defaults().gap();
        }
    }

    @Test
    void testACorruptChunkFailsAfterItsRead() {
        // 2 reads (the tail, and the first group's chunks merged, b's corrupt), CORRUPT.
        for (final var path : Path.values()) {
            final var location = write(path, "corrupt-" + path, large());
            final var file = data(storage, location);
            final var chunk = ok(Reader.footer(storage, file)).groups().getFirst().columns().get(1).metadata();
            final var bytes = whole(storage, file);
            Arrays.fill(bytes, (int) chunk.dataOffset() + 200, (int) chunk.dataOffset() + 216, (byte) 0xFF);
            ok(storage.delete(file));
            ok(storage.publish(file, bytes));
            for (final var batches : List.of(false, true)) {
                final var counted = counted(() -> read(storage, path, location, UNCAPPED, 1, batches));
                assertEquals(2, counted.reads(), path + " " + batches);
                failsWith(counted.result(), Kind.CORRUPT);
            }
        }
    }

    @Test
    void testAShortChunkIsReadAPageAtATime() {
        // Each chunk by itself, a storage giving column b's first chunk 10 bytes short: the chunk is read again by
        // pages and the table read whole. 8 reads: the tail, a, the short b, b's header window and body, then c, a
        // and b.
        gap = -1;
        for (final var path : Path.values()) {
            final var location = write(path, "short-" + path, large());
            final var size = ok(Reader.footer(storage, data(storage, location))).groups().getFirst().columns().get(1)
                    .metadata().compressed();
            final var shortened = new Short(storage, (int) size);
            final var counted = counted(() -> read(shortened, path, location, UNCAPPED, 1, false));
            assertEquals(8, counted.reads(), path.name());
            assertEquals(30000, ok(counted.result()).size());
        }
    }

    @Test
    void testAShortMergedReadIsReadAChunkAtATime() {
        // A storage giving the first group's merged read 10 bytes short: its chunks are read each by itself and the
        // table read whole. 6 reads: the tail, the short merged read, a, b and c, then the second group's merged
        // read.
        for (final var path : Path.values()) {
            final var location = write(path, "merged-" + path, large());
            final var columns = ok(Reader.footer(storage, data(storage, location))).groups().getFirst().columns();
            final var first = columns.getFirst().metadata();
            final var last = columns.getLast().metadata();
            final var start = first.dictionaryOffset() != null && first.dictionaryOffset() > 0
                    ? first.dictionaryOffset() : first.dataOffset();
            final var end = (last.dictionaryOffset() != null && last.dictionaryOffset() > 0 ? last.dictionaryOffset()
                    : last.dataOffset()) + last.compressed();
            final var shortened = new Short(storage, (int) (end - start));
            final var counted = counted(() -> read(shortened, path, location, UNCAPPED, 1, false));
            assertEquals(6, counted.reads(), path.name());
            assertEquals(30000, ok(counted.result()).size());
        }
    }

    /**
     * The paths a data file is read through.
     */
    private enum Path {
        PLAIN, SCAN, DELTA, ICEBERG
    }

    /**
     * A read's data-file reads and its result.
     *
     * @param reads  the reads
     * @param result the table or failure
     */
    private record Counted(int reads, Result<Table, ErrorDetails> result) {
    }

    /**
     * {@code storage} with every read of {@code count} bytes from a data file answered 10 bytes short.
     */
    private record Short(Storage storage, int count) implements Storage {

        @Override
        public String scheme() {
            return storage.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return storage.open(location).map(input -> new Input() {
                @Override
                public long length() {
                    return input.length();
                }

                @Override
                public Result<byte[], ErrorDetails> read(final long offset, final int size) {
                    final var read = input.read(offset, size);
                    return size == count ? read.map(bytes -> Arrays.copyOf(bytes, bytes.length - 10)) : read;
                }

                @Override
                public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                    return input.stream(offset);
                }

                @Override
                public void close() {
                    input.close();
                }
            });
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return storage.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return storage.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return storage.list(prefix, recursive);
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return storage.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return storage.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return storage.confine(root, location);
        }
    }
}
