package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToLongFunction;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The streaming read through {@link DatasetReader#batches}: batches against the eager read, the footers a streamed
 * read parses with a schema and without, the batch size, a pinned schema that disagrees with a file, the scans the
 * schema pass holds, and the read-ahead's order, bound, close, failure and bytes.
 */
class StreamingTests {

    /**
     * The dataset root of {@link #watched}.
     */
    static final Location ROOT = ok(Location.parse("mem://b/s"));
    /**
     * The number of files {@link #watched} writes.
     */
    static final int FILES = 12;

    /**
     * The batches of the dataset at {@code path}, of at most {@code size} rows, read with {@code reader}.
     */
    static List<Table> batches(final DatasetReader reader, final Path path, final int size, final ScanOptions scan) {
        try (var stream = reader.batches(LOCAL, Location.file(path.toString()), size, scan)) {
            return stream.map(batch -> ok(batch)).toList();
        }
    }

    /**
     * The batches of the dataset at {@code path}, of at most {@code size} rows.
     */
    static List<Table> batches(final Path path, final int size) {
        return batches(READER, path, size, ScanOptions.defaults());
    }

    /**
     * The first element of {@code stream}, closing it.
     */
    static Result<Table, ErrorDetails> first(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.findFirst().orElseThrow();
        }
    }

    /**
     * The values of column {@code name} over {@code batches}, in order.
     */
    static List<Object> column(final List<Table> batches, final String name) {
        final var out = new ArrayList<Object>();
        batches.forEach(batch -> out.addAll(values(batch, name)));
        return out;
    }

    /**
     * A watched storage of {@link #FILES} one-row files {@code f00.parquet} up, file {@code i} holding id {@code i},
     * the reads of an earlier file held longer when {@code reversed}, so files read at once finish in reverse order,
     * and of a later file otherwise, so files read ahead are still being read when the first is taken.
     */
    static Watched watched(final boolean reversed) {
        final var storage = new Watched(location -> {
            if (!location.name().startsWith("f")) {
                return 0;
            }
            final var index = Integer.parseInt(location.name().substring(1, 3));
            return (reversed ? FILES - index : index) * 2L;
        });
        for (var i = 0; i < FILES; i++) {
            parquet(storage.inner, ok(ROOT.child("f%02d.parquet".formatted(i))), ids(i));
        }
        return storage;
    }

    /**
     * A reader of {@code concurrency}, pinned to the ids' schema when {@code pinned}.
     */
    private static DatasetReader reader(final int concurrency, final boolean pinned) {
        return new DatasetReader(DatasetOptions.builder().concurrency(concurrency).schema(pinned ? ids().schema()
                : null).build());
    }

    /**
     * Two files of 6,000,000 {@code id}s in 60 row groups, 48 MB of {@code id}s each.
     */
    private static Location groups(final Watched storage) {
        final var root = ok(Location.parse("mem://b/groups"));
        final var writer = new ParquetWriter(ParquetOptions.builder().rows(100_000).build());
        final var rows = 6_000_000;
        final var column = ok(IntegerColumn.of("id", DataType.INT64, LongStream.range(0, rows).boxed().toList(),
                false));
        final var table = ok(Table.of("t", List.of(column), new Schema(List.of(Field.of("id", DataType.INT64,
                false)))));
        for (var i = 0; i < 2; i++) {
            ok(writer.write(storage.inner, ok(root.child("f" + i + ".parquet")), table));
        }
        return root;
    }

    /**
     * The column chunks decoded once the first batch of {@link #groups} has arrived at a concurrency of 2 and the
     * read-ahead has had {@code millis} to fill, or as soon as {@code goal} are decoded.
     */
    private static long ahead(final Watched storage, final Location root, final DatasetOptions options,
            final int goal, final long millis) throws InterruptedException {
        final var reader = new DatasetReader(options);
        final var first = new Counters();
        try (var stream = first.measure(() -> reader.batches(storage, root, 100_000, ScanOptions.defaults()))) {
            assertEquals(100_000, ok(stream.iterator().next()).size());
            final var deadline = System.nanoTime() + millis * 1_000_000;
            while (first.columns.get() < goal && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            return first.columns.get();
        }
    }

    /**
     * A pinned schema that types a file's column otherwise is SCHEMA, as every other type conflict across files, and
     * a decimal at a wider scale than the pinned field's is one too.
     */
    @Test
    void testAPinnedSchemaThatDisagreesWithAFileIsSCHEMA(@TempDir final Path directory) {
        parquet(directory.resolve("a.parquet"), ids(1, 2));
        final var pinned = new DatasetReader(DatasetOptions.builder().schema(new Schema(List.of(Field.of("id",
                DataType.STRING), Field.of("v", DataType.FLOAT64)))).build());
        failsWith(first(pinned.batches(LOCAL, Location.file(directory.toString()), 10, ScanOptions.defaults())),
                Kind.SCHEMA, "Column id has type int64 but schema field declares string");
        final var narrower = new DatasetReader(DatasetOptions.builder().schema(new Schema(List.of(Field.of("id",
                DataType.INT32)))).build());
        failsWith(first(narrower.batches(LOCAL, Location.file(directory.toString()), 10, ScanOptions.defaults())),
                Kind.SCHEMA, "Column id has type int64 but schema field declares int32");
        final var wider = new DatasetReader(DatasetOptions.builder().schema(new Schema(List.of(Field.of("id",
                DataType.INT64), Field.of("v", DataType.FLOAT64)))).build());
        assertEquals(List.of(1L, 2L), values(ok(first(wider.batches(LOCAL, Location.file(directory.toString()), 10,
                ScanOptions.defaults()))), "id"));
    }

    /**
     * The schema pass keeps every scan's footer up to 256 files and no file open: each file is opened twice, once by
     * the pass and once by the stream, and its footer parsed once, and past 256 every file keeps only its pushdown and
     * is parsed again when the reader keeps no footer (the footer cache would serve them). The rows are the same, and
     * at most {@link DatasetReader#PASS} inputs are open at once, the pass's.
     */
    @Test
    void testPastTheKeptScansEachFileIsParsedAgain() {
        final var reader = new DatasetReader(DatasetOptions.builder().footers(0).build());
        for (final var files : List.of(64, 65, 257)) {
            final var storage = new Watched(location -> 0);
            final var root = ok(Location.parse("mem://b/many"));
            for (var i = 0; i < files; i++) {
                parquet(storage.inner, ok(root.child("f%03d.parquet".formatted(i))), ids(i));
            }
            final var counters = new Counters();
            final var ids = counters.measure(() -> {
                try (var stream = reader.batches(storage, root, 10, ScanOptions.builder()
                        .projection(List.of("id")).build())) {
                    return stream.flatMap(batch -> values(ok(batch), "id").stream()).toList();
                }
            });
            assertEquals(LongStream.range(0, files).boxed().toList(), ids);
            assertEquals(files <= 256 ? files : 2L * files, counters.footers.get(), files + " footers");
            assertEquals(2 * files, storage.opened.get(), files + " opens");
            assertEquals(storage.opened.get(), storage.closed.get());
            // The pass's, which holds none past its schema read; the stream reads one at a concurrency of 1.
            assertTrue(storage.peak.get() <= DatasetReader.PASS, storage.peak + " open at once");
            assertEquals((long) files, counters.columns.get());
        }
    }

    /**
     * Without a pinned schema each file is opened twice, by the schema pass, which closes it, and by the stream, at
     * {@code concurrency} 1, 2 and 8, projected or not; with a pinned schema there is no pass, and each is opened
     * once.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testEachFileIsOpenedByThePassAndByTheStream(final int concurrency) {
        for (final var pinned : List.of(false, true)) {
            for (final var projection : Arrays.asList(null, List.of("id"))) {
                final var storage = watched(true);
                try (var stream = reader(concurrency, pinned).batches(storage, ROOT, 10, ScanOptions.builder()
                        .projection(projection).build())) {
                    assertEquals(FILES, stream.mapToInt(batch -> ok(batch).size()).sum());
                }
                assertEquals(pinned ? FILES : 2 * FILES, storage.opened.get(), pinned + " " + projection);
                assertEquals(storage.opened.get(), storage.closed.get());
            }
        }
    }

    /**
     * The read-ahead keeps the files' order whatever the order their reads finish in.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testTheReadAheadKeepsFileOrder(final int concurrency) {
        for (final var pinned : List.of(true, false)) {
            final var storage = watched(true);
            try (var stream = reader(concurrency, pinned).batches(storage, ROOT, 10, ScanOptions.defaults())) {
                final var ids = stream.flatMap(batch -> values(ok(batch), "id").stream()).toList();
                assertEquals(LongStream.range(0, FILES).boxed().toList(), ids);
            }
            assertEquals(storage.opened.get(), storage.closed.get());
        }
    }

    /**
     * The read-ahead holds at most {@code concurrency} files: when file {@code j}'s batch is taken, no file past
     * {@code j + concurrency - 1} has been opened.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testTheReadAheadHoldsAtMostConcurrencyFiles(final int concurrency) {
        final var storage = watched(true);
        try (var stream = reader(concurrency, true).batches(storage, ROOT, 10, ScanOptions.defaults())) {
            final var iterator = stream.iterator();
            for (var j = 0; j < FILES; j++) {
                assertEquals(List.of((long) j), values(ok(iterator.next()), "id"));
                assertTrue(storage.opened.get() <= Math.min(j + concurrency, FILES),
                        "file " + j + ": " + storage.opened.get() + " opened");
            }
        }
    }

    /**
     * Closing the stream part way closes every file it opened, those read ahead included.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testClosingTheStreamClosesEveryFileItOpened(final int concurrency) {
        for (final var pinned : List.of(true, false)) {
            final var storage = watched(false);
            try (var stream = reader(concurrency, pinned).batches(storage, ROOT, 10, ScanOptions.defaults())) {
                assertEquals(List.of(0L), values(ok(stream.iterator().next()), "id"));
            }
            assertTrue(storage.opened.get() > 0);
            assertEquals(storage.opened.get(), storage.closed.get());
        }
    }

    /**
     * A file that fails ends the stream with its Err, after the batches of the files before it and before any of the
     * files after it, read ahead or not; every file opened is closed.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    @Timeout(30)
    void testAFailingFileEndsTheStreamWithItsErr(final int concurrency) {
        final var storage = watched(true);
        final var broken = ok(ROOT.child("f03.parquet"));
        ok(storage.inner.delete(broken));
        ok(storage.inner.publish(broken, "not a parquet file".getBytes(StandardCharsets.UTF_8)));
        try (var stream = reader(concurrency, true).batches(storage, ROOT, 10, ScanOptions.defaults())) {
            final var all = stream.toList();
            assertEquals(4, all.size());
            for (var i = 0; i < 3; i++) {
                assertEquals(List.of((long) i), values(ok(all.get(i)), "id"));
            }
            assertFalse(all.getLast().ok());
        }
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    /**
     * Above a concurrency of 1 the first batch arrives after its file's first row groups, not the whole file, and the
     * files read ahead are decoded no further than the read-ahead's bytes: two files of 6,000,000 rows in 60 row
     * groups, 48 MB of {@code id}s each, 96 MB against the 64 MiB the two files' shared budget holds at the default
     * {@link DatasetOptions#ahead}; the column chunks decoded are counted.
     */
    @Test
    @Timeout(60)
    void testTheFirstBatchArrivesBeforeItsFileIsReadWhole() throws InterruptedException {
        final var storage = new Watched(location -> 0);
        final var root = groups(storage);
        final var options = DatasetOptions.builder().concurrency(2).build();
        final var whole = new Counters();
        whole.measure(() -> {
            try (var stream = new DatasetReader(options).batches(storage, root, 100_000, ScanOptions.defaults())) {
                assertEquals(120, stream.count());
            }
            return null;
        });
        assertEquals(120, whole.columns.get());
        // The budget holds 64 MiB, 84 of the 120 batches of 800 KB, beside the batch taken, and each file's thread
        // one more queued and one in hand.
        final var count = ahead(storage, root, options, 121, 300);
        assertTrue(count <= 89, count + " column chunks read of 120");
    }

    /**
     * The read-ahead's bytes a file default to 32 MiB, and one below 1 is INVALID before any read.
     */
    @Test
    void testTheReadAheadDefaultsTo32MiBAFileAndRefusesLess() {
        assertEquals(32L << 20, DatasetOptions.defaults().ahead());
        assertEquals(DatasetOptions.AHEAD, DatasetOptions.builder().concurrency(8).build().ahead());
        final var message = "DatasetOptions.ahead must be at least 1 (got 0)";
        final var bad = DatasetOptions.builder().concurrency(2).ahead(0).build();
        failsWith(bad.check(), Kind.INVALID, message);
        final var storage = watched(false);
        try (var stream = new DatasetReader(bad).batches(storage, ROOT, 10, ScanOptions.defaults())) {
            final var all = stream.toList();
            assertEquals(1, all.size());
            failsWith(all.getFirst(), Kind.INVALID, message);
        }
        assertEquals(0, storage.opened.get());
    }

    /**
     * A larger {@link DatasetOptions#ahead} lets the file past the head decode further while the head is
     * read: at 64 MiB a file the two files' budget of 128 MiB holds both files' 96 MB, so every one of the 120
     * column chunks is decoded after the first batch, where the default's 64 MiB stops at 89 at most.
     */
    @Test
    @Timeout(60)
    void testALargerReadAheadLetsAFilePastTheHeadDecodeFurther() throws InterruptedException {
        final var storage = new Watched(location -> 0);
        final var root = groups(storage);
        final var standard = ahead(storage, root, DatasetOptions.builder().concurrency(2).build(), 121, 300);
        final var larger = ahead(storage, root, DatasetOptions.builder().concurrency(2).ahead(64L << 20).build(),
                120, 10_000);
        assertTrue(standard <= 89, standard + " column chunks read of 120 at the default");
        assertEquals(120L, larger);
    }

    /**
     * A CSV or JSON batch stream drained, or ended by a failure, without being closed leaves no file open.
     */
    @Test
    void testADrainedCSVOrJSONStreamClosesItsFile() {
        final var storage = new Watched(location -> 0);
        final var csv = Location.parse("mem://b/t.csv").value();
        final var json = Location.parse("mem://b/t.jsonl").value();
        final var bad = Location.parse("mem://b/bad.jsonl").value();
        ok(storage.inner.publish(csv, "a\n1\n2\n".getBytes(StandardCharsets.UTF_8)));
        ok(storage.inner.publish(json, "{\"a\":1}\n{\"a\":2}\n".getBytes(StandardCharsets.UTF_8)));
        ok(storage.inner.publish(bad, "{\"a\":1}\nnot json\n".getBytes(StandardCharsets.UTF_8)));
        final var drained = new ArrayList<Result<Table, ErrorDetails>>();
        new CSVReader(CSVOptions.defaults()).batches(storage, csv, 1, ScanOptions.defaults()).iterator()
                .forEachRemaining(drained::add);
        new JSONReader(JSONOptions.defaults()).batches(storage, json, 1, ScanOptions.defaults(), null).iterator()
                .forEachRemaining(drained::add);
        new JSONReader(JSONOptions.defaults()).batches(storage, bad, 1, ScanOptions.defaults(), null).iterator()
                .forEachRemaining(drained::add);
        assertTrue(drained.stream().anyMatch(batch -> !batch.ok()), "the bad file fails");
        assertEquals(3, storage.opened.get());
        assertEquals(0, storage.live.get());
    }

    /**
     * A storage that counts the inputs opened, closed and open at once and the entries listed, holds a file's reads
     * for its delay, fails the reads of the files named {@code broken}, throws from the reads of the files named
     * {@code thrown}, keeps the threads that opened an input, and keeps a weak reference to every array its inputs'
     * reads return, so a test can count the arrays a reader still holds.
     */
    static final class Watched implements Storage {

        final MemoryStorage inner;
        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        final AtomicInteger live = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final Set<String> files = ConcurrentHashMap.newKeySet();
        final Queue<WeakReference<byte[]>> reads = new ConcurrentLinkedQueue<>();
        final Set<String> broken = ConcurrentHashMap.newKeySet();
        final Set<String> thrown = ConcurrentHashMap.newKeySet();
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final AtomicInteger listed = new AtomicInteger();

        Watched(final ToLongFunction<Location> delay) {
            this.inner = new MemoryStorage((operation, location) -> {
                if (operation == Fault.Operation.READ && broken.contains(location.name())) {
                    return Optional.of(new Fault.Injection(Result.fail(Kind.IO, "broken").error(), false));
                }
                if (operation == Fault.Operation.READ) {
                    try {
                        Thread.sleep(delay.applyAsLong(location));
                    } catch (final InterruptedException error) {
                        Thread.currentThread().interrupt();
                    }
                }
                return Optional.empty();
            });
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> {
                opened.incrementAndGet();
                peak.accumulateAndGet(live.incrementAndGet(), Math::max);
                files.add(location.name());
                threads.add(Thread.currentThread());
                return new Input() {
                    @Override
                    public long length() {
                        return input.length();
                    }

                    @Override
                    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                        if (thrown.contains(location.name())) {
                            throw new IllegalStateException("thrown");
                        }
                        final var read = input.read(offset, count);
                        if (read instanceof Ok<byte[], ErrorDetails>(var array)) {
                            reads.add(new WeakReference<>(array));
                        }
                        return read;
                    }

                    @Override
                    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                        return input.stream(offset);
                    }

                    @Override
                    public void close() {
                        closed.incrementAndGet();
                        live.decrementAndGet();
                        input.close();
                    }
                };
            });
        }

        /**
         * How many arrays the inputs' reads returned are still held by someone, after a collection.
         */
        int held() {
            System.gc();
            return (int) reads.stream().filter(reference -> reference.get() != null).count();
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return inner.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return inner.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return inner.list(prefix, recursive).peek(entry -> listed.incrementAndGet());
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return inner.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return inner.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return inner.confine(root, location);
        }
    }

    @Nested
    class ReadBatchesStreaming {

        @TempDir
        Path directory;

        @BeforeEach
        void setup() {
            parquet(directory.resolve("year=2024/p.parquet"), ids(0, 1, 2, 3, 4));
            parquet(directory.resolve("year=2023/p.parquet"), ids(5, 6, 7, 8, 9));
        }

        @Test
        void testConcatenatedBatchesEqualEagerReadRowsSchemaPartitions() {
            final var eager = ok(READER.read(LOCAL, Location.file(directory.toString()), ScanOptions.defaults()));
            final var batches = batches(directory, 3);
            assertTrue(batches.stream().allMatch(batch -> batch.size() <= 3));
            assertEquals(eager.schema().names(), batches.getFirst().schema().names());
            final var ids = column(batches, "id");
            assertEquals(eager.size(), ids.size());
            assertEquals(new HashSet<>(values(eager, "id")), new HashSet<>(ids));
            assertEquals(Set.of(2023L, 2024L), new HashSet<>(column(batches, "year")));
        }

        @Test
        void testAPinnedSchemaStreamsCorrectlySkipsTheMetadataPrePass() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("v", DataType.FLOAT64, false), Field.of("year", DataType.INT64, true)));
            final var reader = new DatasetReader(DatasetOptions.builder().schema(schema).build());
            final var batches = batches(reader, directory, 3, ScanOptions.defaults());
            assertEquals(List.of("id", "v", "year"), batches.getFirst().schema().names());
            assertEquals(Set.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), new HashSet<>(column(batches, "id")));
        }

        @Test
        void testProjectionUnknownColumnParityWithEager() {
            final var batches = batches(READER, directory, 4, ScanOptions.builder().projection(List.of("id", "year"))
                    .build());
            assertEquals(List.of("id", "year"), batches.getFirst().schema().names());
            failsWith(first(READER.batches(LOCAL, Location.file(directory.toString()), 10_000, ScanOptions.builder()
                    .projection(List.of("nope")).build())), Kind.INVALID, "Unknown column(s) in projection: nope");
        }

        @Test
        void testFilterPrunesWholePartitionsFromTheStream() {
            final var batches = batches(READER, directory, 10_000, ScanOptions.builder().filter(RowFilter.compare(
                    "year", FilterOp.EQ, 2024)).build());
            final var years = column(batches, "year");
            assertTrue(years.stream().allMatch(year -> year.equals(2024L)));
            assertEquals(5, years.size());
        }

        @Test
        void testNullFillsAcrossHeterogeneousFiles(@TempDir final Path other) {
            parquet(other.resolve("a.parquet"), ok(Table.rows("t", List.of(Map.of("a", 1L), Map.of("a", 2L)))));
            parquet(other.resolve("b.parquet"), ok(Table.rows("t", List.of(Map.of("b", "x")))));
            final var batches = batches(other, 10_000);
            batches.forEach(batch -> assertEquals(List.of("a", "b"), batch.schema().names()));
            assertEquals(Arrays.asList(1L, 2L, null), column(batches, "a"));
            assertEquals(Arrays.asList(null, null, "x"), column(batches, "b"));
        }
    }

    @Nested
    class FooterParsesPerFile {

        @TempDir
        Path directory;

        private Schema schema() {
            return new Schema(List.of(Field.of("a", DataType.INT64, false), Field.of("b", DataType.INT64, false)));
        }

        private void write(final String prefix) {
            for (var i = 0; i < 3; i++) {
                parquet(directory.resolve(prefix + i + ".parquet"), ok(Table.rows("t", List.of(Map.of("a", (long) i,
                        "b", i * 2L)), schema())));
            }
        }

        /**
         * The footers a streamed read of the dataset with {@code options} parses.
         */
        private long footers(final DatasetOptions options) {
            final var counters = new Counters();
            final var batches = counters.measure(() -> batches(new DatasetReader(options), directory, 10_000,
                    ScanOptions.defaults()));
            assertEquals(3, batches.stream().mapToInt(Table::size).sum());
            return counters.footers.get();
        }

        @Test
        void testAnExplicitSchemaSkipsTheStreamingPrePassEntirely() {
            write("h");
            assertEquals(3, footers(DatasetOptions.builder().schema(schema()).build()));
        }

        /**
         * The schema pass keeps its scans for the stream, so each footer is parsed once.
         */
        @Test
        void testWithoutASchemaStreamingPaysADocumentedPrePass() {
            write("k");
            assertEquals(3, footers(DatasetOptions.defaults()));
        }
    }

    @Nested
    class StreamingSizeGuard {

        @Test
        void testDatasetReadBatchesBatchSize0IsInvalid(@TempDir final Path directory) throws IOException {
            final var path = Files.writeString(directory.resolve("a.csv"), "id\n1\n");
            failsWith(first(READER.batches(LOCAL, Location.file(path.toString()), 0, ScanOptions.defaults())),
                    Kind.INVALID, "The batch size must be at least 1: 0");
        }
    }

    @Nested
    class BatchSizeEverywhere {

        @TempDir
        Path directory;

        /**
         * The dataset's batches honour the batch size; the other readers' are {@code dataframe.IOTests}'.
         */
        @Test
        void testEveryBatchReaderHonoursIt() {
            parquet(directory.resolve("set/a.parquet"), ok(Table.rows("t", List.of(Map.of("id", 1L, "n", 10L),
                    Map.of("id", 2L, "n", 20L), Map.of("id", 3L, "n", 30L)))));
            assertEquals(List.of(2, 1), batches(directory.resolve("set"), 2).stream().map(Table::size).toList());
        }

        /**
         * A batch size below 1 is the first Err of a dataset read; Delta's and Iceberg's are tested with them.
         */
        @Test
        void testABatchSizeBelow1IsTheFirstErrOfALakeRead() {
            try (var stream = READER.batches(LOCAL, Location.file(directory.toString()), 0, ScanOptions.defaults())) {
                final var all = stream.toList();
                assertEquals(1, all.size());
                failsWith(all.getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
            }
        }
    }
}
