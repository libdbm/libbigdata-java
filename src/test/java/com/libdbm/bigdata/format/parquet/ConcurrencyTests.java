package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Concurrent row-group decoding ({@link ParquetOptions#concurrency}): row groups decoded in parallel, file reader
 * concurrency, and the parallel read through Storage. Every
 * multi-row-group fixture and written file reads at concurrency 2 and 8 exactly as at 1, failures and counters
 * included; a cap breach in a later group is the serial read's Err; the pool's threads are gone after every read; and
 * nested files and batches read serially.
 */
class ConcurrencyTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();
    private static final LocalStorage LOCAL = new LocalStorage();
    private static final String THREAD = "parquet-read-";
    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();
    @TempDir
    static Path directory;
    /**
     * A file of 9 row groups of 1000 rows, with nulls, text and doubles, and a
     * column of distinct text, so the file is past the 64 KiB tail its footer is read with: its first
     * row groups are read on the pool, not served from the tail.
     */
    private static Location groups;

    @BeforeAll
    static void setup() throws IOException {
        groups = Location.file(directory.resolve("groups.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(1000).build()).write(LOCAL, groups, table()));
        assertTrue(Files.size(Path.of(groups.path())) > 3 * (64 << 10), "size " + Files.size(Path.of(groups.path())));
    }

    private static Table table() {
        final var ids = new ArrayList<Long>();
        final var numbers = new ArrayList<Long>();
        final var texts = new ArrayList<String>();
        final var doubles = new ArrayList<Double>();
        final var distinct = new ArrayList<String>();
        for (var i = 0L; i < 9000; i++) {
            ids.add(i);
            numbers.add(i % 7 == 0 ? null : i * 3);
            texts.add(i % 5 == 0 ? null : "s" + i % 113);
            doubles.add(i / 8.0);
            distinct.add(i % 3 == 0 ? null : Long.toHexString(i * 0x9E3779B97F4A7C15L)
                    + Long.toHexString(i * 0xC2B2AE3D27D4EB4FL));
        }
        return Written.table(List.of(Written.longs("id", DataType.INT64, ids, false),
                Written.longs("n", DataType.INT64, numbers, true), ok(StringColumn.of("s", texts)),
                ok(FloatColumn.of("d", DataType.FLOAT64, doubles, false)), ok(StringColumn.of("t", distinct))),
                Field.of("id", DataType.INT64, false), Field.of("n", DataType.INT64, true),
                Field.of("s", DataType.STRING, true), Field.of("d", DataType.FLOAT64, false),
                Field.of("t", DataType.STRING, true));
    }

    private static ParquetOptions concurrency(final int count) {
        return ParquetOptions.builder().concurrency(count).build();
    }

    private static Result<Table, ErrorDetails> read(final Storage storage, final Location location,
            final ParquetOptions options, final ScanOptions scan) {
        return new ParquetReader(options).read(storage, location, scan);
    }

    /**
     * {@code result} as text: the error's kind and message, or the table's schema and every value in order.
     */
    private static String describe(final Result<Table, ErrorDetails> result) {
        return switch (result) {
            case Err<Table, ErrorDetails>(var error) -> error.kind().name() + " " + error.message();
            case Ok<Table, ErrorDetails>(var table) -> {
                final var out = new StringBuilder(table.name()).append(' ').append(table.schema());
                for (final var column : table.columns()) {
                    out.append('\n').append(column.name()).append(' ')
                            .append(render(column.values()));
                }
                yield out.toString();
            }
        };
    }

    /**
     * {@code value} as text, the bytes of binary values included at any depth.
     */
    private static String render(final Object value) {
        return switch (value) {
            case byte[] bytes -> Arrays.toString(bytes);
            case List<?> list -> list.stream().map(ConcurrencyTests::render).toList().toString();
            case Map<?, ?> map -> map.entrySet().stream()
                    .map(entry -> render(entry.getKey()) + "=" + render(entry.getValue())).toList().toString();
            case null, default -> String.valueOf(value);
        };
    }

    /**
     * A read described, with the counters it moved.
     */
    private static String counted(final Storage storage, final Location location, final ParquetOptions options,
            final ScanOptions scan) {
        final var footers = Counters.current().footers.get();
        final var columns = Counters.current().columns.get();
        final var pruned = Counters.current().pruned.get();
        final var result = describe(read(storage, location, options, scan));
        final var counters = Counters.current();
        return result + "\nfooters " + (counters.footers.get() - footers) + " columns "
                + (counters.columns.get() - columns) + " pruned " + (counters.pruned.get() - pruned);
    }

    /**
     * The live threads of a concurrent read's pool.
     */
    private static List<Thread> pooled() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith(THREAD) && thread.isAlive()).toList();
    }

    /**
     * A memory storage that records the thread of every read, and holds a copy of {@code location}.
     */
    private static final class Recorded {

        private final List<String> threads = new CopyOnWriteArrayList<>();
        private final MemoryStorage storage;
        private final Location location = Location.parse("mem://test/groups.parquet").value();

        Recorded(final Location source, final int failing) {
            final var count = new AtomicInteger();
            storage = new MemoryStorage((operation, target) -> {
                if (operation != Fault.Operation.READ) {
                    return Optional.empty();
                }
                final var name = Thread.currentThread().getName();
                threads.add(name);
                if (name.startsWith(THREAD) && count.incrementAndGet() == failing) {
                    return Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "injected"), false));
                }
                return Optional.empty();
            });
            final var output = ok(storage.create(location));
            ok(output.write(Written.read(Path.of(source.path()))));
            ok(output.commit());
        }

        /**
         * The reads made on the pool's threads.
         */
        long pooled() {
            return threads.stream().filter(name -> name.startsWith(THREAD)).count();
        }
    }

    @Nested
    class RowGroupsDecodedInParallel {

        @Test
        void testMatchTheSerialReadInOrderAndContent() {
            final var serial = describe(read(LOCAL, groups, concurrency(1), ScanOptions.defaults()));
            assertTrue(serial.contains("id [0, 1, 2,"), serial.substring(0, 200));
            for (final var count : List.of(2, 4, 16)) {
                assertEquals(serial, describe(read(LOCAL, groups, concurrency(count), ScanOptions.defaults())));
            }
        }

        @Test
        void testHonorProjectionAndRowGroupPruning() {
            final var scan = ScanOptions.builder().projection(List.of("s", "id"))
                    .filter(RowFilter.compare("id", FilterOp.GE, 6500L)).build();
            final var serial = read(LOCAL, groups, concurrency(1), scan);
            assertEquals(3000, ok(serial).size());
            assertEquals(describe(serial), describe(read(LOCAL, groups, concurrency(4), scan)));
        }

        @Test
        void testStopAtTheRowCapLikeTheSerialRead() {
            final var scan = ScanOptions.builder().maxRows(2500L).build();
            final var error = failsWith(read(LOCAL, groups, concurrency(4), scan), Kind.LIMIT);
            assertEquals(describe(read(LOCAL, groups, concurrency(1), scan)), "LIMIT " + error.message());
        }

        @Test
        void testRowGroupsAreDecodedOnThePoolAndTheSameBytesAreRead() {
            final var serial = new Recorded(groups, 0);
            final var parallel = new Recorded(groups, 0);
            final var expected = describe(read(serial.storage, serial.location, concurrency(1), UNCAPPED));
            assertEquals(expected, describe(read(parallel.storage, parallel.location, concurrency(4), UNCAPPED)));
            assertEquals(0, serial.pooled());
            assertTrue(parallel.pooled() > 0);
            assertEquals(serial.threads.size(), parallel.threads.size());
            assertTrue(pooled().isEmpty());
        }

        @Test
        void testPrunedGroupsAndGroupsPastTheRowCapAreNotDecoded() {
            // Groups pruned before the first one kept, and after it.
            final var before = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 6500L)).build();
            final var after = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, 1500L)).build();
            final var capped = ScanOptions.builder().maxRows(2500L).build();
            for (final var scan : List.of(before, after, capped)) {
                final var serial = new Recorded(groups, 0);
                final var parallel = new Recorded(groups, 0);
                assertEquals(describe(read(serial.storage, serial.location, concurrency(1), scan)),
                        describe(read(parallel.storage, parallel.location, concurrency(8), scan)));
                assertEquals(serial.threads.size(), parallel.threads.size());
            }
        }
    }

    @Nested
    class FileReaderConcurrency {

        @RegisterExtension
        final Stores stores = new Stores();

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testConcurrentReadBytesOnASharedHandleAreNotInterleaved(final String name) throws Exception {
            // 256 distinct 16-byte blocks: block i is all-byte-value i.
            final var bytes = new byte[256 * 16];
            for (var i = 0; i < bytes.length; i++) {
                bytes[i] = (byte) (i / 16);
            }
            final var storage = stores.storage(name);
            final var location = stores.root(name).child("blocks.bin").value();
            final var output = ok(storage.create(location));
            ok(output.write(bytes));
            ok(output.commit());
            try (Input input = ok(storage.open(location));
                    var pool = Executors.newFixedThreadPool(16)) {
                final var reads = new ArrayList<Future<Result<byte[], ErrorDetails>>>();
                for (var i = 0; i < 256; i++) {
                    final var offset = i * 16L;
                    reads.add(pool.submit(() -> input.read(offset, 16)));
                }
                for (var i = 0; i < 256; i++) {
                    final var block = ok(reads.get(i).get());
                    final var expected = new byte[16];
                    Arrays.fill(expected, (byte) i);
                    assertEquals(Arrays.toString(expected), Arrays.toString(block), "block " + i + " corrupted");
                }
            }
        }
    }

    @Nested
    class ParquetReadThroughStorage {

        @RegisterExtension
        final Stores stores = new Stores();

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAParallelReadReturnsTheSameRows(final String name) {
            final var storage = stores.storage(name);
            final var location = stores.root(name).child("t.parquet").value();
            ok(new ParquetWriter(ParquetOptions.builder().rows(300).build()).write(storage, location,
                    Written.store(1000)));
            final var table = ok(read(storage, location, concurrency(4), ScanOptions.defaults()));
            assertEquals(Written.range(1000), table.column("id").value().orElseThrow().values());
        }
    }

    @Nested
    class SameAsSerial {

        /**
         * Every fixture with more than one row group.
         */
        private static List<Location> fixtures() throws IOException {
            try (Stream<Path> paths = Files.walk(Chunks.root())) {
                return paths.filter(path -> path.toString().endsWith(".parquet"))
                        .map(path -> Location.file(path.toString()))
                        .filter(location -> Reader.footer(LOCAL,
                                location) instanceof Ok<FileMetaData, ErrorDetails>(var footer)
                                && footer.groups().size() > 1)
                        .sorted((left, right) -> left.path().compareTo(right.path())).toList();
            }
        }

        /**
         * Every written file: those 'Parquet read' tests write, and the plain flat and nested references.
         */
        private static List<Location> written() {
            final var out = new ArrayList<Location>();
            for (final var file : Written.files()) {
                out.add(Written.write(directory, file.name()));
            }
            final var plain = directory.resolve("plain");
            final var nested = plain.resolve("nested");
            try {
                Files.createDirectories(nested);
            } catch (final IOException error) {
                throw new IllegalStateException(error);
            }
            for (final var file : Written.plains()) {
                out.add(Written.write(plain, file));
            }
            for (final var file : Written.nesteds()) {
                out.add(Written.write(nested, file));
            }
            return out;
        }

        private static void compare(final List<Location> files, final List<String> differences) {
            final var tolerant = ParquetOptions.builder().tolerate(true);
            for (final var file : files) {
                for (final var options : List.of(ParquetOptions.builder(), tolerant)) {
                    final var serial = counted(LOCAL, file, options.concurrency(1).build(), ScanOptions.defaults());
                    for (final var count : List.of(2, 8)) {
                        final var actual = counted(LOCAL, file, options.concurrency(count).build(),
                                ScanOptions.defaults());
                        if (!serial.equals(actual)) {
                            differences.add(file.path() + " at " + count + "\n" + serial + "\n" + actual);
                        }
                    }
                }
            }
        }

        @Test
        void testEveryMultiRowGroupFixtureAndWrittenFileReadsAsTheSerialRead() throws IOException {
            final var fixtures = fixtures();
            assertTrue(fixtures.size() >= 10, "fixtures " + fixtures.size());
            final var differences = new ArrayList<String>();
            compare(fixtures, differences);
            compare(written(), differences);
            assertEquals(List.of(), differences);
            assertTrue(pooled().isEmpty());
        }

        @Test
        void testACapBreachInALaterGroupIsTheSerialErr() {
            final var memory = ok(read(LOCAL, groups, concurrency(1), UNCAPPED)).memory();
            var breaches = 0;
            for (var step = 1; step <= 40; step++) {
                final var bytes = ScanOptions.builder().maxBytes(memory * step / 20).build();
                final var rows = ScanOptions.builder().maxRows(step * 250L).maxBytes(memory * step / 10).build();
                for (final var scan : List.of(bytes, rows)) {
                    final var serial = counted(LOCAL, groups, concurrency(1), scan);
                    if (serial.startsWith("LIMIT")) {
                        breaches++;
                    }
                    for (final var count : List.of(2, 8)) {
                        assertEquals(serial, counted(LOCAL, groups, concurrency(count), scan));
                    }
                }
            }
            assertTrue(breaches > 20, "breaches " + breaches);
            assertTrue(pooled().isEmpty());
        }

        @Test
        void testAnEarlierFailureWinsInFileOrder() throws IOException {
            // The last row group's first page header overwritten: CORRUPT, unless a cap stops the read before it.
            final var path = directory.resolve("corrupt.parquet");
            Files.copy(Path.of(groups.path()), path);
            final var location = Location.file(path.toString());
            final var footer = ok(Reader.footer(LOCAL, location));
            final var offset = footer.groups().getLast().columns().getFirst().metadata().dataOffset();
            final var bytes = Files.readAllBytes(path);
            Arrays.fill(bytes, (int) offset, (int) offset + 8, (byte) 0xFF);
            Files.write(path, bytes);
            final var corrupt = describe(read(LOCAL, location, concurrency(1), ScanOptions.defaults()));
            assertTrue(corrupt.startsWith("CORRUPT"), corrupt);
            final var capped = ScanOptions.builder().maxRows(7500L).build();
            final var limit = describe(read(LOCAL, location, concurrency(1), capped));
            assertTrue(limit.startsWith("LIMIT"), limit);
            for (final var count : List.of(2, 8)) {
                assertEquals(corrupt, describe(read(LOCAL, location, concurrency(count), ScanOptions.defaults())));
                assertEquals(limit, describe(read(LOCAL, location, concurrency(count), capped)));
            }
            assertTrue(pooled().isEmpty());
        }
    }

    @Nested
    class Pool {

        @Test
        void testThePoolsThreadsAreGoneAfterARead() {
            ok(read(LOCAL, groups, concurrency(8), ScanOptions.defaults()));
            assertTrue(pooled().isEmpty());
        }

        @Test
        void testThePoolsThreadsAreGoneAfterAFailingRead() {
            final var recorded = new Recorded(groups, 3);
            final var error = failsWith(read(recorded.storage, recorded.location, concurrency(8),
                    ScanOptions.defaults()), Kind.IO);
            assertEquals("injected", error.message());
            assertTrue(recorded.pooled() >= 3);
            assertTrue(pooled().isEmpty());
        }

        @Test
        void testANestedFileAndBatchesReadSerially() {
            final var nested = Written.write(directory, Written.nested().getFirst());
            final var recorded = new Recorded(nested, 0);
            final var options = concurrency(8);
            assertEquals(describe(read(LOCAL, nested, concurrency(1), ScanOptions.defaults())),
                    describe(read(recorded.storage, recorded.location, options, ScanOptions.defaults())));
            final var batched = new Recorded(groups, 0);
            try (var batches = new ParquetReader(options).batches(batched.storage, batched.location, 500,
                    ScanOptions.defaults())) {
                assertEquals(9000, batches.mapToInt(batch -> ok(batch).size()).sum());
            }
            assertEquals(0, recorded.pooled());
            assertEquals(0, batched.pooled());
            assertFalse(recorded.threads.isEmpty());
        }
    }
}
