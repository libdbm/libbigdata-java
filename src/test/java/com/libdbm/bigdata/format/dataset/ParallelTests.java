package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.sorted;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The eager read with both caps off, the files read in parallel: unbounded caps, every open going through the given
 * storage, results and file order the same at concurrency 1 and 4 (eager with the caps and without, and streamed),
 * each file opened once and its footer parsed once, a failing file's Err, and an interrupted read's Err.
 */
@Timeout(60)
class ParallelTests {

    /**
     * Both caps off.
     */
    static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    /**
     * A reader of {@code concurrency}.
     */
    static DatasetReader reader(final int concurrency) {
        return new DatasetReader(DatasetOptions.builder().concurrency(concurrency).build());
    }

    /**
     * The dataset at {@code path} read by {@code reader} with {@code scan}.
     */
    static Table read(final DatasetReader reader, final Path path, final ScanOptions scan) {
        return ok(reader.read(LOCAL, Location.file(path.toString()), scan));
    }

    /**
     * One {@code id} column.
     */
    static Table only(final long... values) {
        return ok(ids(values).select(List.of("id")));
    }

    /**
     * Every open goes through the given storage, from whichever thread reads the file.
     */
    @Test
    void testAParallelReadOnMemoryStorageStaysInThisIsolate() {
        final var opens = new AtomicInteger();
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.OPEN) {
                opens.incrementAndGet();
            }
            return Optional.empty();
        });
        final var root = ok(Location.parse("mem://lake/d"));
        for (var i = 0; i < 4; i++) {
            parquet(storage, ok(root.child("part=" + i + "/f.parquet")), ids(i));
        }
        opens.set(0);
        final var table = ok(reader(4).read(storage, root, UNCAPPED));
        assertEquals(List.of(0L, 1L, 2L, 3L), sorted(table));
        assertTrue(opens.get() >= 4, opens + " opens");
    }

    /**
     * Each file is opened once and its footer parsed once, read in parallel or not, with a projection; the rows keep
     * file order.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testEachFileIsOpenedOnceAndItsFooterParsedOnce(final int concurrency) {
        final var opens = new AtomicInteger();
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.OPEN) {
                opens.incrementAndGet();
            }
            return Optional.empty();
        });
        final var root = ok(Location.parse("mem://lake/e"));
        for (var i = 0; i < 8; i++) {
            parquet(storage, ok(root.child("f" + i + ".parquet")), ids(i));
        }
        opens.set(0);
        final var counters = new Counters();
        final var whole = counters.measure(() -> ok(reader(concurrency).read(storage, root, UNCAPPED)));
        assertEquals(LongStream.range(0, 8).boxed().toList(), values(whole, "id"));
        assertEquals(8, opens.get());
        assertEquals(8, counters.footers.get());
        opens.set(0);
        final var projected = new Counters();
        final var table = projected.measure(() -> ok(reader(concurrency).read(storage, root, ScanOptions.builder()
                .maxRows(null).maxBytes(null).projection(List.of("id")).build())));
        assertEquals(List.of("id"), table.schema().names());
        assertEquals(8, projected.footers.get());
        assertEquals(8, projected.columns.get());
        assertEquals(8, opens.get());
    }

    /**
     * With both caps off the files are read at once, up to {@code concurrency} of them, in file order whatever the
     * order their reads finish in; under a cap, one after another.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testWithBothCapsOffFilesAreReadAtOnce(final int concurrency) {
        final var storage = StreamingTests.watched(true);
        final var table = ok(reader(concurrency).read(storage, StreamingTests.ROOT, UNCAPPED));
        assertEquals(LongStream.range(0, StreamingTests.FILES).boxed().toList(), values(table, "id"));
        final var peak = storage.peak.get();
        assertTrue(concurrency == 1 ? peak == 1 : peak > 1 && peak <= concurrency, peak + " files open at once");
        final var capped = StreamingTests.watched(true);
        ok(reader(concurrency).read(capped, StreamingTests.ROOT, ScanOptions.defaults()));
        assertEquals(1, capped.peak.get());
    }

    /**
     * A failing file's Err is the read's, read in parallel or not.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testAFailingFileIsTheReadsErr(final int concurrency) {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://lake/f"));
        for (var i = 0; i < 6; i++) {
            parquet(storage, ok(root.child("f" + i + ".parquet")), ids(i));
        }
        final var broken = ok(root.child("f3.parquet"));
        ok(storage.delete(broken));
        ok(storage.publish(broken, "not a parquet file".getBytes(StandardCharsets.UTF_8)));
        failsWith(reader(concurrency).read(storage, root, UNCAPPED), Kind.CORRUPT);
    }

    /**
     * A caller interrupted while the files are read in parallel gets an Err, every file it opened closed.
     */
    @Test
    void testAnInterruptedParallelReadIsAnErr() {
        final var storage = StreamingTests.watched(false);
        Thread.currentThread().interrupt();
        final var read = reader(4).read(storage, StreamingTests.ROOT, UNCAPPED);
        assertTrue(Thread.interrupted());
        failsWith(read, Kind.TIMEOUT, "Interrupted while waiting for a parallel task");
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    @Nested
    class UnboundedCaps {

        @Test
        void testReadDatasetWithNullCapsReadsViaTheUnboundedPerFilePath(@TempDir final Path directory) {
            parquet(directory.resolve("a.parquet"), only(1, 2, 3));
            parquet(directory.resolve("b.parquet"), only(4, 5, 6));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), sorted(read(reader(1), directory, UNCAPPED)));
        }

        @Test
        void testNullCapsStayUnboundedOnTheParallelConcurrency1PathToo(@TempDir final Path directory) {
            parquet(directory.resolve("a.parquet"), only(1, 2, 3));
            parquet(directory.resolve("b.parquet"), only(4, 5, 6));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), sorted(read(reader(2), directory, UNCAPPED)));
        }
    }

    @Nested
    class ParallelDatasetRead {

        @TempDir
        Path directory;

        /**
         * The eager read with the caps and without, and the streamed read, at {@code concurrency}.
         */
        private List<Table> reads(final int concurrency) {
            final var streamed = StreamingTests.batches(reader(concurrency), directory, 10_000,
                    ScanOptions.defaults());
            return List.of(read(reader(concurrency), directory, ScanOptions.defaults()),
                    read(reader(concurrency), directory, UNCAPPED), ok(Table.concat(streamed)));
        }

        @Test
        void testConcurrency1And4GiveIdenticalResultsWithPartitions() {
            parquet(directory.resolve("region=us/a.parquet"), only(1, 2, 3));
            parquet(directory.resolve("region=us/b.parquet"), only(4, 5));
            parquet(directory.resolve("region=eu/c.parquet"), only(6, 7, 8));
            final var serial = read(reader(1), directory, ScanOptions.defaults());
            for (final var parallel : reads(4)) {
                assertEquals(serial.size(), parallel.size());
                assertEquals(serial.schema().names(), parallel.schema().names());
                for (final var name : serial.schema().names()) {
                    assertEquals(values(serial, name), values(parallel, name), "column " + name + " must match");
                }
            }
            assertTrue(serial.column("region").value().isPresent());
        }

        @Test
        void testParallelPreservesInputFileOrder() {
            parquet(directory.resolve("a.parquet"), only(1, 2));
            parquet(directory.resolve("b.parquet"), only(3, 4));
            parquet(directory.resolve("c.parquet"), only(5, 6));
            for (final var table : reads(3)) {
                assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), values(table, "id"));
            }
        }
    }
}
