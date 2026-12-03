package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Footers held, not inputs: the schema pass closes every file it opens, so a stream holds open only the files it is
 * reading; a stream dropped part way and collected has its read-ahead and open files closed by a {@code Cleaner},
 * while one kept reachable through a collection reads on to its end; and a throw in the pass leaves no file open.
 */
@Timeout(60)
class AbandonedTests {

    /**
     * How long the tests wait for a collection to find a dropped stream, in rounds of {@link #ROUND} ms.
     */
    private static final int ROUNDS = 100;

    /**
     * One round's wait, in ms.
     */
    private static final long ROUND = 50;

    /**
     * A reader of {@code concurrency} and a read-ahead of {@code ahead} bytes a file.
     */
    private static DatasetReader reader(final int concurrency, final long ahead) {
        return new DatasetReader(DatasetOptions.builder().concurrency(concurrency).ahead(ahead).build());
    }

    /**
     * A watched storage of {@code count} files of {@code rows} rows below {@code root}.
     */
    private static StreamingTests.Watched files(final Location root, final int count, final long rows) {
        final var storage = new StreamingTests.Watched(location -> 0);
        for (var i = 0; i < count; i++) {
            parquet(storage.inner, ok(root.child("f%03d.parquet".formatted(i))), ids(LongStream.range(0, rows)
                    .toArray()));
        }
        return storage;
    }

    /**
     * Starts a stream, takes its first batch and drops it, unclosed: once this returns, nothing refers to the stream.
     */
    private static void abandon(final DatasetReader reader, final StreamingTests.Watched storage,
            final Location root) {
        final var stream = reader.batches(storage, root, 1000, ScanOptions.defaults());
        ok(stream.iterator().next());
    }

    /**
     * Whether {@code done} holds within {@link #ROUNDS} collections.
     */
    private static boolean collected(final BooleanSupplier done) {
        for (var round = 0; round < ROUNDS && !done.getAsBoolean(); round++) {
            System.gc();
            try {
                Thread.sleep(ROUND);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return done.getAsBoolean();
    }

    /**
     * A stream over 70 files dropped after its first batch, never closed, leaves no input open once collected,
     * neither the inputs of the schema pass nor the read-ahead's; a read-ahead of one byte a file, so the files read
     * ahead wait with their inputs open.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testAnAbandonedStreamLeavesNoInputOpen(final int concurrency) {
        final var root = ok(Location.parse("mem://b/abandon"));
        final var storage = files(root, 70, 20_000);
        abandon(reader(concurrency, 1), storage, root);
        assertTrue(collected(() -> storage.live.get() == 0), storage.live + " inputs open");
        assertEquals(storage.opened.get(), storage.closed.get());
    }

    /**
     * A stream whose read-ahead threads wait on a full budget,
     * dropped after its first batch, leaves none of them alive once collected, and no input open.
     */
    @ParameterizedTest
    @ValueSource(ints = {2, 4})
    void testAnAbandonedStreamLeavesNoThreadWaiting(final int concurrency) {
        final var root = ok(Location.parse("mem://b/parked"));
        final var storage = files(root, 8, 200_000);
        abandon(reader(concurrency, 1), storage, root);
        final var self = Thread.currentThread();
        assertTrue(collected(() -> storage.threads.stream().noneMatch(thread -> thread != self
                && thread.isAlive())), "a read-ahead thread is alive");
        assertTrue(collected(() -> storage.live.get() == 0), storage.live + " inputs open");
    }

    /**
     * A stream kept reachable through collections, by the iterator taken from it alone, reads on to its end: the
     * {@code Cleaner} closes only what no one can reach.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testAStreamKeptReachableReadsOnToItsEnd(final int concurrency) {
        final var root = ok(Location.parse("mem://b/kept"));
        final var storage = files(root, 12, 20_000);
        final var iterator = reader(concurrency, 1).batches(storage, root, 1000, ScanOptions.defaults()).iterator();
        var rows = ok(iterator.next()).size();
        for (var round = 0; round < 10; round++) {
            System.gc();
            try {
                Thread.sleep(ROUND);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        }
        while (iterator.hasNext()) {
            rows += ok(iterator.next()).size();
        }
        assertEquals(12 * 20_000, rows);
        assertEquals(0, storage.live.get(), storage.live + " inputs open");
    }

    /**
     * A file whose read throws in the schema pass leaves no input open, including the inputs the pass held for the
     * files before it.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testAThrowInTheSchemaPassLeavesNoInputOpen(final int concurrency) {
        final var root = ok(Location.parse("mem://b/thrown"));
        final var storage = files(root, 12, 10);
        storage.thrown.add("f005.parquet");
        assertThrows(IllegalStateException.class, () -> reader(concurrency, DatasetOptions.AHEAD).batches(storage,
                root, 1000, ScanOptions.defaults()));
        assertEquals(0, storage.live.get(), storage.live + " inputs open");
    }
}
