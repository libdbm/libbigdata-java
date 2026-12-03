package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A frame's stream dropped unclosed and collected closes its operators, so the inputs its scan holds open are closed;
 * a stream kept reachable through collections reads on to its end.
 */
@Timeout(60)
class AbandonedFrameTests {

    private static final int ROWS = 20_000;

    /**
     * Whether {@code done} holds within 100 collections, 50 ms apart.
     */
    private static boolean collected(final BooleanSupplier done) {
        for (var round = 0; round < 100 && !done.getAsBoolean(); round++) {
            System.gc();
            try {
                Thread.sleep(50);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return done.getAsBoolean();
    }

    /**
     * A Parquet file of {@link #ROWS} ids in row groups of 1,000, in {@code storage} at {@code location}.
     */
    private static void file(final Counted storage, final Location location) {
        final var rows = new ArrayList<Map<String, Object>>(ROWS);
        for (var i = 0; i < ROWS; i++) {
            rows.add(Map.of("id", (long) i));
        }
        ok(ok(DataFrame.rows(rows)).write(storage.inner, location, ParquetOptions.builder().rows(1000).build()));
    }

    /**
     * Read the first batch of a stream over the file and drop the stream, unclosed.
     */
    private static void dropped(final Counted storage, final Location location) {
        final var frame = ok(DataFrame.read(storage, location, ParquetOptions.defaults(), ScanOptions.defaults()));
        ok(frame.stream().iterator().next());
    }

    @Test
    void testAFrameStreamDroppedUnclosedClosesItsInputsOnceCollected() {
        final var storage = new Counted();
        final var location = ok(Location.parse("mem://b/f.parquet"));
        file(storage, location);
        dropped(storage, location);
        assertTrue(storage.live.get() > 0, "the stream held no input open to drop");
        assertTrue(collected(() -> storage.live.get() == 0), storage.live + " inputs open");
    }

    @Test
    void testAFrameStreamKeptReachableReadsOnThroughCollections() {
        final var storage = new Counted();
        final var location = ok(Location.parse("mem://b/f.parquet"));
        file(storage, location);
        final var frame = ok(DataFrame.read(storage, location, ParquetOptions.defaults(), ScanOptions.defaults()));
        try (var batches = frame.stream()) {
            final var iterator = batches.iterator();
            var rows = ok(iterator.next()).size();
            for (var round = 0; round < 5; round++) {
                System.gc();
            }
            while (iterator.hasNext()) {
                rows += ok(iterator.next()).size();
            }
            assertEquals(ROWS, rows);
        }
        assertEquals(0, storage.live.get());
    }

    /**
     * A storage over a {@link MemoryStorage} that counts the inputs open.
     */
    private static final class Counted implements Storage {

        final MemoryStorage inner = new MemoryStorage();
        final AtomicInteger live = new AtomicInteger();

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> {
                live.incrementAndGet();
                return new Input() {

                    private boolean closed;

                    @Override
                    public long length() {
                        return input.length();
                    }

                    @Override
                    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                        return input.read(offset, count);
                    }

                    @Override
                    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                        return input.stream(offset);
                    }

                    @Override
                    public void close() {
                        if (!closed) {
                            closed = true;
                            live.decrementAndGet();
                        }
                        input.close();
                    }
                };
            });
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
            return inner.list(prefix, recursive);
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
}
