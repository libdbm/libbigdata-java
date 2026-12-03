package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Read counters scoped to a measurement, in place of process-wide ones. Reads measured apart count apart, even run at
 * once on two threads, and nothing counts outside a measurement; the measurement is a {@link ScopedValue}. Work a
 * measured read hands to other threads counts into its measurement.
 */
@Timeout(60)
class CountersTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private Location file;

    /**
     * {@code body} run on a thread of its own, started once both threads are ready.
     */
    private static Thread start(final CountDownLatch ready, final Supplier<Void> body) {
        return Thread.ofPlatform().start(() -> {
            ready.countDown();
            try {
                ready.await();
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            body.get();
        });
    }

    @BeforeEach
    void setup() {
        file = Location.file(directory.resolve("t.parquet").toString());
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 1000; i++) {
            rows.add(Map.of("id", (long) i));
        }
        ok(new ParquetWriter(ParquetOptions.builder().rows(100).build()).write(LOCAL, file,
                ok(Table.rows("t", rows))));
    }

    private void read(final long least) {
        ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, file, ScanOptions.builder()
                .filter(RowFilter.compare("id", FilterOp.GE, least)).build()));
    }

    @Test
    void testTwoReadsMeasuredAtOnceCountApart() throws InterruptedException {
        final var first = new Counters();
        final var second = new Counters();
        final var ready = new CountDownLatch(2);
        final var threads = List.of(start(ready, () -> first.measure(() -> {
            read(900);
            return null;
        })), start(ready, () -> second.measure(() -> {
            read(500);
            read(500);
            return null;
        })));
        for (final var thread : threads) {
            thread.join();
        }
        assertEquals(List.of(9L, 1L), List.of(first.pruned.get(), first.footers.get()));
        assertEquals(List.of(10L, 2L), List.of(second.pruned.get(), second.footers.get()));
    }

    @Test
    void testNothingCountsOutsideAMeasurement() {
        assertNull(Counters.current());
        read(900);
        assertNull(Counters.current());
    }

    /**
     * A Delta read of its files on several threads counts every file into its measurement.
     */
    @Test
    void testAReadOnSeveralThreadsCountsIntoItsMeasurement() {
        final var root = Location.file(directory.resolve("delta").toString());
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 6; i++) {
            rows.add(Map.of("id", (long) i, "region", List.of("us", "eu", "ap").get(i % 3)));
        }
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(LOCAL, root,
                ok(Table.rows("t", rows))));
        final var counts = new ArrayList<Long>();
        for (final var concurrency : List.of(1, 4)) {
            final var counters = new Counters();
            counters.measure(() -> ok(new DeltaReader(DeltaOptions.builder().concurrency(concurrency).build())
                    .read(LOCAL, root, ScanOptions.defaults())));
            counts.add(counters.columns.get());
        }
        // One column of each of the three files, on one thread or on several.
        assertEquals(List.of(3L, 3L), counts);
    }
}
