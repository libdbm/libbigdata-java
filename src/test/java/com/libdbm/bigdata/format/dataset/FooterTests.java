package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.dataset.internal.Hive;
import com.libdbm.bigdata.format.dataset.internal.Listing;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A parallel, cached footer pass: the pass reads footers at a concurrency of at least {@code DatasetReader.PASS}
 * whatever {@code concurrency} is, a reader keeps the footers it read by (location, length) up to
 * {@link DatasetOptions#footers} bytes, the least recently used out first, and a pinned frame builds its partitions
 * once.
 */
@Timeout(60)
class FooterTests {

    /**
     * The pruned read's filter: one partition of the {@link #partitions}.
     */
    private static final ScanOptions PRUNED = ScanOptions.builder().filter(RowFilter.compare("k", FilterOp.EQ, 7))
            .build();

    /**
     * A watched storage of {@code count} partitions {@code k=<i>/f.parquet} below {@code root}, each of id i.
     */
    private static StreamingTests.Watched partitions(final Location root, final int count, final long delay) {
        final var storage = new StreamingTests.Watched(location -> delay);
        for (var i = 0; i < count; i++) {
            parquet(storage.inner, ok(root.child("k=" + i + "/f.parquet")), ids(i));
        }
        return storage;
    }

    /**
     * A reader of {@code concurrency}.
     */
    private static DatasetReader reader(final int concurrency) {
        return new DatasetReader(DatasetOptions.builder().concurrency(concurrency).build());
    }

    /**
     * The milliseconds {@code body} takes.
     */
    private static long millis(final Runnable body) {
        final var start = System.nanoTime();
        body.run();
        return (System.nanoTime() - start) / 1_000_000;
    }

    /**
     * The footers {@code body} parses.
     */
    private static long footers(final Supplier<?> body) {
        final var counters = new Counters();
        counters.measure(body);
        return counters.footers.get();
    }

    /**
     * A read pruned to one of 400 partitions, at a read latency of 3 ms, takes at a concurrency of 1 within twice
     * what it takes at 16, eager and streamed, since the footer pass does not read the 399 skipped footers one after
     * another.
     */
    @Test
    void testAPrunedReadReadsItsFootersInParallelAtAConcurrencyOf1() {
        final var root = ok(Location.parse("mem://b/pruned"));
        final var storage = partitions(root, 400, 3);
        // Warmed, so the first timing pays no class loading.
        ok(reader(16).read(storage, root, PRUNED));
        final var serial = millis(() -> assertEquals(List.of(7L), values(ok(reader(1).read(storage, root, PRUNED)),
                "id")));
        final var parallel = millis(() -> ok(reader(16).read(storage, root, PRUNED)));
        assertTrue(serial <= 2 * parallel, "eager: " + serial + " ms at 1, " + parallel + " ms at 16");
        final var streamed = millis(() -> {
            try (var stream = reader(1).batches(storage, root, 10, PRUNED)) {
                assertEquals(1, stream.mapToInt(batch -> ok(batch).size()).sum());
            }
        });
        assertTrue(streamed <= 2 * parallel, "streamed: " + streamed + " ms at 1, " + parallel + " ms at 16");
    }

    /**
     * A second read over the same reader reads no footer, eager, streamed, counted or for its schema; a
     * new reader reads them again, since the cache is a reader's.
     */
    @Test
    void testASecondReadOverTheSameReaderReadsNoFooter() {
        final var root = ok(Location.parse("mem://b/again"));
        final var storage = partitions(root, 10, 0);
        final var reader = reader(1);
        assertEquals(10, footers(() -> ok(reader.read(storage, root, PRUNED))));
        assertEquals(0, footers(() -> ok(reader.read(storage, root, PRUNED))));
        assertEquals(0, footers(() -> ok(reader.read(storage, root, ScanOptions.defaults()))));
        assertEquals(0, footers(() -> {
            try (var stream = reader.batches(storage, root, 10, ScanOptions.defaults())) {
                return stream.mapToInt(batch -> ok(batch).size()).sum();
            }
        }));
        assertEquals(0, footers(() -> ok(reader.schema(storage, root))));
        final var listing = ok(Listing.of(storage, root, DatasetOptions.defaults().formats(), null));
        assertEquals(0, footers(() -> ok(reader.count(storage, listing, Hive.of(listing.root(), listing.files()),
                null))));
        assertEquals(10, footers(() -> ok(reader(1).read(storage, root, PRUNED))));
    }

    /**
     * A pinned frame's terminals read no footer, the schema pass having read them all, and build the partitions
     * once, not again for each terminal over the full listing.
     */
    @Test
    void testAPinnedScanReadsNoFooterAndBuildsItsPartitionsOnce() {
        final var root = ok(Location.parse("mem://b/pinned"));
        final var storage = partitions(root, 10, 0);
        final var counters = new Counters();
        final var scan = DatasetScan.builder(storage, root).filter(RowFilter.compare("k", FilterOp.EQ, 3)).build();
        counters.measure(() -> ok(scan.schema()));
        assertEquals(10, counters.footers.get());
        final var built = counters.hives.get();
        for (var i = 0; i < 3; i++) {
            counters.measure(() -> ok(scan.read(ScanOptions.defaults())));
            counters.measure(() -> {
                try (var stream = scan.batches(10, null, null)) {
                    return stream.mapToInt(batch -> ok(batch).size()).sum();
                }
            });
            counters.measure(scan::count);
        }
        assertEquals(10, counters.footers.get(), "no footer read by a terminal");
        assertEquals(built, counters.hives.get(), "the partitions built once");
    }

    /**
     * The cache holds at most {@link DatasetOptions#footers} bytes, the least recently used out first,
     * so a cache of about three footers reads the footers of ten files again; one of 0 keeps none.
     */
    @Test
    void testTheCacheIsBoundedInBytes() {
        final var root = ok(Location.parse("mem://b/bounded"));
        final var storage = partitions(root, 10, 0);
        final var none = new DatasetReader(DatasetOptions.builder().footers(0).build());
        assertEquals(10, footers(() -> ok(none.read(storage, root, ScanOptions.defaults()))));
        assertEquals(10, footers(() -> ok(none.read(storage, root, ScanOptions.defaults()))));
        final var all = reader(1);
        ok(all.read(storage, root, ScanOptions.defaults()));
        final var each = all.footers() / 10;
        final var small = new DatasetReader(DatasetOptions.builder().footers(3 * each + each / 2).build());
        assertEquals(10, footers(() -> ok(small.read(storage, root, ScanOptions.defaults()))));
        assertTrue(small.footers() <= 3 * each + each / 2, small.footers() + " bytes held");
        // The last three read are kept: a read of the last file reads no footer, of the first reads one.
        final var last = ok(root.child("k=9/f.parquet"));
        final var first = ok(root.child("k=0/f.parquet"));
        assertEquals(0, footers(() -> ok(small.read(storage, last, ScanOptions.defaults()))));
        assertEquals(1, footers(() -> ok(small.read(storage, first, ScanOptions.defaults()))));
    }

    /**
     * A file rewritten to another length is a miss, so the read sees its new rows.
     */
    @Test
    void testAFileOfAnotherLengthIsReadAgain() {
        final var root = ok(Location.parse("mem://b/changed"));
        final var storage = partitions(root, 3, 0);
        final var reader = reader(1);
        ok(reader.read(storage, root, ScanOptions.defaults()));
        final var file = ok(root.child("k=1/f.parquet"));
        ok(storage.inner.delete(file));
        parquet(storage.inner, file, ids(LongStream.range(0, 50).toArray()));
        assertEquals(1, footers(() -> ok(reader.read(storage, root, ScanOptions.defaults()))));
        assertEquals(52, ok(reader.read(storage, root, ScanOptions.defaults())).size());
    }

    /**
     * A footer is kept within the storage it was read from: two storages holding a file of one location and length
     * each read their own rows through one reader.
     */
    @Test
    void testAFooterIsKeptWithinItsStorage() {
        final var root = ok(Location.parse("mem://b/twice"));
        final var one = new StreamingTests.Watched(location -> 0);
        final var two = new StreamingTests.Watched(location -> 0);
        final var file = ok(root.child("f.parquet"));
        parquet(one.inner, file, ids(1));
        parquet(two.inner, file, ids(2));
        assertEquals(ok(one.inner.stat(file)).orElseThrow().size(), ok(two.inner.stat(file)).orElseThrow().size());
        final var reader = reader(1);
        assertEquals(List.of(1L), values(ok(reader.read(one, root, ScanOptions.defaults())), "id"));
        assertEquals(List.of(2L), values(ok(reader.read(two, root, ScanOptions.defaults())), "id"));
        assertEquals(List.of(1L), values(ok(reader.read(one, root, ScanOptions.defaults())), "id"));
    }

    /**
     * The cache's bound is checked: below 0 INVALID, before storage is touched.
     */
    @Test
    void testTheCacheDefaultsTo64MiBAndRefusesLessThan0() {
        assertEquals(64L << 20, DatasetOptions.defaults().footers());
        assertEquals(DatasetOptions.FOOTERS, DatasetOptions.defaults().footers());
        failsWith(DatasetOptions.builder().footers(-1).build().check(), Kind.INVALID,
                "DatasetOptions.footers must be at least 0 (got -1)");
    }
}
