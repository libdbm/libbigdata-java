package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Cache;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An SQL engine's Iceberg metadata cache: a table recreated at its path reads its new rows; another engine's commit and
 * a write outside any engine seen on the next query, the least recently used entry evicted past the capacity, an entry
 * over the capacity not kept, and a manifest charged its decoded size; a metadata file charged its decoded size when
 * that is larger, and two threads missing one entry loading it once.
 */
@Timeout(60)
class CacheTests {

    private static final LocalStorage STORAGE = new LocalStorage();

    private Path path;
    private Location root;

    private static Table rows(final long... ids) {
        return ok(Table.rows("t", LongStream.of(ids).mapToObj(id -> Map.<String, Object>of("id", id)).toList()));
    }

    private static List<Object> ids(final SQLEngine engine, final String root) {
        return ok(engine.execute("SELECT id FROM '" + root + "' ORDER BY id")).column("id").value().orElseThrow()
                .values();
    }

    private static Location at(final String name) {
        return ok(Location.parse("mem://b/" + name));
    }

    /**
     * Reads the metadata {@code name} of {@code size} bytes through {@code cache}, counting the reads.
     */
    private static void metadata(final Cache cache, final String name, final long size, final AtomicInteger reads) {
        cache.metadata(at(name), size, Instant.EPOCH, "", () -> {
            reads.incrementAndGet();
            return Map.of();
        });
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    private void create(final long... ids) {
        if (Files.exists(path)) {
            try (Stream<Path> paths = Files.walk(path)) {
                for (final var file : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
        }
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(ids)));
    }

    @Test
    void testATableRecreatedAtItsPathReadsItsNewRows() throws InterruptedException {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            create(1, 2);
            assertEquals(List.of(1L, 2L), ids(engine, path.toString()));
            // A modification time the file system can tell from the first.
            Thread.sleep(1100);
            create(3, 4, 5);
            assertEquals(List.of(3L, 4L, 5L), ids(engine, path.toString()));
        }
    }

    @Test
    void testAnotherWritersCommitIsSeenOnTheNextQuery() {
        create(1);
        final var options = EngineOptions.builder().external(true).readOnly(false).build();
        try (var engine = ok(SQLEngine.open(options)); var other = ok(SQLEngine.open(options))) {
            assertEquals(List.of(1L), ids(engine, path.toString()));
            ok(other.execute("INSERT INTO '" + path + "' VALUES (2)"));
            assertEquals(List.of(1L, 2L), ids(engine, path.toString()));
            // A write outside any engine.
            ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(3)));
            assertEquals(List.of(1L, 2L, 3L), ids(engine, path.toString()));
            // And the engine's own.
            ok(engine.execute("INSERT INTO '" + path + "' VALUES (4)"));
            assertEquals(List.of(1L, 2L, 3L, 4L), ids(other, path.toString()));
            assertEquals(List.of(1L, 2L, 3L, 4L), ids(engine, path.toString()));
        }
    }

    @Test
    void testTheLeastRecentlyUsedEntryIsEvictedPastTheCapacity() {
        final var cache = new Cache(250);
        final var reads = new AtomicInteger();
        metadata(cache, "a", 100, reads);
        metadata(cache, "b", 100, reads);
        metadata(cache, "a", 100, reads);
        assertEquals(2, reads.get());
        // Past the capacity: b, used least recently, goes.
        metadata(cache, "c", 100, reads);
        metadata(cache, "a", 100, reads);
        metadata(cache, "c", 100, reads);
        assertEquals(3, reads.get());
        metadata(cache, "b", 100, reads);
        assertEquals(4, reads.get());
    }

    @Test
    void testAnEntryOverTheCapacityIsReturnedButNotKept() {
        final var cache = new Cache(100);
        final var reads = new AtomicInteger();
        metadata(cache, "a", 60, reads);
        metadata(cache, "b", 101, reads);
        metadata(cache, "b", 101, reads);
        metadata(cache, "a", 60, reads);
        assertEquals(3, reads.get());
    }

    @Test
    void testAManifestIsChargedItsDecodedSize() {
        final var file = new Plan.DataFile(Plan.DATA, "s3://b/t/data/f.parquet", "PARQUET", Map.of("p", 1L), 10, 100,
                Map.of(1, 8L), Map.of(1, 10L), Map.of(1, 0L), null, Map.of(1, new byte[8]), Map.of(1, new byte[8]),
                null, List.of(4L), null, null, null, null, null, null);
        final var entries = List.of(new Entry(Plan.ADDED, 1L, 1L, 1L, file), new Entry(Plan.ADDED, 1L, 1L, 1L, file));
        final var decoded = 2 * file.memory();
        final var reads = new AtomicInteger();
        for (final var capacity : List.of(decoded - 1, decoded)) {
            // The manifest's length, far less than its entries, is not what it is charged.
            final var cache = new Cache(capacity);
            for (var i = 0; i < 2; i++) {
                assertEquals(entries, cache.manifest(at("m.avro"), 10, () -> {
                    reads.incrementAndGet();
                    return entries;
                }));
            }
        }
        // Read twice under a capacity one byte short, once under its decoded size.
        assertEquals(3, reads.get());
    }

    /**
     * A metadata file is charged its decoded size when that is more than its bytes: a tree of 200 numbers from 10 bytes
     * is not kept under a capacity of 1,000.
     */
    @Test
    void testAMetadataFileIsChargedItsDecodedSize() {
        final var tree = new LinkedHashMap<String, Object>();
        for (var i = 0; i < 200; i++) {
            tree.put("key" + i, (long) i);
        }
        final var cache = new Cache(1000);
        final var reads = new AtomicInteger();
        for (var i = 0; i < 2; i++) {
            assertEquals(tree, cache.metadata(at("big"), 10, Instant.EPOCH, "", () -> {
                reads.incrementAndGet();
                return tree;
            }));
        }
        assertEquals(2, reads.get());
    }

    /**
     * Two threads missing one entry at once load it once, the second waiting for the first's load (single flight).
     */
    @Test
    void testTwoThreadsMissingOneEntryLoadItOnce() throws InterruptedException {
        final var cache = new Cache();
        final var reads = new AtomicInteger();
        final var started = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        final Map<String, Object> value = Map.of("k", 1L);
        final var first = Thread.startVirtualThread(() -> cache.metadata(at("one"), 10, Instant.EPOCH, "", () -> {
            reads.incrementAndGet();
            started.countDown();
            try {
                release.await();
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            return value;
        }));
        started.await();
        final var seen = new Object[1];
        final var second = Thread.startVirtualThread(() -> seen[0] = cache.metadata(at("one"), 10, Instant.EPOCH, "",
                () -> {
                    reads.incrementAndGet();
                    return value;
                }));
        // The second reaches its wait while the first's load is held.
        Thread.sleep(200);
        release.countDown();
        first.join();
        second.join();
        assertEquals(1, reads.get());
        assertEquals(value, seen[0]);
    }
}
