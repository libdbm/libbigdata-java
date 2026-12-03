package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The schema pass: it holds no scan it does not keep for the stream; the schema is unified over the full listing
 * whatever the filter keeps, on every path; and concurrent first calls on one {@link DatasetScan} run one pass.
 */
@Timeout(60)
class SchemaPassTests {

    /**
     * Over 1,000 files, past the 256 whose scans the pass keeps for the stream, no file's scan (its footer and tail)
     * is held while the pass goes on: when the last file is read, the arrays the earlier files' reads returned are
     * gone. The reader keeps no footer: its footer cache would hold them, within its bound. At most the footer pass's
     * {@link DatasetReader#PASS} files are read at once, so that many reads may be live.
     */
    @Test
    void testThePassHoldsNoScanItDoesNotKeep() {
        final var reader = new DatasetReader(DatasetOptions.builder().footers(0).build());
        final var files = 1000;
        final var last = "f%04d.parquet".formatted(files - 1);
        final var held = new AtomicInteger(-1);
        final var storage = new StreamingTests.Watched[1];
        storage[0] = new StreamingTests.Watched(location -> {
            if (location.name().equals(last) && held.get() < 0) {
                held.set(storage[0].held());
            }
            return 0;
        });
        final var root = ok(Location.parse("mem://b/pass"));
        for (var i = 0; i < files; i++) {
            parquet(storage[0].inner, ok(root.child("f%04d.parquet".formatted(i))), ids(i));
        }
        assertEquals(List.of("id", "v"), ok(reader.schema(storage[0], root)).names());
        assertTrue(held.get() >= 0 && held.get() <= DatasetReader.PASS, held + " arrays held at the last file's read");
        held.set(-1);
        storage[0].reads.clear();
        try (var stream = reader.batches(storage[0], root, 10, ScanOptions.defaults())) {
            assertEquals(List.of(0L), values(ok(stream.iterator().next()), "id"));
        }
        assertTrue(held.get() >= 0 && held.get() <= DatasetReader.PASS,
                held + " arrays held at the last file's read, streamed");
    }

    /**
     * Concurrent first calls on one scan run one schema pass, each file opened once.
     */
    @Test
    void testConcurrentFirstCallsRunOnePass() throws InterruptedException {
        final var storage = new StreamingTests.Watched(location -> 2);
        final var root = ok(Location.parse("mem://b/once"));
        for (var i = 0; i < 6; i++) {
            parquet(storage.inner, ok(root.child("f%02d.parquet".formatted(i))), ids(i));
        }
        final var scan = DatasetScan.builder(storage, root).build();
        final var start = new CountDownLatch(1);
        final var names = new ArrayList<List<String>>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var futures = new ArrayList<Future<List<String>>>();
            for (var i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    return ok(scan.schema()).orElseThrow().names();
                }));
            }
            start.countDown();
            for (final var future : futures) {
                try {
                    names.add(future.get());
                } catch (final ExecutionException error) {
                    throw new AssertionError(error);
                }
            }
        }
        names.forEach(each -> assertEquals(List.of("id", "v"), each));
        assertEquals(6, storage.opened.get());
    }

    /**
     * A scan's eager read is conformed to the full listing's schema its first call found, so it opens only the files
     * its filter keeps and reads no skipped file's footer again.
     */
    @Test
    void testAScansPrunedReadOpensOnlyTheKeptFiles() {
        final var storage = new StreamingTests.Watched(location -> 0);
        final var root = ok(Location.parse("mem://b/known"));
        for (var i = 0; i < 4; i++) {
            parquet(storage.inner, ok(root.child("k=" + i + "/f.parquet")), ids(i));
        }
        final var scan = DatasetScan.builder(storage, root).filter(RowFilter.compare("k", FilterOp.EQ, 2L)).build();
        assertEquals(List.of("id", "v", "k"), ok(scan.schema()).orElseThrow().names());
        assertEquals(4, storage.opened.get());
        final var table = ok(scan.read(ScanOptions.defaults()));
        assertEquals(List.of(2L), values(table, "id"));
        assertEquals(5, storage.opened.get());
    }

    /**
     * Two partitions: {@code year=2020} of {@code id} and {@code v}, {@code year=2021} of {@code id}, {@code v} and
     * {@code w}.
     */
    @Nested
    class TheFullListing {

        final RowFilter pruned = RowFilter.compare("year", FilterOp.EQ, 2020L);
        final RowFilter nothing = RowFilter.compare("year", FilterOp.EQ, 1999L);
        @TempDir
        Path directory;
        Location location;

        @BeforeEach
        void setup() {
            parquet(directory.resolve("year=2020/p.parquet"), ids(0, 1, 2));
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 3L; i < 6; i++) {
                final var row = new LinkedHashMap<String, Object>();
                row.put("id", i);
                row.put("v", (double) i);
                row.put("w", "x" + i);
                rows.add(row);
            }
            parquet(directory.resolve("year=2021/p.parquet"), ok(Table.rows("t", rows, new Schema(List.of(
                    Field.of("id", DataType.INT64, false), Field.of("v", DataType.FLOAT64, false),
                    Field.of("w", DataType.STRING, false))))));
            location = Location.file(directory.toString());
        }

        private ScanOptions scan(final RowFilter filter, final List<String> projection) {
            return ScanOptions.builder().filter(filter).projection(projection).build();
        }

        private List<Table> batches(final RowFilter filter, final List<String> projection) {
            try (var stream = READER.batches(LOCAL, location, 10, scan(filter, projection))) {
                return stream.map(batch -> ok(batch)).toList();
            }
        }

        /**
         * A projected column that only pruned files hold reads as NULLs, eagerly, streamed and in a frame.
         */
        @Test
        void testAProjectionOfAColumnTheKeptFilesLackReadsNulls() {
            final var projection = List.of("id", "w");
            final var eager = ok(READER.read(LOCAL, location, scan(pruned, projection)));
            assertEquals(projection, eager.schema().names());
            assertEquals(List.of(0L, 1L, 2L), values(eager, "id"));
            assertEquals(Arrays.asList(null, null, null), values(eager, "w"));
            final var streamed = batches(pruned, projection);
            assertEquals(projection, streamed.getFirst().schema().names());
            assertEquals(Arrays.asList(null, null, null), values(streamed.getFirst(), "w"));
            final var scanned = ok(DatasetScan.builder(LOCAL, location).filter(pruned).build()
                    .read(ScanOptions.builder().projection(projection).build()));
            assertEquals(Arrays.asList(null, null, null), values(scanned, "w"));
            final var frame = ok(ok(DataFrame.read(LOCAL, location, DatasetOptions.defaults(), scan(pruned,
                    projection))).execute());
            assertEquals(projection, frame.schema().names());
            assertEquals(Arrays.asList(null, null, null), values(frame, "w"));
        }

        /**
         * A read with no projection has the unpruned read's shape whatever the filter keeps, a filter keeping no
         * file included (an empty table of that shape).
         */
        @Test
        void testEveryColumnHasOneShapeWhateverTheFilter() {
            final var shape = List.of("id", "v", "year", "w");
            assertEquals(shape, ok(READER.read(LOCAL, location, ScanOptions.defaults())).schema().names());
            assertEquals(shape, ok(READER.read(LOCAL, location, scan(pruned, null))).schema().names());
            final var empty = ok(READER.read(LOCAL, location, scan(nothing, null)));
            assertEquals(shape, empty.schema().names());
            assertEquals(0, empty.size());
            final var uncapped = ScanOptions.builder().maxRows(null).maxBytes(null).filter(pruned).build();
            assertEquals(shape, ok(READER.read(LOCAL, location, uncapped)).schema().names());
            assertEquals(shape, batches(pruned, null).getFirst().schema().names());
            assertEquals(shape, ok(DatasetScan.builder(LOCAL, location).filter(pruned).build().schema())
                    .orElseThrow().names());
            for (final var filter : List.of(pruned, nothing)) {
                final var frame = ok(DataFrame.read(LOCAL, location, DatasetOptions.defaults(), scan(filter, null)));
                assertEquals(shape, frame.schema().orElseThrow().names());
                assertEquals(shape, ok(frame.execute()).schema().names());
            }
        }
    }
}
