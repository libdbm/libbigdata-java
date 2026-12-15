package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.dataset.internal.Listing;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Listings: a level glob probes for a table only the directories whose listing shows a table's marker, its levels
 * listed in parallel; a glob whose literal root does not exist is MISSING; an underscore name holding {@code =} is a
 * partition, and a file no format reads beside files that are read is logged at WARN.
 */
@Timeout(60)
class GlobTests {

    /**
     * Five years of twelve months, {@code year=<y>/month=<m>/f.parquet}, below {@code root}.
     */
    private static Counting months(final Location root, final long delay) {
        final var watched = new StreamingTests.Watched(location -> 0);
        for (var year = 0; year < 5; year++) {
            for (var month = 1; month <= 12; month++) {
                parquet(watched.inner, ok(root.child("year=" + (2020 + year) + "/month=" + month + "/f.parquet")),
                        ids(month));
            }
        }
        return new Counting(watched, delay);
    }

    /**
     * What the WARN lines {@code body} logs say, its stderr captured.
     */
    private static List<String> warnings(final Runnable body) {
        final var err = System.err;
        final var captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            body.run();
        } finally {
            System.setErr(err);
        }
        return captured.toString(StandardCharsets.UTF_8).lines().filter(line -> line.contains("WARN")).toList();
    }

    /**
     * A two-level glob over 60 files makes one stat, the 66 listings of its levels and one listing of each ancestor
     * asked whether it is a table (the glob's root and the bucket), within twice the directory read's calls plus one a
     * directory it lists, with no table probe for each matched directory.
     */
    @Test
    void testAGlobProbesOnlyTheDirectoriesWhoseListingShowsAMarker() {
        final var root = ok(Location.parse("mem://b/glob"));
        final var storage = months(root, 0);
        final var glob = ok(Listing.of(storage, ok(Location.parse("mem://b/glob/year=*/month=*/*.parquet")),
                DatasetOptions.defaults().formats(), null));
        assertEquals(60, glob.files().size());
        final var lists = storage.lists.get();
        final var stats = storage.stats.get();
        storage.lists.set(0);
        storage.stats.set(0);
        assertEquals(60, ok(Listing.of(storage, root, DatasetOptions.defaults().formats(), null)).files().size());
        final var directory = storage.lists.get() + storage.stats.get();
        assertEquals(68, lists, "a listing a directory: the root, 5 years and 60 months; and the root and the bucket"
                + " for their tables");
        assertEquals(1, stats, "the glob's own stat");
        assertTrue(lists + stats <= 2 * directory + 66, lists + " listings and " + stats + " stats, against "
                + directory + " calls as a directory");
    }

    /**
     * The directories of a level are listed in parallel, the rows the same as a serial listing's.
     */
    @Test
    void testAGlobsLevelsAreListedInParallel() {
        final var root = ok(Location.parse("mem://b/parallel"));
        final var storage = months(root, 20);
        final var table = ok(READER.read(storage, ok(Location.parse("mem://b/parallel/year=*/month=*/*.parquet")),
                ScanOptions.defaults()));
        assertEquals(60, table.size());
        assertTrue(storage.peak.get() > 1, storage.peak + " listings at once");
        final var months = values(table, "month");
        assertEquals(List.of(1L, 10L, 11L, 12L, 2L), months.subList(0, 5), "sorted by path");
    }

    /**
     * A directory whose listing shows a table's marker is still probed, so a match inside a table is refused
     * on memory storage too, where a level listing shows {@code _delta_log} as a directory.
     */
    @Test
    void testAMarkedDirectoryIsProbed() {
        final var root = ok(Location.parse("mem://b/marked"));
        final var storage = months(root, 0);
        final var table = ok(root.child("year=2021/month=3"));
        ok(storage.inner.inner.publish(ok(table.child("_delta_log/00000000000000000000.json")), "{}".getBytes(
                StandardCharsets.UTF_8)));
        failsWith(READER.read(storage, ok(Location.parse("mem://b/marked/year=*/month=*/*.parquet")),
                ScanOptions.defaults()), Kind.UNSUPPORTED, "holds the table " + table);
    }

    /**
     * A glob whose literal root does not exist is MISSING; one matching nothing under an existing root is an empty
     * table, locally and on memory storage.
     */
    @Test
    void testAGlobUnderAMissingRootIsMISSING(@TempDir final Path directory) throws IOException {
        final var typo = Location.file(directory.resolve("no-such-dir/*.parquet").toString());
        failsWith(READER.read(LOCAL, typo, ScanOptions.defaults()), Kind.MISSING, "Dataset path not found: " + typo);
        final var deep = Location.file(directory.resolve("no-such-dir/**/*.parquet").toString());
        failsWith(READER.read(LOCAL, deep, ScanOptions.defaults()), Kind.MISSING, "Dataset path not found: " + deep);
        Files.createDirectories(directory.resolve("empty"));
        final var none = ok(READER.read(LOCAL, Location.file(directory.resolve("empty/*.parquet").toString()),
                ScanOptions.defaults()));
        assertEquals(0, none.size());
        final var storage = new StreamingTests.Watched(location -> 0);
        parquet(storage.inner, ok(Location.parse("mem://b/there/a.parquet")), ids(1));
        failsWith(READER.read(storage, ok(Location.parse("mem://b/gone/*.parquet")), ScanOptions.defaults()),
                Kind.MISSING, "Dataset path not found: mem://b/gone/*.parquet");
        assertEquals(0, ok(READER.read(storage, ok(Location.parse("mem://b/there/*.csv")), ScanOptions.defaults()))
                .size());
    }

    /**
     * An underscore name holding {@code =} is a partition, as Spark reads it; {@code _SUCCESS}, {@code _temporary}
     * and dot names stay hidden.
     */
    @Test
    void testAnUnderscoreNameHoldingAnEqualsIsAPartition(@TempDir final Path directory) throws IOException {
        parquet(directory.resolve("ds/k=1/a.parquet"), ids(1, 2));
        parquet(directory.resolve("ds/_k=2/b.parquet"), ids(3, 4));
        parquet(directory.resolve("ds/_temporary/c.parquet"), ids(5));
        parquet(directory.resolve("ds/.k=3/d.parquet"), ids(6));
        Files.writeString(directory.resolve("ds/_SUCCESS"), "");
        final var read = ok(READER.read(LOCAL, Location.file(directory.resolve("ds").toString()),
                ScanOptions.defaults()));
        // Sorted by path, so _k=2 comes before k=1.
        assertEquals(List.of(3L, 4L, 1L, 2L), values(read, "id"));
        assertEquals(Arrays.asList(null, null, 1L, 1L), values(read, "k"));
        assertEquals(Arrays.asList(2L, 2L, null, null), values(read, "_k"));
        final var glob = ok(READER.read(LOCAL, Location.file(directory.resolve("ds/*/*.parquet").toString()),
                ScanOptions.defaults()));
        assertEquals(4, glob.size());
    }

    /**
     * Files no format reads beside files that are read are logged at WARN, once a read for each extension, naming a
     * file and its extension, rather than skipped silently.
     */
    @Test
    void testAFileNoFormatReadsBesideReadFilesIsLoggedOnceAnExtension(@TempDir final Path directory)
            throws IOException {
        parquet(directory.resolve("ds/k=1/a.parquet"), ids(1, 2));
        Files.createDirectories(directory.resolve("ds/k=2"));
        Files.createDirectories(directory.resolve("ds/k=3"));
        Files.writeString(directory.resolve("ds/k=2/b.parquet.gz"), "x");
        Files.writeString(directory.resolve("ds/k=2/c.parquet.gz"), "x");
        Files.writeString(directory.resolve("ds/k=3/000000_0"), "x");
        Files.writeString(directory.resolve("ds/_SUCCESS"), "");
        final var location = Location.file(directory.resolve("ds").toString());
        final var lines = warnings(() -> assertEquals(2, ok(READER.read(LOCAL, location, ScanOptions.defaults()))
                .size()));
        assertEquals(2, lines.size(), lines::toString);
        assertTrue(lines.stream().anyMatch(line -> line.contains(directory.resolve("ds/k=2/b.parquet.gz").toString())
                && line.contains(".gz")), lines::toString);
        assertTrue(lines.stream().anyMatch(line -> line.contains(directory.resolve("ds/k=3/000000_0").toString())
                && line.contains("no extension")), lines::toString);
        final var glob = warnings(() -> ok(READER.read(LOCAL, Location.file(directory.resolve("ds/*/*").toString()),
                ScanOptions.defaults())));
        assertEquals(2, glob.size(), glob::toString);
        final var none = warnings(() -> ok(READER.read(LOCAL, Location.file(directory.resolve("ds/k=1")
                .toString()), ScanOptions.defaults())));
        assertEquals(List.of(), none);
    }

    /**
     * A glob of many {@code **} segments over a deep path is matched in linear time, not by backtracking.
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testManyDirectoryWildcardsOverADeepPathMatchInLinearTime() {
        final var storage = new MemoryStorage();
        final var deep = "mem://b/" + "a/".repeat(40);
        parquet(storage, Location.parse(deep + "x.csv.parquet").value(), ids(1));
        parquet(storage, Location.parse(deep + "y.parquet").value(), ids(2));
        final var table = ok(READER.read(storage, Location.parse("mem://b/" + "**/".repeat(12) + "x.csv.parquet")
                .value(), ScanOptions.defaults()));
        assertEquals(1, table.size());
    }

    /**
     * A storage that counts its listings and stats and the listings in flight at once, each taking {@code delay}.
     */
    static final class Counting implements Storage {

        final StreamingTests.Watched inner;
        final AtomicInteger stats = new AtomicInteger();
        final AtomicInteger lists = new AtomicInteger();
        final AtomicInteger running = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final long delay;

        Counting(final StreamingTests.Watched inner, final long delay) {
            this.inner = inner;
            this.delay = delay;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location);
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
            lists.incrementAndGet();
            peak.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                Thread.sleep(delay);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
            }
            final var entries = inner.list(prefix, recursive).toList();
            running.decrementAndGet();
            return entries.stream();
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            stats.incrementAndGet();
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
