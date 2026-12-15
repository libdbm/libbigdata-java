package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.parquet.ParquetFormat;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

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
 * Listings and partitions: a directory of files no format reads is UNSUPPORTED; a glob lists only what it can match,
 * checks only those for a table and skips extensions no format reads; a key at two depths with two values and a bad
 * escape are INVALID; the registry is an option.
 */
class ListingTests {

    private static Location at(final Path path) {
        return Location.file(path.toString());
    }

    /**
     * A directory holding files of which no format reads one is UNSUPPORTED naming one; hidden files do not count,
     * so a directory of {@code _SUCCESS} alone is empty.
     */
    @Test
    void testADirectoryOfFilesNoFormatReadsIsUNSUPPORTED(@TempDir final Path directory) throws IOException {
        parquet(directory.resolve("hive/dt=2024-01-01/000000_0"), ids(1, 2));
        Files.writeString(directory.resolve("hive/dt=2024-01-01/part-0.csv.gz"), "x");
        final var hive = at(directory.resolve("hive"));
        final var message = "Dataset " + hive + " holds files, none of a format the registry reads, such as "
                + at(directory.resolve("hive/dt=2024-01-01/000000_0"));
        failsWith(READER.read(LOCAL, hive, ScanOptions.defaults()), Kind.UNSUPPORTED, message);
        failsWith(READER.schema(LOCAL, hive), Kind.UNSUPPORTED, message);
        Files.createDirectories(directory.resolve("done"));
        Files.writeString(directory.resolve("done/_SUCCESS"), "");
        final var done = ok(READER.read(LOCAL, at(directory.resolve("done")), ScanOptions.defaults()));
        assertEquals(0, done.size());
    }

    /**
     * A glob skips extensions no format reads, as a directory read does.
     */
    @Test
    void testAGlobSkipsExtensionsNoFormatReads(@TempDir final Path directory) throws IOException {
        parquet(directory.resolve("2024/a.parquet"), ids(1, 2));
        Files.writeString(directory.resolve("2024/README.md"), "notes");
        assertEquals(2, ok(READER.read(LOCAL, Location.file(directory + "/2024/*"), ScanOptions.defaults())).size());
        failsWith(READER.read(LOCAL, Location.file(directory + "/2024/*.md"), ScanOptions.defaults()),
                Kind.UNSUPPORTED, "none of a format the registry reads");
    }

    /**
     * A glob checks only what it can match for a table, so a table beside its matches is not refused; one it matches
     * the data files of is.
     */
    @Test
    void testAGlobChecksOnlyWhatItCanMatchForATable(@TempDir final Path directory) throws IOException {
        parquet(directory.resolve("events/a.parquet"), ids(1, 2));
        Files.createDirectories(directory.resolve("events/archive/_delta_log"));
        Files.writeString(directory.resolve("events/archive/_delta_log/00000000000000000000.json"), "{}");
        assertEquals(2, ok(READER.read(LOCAL, Location.file(directory + "/events/*.parquet"),
                ScanOptions.defaults())).size());
        assertEquals(2, ok(READER.read(LOCAL, Location.file(directory + "/events/**/*.parquet"),
                ScanOptions.defaults())).size());
        parquet(directory.resolve("events/archive/part.parquet"), ids(3));
        failsWith(READER.read(LOCAL, Location.file(directory + "/events/**/*.parquet"), ScanOptions.defaults()),
                Kind.UNSUPPORTED, "holds the table " + at(directory.resolve("events/archive")));
        failsWith(READER.read(LOCAL, Location.file(directory + "/events/*/*.parquet"), ScanOptions.defaults()),
                Kind.UNSUPPORTED, "holds the table " + at(directory.resolve("events/archive")));
    }

    /**
     * A glob lists from its literal prefix, a name a level, so a glob of one directory's files lists no
     * deeper; {@code **} lists the tree below it.
     */
    @Test
    void testAGlobListsOnlyTheLevelsItCanMatch() {
        final var storage = new StreamingTests.Watched(location -> 0);
        final var root = ok(Location.parse("mem://b/levels"));
        for (var i = 0; i < 5; i++) {
            parquet(storage.inner, ok(root.child("top/f" + i + ".parquet")), ids(i));
            for (var j = 0; j < 20; j++) {
                parquet(storage.inner, ok(root.child("top/deep/d" + i + "/g" + j + ".parquet")), ids(j));
            }
        }
        final var one = ok(READER.read(storage, ok(root.child("top/*.parquet")), ScanOptions.defaults()));
        assertEquals(5, one.size());
        // The level's 6 entries; then the glob's root and its ancestors, asked whether they are tables: top (6),
        // levels (1) and the bucket (1).
        assertTrue(storage.listed.get() <= 14, storage.listed + " entries listed");
        storage.listed.set(0);
        final var level = ok(READER.read(storage, ok(root.child("top/deep/*/g0.parquet")), ScanOptions.defaults()));
        assertEquals(5, level.size());
        // The levels' 106 entries, and the glob's root and its ancestors: deep (5), top (6), levels (1), the bucket (1).
        assertTrue(storage.listed.get() <= 119, storage.listed + " entries listed");
        storage.listed.set(0);
        final var all = ok(READER.read(storage, ok(root.child("top/**/*.parquet")), ScanOptions.defaults()));
        assertEquals(105, all.size());
    }

    /**
     * A key at two depths of one file's path with two values is INVALID; with one value it is that value.
     */
    @Test
    void testAKeyAtTwoDepthsWithTwoValuesIsINVALID(@TempDir final Path directory) {
        parquet(directory.resolve("two/a=1/a=2/p.parquet"), ids(1));
        failsWith(READER.read(LOCAL, at(directory.resolve("two")), ScanOptions.defaults()), Kind.INVALID,
                "Partition key a has the values 1 and 2 in " + at(directory.resolve("two/a=1/a=2/p.parquet")));
        parquet(directory.resolve("one/a=1/a=1/p.parquet"), ids(1));
        assertEquals(List.of(1L), values(ok(READER.read(LOCAL, at(directory.resolve("one")),
                ScanOptions.defaults())), "a"));
    }

    /**
     * A value whose escapes are not percent-encoded UTF-8, such as {@code %ZZ} or {@code %C3}, is INVALID.
     */
    @Test
    void testABadEscapeIsINVALID(@TempDir final Path directory) {
        for (final var value : List.of("%ZZ", "%C3", "x%2")) {
            final var root = directory.resolve("bad" + value.length() + value.charAt(1));
            parquet(root.resolve("k=" + value + "/p.parquet"), ids(1));
            failsWith(READER.read(LOCAL, at(root), ScanOptions.defaults()), Kind.INVALID,
                    "Partition value " + value + " of key k is not percent-encoded UTF-8");
        }
        parquet(directory.resolve("good/k=%C3%A9/p.parquet"), ids(1));
        assertEquals(List.of("é"), values(ok(READER.read(LOCAL, at(directory.resolve("good")),
                ScanOptions.defaults())), "k"));
    }

    /**
     * The registry is an option, the installed one by default; a file of no format it holds is skipped.
     */
    @Test
    void testTheRegistryIsAnOption(@TempDir final Path directory) throws IOException {
        parquet(directory.resolve("a.parquet"), ids(1));
        Files.writeString(directory.resolve("b.csv"), "id,v\n2,2.0\n");
        assertEquals(2, ok(READER.read(LOCAL, at(directory), ScanOptions.defaults())).size());
        final var options = DatasetOptions.builder().formats(Formats.of(List.of(new ParquetFormat()))).build();
        assertEquals(List.of(1L), values(ok(new DatasetReader(options).read(LOCAL, at(directory),
                ScanOptions.defaults())), "id"));
        assertEquals(List.of(1L), values(ok(DatasetScan.builder(LOCAL, at(directory)).options(options).build()
                .read(ScanOptions.defaults())), "id"));
        assertEquals(Formats.installed().names(), DatasetOptions.defaults().formats().names());
    }
}
