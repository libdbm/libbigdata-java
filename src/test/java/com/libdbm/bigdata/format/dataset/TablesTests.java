package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.read;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.sorted;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tables, storage and symlinks: a table root read as the table and a table below the root refused, the single format
 * registry, datasets on memory and local storage, symlinks on local storage, and the {@code Format.depth} answers of
 * the Delta and Iceberg formats.
 */
class TablesTests {

    private static final DeltaWriter DELTA = new DeltaWriter(DeltaOptions.defaults());

    private static final IcebergWriter ICEBERG = new IcebergWriter(IcebergOptions.defaults());

    /**
     * An Iceberg table below the root is refused as a Delta one is, by its metadata file.
     */
    @Test
    void testAnIcebergTableBelowTheRootIsRejected(@TempDir final Path directory) {
        final var root = directory.resolve("data");
        parquet(root.resolve("a.parquet"), ids(1));
        ok(ICEBERG.write(LOCAL, Location.file(root.resolve("x/inner").toString()), ids(2)));
        failsWith(READER.read(LOCAL, Location.file(root.toString()), ScanOptions.defaults()), Kind.UNSUPPORTED,
                "Dataset " + root + " holds the table " + root + "/x/inner; read the table directly or list it as its "
                        + "own source");
    }

    /**
     * A table under a hidden directory is skipped with it, not refused.
     */
    @Test
    void testATableUnderAHiddenDirectoryIsSkipped(@TempDir final Path directory) {
        final var root = directory.resolve("data");
        parquet(root.resolve("a.parquet"), ids(1));
        ok(DELTA.write(LOCAL, Location.file(root.resolve("_staging/t").toString()), ids(2)));
        ok(ICEBERG.write(LOCAL, Location.file(root.resolve(".old/t").toString()), ids(3)));
        assertEquals(List.of(1L), sorted(read(root)));
    }

    /**
     * The Delta and Iceberg formats place a listed object in a table from its names alone: Delta's at the first
     * {@code _delta_log}, Iceberg's where the names end in {@code metadata/} and a metadata file by Iceberg's own
     * rule; a format with no tables places none.
     */
    @Test
    void testAFormatPlacesAListedObjectInItsTable() {
        final var formats = Formats.installed();
        assertEquals(OptionalInt.of(1), formats.depth(List.of("t", "_delta_log", "00000000000000000000.json")));
        assertEquals(OptionalInt.of(0), formats.depth(List.of("_delta_log", "00000000000000000000.json")));
        assertEquals(OptionalInt.of(2), formats.depth(List.of("a", "t", "metadata", "v1.metadata.json")));
        assertEquals(OptionalInt.of(1), formats.depth(List.of("t", "metadata", "00001-abc.metadata.json.gz")));
        assertEquals(OptionalInt.empty(), formats.depth(List.of("t", "metadata", "snap-1.avro")));
        assertEquals(OptionalInt.empty(), formats.depth(List.of("metadata", "a", "v1.metadata.json")));
        assertEquals(OptionalInt.empty(), formats.depth(List.of("k=1", "a.parquet")));
    }

    @Nested
    class Discovery {

        @Test
        void testADeltaTableRootReadsAsTheTable(@TempDir final Path directory) {
            final var root = Location.file(directory.resolve("delta").toString());
            ok(DELTA.write(LOCAL, root, ids(1, 2)));
            ok(new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.OVERWRITE).build()).write(LOCAL, root,
                    ids(3)));
            // The overwritten files are still on disk; only the table's live file reads.
            assertEquals(List.of(3L), sorted(read(root.path())));
        }

        @Test
        void testATableBelowTheRootIsRejected(@TempDir final Path directory) {
            final var root = directory.resolve("data");
            parquet(root.resolve("a.parquet"), ids(1));
            ok(DELTA.write(LOCAL, Location.file(root.resolve("inner").toString()), ids(2)));
            final var error = failsWith(READER.read(LOCAL, Location.file(root.toString()), ScanOptions.defaults()),
                    Kind.UNSUPPORTED);
            assertTrue(error.message().contains(root + "/inner"), error.message());
        }
    }

    @Nested
    class SingleFormatRegistry {

        @Test
        void testAnUnknownExtensionIsUnsupportedNotRoutedToParquet(@TempDir final Path directory) throws IOException {
            final var path = directory.resolve("mystery.xyz");
            failsWith(Formats.installed().open(LOCAL, Location.file(path.toString()), Context.empty()),
                    Kind.UNSUPPORTED);
            Files.writeString(path, "x");
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                final var error = failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.UNSUPPORTED);
                assertTrue(error.message().contains(".xyz"), error.message());
            }
        }

        @Test
        void testNdjsonIsUsableAsASQLSource(@TempDir final Path directory) throws IOException {
            final var path = Files.writeString(directory.resolve("data.ndjson"), "{\"n\":1}\n{\"n\":2}\n");
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(2, ok(engine.execute("SELECT n FROM '" + path + "'")).size());
            }
        }
    }

    @Nested
    class DatasetThroughStorage {

        @RegisterExtension
        final Stores stores = new Stores();

        /**
         * The sorted ids of the dataset at {@code location}.
         */
        private static List<Object> read(final Storage storage, final Location location) {
            return sorted(ok(READER.read(storage, location, ScanOptions.defaults())));
        }

        private Storage storage(final String kind) {
            return stores.storage(kind);
        }

        /**
         * The location {@code name} below the root of the {@code kind} storage.
         */
        private Location at(final String kind, final String name) throws IOException {
            return ok(stores.root(kind).child(name));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testHivePartitionsAreDiscoveredAndTyped(final String kind) throws IOException {
            final var storage = storage(kind);
            parquet(storage, at(kind, "d/k=1/a.parquet"), ids(1));
            parquet(storage, at(kind, "d/k=2/b.parquet"), ids(2, 3));
            final var table = ok(READER.read(storage, at(kind, "d"), ScanOptions.defaults()));
            assertEquals(3, table.size());
            assertEquals("int64", table.schema().field("k").orElseThrow().type().toString());
            assertEquals(List.of(1L, 2L), values(table, "k").stream().distinct().sorted().toList());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAGlobSelectsTheFilesItMatches(final String kind) throws IOException {
            final var storage = storage(kind);
            parquet(storage, at(kind, "d/a.parquet"), ids(1));
            parquet(storage, at(kind, "d/b.parquet"), ids(2));
            parquet(storage, at(kind, "d/sub/c.parquet"), ids(3));
            assertEquals(List.of(1L, 2L), read(storage, at(kind, "d/*.parquet")));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testHiddenFilesAreSkipped(final String kind) throws IOException {
            final var storage = storage(kind);
            parquet(storage, at(kind, "d/a.parquet"), ids(1));
            parquet(storage, at(kind, "d/_tmp/b.parquet"), ids(2));
            parquet(storage, at(kind, "d/.c.parquet"), ids(3));
            assertEquals(List.of(1L), read(storage, at(kind, "d")));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testATableInsideTheDatasetIsUnsupported(final String kind) throws IOException {
            final var storage = storage(kind);
            parquet(storage, at(kind, "d/a.parquet"), ids(1));
            ok(DELTA.write(storage, at(kind, "d/t"), ids(2)));
            final var error = failsWith(READER.read(storage, at(kind, "d"), ScanOptions.defaults()),
                    Kind.UNSUPPORTED);
            assertTrue(error.message().contains("holds the table"), error.message());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAMissingSourceIsMissing(final String kind) throws IOException {
            failsWith(READER.read(storage(kind), at(kind, "nothing"), ScanOptions.defaults()), Kind.MISSING);
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testOpenScanReadsDeltaAndIcebergTables(final String kind) throws IOException {
            final var storage = storage(kind);
            ok(DELTA.write(storage, at(kind, "delta"), ids(1)));
            ok(ICEBERG.write(storage, at(kind, "iceberg"), ids(2)));
            for (final var entry : Map.of("delta", 1L, "iceberg", 2L).entrySet()) {
                final var scan = ok(Formats.installed().open(storage, at(kind, entry.getKey()), Context.empty()));
                assertEquals(List.of(entry.getValue()), values(ok(scan.read(ScanOptions.defaults())), "id"));
            }
        }

        /**
         * The dataset's read of a table at its root, through the same registry, on each storage.
         */
        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testADatasetOfATableRootReadsTheTable(final String kind) throws IOException {
            final var storage = storage(kind);
            ok(DELTA.write(storage, at(kind, "delta"), ids(1)));
            ok(ICEBERG.write(storage, at(kind, "iceberg"), ids(2)));
            assertEquals(List.of(1L), read(storage, at(kind, "delta")));
            assertEquals(List.of(2L), read(storage, at(kind, "iceberg")));
            try (var stream = READER.batches(storage, at(kind, "iceberg"), 10, ScanOptions.defaults())) {
                assertEquals(List.of(2L), stream.flatMap(batch -> values(ok(batch), "id").stream()).toList());
            }
        }
    }

    @Nested
    class DatasetSymlinks {

        @TempDir
        Path directory;

        private Path root;

        @BeforeEach
        void setup() throws IOException {
            root = directory.toRealPath().resolve("d");
        }

        @Test
        void testASymlinkedPartitionInsideTheDatasetIsReadByItsName() throws IOException {
            parquet(root.resolve("region=us/a.parquet"), ids(1));
            parquet(root.resolve(".store/eu/b.parquet"), ids(2));
            Files.createSymbolicLink(root.resolve("region=eu"), root.resolve(".store/eu"));
            final var rows = new HashMap<Object, Object>();
            for (final var row : read(root).rows()) {
                rows.put(row.get("id"), row.get("region"));
            }
            assertEquals(Map.of(1L, "us", 2L, "eu"), rows);
        }

        @Test
        void testASymlinkedDirectoryLeavingTheDatasetIsDenied() throws IOException {
            parquet(root.resolve("region=us/a.parquet"), ids(1));
            parquet(directory.resolve("outside/b.parquet"), ids(2));
            Files.createSymbolicLink(root.resolve("region=eu"), directory.resolve("outside"));
            failsWith(READER.read(LOCAL, Location.file(root.toString()), ScanOptions.defaults()), Kind.DENIED);
        }

        @Test
        void testASymlinkedFileLeavingTheDatasetIsDenied() throws IOException {
            parquet(root.resolve("a.parquet"), ids(1));
            parquet(directory.resolve("secret.parquet"), ids(2));
            Files.createSymbolicLink(root.resolve("b.parquet"), directory.resolve("secret.parquet"));
            failsWith(READER.read(LOCAL, Location.file(root.toString()), ScanOptions.defaults()), Kind.DENIED);
        }

        @Test
        void testALinkCycleNeitherHangsNorReadsAFileTwice() throws IOException {
            parquet(root.resolve("a/x.parquet"), ids(1));
            Files.createSymbolicLink(root.resolve("a/loop"), root);
            assertEquals(List.of(1L), sorted(read(root)));
        }
    }

    /**
     * A dataset whose glob root or directory is a table, or lies inside one, is refused: it would read the table's
     * data files directly, removed ones included. Every ancestor up to the scan's root is asked.
     */
    @Nested
    class InsideATable {

        @TempDir
        Path directory;

        private Location at(final String name) {
            return Location.file(directory.resolve(name).toString());
        }

        private String refusal(final String dataset, final String table) {
            return "Dataset " + at(dataset) + " holds the table " + at(table)
                    + "; read the table directly or list it as its own source";
        }

        @Test
        void testAGlobWhoseRootIsADeltaTableIsRefused() {
            ok(DELTA.write(LOCAL, at("t"), ids(1, 2)));
            final var error = failsWith(READER.read(LOCAL, at("t/*.parquet"), ScanOptions.defaults()),
                    Kind.UNSUPPORTED);
            assertEquals(refusal("t/*.parquet", "t"), error.message());
        }

        @Test
        void testAGlobOrDirectoryInsideADeltaTableIsRefused() {
            ok(DELTA.write(LOCAL, at("t"), ids(1)));
            parquet(directory.resolve("t/k=1/x.parquet"), ids(2));
            assertEquals(refusal("t/k=1/*.parquet", "t"), failsWith(READER.read(LOCAL, at("t/k=1/*.parquet"),
                    ScanOptions.defaults()), Kind.UNSUPPORTED).message());
            assertEquals(refusal("t/k=1", "t"), failsWith(READER.read(LOCAL, at("t/k=1"), ScanOptions.defaults()),
                    Kind.UNSUPPORTED).message());
            assertEquals(refusal("t/k=1", "t"), failsWith(DatasetScan.builder(LOCAL, at("t/k=1")).build()
                    .read(ScanOptions.defaults()), Kind.UNSUPPORTED).message());
        }

        @Test
        void testAGlobOrDirectoryInsideAnIcebergTableIsRefused() {
            ok(ICEBERG.write(LOCAL, at("t"), ids(1)));
            assertEquals(refusal("t/data/*.parquet", "t"), failsWith(READER.read(LOCAL, at("t/data/*.parquet"),
                    ScanOptions.defaults()), Kind.UNSUPPORTED).message());
            assertEquals(refusal("t/data", "t"), failsWith(READER.read(LOCAL, at("t/data"), ScanOptions.defaults()),
                    Kind.UNSUPPORTED).message());
        }

        @Test
        void testAGlobBesideATableStillReads() {
            parquet(directory.resolve("events/a.parquet"), ids(1));
            ok(DELTA.write(LOCAL, at("events/archive"), ids(2)));
            assertEquals(List.of(1L), sorted(read(directory.resolve("events/*.parquet").toString())));
            // The table's own directory still reads as the table.
            assertEquals(List.of(2L), sorted(read(directory.resolve("events/archive"))));
        }

        @Test
        void testATableAboveTheScansRootIsNotAskedOf() {
            ok(ICEBERG.write(LOCAL, at("t"), ids(1)));
            final var scan = DatasetScan.builder(LOCAL, at("t/data")).root(at("t/data")).build();
            assertEquals(List.of(1L), sorted(ok(scan.read(ScanOptions.defaults()))));
        }
    }
}
