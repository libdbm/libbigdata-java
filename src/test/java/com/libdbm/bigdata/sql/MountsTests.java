package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mounts: a local mount and a memory mount over CSV files, then the same tests over Parquet in
 * {@link ALocalMountOverParquet} and {@link AMemoryMountOverParquet}, the latter with a Delta table in memory that is
 * read and updated; an engine without mounts, over a Delta table, in {@link AnEngineWithoutMounts}. ({@link DMLTests}
 * has the same Delta tests over a stand-in format.) Then a race over a Parquet file, in {@link Races}, and SQL reading
 * both tables of a lake through a mount (on memory and local storage), in {@link LakeThroughStorage}.
 */
class MountsTests {

    private static long count(final SQLEngine engine, final String path) {
        return (Long) ok(engine.execute("SELECT COUNT(*) AS n FROM '" + path + "'")).rows().getFirst().get("n");
    }

    /**
     * A CSV file of one {@code id} column, one row for each of {@code ids}.
     */
    private static String ids(final long... ids) {
        final var text = new StringBuilder("id\n");
        for (final var id : ids) {
            text.append(id).append('\n');
        }
        return text.toString();
    }

    /**
     * A table of one non-null {@code id} column, for the Parquet files.
     */
    private static Table table(final long... ids) {
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                Arrays.stream(ids).boxed().toList(), false))), new Schema(List.of(
                        Field.of("id", DataType.INT64,
                                false)))));
    }

    @Nested
    class ALocalMount {

        @TempDir
        Path root;

        @TempDir
        Path outside;

        private SQLEngine engine;

        private List<Mount> mounts() {
            return List.of(new Mount(new LocalStorage(), Location.file(root.toAbsolutePath().toString())));
        }

        @BeforeEach
        void setup() throws IOException {
            Files.writeString(root.resolve("in.csv"), ids(1, 2));
            Files.writeString(outside.resolve("x.csv"), ids(9));
            engine = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts()).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testARelativePathResolvesAgainstTheMountRoot() {
            assertEquals(2L, count(engine, "in.csv"));
        }

        @Test
        void testAnAbsolutePathInsideTheRootReads() {
            assertEquals(2L, count(engine, root.toAbsolutePath() + "/in.csv"));
        }

        @Test
        void testParentTraversalIsDenied() {
            final var name = outside.getFileName().toString();
            failsWith(engine.execute("SELECT * FROM '../" + name + "/x.csv'"), Kind.DENIED);
        }

        @Test
        void testAnAbsolutePathOutsideTheRootIsDenied() {
            failsWith(engine.execute("SELECT * FROM '" + outside.toAbsolutePath() + "/x.csv'"), Kind.DENIED);
        }

        @Test
        void testAnUnmountedSchemeIsDenied() {
            for (final var path : List.of("mem://lake/x.csv", "s3://bucket/x.csv")) {
                failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.DENIED);
            }
        }

        @Test
        void testASymlinkEscapingTheRootIsDenied() throws IOException {
            Files.createSymbolicLink(root.resolve("link.csv"), outside.resolve("x.csv"));
            failsWith(engine.execute("SELECT * FROM 'link.csv'"), Kind.DENIED);
        }

        @Test
        void testAllowExternalPathsReachesOutsideTheRootNotUnmountedStorages() {
            try (var open = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts()).external(true).build()))) {
                assertEquals(1L, count(open, outside.toAbsolutePath() + "/x.csv"));
                failsWith(open.execute("SELECT * FROM 'mem://lake/x.csv'"), Kind.DENIED);
            }
        }
    }

    @Nested
    class AMemoryMount {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://lake"));
        private SQLEngine engine;

        @BeforeEach
        void setup() {
            ok(storage.publish(ok(root.child("x.csv")), ids(1, 2, 3).getBytes(StandardCharsets.UTF_8)));
            engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                    .readOnly(false).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testARelativePathReadsFromMemory() {
            assertEquals(3L, count(engine, "x.csv"));
        }

        @Test
        void testAMemURIReadsFromMemory() {
            assertEquals(3L, count(engine, "mem://lake/x.csv"));
        }

        @Test
        void testAnotherAuthorityIsDenied() {
            failsWith(engine.execute("SELECT * FROM 'mem://other/x.csv'"), Kind.DENIED);
        }

        @Test
        void testAllowExternalPathsDoesNotReachAnotherAuthority() {
            try (var open = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                    .external(true).build()))) {
                assertEquals(3L, count(open, "mem://lake/x.csv"));
                failsWith(open.execute("SELECT * FROM 'mem://other/x.csv'"), Kind.DENIED);
            }
        }

        @Test
        void testParentTraversalIsDenied() {
            failsWith(engine.execute("SELECT * FROM '../x.csv'"), Kind.DENIED);
        }

        @Test
        void testALocalPathIsDenied() {
            failsWith(engine.execute("SELECT * FROM '/etc/hosts.csv'"), Kind.DENIED);
        }

        @Test
        void testRegisterFileResolvesThroughTheMounts() {
            ok(engine.register("t", ok(Location.parse("x.csv"))));
            assertEquals(3L, ok(engine.execute("SELECT COUNT(*) AS n FROM t")).rows().getFirst().get("n"));
            failsWith(engine.register("u", ok(Location.parse("missing.csv"))), Kind.MISSING);
        }
    }

    /**
     * A local mount, over Parquet files.
     */
    @Nested
    class ALocalMountOverParquet {

        @TempDir
        Path root;

        @TempDir
        Path outside;

        private SQLEngine engine;

        private List<Mount> mounts() {
            return List.of(new Mount(new LocalStorage(), Location.file(root.toAbsolutePath().toString())));
        }

        @BeforeEach
        void setup() {
            CTETests.parquet(root.resolve("in.parquet"), table(1, 2));
            CTETests.parquet(outside.resolve("x.parquet"), table(9));
            engine = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts()).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testARelativePathResolvesAgainstTheMountRoot() {
            assertEquals(2L, count(engine, "in.parquet"));
        }

        @Test
        void testAnAbsolutePathInsideTheRootReads() {
            assertEquals(2L, count(engine, root.toAbsolutePath() + "/in.parquet"));
        }

        @Test
        void testParentTraversalIsDenied() {
            final var name = outside.getFileName().toString();
            failsWith(engine.execute("SELECT * FROM '../" + name + "/x.parquet'"), Kind.DENIED);
        }

        @Test
        void testAnAbsolutePathOutsideTheRootIsDenied() {
            failsWith(engine.execute("SELECT * FROM '" + outside.toAbsolutePath() + "/x.parquet'"), Kind.DENIED);
        }

        @Test
        void testAnUnmountedSchemeIsDenied() {
            for (final var path : List.of("mem://lake/x.parquet", "s3://bucket/x.parquet")) {
                failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.DENIED);
            }
        }

        @Test
        void testASymlinkEscapingTheRootIsDenied() throws IOException {
            Files.createSymbolicLink(root.resolve("link.parquet"), outside.resolve("x.parquet"));
            failsWith(engine.execute("SELECT * FROM 'link.parquet'"), Kind.DENIED);
        }

        @Test
        void testAllowExternalPathsReachesOutsideTheRootNotUnmountedStorages() {
            try (var open = ok(SQLEngine.open(EngineOptions.builder().mounts(mounts()).external(true).build()))) {
                assertEquals(1L, count(open, outside.toAbsolutePath() + "/x.parquet"));
                failsWith(open.execute("SELECT * FROM 'mem://lake/x.parquet'"), Kind.DENIED);
            }
        }

        @Test
        void testMountedEnginesAreReadOnlyUnlessToldOtherwise() {
            failsWith(engine.execute("UPDATE 'in.parquet' SET id = 3"), Kind.DENIED);
        }
    }

    /**
     * A memory mount, over a Parquet file and a Delta table.
     */
    @Nested
    class AMemoryMountOverParquet {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://lake"));
        private SQLEngine engine;

        @BeforeEach
        void setup() {
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, ok(root.child("x.parquet")),
                    table(1, 2, 3)));
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ok(root.child("delta")), table(4)));
            engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                    .readOnly(false).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testARelativePathReadsFromMemory() {
            assertEquals(3L, count(engine, "x.parquet"));
        }

        @Test
        void testAMemURIReadsFromMemory() {
            assertEquals(3L, count(engine, "mem://lake/x.parquet"));
        }

        @Test
        void testAnotherAuthorityIsDenied() {
            failsWith(engine.execute("SELECT * FROM 'mem://other/x.parquet'"), Kind.DENIED);
        }

        @Test
        void testAllowExternalPathsDoesNotReachAnotherAuthority() {
            try (var open = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                    .external(true).build()))) {
                assertEquals(3L, count(open, "mem://lake/x.parquet"));
                failsWith(open.execute("SELECT * FROM 'mem://other/x.parquet'"), Kind.DENIED);
            }
        }

        @Test
        void testParentTraversalIsDenied() {
            failsWith(engine.execute("SELECT * FROM '../x.parquet'"), Kind.DENIED);
        }

        @Test
        void testALocalPathIsDenied() {
            failsWith(engine.execute("SELECT * FROM '/etc/hosts.csv'"), Kind.DENIED);
        }

        @Test
        void testADeltaTableInMemoryReadsAndUpdates() {
            assertEquals(1L, count(engine, "delta"));
            ok(engine.execute("UPDATE 'delta' SET id = 5"));
            final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(storage, ok(root.child("delta")),
                    ScanOptions.defaults()));
            assertEquals(List.of(5L), table.rows().stream().map(row -> row.get("id")).toList());
        }

        @Test
        void testRegisterFileResolvesThroughTheMounts() {
            ok(engine.register("t", ok(Location.parse("x.parquet"))));
            assertEquals(3L, ok(engine.execute("SELECT COUNT(*) AS n FROM t")).rows().getFirst().get("n"));
            failsWith(engine.register("u", ok(Location.parse("missing.parquet"))), Kind.MISSING);
        }
    }

    /**
     * An engine without mounts, over a Delta table {@code t} and a Parquet file {@code s}.
     */
    @Nested
    class AnEngineWithoutMounts {

        private final List<SQLEngine> engines = new ArrayList<>();
        @TempDir
        Path root;

        @BeforeEach
        void setup() {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(path()), table(1)));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(new LocalStorage(),
                    Location.file(root.resolve("s.parquet").toString()), table(4)));
        }

        @AfterEach
        void teardown() {
            engines.forEach(SQLEngine::close);
        }

        private String path() {
            return root.resolve("t").toString();
        }

        /**
         * The write statements, over the table and the source.
         */
        private List<String> writes() {
            final var source = root.resolve("s.parquet").toString();
            return List.of("UPDATE '" + path() + "' SET id = 2", "INSERT INTO '" + path() + "' VALUES (3)",
                    "MERGE INTO '" + path() + "' t USING '" + source + "' s ON t.id = s.id "
                            + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                    "CREATE VIEW v AS SELECT 1 AS x");
        }

        private SQLEngine open(final EngineOptions.Builder options) {
            final var engine = ok(SQLEngine.open(options.external(true).build()));
            engines.add(engine);
            return engine;
        }

        @Test
        void testIsReadOnlyByDefault() {
            final var engine = open(EngineOptions.builder());
            for (final var statement : writes()) {
                failsWith(engine.execute(statement), Kind.DENIED);
            }
            assertEquals(1L, count(engine, path()));
        }

        @Test
        void testWritesWhenOpenedWithReadOnlyFalse() {
            final var engine = open(EngineOptions.builder().readOnly(false));
            for (final var statement : writes()) {
                ok(engine.execute(statement));
            }
            assertEquals(3L, count(engine, path()));
        }
    }

    /**
     * SQL reads both tables of a lake through a mount, on every store
     * {@link Stores} gives: a Delta and an Iceberg table partitioned by {@code region}, read through a mount of their
     * storage on a read-only engine.
     */
    @Nested
    class LakeThroughStorage {

        @RegisterExtension
        final Stores stores = new Stores();

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testSQLReadsBothTablesThroughAMount(final String kind) throws IOException {
            final var storage = stores.storage(kind);
            final var root = stores.root(kind);
            final var regions = ok(Table.rows("t", List.of(Map.of("id", 1L, "region", "us"), Map.of("id", 2L,
                    "region", "eu"), Map.of("id", 3L, "region", "us"), Map.of("id", 4L, "region", "eu")),
                    new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("region", DataType.STRING,
                            false)))));
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(storage,
                    ok(root.child("delta")), regions));
            ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("region")).build()).write(storage,
                    ok(root.child("iceberg")), regions));
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                    .build()))) {
                for (final var name : List.of("delta", "iceberg")) {
                    final var result = ok(engine.execute("SELECT COUNT(*) AS n FROM '" + name
                            + "' WHERE region = 'us'"));
                    assertEquals(2L, result.rows().getFirst().get("n"), name);
                }
            }
        }
    }

    /**
     * A mount reaches only its root, over every store {@link Stores} gives: a mount of
     * {@code in} reads its file, and neither a parent path, an absolute path outside it nor another authority reaches
     * {@code out}.
     */
    @Nested
    class Races {

        @RegisterExtension
        final Stores stores = new Stores();

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAMountReachesOnlyItsRoot(final String kind) throws IOException {
            final var local = kind.equals("local");
            final var storage = stores.storage(kind);
            final var root = stores.root(kind);
            final var writer = new ParquetWriter(ParquetOptions.defaults());
            ok(writer.write(storage, ok(root.child("in/x.parquet")), table(1, 2)));
            ok(writer.write(storage, ok(root.child("out/y.parquet")), table(3)));
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage,
                    ok(root.child("in"))))).build()))) {
                assertEquals(2, ok(engine.execute("SELECT * FROM 'x.parquet'")).size());
                final var outside = local ? ok(root.child("out/y.parquet")).path() : root + "/out/y.parquet";
                final var other = local ? "mem://elsewhere/y.parquet"
                        : root.scheme() + "://elsewhere/" + root.path() + "/out/y.parquet";
                for (final var path : List.of("../out/y.parquet", outside, other)) {
                    failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.DENIED);
                }
            }
        }
    }

    /**
     * A dataset read in SQL at or inside a Delta or Iceberg table is refused, asking each ancestor up to the mount's
     * root and no further, so a query learns nothing of a table outside its mount.
     */
    @Nested
    class InsideATable {

        @TempDir
        Path directory;

        private Path real;

        @BeforeEach
        void setup() throws IOException {
            real = directory.toRealPath();
        }

        private SQLEngine engine(final Path root, final boolean external) {
            return ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                    Location.file(root.toString())))).external(external).build()));
        }

        @Test
        void testADatasetInsideATableBelowTheMountIsRefused() {
            final var storage = new LocalStorage();
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, Location.file(real.resolve("t").toString()),
                    table(1)));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage,
                    Location.file(real.resolve("t/k=1/x.parquet").toString()), table(2)));
            try (var engine = engine(directory, false)) {
                for (final var path : List.of("t/k=1/*.parquet", "t/k=1")) {
                    final var error = failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.UNSUPPORTED);
                    assertTrue(error.message().contains("holds the table " + real.resolve("t") + ";"),
                            error.message());
                }
            }
        }

        @Test
        void testATableAboveTheMountIsNeitherAskedOfNorNamed() {
            ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), Location.file(real.resolve("i")
                    .toString()), table(1)));
            try (var engine = engine(directory.resolve("i/data"), false)) {
                assertEquals(1L, count(engine, "*.parquet"));
            }
            // With external paths the walk goes to the top of the storage.
            try (var engine = engine(directory.resolve("i/data"), true)) {
                final var error = failsWith(engine.execute("SELECT * FROM '" + real.resolve("i/data") + "/*.parquet'"),
                        Kind.UNSUPPORTED);
                assertTrue(error.message().contains("holds the table " + real.resolve("i") + ";"), error.message());
            }
        }
    }
}
