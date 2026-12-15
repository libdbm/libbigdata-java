package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path sandbox: which file paths SQL may read, symlinks inside a sandbox, then mounts of a {@link MemoryStorage}.
 * The files read are CSV; the same tests over Parquet are in {@link ParquetFiles}.
 */
class SandboxTests {

    @TempDir
    Path sandbox;

    @TempDir
    Path outside;

    private static List<Mount> mounted(final Path path) {
        return List.of(new Mount(new LocalStorage(), Location.file(path.toAbsolutePath().toString())));
    }

    private static SQLEngine open(final EngineOptions options) {
        return ok(SQLEngine.open(options));
    }

    private static long count(final SQLEngine engine, final String sql) {
        return (Long) ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    // The SQL file-path sandbox

    private static void delete(final Path path) throws IOException {
        try (Stream<Path> walk = Files.walk(path)) {
            for (final var each : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(each);
            }
        }
    }

    @Test
    void testDefaultDenyRejectsAnAbsolutePath() {
        try (var engine = open(EngineOptions.defaults())) {
            assertEquals("Access denied: \"/etc/hosts\" resolves outside every mount root (mount its storage, or set "
                    + "allowExternalPaths to reach outside a mount root)",
                    failsWith(engine.execute("SELECT * FROM '/etc/hosts'"), Kind.DENIED).message());
        }
    }

    @Test
    void testDefaultDenyRejectsParentTraversal() {
        try (var engine = open(EngineOptions.defaults())) {
            failsWith(engine.execute("SELECT * FROM '../secret.parquet'"), Kind.DENIED);
        }
    }

    @Test
    void testARelativePathUnderTheWorkingDirIsAllowed() throws IOException {
        // A CSV file under the working directory.
        final var local = Files.createTempDirectory(Files.createDirectories(Path.of("target")), "sec_cwd_");
        try (var engine = open(EngineOptions.defaults())) {
            Files.writeString(local.resolve("iris.csv"), "id\n1\n2\n");
            final var relative = Path.of("").toAbsolutePath().relativize(local.toAbsolutePath());
            assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM '" + relative + "/iris.csv'"));
        } finally {
            delete(local);
        }
    }

    @Test
    void testAllowExternalPathsPermitsAnAbsolutePath() throws IOException {
        final var path = Files.writeString(sandbox.resolve("x.csv"), "id\n1\n2\n3\n").toAbsolutePath();
        try (var engine = open(EngineOptions.builder().external(true).build())) {
            assertEquals(3L, count(engine, "SELECT COUNT(*) AS n FROM '" + path + "'"));
        }
    }

    @Test
    void testAMountConfinesReadsToItsRoot() throws IOException {
        Files.writeString(sandbox.resolve("in.csv"), "id\n1\n2\n");
        try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
            // A path inside the root resolves and reads.
            assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM 'in.csv'"));
            // Escaping the root is denied.
            failsWith(engine.execute("SELECT * FROM '../outside.csv'"), Kind.DENIED);
        }
    }

    // Symlinks inside the sandbox

    @Test
    void testASymlinkInsideTheSandboxPointingOutsideIsDenied() throws IOException {
        Files.writeString(outside.resolve("secret.csv"), "id\n1\n");
        Files.createSymbolicLink(sandbox.resolve("link.csv"), outside.resolve("secret.csv"));
        try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
            failsWith(engine.execute("SELECT * FROM 'link.csv'"), Kind.DENIED);
        }
    }

    @Test
    void testAGenuineInSandboxFileStillReads() throws IOException {
        Files.writeString(sandbox.resolve("ok.csv"), "id\n7\n");
        try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
            assertEquals(List.of(Map.of("id", 7L)), ok(engine.execute("SELECT * FROM 'ok.csv'")).rows());
        }
    }

    @Test
    void testANotYetExistingNestedInSandboxPathIsNOTADenial() {
        // The check follows a symlinked root (macOS /var to /private/var) and permits a nested path whose leaf does
        // not exist yet; such a path gets past the check and fails only when read, as MISSING.
        try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
            final var error = err(engine.execute("SELECT * FROM 'sub/missing.csv'"));
            assertNotEquals(Kind.DENIED, error.kind(), error::toString);
            assertEquals(Kind.MISSING, error.kind(), error::toString);
        }
    }

    /**
     * The sandbox tests that read a file, over Parquet.
     */
    @Nested
    class ParquetFiles {

        // A table of a non-null id.
        private static Table t(final List<Long> ids) {
            return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false))),
                    new Schema(List.of(Field.of("id", DataType.INT64, false)))));
        }

        @Test
        void testARelativePathUnderTheWorkingDirIsAllowed() {
            try (var engine = open(EngineOptions.defaults())) {
                assertTrue(count(engine, "SELECT COUNT(*) AS n FROM "
                        + "'src/test/resources/com/libdbm/bigdata/format/parquet/iris.parquet'") > 0);
            }
        }

        @Test
        void testAllowExternalPathsPermitsAnAbsolutePath() {
            final var path = CTETests.parquet(sandbox.resolve("x.parquet"), t(List.of(1L, 2L, 3L)));
            try (var engine = open(EngineOptions.builder().external(true).build())) {
                assertEquals(3L, count(engine, "SELECT COUNT(*) AS n FROM '" + path + "'"));
            }
        }

        @Test
        void testAMountConfinesReadsToItsRoot() {
            CTETests.parquet(sandbox.resolve("in.parquet"), t(List.of(1L, 2L)));
            try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
                // A path inside the root resolves and reads.
                assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM 'in.parquet'"));
                // Escaping the root is denied.
                failsWith(engine.execute("SELECT * FROM '../outside.parquet'"), Kind.DENIED);
            }
        }
    }

    // Mounts of a MemoryStorage, and paths naming storages that are not mounted

    /**
     * The working directory is the boundary; a scratch directory under it holds the links.
     */
    @Nested
    class WithoutASandboxRoot {

        private Path local;
        private String relative;
        private SQLEngine engine;

        @BeforeEach
        void setup() throws IOException {
            local = Files.createTempDirectory(Files.createDirectories(Path.of("target")), "sbx_cwd_");
            relative = Path.of("").toAbsolutePath().relativize(local.toAbsolutePath()).toString();
            engine = open(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() throws IOException {
            engine.close();
            delete(local);
        }

        @Test
        void testAWorkingDirSymlinkPointingOutsideIsDenied() throws IOException {
            Files.writeString(outside.resolve("secret.csv"), "id\n1\n");
            Files.createSymbolicLink(local.resolve("link.csv"), outside.resolve("secret.csv"));
            failsWith(engine.execute("SELECT * FROM '" + relative + "/link.csv'"), Kind.DENIED);
        }

        @Test
        void testASymlinkToADirectoryOutsideIsDenied() throws IOException {
            Files.writeString(outside.resolve("secret.csv"), "id\n1\n");
            Files.createSymbolicLink(local.resolve("dir"), outside);
            failsWith(engine.execute("SELECT * FROM '" + relative + "/dir/secret.csv'"), Kind.DENIED);
        }

        @Test
        void testASymlinkThatStaysUnderTheWorkingDirStillReads() throws IOException {
            Files.writeString(local.resolve("real.csv"), "id\n7\n");
            Files.createSymbolicLink(local.resolve("link.csv"), Path.of("real.csv"));
            assertEquals(List.of(Map.of("id", 7L)),
                    ok(engine.execute("SELECT * FROM '" + relative + "/link.csv'")).rows());
        }
    }

    @Nested
    class Memory {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://store/root"));

        @BeforeEach
        void setup() {
            ok(storage.publish(ok(root.child("data.csv")), "id\n1\n2\n".getBytes(StandardCharsets.UTF_8)));
            ok(storage.publish(ok(Location.parse("mem://store/other.csv")),
                    "id\n9\n".getBytes(StandardCharsets.UTF_8)));
        }

        private SQLEngine engine(final boolean external) {
            return open(EngineOptions.builder().mounts(List.of(new Mount(storage, root))).external(external).build());
        }

        @Test
        void testARelativePathResolvesUnderTheMountRoot() {
            try (var engine = engine(false)) {
                assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM 'data.csv'"));
                assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM 'mem://store/root/data.csv'"));
            }
        }

        @Test
        void testALocationOutsideTheMountRootIsDenied() {
            try (var engine = engine(false)) {
                assertEquals("Access denied: \"mem://store/other.csv\" resolves outside every mount root (mount its "
                        + "storage, or set allowExternalPaths to reach outside a mount root)",
                        failsWith(engine.execute("SELECT * FROM 'mem://store/other.csv'"), Kind.DENIED).message());
                assertEquals("Access denied: \"../other.csv\" resolves outside mem://store/root (mount its storage, or"
                        + " set allowExternalPaths to reach outside a mount root)",
                        failsWith(engine.execute("SELECT * FROM '../other.csv'"), Kind.DENIED).message());
            }
        }

        @Test
        void testAllowExternalPathsReachesTheRestOfAMountedStorage() {
            try (var engine = engine(true)) {
                assertEquals(1L, count(engine, "SELECT COUNT(*) AS n FROM 'mem://store/other.csv'"));
                // Never a storage that is not mounted.
                failsWith(engine.execute("SELECT * FROM 'mem://elsewhere/x.csv'"), Kind.DENIED, "names no mounted");
            }
        }

        @Test
        void testAPathNamingAnUnmountedStorageIsDenied() {
            try (var engine = engine(false)) {
                assertEquals("Access denied: \"mem://elsewhere/x.csv\" names no mounted storage (mount its storage, "
                        + "or set allowExternalPaths to reach outside a mount root)",
                        failsWith(engine.execute("SELECT * FROM 'mem://elsewhere/x.csv'"), Kind.DENIED).message());
                failsWith(engine.execute("SELECT * FROM '/etc/hosts'"), Kind.DENIED, "names no mounted storage");
            }
            try (var engine = open(EngineOptions.defaults())) {
                failsWith(engine.execute("SELECT * FROM 's3://bucket/x.csv'"), Kind.DENIED, "names no mounted storage");
            }
        }

        @Test
        void testRegisteringALocationGoesThroughTheSandbox() {
            try (var engine = engine(false)) {
                ok(engine.register("d", ok(Location.parse("mem://store/root/data.csv"))));
                assertEquals(2L, count(engine, "SELECT COUNT(*) AS n FROM d"));
                failsWith(engine.register("o", ok(Location.parse("mem://store/other.csv"))), Kind.DENIED);
                assertEquals("File not found: mem://store/root/nope.csv",
                        failsWith(engine.register("n", ok(Location.parse("mem://store/root/nope.csv"))),
                                Kind.MISSING).message());
            }
        }
    }

    @Test
    void testAPathHoldingANULIsInvalid() {
        try (var engine = open(EngineOptions.builder().mounts(mounted(sandbox)).build())) {
            // A location made through child() may hold a NUL; the engine refuses it before the file system sees it.
            final var location = Location.file(sandbox.toAbsolutePath().toString()).child("a\0b").value();
            assertEquals("A path cannot hold a NUL character",
                    failsWith(engine.attach(location), Kind.INVALID).message());
            // In SQL text the parser refuses it first, as a name.
            failsWith(engine.execute("SELECT * FROM 'data.parquet\0x'"), Kind.INVALID);
        }
    }
}
