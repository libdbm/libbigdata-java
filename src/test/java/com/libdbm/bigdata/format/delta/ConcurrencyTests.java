package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.WriterTests.only;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writers committing at once, through threads and separate processes: concurrency- and crash-safe commits, the
 * file-lock coordinator, and racing UPDATEs of one row each landing, over every store {@link Stores} gives. The
 * processes are JVMs launched from the test class path running {@link Appender}, always destroyed.
 */
@Timeout(120)
class ConcurrencyTests {

    @TempDir
    Path directory;

    /**
     * Runs each of {@code tasks} on its own thread, all released at once, and returns their results in order.
     */
    private static <T> List<T> race(final List<Callable<T>> tasks) throws Exception {
        final var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(tasks.size())) {
            final var futures = new ArrayList<Future<T>>();
            for (final var task : tasks) {
                futures.add(executor.submit(() -> {
                    start.await();
                    return task.call();
                }));
            }
            start.countDown();
            final var results = new ArrayList<T>();
            for (final var future : futures) {
                results.add(future.get(60, TimeUnit.SECONDS));
            }
            return results;
        }
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    @Nested
    class ConcurrencyAndCrashSafeCommits {

        @Test
        void testCommitThrowsCommitConflictWhenTheVersionIsAlreadyClaimed() {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(path()), WriterTests.ids(0)));
            final var log = new DeltaLog(LOCAL, location(path()));
            // Version 0 is taken: a second commit of it must conflict, not clobber.
            failsWith(log.commit(0, List.of()), Kind.CONFLICT, "Delta commit 0 already claimed by a concurrent "
                    + "writer");
            assertEquals(List.of(0L), ids(read(path(), null)));
        }

        @Test
        void testTheFileLockCoordinatorHonorsItsLockTimeout() throws Exception {
            final var log = new DeltaLog(LOCAL, location(path()));
            Files.createDirectories(path().resolve("_delta_log"));
            final var lock = location(path().resolve("_delta_log/_commit.lock"));
            final var entered = new CountDownLatch(1);
            final var release = new CountDownLatch(1);
            try (var executor = Executors.newSingleThreadExecutor()) {
                // Hold the commit lock until released.
                final var holder = executor.submit(() -> StorageInternals.access().lock(lock, null, () -> {
                    entered.countDown();
                    try {
                        release.await(60, TimeUnit.SECONDS);
                    } catch (final InterruptedException error) {
                        Thread.currentThread().interrupt();
                    }
                    return Result.ok(null);
                }));
                try {
                    assertTrue(entered.await(10, TimeUnit.SECONDS));
                    final var built = new ArrayList<Long>();
                    // With the lock held, the coordinator fails loud instead of hanging; its build never runs.
                    failsWith(DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), Duration.ofMillis(50))
                            .commit(log, version -> {
                                built.add(version);
                                return Result.ok(List.of());
                            }, "x"), Kind.TIMEOUT);
                    assertEquals(List.of(), built);
                } finally {
                    release.countDown();
                }
                ok(holder.get(10, TimeUnit.SECONDS));
            }
        }

        @Test
        void testConcurrentAppendsProduceDistinctVersionsAndTheFullUnion() throws Exception {
            final var writer = new DeltaWriter(DeltaOptions.defaults());
            ok(writer.write(LOCAL, location(path()), WriterTests.ids(0)));
            final var tasks = new ArrayList<Callable<Result<Long, ErrorDetails>>>();
            for (final long id : List.of(1L, 2L, 3L)) {
                tasks.add(() -> writer.write(LOCAL, location(path()), WriterTests.ids(id)));
            }
            final var versions = new HashSet<Long>();
            for (final var outcome : race(tasks)) {
                versions.add(ok(outcome));
            }
            // No two appends shared a version.
            assertEquals(Set.of(1L, 2L, 3L), versions);
            assertEquals(List.of(0L, 1L, 2L, 3L), ids(read(path(), null)));
        }
    }

    @Nested
    class FileLockCASCoordinator {

        private final DeltaWriter locked = new DeltaWriter(DeltaOptions.builder()
                .coordinator(DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), null)).build());

        /**
         * The child's class path: the test classes ({@link Appender}), the library, SLF4J with its simple provider,
         * and the compression library.
         */
        private static String classes() throws Exception {
            final var path = new ArrayList<String>();
            for (final var type : List.of(Appender.class, DeltaWriter.class, LoggerFactory.class,
                    Class.forName("org.slf4j.simple.SimpleLogger"),
                    Class.forName("com.libdbm.compress.snappy.SnappyCodec"))) {
                path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
            }
            return String.join(File.pathSeparator, path);
        }

        @Test
        void testSequentialCommitsUnderTheLockWorkFunctional() {
            final var path = directory.resolve("lk1");
            ok(locked.write(LOCAL, location(path), only(1)));
            ok(locked.write(LOCAL, location(path), only(2)));
            assertEquals(List.of(1L, 2L), ids(read(path, null)));
            assertTrue(Files.exists(path.resolve("_delta_log/_commit.lock")));
        }

        @Test
        void testConcurrentWriterProcessesLoseNoCommits() throws Exception {
            final var path = directory.resolve("lk2");
            // Seed version 0 with a single writer, then race separate processes appending.
            ok(locked.write(LOCAL, location(path), only(0)));
            final var count = 4;
            final var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            final var processes = new ArrayList<Process>();
            try {
                for (var i = 1; i <= count; i++) {
                    final var output = directory.resolve("appender-" + i + ".log").toFile();
                    processes.add(new ProcessBuilder(java, "-cp", classes(), Appender.class.getName(), path.toString(),
                            Integer.toString(i)).redirectErrorStream(true).redirectOutput(output).start());
                }
                for (var i = 0; i < count; i++) {
                    final var process = processes.get(i);
                    assertTrue(process.waitFor(90, TimeUnit.SECONDS), "appender " + (i + 1) + " did not finish");
                    assertEquals(0, process.exitValue(), Files.readString(directory.resolve("appender-" + (i + 1)
                            + ".log"), StandardCharsets.UTF_8));
                }
            } finally {
                processes.forEach(Process::destroyForcibly);
            }
            // The seed and every append, none lost.
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), ids(read(path, null)));
        }
    }

    /**
     * Racing commits, over every store {@link Stores} gives.
     */
    @Nested
    class Races {

        @RegisterExtension
        final Stores stores = new Stores();

        private Storage storage(final String kind) {
            return stores.storage(kind);
        }

        private Location root(final String kind) {
            return ok(stores.root(kind).child("delta"));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testRacingDeltaAppendsEachLandAtTheirOwnVersion(final String kind) throws Exception {
            final var storage = storage(kind);
            final var root = root(kind);
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, only(0)));
            final var writer = new DeltaWriter(DeltaOptions.builder().coordinator(DeltaCoordinator.filesystem(20))
                    .build());
            final var tasks = new ArrayList<Callable<Result<Long, ErrorDetails>>>();
            for (final long id : List.of(1L, 2L, 3L, 4L)) {
                tasks.add(() -> writer.write(storage, root, only(id)));
            }
            final var versions = new HashSet<Long>();
            for (final var outcome : race(tasks)) {
                versions.add(ok(outcome));
            }
            assertEquals(Set.of(1L, 2L, 3L, 4L), versions);
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), ids(ok(new DeltaReader(DeltaOptions.defaults()).read(storage,
                    root, ScanOptions.defaults()))));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testEightRacingUPDATEsOfOneRowEachLand(final String kind) throws Exception {
            final var storage = storage(kind);
            final var mount = stores.root(kind);
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.INT64)));
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ok(mount.child("delta")),
                    ReaderTests.table(schema, List.of(ReaderTests.row("id", 1L, "x", 0L)))));
            // One engine each: an engine runs its own statements in turn. Each statement that loses its commit is run
            // again on the table the winner left, so every increment lands.
            final var engines = new ArrayList<SQLEngine>();
            try {
                for (var i = 0; i < 8; i++) {
                    engines.add(ok(SQLEngine.open(EngineOptions.builder().readOnly(false)
                            .mounts(List.of(new Mount(storage, mount))).build())));
                }
                final var tasks = new ArrayList<Callable<Result<Table, ErrorDetails>>>();
                for (final var engine : engines) {
                    tasks.add(() -> engine.execute("UPDATE 'delta' SET x = x + 1 WHERE id = 1"));
                }
                for (final var outcome : race(tasks)) {
                    ok(outcome);
                }
                final var table = ok(engines.getFirst().execute("SELECT x FROM 'delta'"));
                assertEquals(List.of(8L), table.column("x").value().orElseThrow().values());
            } finally {
                engines.forEach(SQLEngine::close);
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NONLOCAL)
        void testLockCoordinatorsNeedTheLocalFilesystem(final String kind) {
            final var storage = storage(kind);
            final var root = root(kind);
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, only(0)));
            failsWith(new DeltaWriter(DeltaOptions.builder()
                    .coordinator(DeltaCoordinator.locked(DeltaCoordinator.filesystem(16), null)).build())
                    .write(storage, root, only(1)), Kind.UNSUPPORTED,
                    "Delta commit coordination by a file lock "
                            + "needs a local table");
            assertEquals(List.of(0L), ids(ok(new DeltaReader(DeltaOptions.defaults()).read(storage, root,
                    ScanOptions.defaults()))));
        }
    }
}
