package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writers committing at once, through threads and separate processes: concurrent claims of a version, racing appends
 * that lose no rows, and eight racing UPDATEs of one row each landing (a run each on memory, local and any S3 store).
 * Also: separate JVMs appending through the default writer, which the file lock serializes across processes. The
 * processes run {@link Appender}, launched from the test class path, each capped and always destroyed.
 */
@Timeout(120)
class ConcurrencyTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final Field ID = Field.of("id", DataType.INT64, false);

    @TempDir
    Path directory;

    private Path path;
    private Location root;

    /**
     * A required INT64 {@code id} column of {@code values}.
     */
    static Table ids(final Long... values) {
        return table(List.of(ID), List.of(List.of(values)));
    }

    /**
     * The ids the table at {@code root} in {@code storage} reads, sorted.
     */
    static List<Long> read(final Storage storage, final Location root) {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(storage, root, ScanOptions.defaults())).rows()
                .stream().map(row -> (Long) row.get("id")).sorted().toList();
    }

    /**
     * The versions of the metadata files under {@code path}'s {@code metadata/}.
     */
    private static List<Long> versions(final Path path) throws IOException {
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            return files.map(file -> Tables.version(file.getFileName().toString())).filter(version -> version != null)
                    .toList();
        }
    }

    /**
     * Runs each of {@code tasks} on its own thread, all released at once, and returns their results in order.
     */
    static <T> List<T> race(final List<Callable<T>> tasks) throws Exception {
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

    /**
     * Appends of {@code ids} each through the default writer, raced.
     */
    private static List<Result<Long, ErrorDetails>> appends(final Storage storage, final Location root,
            final List<Long> ids) throws Exception {
        final var tasks = new ArrayList<Callable<Result<Long, ErrorDetails>>>();
        for (final var id : ids) {
            tasks.add(() -> new IcebergWriter(IcebergOptions.defaults()).write(storage, root, ids(id)));
        }
        return race(tasks);
    }

    @BeforeEach
    void setup() {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @Nested
    class ConcurrentClaims {

        @Test
        void testConcurrentAppendsPublishDistinctVersions() throws Exception {
            ok(WRITER.write(STORAGE, root, ids(0L)));
            final var committed = new HashSet<Long>();
            for (final var outcome : appends(STORAGE, root, List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L))) {
                committed.add(ok(outcome));
            }
            assertEquals(Set.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), committed);
            final var versions = versions(path);
            assertEquals(versions.size(), new HashSet<>(versions).size(), versions.toString());
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), read(STORAGE, root));
        }

        @Test
        void testACommitBuiltOnAVersionThatMovedRetriesRatherThanPublishItTwice() throws IOException {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            final var built = new ArrayList<Long>();
            final var filesystem = IcebergBackend.filesystem();
            final var published = ok(filesystem.commit(STORAGE, root, (previous, version) -> {
                built.add(version);
                // Writer B built on version 0 when writer A published version 1.
                if (built.size() == 1) {
                    ok(new IcebergWriter(IcebergOptions.builder().backend(filesystem).build()).write(STORAGE, root,
                            ids(2L)));
                }
                // Republish the current state unchanged under the new version.
                return Result.ok(JSON.write(previous.orElseThrow().json()));
            }, false));
            assertEquals(2L, published);
            assertEquals(List.of(1L, 2L), built, "the build on the stale version loses the publish of v1");
            final var versions = versions(path);
            assertEquals(versions.size(), new HashSet<>(versions).size(), versions.toString());
            assertEquals(List.of(1L, 2L), read(STORAGE, root));
        }
    }

    @Nested
    class ConcurrencyAndStreaming {

        @Test
        void testConcurrentAppendsBothCommitNoLostSnapshot() throws Exception {
            ok(WRITER.write(STORAGE, root, ids(0L)));
            // Two writers race the next version; the loser retries, so both snapshots survive.
            for (final var outcome : appends(STORAGE, root, List.of(1L, 2L))) {
                ok(outcome);
            }
            assertEquals(List.of(0L, 1L, 2L), read(STORAGE, root));
        }
    }

    /**
     * Racing appends and UPDATEs, over every store {@link Stores} gives.
     */
    @Nested
    class Races {

        @RegisterExtension
        final Stores stores = new Stores();

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testRacingIcebergAppendsLoseNoRows(final String kind) throws Exception {
            final var storage = stores.storage(kind);
            final var at = ok(stores.root(kind).child("iceberg"));
            ok(WRITER.write(storage, at, ids(0L)));
            for (final var outcome : appends(storage, at, List.of(1L, 2L, 3L, 4L))) {
                ok(outcome);
            }
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), read(storage, at));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testEightRacingUPDATEsOfOneRowEachLand(final String kind) throws Exception {
            final var storage = stores.storage(kind);
            final var mount = stores.root(kind);
            final var fields = List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.INT64));
            ok(WRITER.write(storage, ok(mount.child("iceberg")), table(fields, List.of(List.of(1L), List.of(0L)))));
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
                    tasks.add(() -> engine.execute("UPDATE 'iceberg' SET x = x + 1 WHERE id = 1"));
                }
                for (final var outcome : race(tasks)) {
                    ok(outcome);
                }
                final var table = ok(engines.getFirst().execute("SELECT x FROM 'iceberg'"));
                assertEquals(List.of(8L), table.column("x").value().orElseThrow().values());
            } finally {
                engines.forEach(SQLEngine::close);
            }
        }
    }

    @Nested
    class Processes {

        /**
         * The child's class path: the test classes ({@link Appender}), the library, SLF4J with its simple provider,
         * and the compression library.
         */
        private static String classes() throws Exception {
            final var path = new ArrayList<String>();
            for (final var type : List.of(Appender.class, IcebergWriter.class, LoggerFactory.class,
                    Class.forName("org.slf4j.simple.SimpleLogger"),
                    Class.forName("com.libdbm.compress.snappy.SnappyCodec"))) {
                path.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
            }
            return String.join(File.pathSeparator, path);
        }

        @Test
        void testConcurrentWriterProcessesLoseNoCommits() throws Exception {
            // Seed version 0 with a single writer, then race separate processes appending.
            ok(WRITER.write(STORAGE, root, ids(0L)));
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
            // The seed and every append, none lost, at contiguous versions.
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), read(STORAGE, root));
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), versions(path).stream().sorted().toList());
        }
    }
}
