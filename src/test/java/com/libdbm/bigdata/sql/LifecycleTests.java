package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Opening and disposing of an engine: dispose removes the spill directory, use after dispose fails, dispose is
 * idempotent, and dispose has a bounded timeout.
 */
class LifecycleTests {

    @TempDir
    Path directory;

    private static List<Path> sessions(final Path base) throws IOException {
        try (var paths = Files.list(base)) {
            return paths.filter(path -> Files.isDirectory(path) && path.toString().contains("libbigdata-session-"))
                    .toList();
        }
    }

    @Test
    void testDisposeRemovesThePerSessionSpillDir() throws IOException {
        final var base = Files.createDirectory(directory.resolve("spill"));
        final var engine = ok(SQLEngine.open(EngineOptions.builder().directory(base).build()));
        assertEquals(1, sessions(base).size());
        ok(engine.dispose(Duration.ofSeconds(30)));
        assertEquals(List.of(), sessions(base));
    }

    @Test
    void testANonCreatableSpillDirFailsFastAtConstruction() throws IOException {
        // A regular file where a directory is expected.
        final var file = Files.write(directory.resolve("not-a-dir"), new byte[0]);
        failsWith(SQLEngine.open(EngineOptions.builder().directory(file).build()), Kind.IO,
                "Failed to create spill session directory");
    }

    @Test
    void testUseAfterDisposeThrows() {
        final var engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.dispose(Duration.ofSeconds(30)));
        assertThrows(IllegalStateException.class, () -> engine.execute("SELECT 1"));
    }

    @Test
    void testDisposeIsIdempotent() {
        final var engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.dispose(Duration.ofSeconds(30)));
        ok(engine.dispose(Duration.ofSeconds(30)));
        engine.close();
    }

    @Test
    @Timeout(10)
    void testDisposeFailsFastWhenAnOperationIsPinned() {
        final var engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                LongStream.range(0, 5000).boxed().toList(), false))), new Schema(List.of(
                        Field.of("id",
                                DataType.INT64, false)))))));
        // Read but neither drained nor closed: the stream is still in flight.
        final var batches = engine.stream("SELECT * FROM t");
        ok(batches.iterator().next());
        final var start = System.nanoTime();
        failsWith(engine.dispose(Duration.ofMillis(100)), Kind.TIMEOUT, "SQLEngine.dispose() timed out after PT0.1S "
                + "with 1 operation(s) still active (likely an undrained stream); drain or close them before "
                + "disposing.");
        assertTrue(System.nanoTime() - start < Duration.ofSeconds(5).toNanos());
        batches.close();
        ok(engine.dispose(Duration.ofSeconds(1)));
    }

    @Test
    void testTheCatalogCallsThrowAfterDispose() {
        final var engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false)))));
        ok(engine.register("t", table));
        ok(engine.dispose(Duration.ofSeconds(30)));
        assertThrows(IllegalStateException.class, () -> engine.register("u", table));
        assertThrows(IllegalStateException.class, () -> engine.register("u", DataFrame.of(table)));
        assertThrows(IllegalStateException.class, engine::tables);
        assertThrows(IllegalStateException.class, () -> engine.schema("t"));
    }

    @Test
    @Timeout(120)
    void testQueriesRacingDisposeLeaveNoSession() throws Exception {
        // A query or stream that passed the disposed check as dispose() found nothing in flight would run after the
        // session was removed, and its spill would make the directory again.
        final var base = Files.createDirectory(directory.resolve("spill"));
        final var rows = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                LongStream.range(0, 2000).boxed().toList(), false))), new Schema(List.of(
                        Field.of("id",
                                DataType.INT64, false)))));
        for (var round = 0; round < 25; round++) {
            final var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(2048).directory(base).build()));
            ok(engine.register("t", rows));
            final var started = new CountDownLatch(4);
            final var threads = new ArrayList<Thread>();
            for (var index = 0; index < 4; index++) {
                final var streamed = index % 2 == 1;
                threads.add(Thread.ofPlatform().start(() -> {
                    var first = true;
                    while (true) {
                        try {
                            if (streamed) {
                                try (var batches = engine.stream("SELECT id FROM t ORDER BY id DESC")) {
                                    if (!batches.allMatch(batch -> batch.ok())) {
                                        break;
                                    }
                                }
                            } else {
                                engine.execute("SELECT id FROM t ORDER BY id DESC");
                            }
                        } catch (final IllegalStateException disposed) {
                            break;
                        } finally {
                            if (first) {
                                first = false;
                                started.countDown();
                            }
                        }
                    }
                }));
            }
            started.await();
            ok(engine.dispose(Duration.ofSeconds(60)));
            for (final var thread : threads) {
                thread.join();
            }
            assertEquals(List.of(), sessions(base), "round " + round);
        }
    }
}
