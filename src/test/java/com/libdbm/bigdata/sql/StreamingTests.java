package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SQLEngine#stream} over CSV files: a lazy file scan, the stream's lock and lifecycle (the spilling case is in
 * {@link SortSpillTests}), the engine lock's timeout and other engine details; then closing a stream after a partial
 * read, the large stack each batch is read on, and the stream's one thread.
 */
class StreamingTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    // n non-null int64 values 0 to n - 1 in column v
    private static Table numbers(final String name, final int n) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, n).boxed()
                .toList(), false))), new Schema(List.of(Field.of("v", DataType.INT64, false)))));
    }

    /**
     * Wait until {@code thread} reads for no stream: it ended, or it waits, renamed, for the next worker.
     */
    private static void released(final Thread thread) throws InterruptedException {
        while (thread.isAlive() && thread.getName().equals("sql-engine-stream")) {
            System.gc();
            thread.join(Duration.ofMillis(50));
        }
    }

    /**
     * The live threads a stream reads on, other than those in {@code before}.
     */
    private static Set<Thread> streams(final Set<Thread> before) {
        return Thread.getAllStackTraces().keySet().stream().filter(thread -> thread.getName()
                .equals("sql-engine-stream") && !before.contains(thread)).collect(Collectors.toSet());
    }

    /**
     * Read one batch of a stream over {@code path}, drop the stream unclosed, and give the thread it reads on.
     */
    private static Thread dropped(final SQLEngine engine, final Path path) {
        final var before = streams(Set.of());
        final var iterator = engine.stream("SELECT id FROM '" + path + "'").iterator();
        ok(iterator.next());
        return streams(before).iterator().next();
    }

    // streaming / lazy file scan

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).readOnly(false).build()));
    }

    // streaming / stream lock and lifecycle

    @AfterEach
    void teardown() {
        engine.close();
    }

    // rows of id and v = 2 * id
    private Path csv(final String name, final int n) throws IOException {
        return Files.writeString(directory.resolve(name + ".csv"), "id,v\n" + IntStream.range(0, n)
                .mapToObj(i -> i + "," + i * 2).collect(Collectors.joining("\n")) + "\n").toAbsolutePath();
    }

    // engine lock timeout safety valve

    @Test
    void testExecuteStreamOverCSVYieldsMultipleBatchesBoundedInput() throws IOException {
        try (var batches = engine.stream("SELECT id FROM '" + csv("d", 2500) + "'")) {
            final var tables = batches.map(Results::ok).toList();
            assertEquals(2500, tables.stream().mapToInt(Table::size).sum());
            assertTrue(tables.size() > 1, "streamed, not one whole-file batch");
            assertEquals(List.of("id"), tables.getFirst().schema().names());
        }
    }

    // engine details

    @Test
    @Timeout(10)
    void testAnUndrainedExecuteStreamDoesNOTBlockALaterQuery() throws Exception {
        try (var batches = engine.stream("SELECT id FROM '" + csv("big", 3000) + "'")) {
            final var iterator = batches.iterator();
            assertTrue(iterator.hasNext());
            ok(iterator.next());
            final var small = csv("small", 10);
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var later = executor.submit(() -> engine.execute("SELECT COUNT(*) AS n FROM '" + small + "'"));
                assertEquals(10L, ok(later.get(5, TimeUnit.SECONDS)).rows().getFirst().get("n"));
            }
        }
    }

    @Test
    void testTwoConcurrentStreamConsumersInterleaveToFullCounts() throws IOException {
        try (var a = engine.stream("SELECT id FROM '" + csv("a", 1500) + "'");
                var b = engine.stream("SELECT id FROM '" + csv("b", 1700) + "'")) {
            final var left = a.iterator();
            final var right = b.iterator();
            var counted = 0;
            var other = 0;
            var more = true;
            while (more) {
                more = false;
                if (left.hasNext()) {
                    counted += ok(left.next()).size();
                    more = true;
                }
                if (right.hasNext()) {
                    other += ok(right.next()).size();
                    more = true;
                }
            }
            assertEquals(1500, counted);
            assertEquals(1700, other);
        }
    }

    @Test
    @Timeout(10)
    void testAnUndrainedExecuteStreamDoesNotBlockLaterQueries() throws Exception {
        ok(engine.register("a", numbers("a", 5)));
        try (var batches = engine.stream("SELECT v FROM a")) {
            ok(batches.iterator().next());
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var later = executor.submit(() -> engine.execute("SELECT COUNT(*) AS n FROM a"));
                assertEquals(5L, ok(later.get(5, TimeUnit.SECONDS)).rows().getFirst().get("n"));
            }
        }
    }

    // what a Java stream adds

    @Test
    @Timeout(10)
    void testAnExecuteStreamDeadlineCountsFromTheCall() throws InterruptedException {
        try (var batches = engine.stream("SELECT 1 AS n", Duration.ofMillis(20))) {
            Thread.sleep(60);
            failsWith(batches.findFirst().orElseThrow(), Kind.TIMEOUT);
        }
    }

    @Test
    void testExecuteStreamOnADisposedEngineThrowsAsExecuteDoes() {
        ok(engine.dispose(Duration.ofSeconds(1)));
        assertThrows(IllegalStateException.class, () -> engine.stream("SELECT 1"));
    }

    @Test
    void testAnEngineDisposedBeforeTheStreamIsListenedToIsAnErr() {
        try (var batches = engine.stream("SELECT 1")) {
            ok(engine.dispose(Duration.ofSeconds(1)));
            assertEquals("SQLEngine was disposed before the stream was read", failsWith(batches.findFirst()
                    .orElseThrow(), Kind.INVALID).message());
        }
    }

    @Test
    @Timeout(10)
    void testClosingAPartlyReadStreamReleasesItsOperation() throws IOException {
        final var batches = engine.stream("SELECT id FROM '" + csv("d", 3000) + "' ORDER BY id DESC");
        assertEquals(2999L, ok(batches.iterator().next()).column("id").value().orElseThrow().value(0));
        failsWith(engine.dispose(Duration.ofMillis(50)), Kind.TIMEOUT, "with 1 operation(s) still active");
        batches.close();
        ok(engine.dispose(Duration.ofSeconds(1)));
    }

    @Test
    @Timeout(10)
    void testAStreamReadToTheEndReleasesItsOperation() throws IOException {
        final var path = csv("d", 3000);
        assertEquals(3000, engine.stream("SELECT id FROM '" + path + "'").mapToInt(batch -> ok(batch).size()).sum());
        // An Err ends the stream too.
        assertEquals(1, engine.stream("SELECT * FROM nowhere").count());
        ok(engine.dispose(Duration.ofMillis(100)));
    }

    @Test
    void testAFailureIsOneErrThatEndsTheStream() {
        ok(engine.register("t", numbers("t", 2)));
        final var results = engine.stream("SELECT 9223372036854775807 + v AS x FROM t").toList();
        assertEquals(1, results.size());
        failsWith(results.getFirst(), Kind.INVALID);
    }

    // The stream's one thread

    @Test
    void testAViewStatementStreamsItsOneStatusTable() {
        ok(engine.register("t", numbers("t", 2)));
        final var results = engine.stream("CREATE VIEW w AS SELECT v FROM t").toList();
        assertEquals(1, results.size());
        assertEquals("CREATE VIEW w", ok(results.getFirst()).column("result").value().orElseThrow().value(0));
        assertEquals(2, engine.stream("SELECT v FROM w").mapToInt(batch -> ok(batch).size()).sum());
    }

    @Test
    @Timeout(30)
    void testABatchOfADeeplyNestedExpressionIsReadOnALargeStack() throws InterruptedException {
        ok(engine.register("c", numbers("c", 3)));
        final var sum = String.join(" + ", Collections.nCopies(3800, "v"));
        final var parentheses = "(".repeat(256) + sum + ")".repeat(256);
        final var values = new AtomicReference<Result<Table, ErrorDetails>>();
        // A reader whose own stack would not hold the evaluation: each batch is read on the engine's large one.
        final var reader = Thread.ofPlatform().stackSize(256 << 10).start(() -> {
            try (var batches = engine.stream("SELECT " + parentheses + " AS x FROM c")) {
                values.set(batches.findFirst().orElseThrow());
            }
        });
        reader.join();
        assertEquals(List.of(0L, 3800L, 7600L), ok(values.get()).column("x").value().orElseThrow().values());
    }

    @Test
    void testNothingRunsUntilTheFirstElementIsRead() {
        ok(engine.register("t", numbers("t", 2)));
        final var batches = engine.stream("CREATE VIEW w AS SELECT v FROM t");
        assertFalse(engine.stream("SELECT 1 FROM w").findFirst().orElseThrow().ok());
        batches.close();
        failsWith(engine.execute("SELECT v FROM w"), Kind.MISSING);
    }

    @Test
    @Timeout(10)
    void testAStreamReadsEveryBatchOnOneThreadThatEndsWithIt() throws IOException, InterruptedException {
        final var before = streams(Set.of());
        final Set<Thread> first;
        try (var batches = engine.stream("SELECT id FROM '" + csv("d", 3000) + "'")) {
            final var iterator = batches.iterator();
            ok(iterator.next());
            first = streams(before);
            assertEquals(1, first.size(), "one thread, alive between batches");
            ok(iterator.next());
            assertEquals(first, streams(before), "the same thread for the next batch");
        }
        released(first.iterator().next());
        assertEquals(Set.of(), streams(before));
    }

    @Test
    @Timeout(30)
    void testAStreamDroppedWithoutClosingEndsItsThreadOnceCollected() throws IOException, InterruptedException {
        final var before = streams(Set.of());
        // An engine of its own, which keeps its spill directory under the test's. Once collected the dropped
        // stream's operation ends with its thread, so dispose need not wait for it.
        final var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).directory(directory).build()));
        final var thread = dropped(engine, csv("d", 3000));
        released(thread);
        assertEquals(Set.of(), streams(before));
        ok(engine.dispose(Duration.ofMillis(50)));
    }
}
