package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.internal.Deadline;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A query's deadline, over registered tables and a named pipe. The deadline covers the wait for the engine lock,
 * planning and execution, and a statement that cannot stop (a read that waits) is answered at its deadline and runs
 * on. That a timed-out spilling sort leaves no spill files is checked in {@link SortSpillTests}.
 */
// A separate thread, so a statement that waits forever fails its test rather than hanging the run.
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class DeadlineTests {

    private static final Logger LOGGER = LoggerFactory.getLogger(DeadlineTests.class);

    /**
     * {@code Duration.ofSeconds(Long.MAX_VALUE)}, as "forever" is often given.
     */
    private static final Duration FOREVER = Duration.ofSeconds(Long.MAX_VALUE);

    // A 10^9-row product: far longer than any deadline here.
    private static final String PRODUCT = "SELECT COUNT(*) AS n FROM a x, a y, a z";
    private static final String SLOW = "WITH c AS (SELECT COUNT(*) AS n FROM a x, a y, a z) SELECT n FROM c";
    private static final Duration SHORT = Duration.ofMillis(200);
    @TempDir
    Path directory;
    private SQLEngine engine;
    private ExecutorService executor;

    private static Table ints(final String name, final int rows) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("v", DataType.INT64, LongStream.range(0, rows)
                .map(i -> i * 7919 % 2000003).boxed().toList(), false))),
                new Schema(List.of(Field.of("v", DataType.INT64, true)))));
    }

    private static Result<Table, ErrorDetails> last(final SQLEngine on, final String sql, final Duration timeout) {
        try (var batches = on.stream(sql, timeout)) {
            return batches.reduce((first, second) -> second).orElseThrow();
        }
    }

    private static long elapsed(final long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private static long count(final Result<Table, ErrorDetails> result) {
        return (Long) ok(result).rows().getFirst().get("n");
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).external(true).build()));
        ok(engine.register("a", ints("a", 1000)));
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterEach
    void teardown() {
        executor.close();
        engine.close();
    }

    @Test
    void testARegularExpressionStopsAtTheDeadline() {
        // A million characters against a thousand-step pattern: a billion steps in one call, far past the deadline.
        ok(engine.register("s", ok(Table.rows("s", List.of(Map.of("t", "a".repeat(1_000_000)))))));
        final var start = System.nanoTime();
        failsWith(execute(engine, "SELECT REGEXP_MATCHES(t, 'a{1000}b') AS m FROM s", SHORT), Kind.TIMEOUT);
        assertTrue(elapsed(start) < 1000, "took " + elapsed(start));
        // The statement stopped and let the engine lock go: the next one runs at once.
        assertEquals(1000L, count(execute(engine, "SELECT COUNT(*) AS n FROM a", Duration.ofSeconds(2))));
    }

    // A query queued behind another: the first holds the engine lock while its CTE is materialized.

    private Result<Table, ErrorDetails> execute(final SQLEngine on, final String sql, final Duration timeout) {
        return on.execute(sql, ScanOptions.defaults(), timeout);
    }

    @Test
    void testAPerCallTimeoutStopsALongCrossJoin() {
        final var start = System.nanoTime();
        failsWith(execute(engine, PRODUCT, Duration.ofMillis(500)), Kind.TIMEOUT);
        assertTrue(elapsed(start) < 1500, "took " + elapsed(start));
        assertEquals(1000L, count(engine.execute("SELECT COUNT(*) AS n FROM a")));
    }

    private Future<Result<Table, ErrorDetails>> hold(final AtomicBoolean done) throws InterruptedException {
        final var first = executor.submit(() -> {
            final var result = execute(engine, SLOW, Duration.ofSeconds(3));
            done.set(true);
            return result;
        });
        // Long enough for the first query to take the lock.
        Thread.sleep(200);
        return first;
    }

    @Test
    void testExecuteTimesOutWhileWaiting() throws Exception {
        final var first = hold(new AtomicBoolean());
        final var start = System.nanoTime();
        failsWith(execute(engine, "SELECT COUNT(*) AS n FROM a", SHORT), Kind.TIMEOUT, "waiting");
        assertTrue(elapsed(start) < 1000, "took " + elapsed(start));
        failsWith(first.get(), Kind.TIMEOUT);
    }

    @Test
    void testExecuteStreamTimesOutWhileWaiting() throws Exception {
        final var first = hold(new AtomicBoolean());
        final var start = System.nanoTime();
        failsWith(last(engine, "SELECT v FROM a", SHORT), Kind.TIMEOUT, "waiting");
        assertTrue(elapsed(start) < 1000, "took " + elapsed(start));
        failsWith(first.get(), Kind.TIMEOUT);
    }

    @Test
    void testALaterQueryStillRunsAfterTheFirst() throws Exception {
        final var done = new AtomicBoolean();
        final var first = hold(done);
        failsWith(execute(engine, "SELECT 1 AS one", SHORT), Kind.TIMEOUT);
        final var later = engine.execute("SELECT COUNT(*) AS n FROM a");
        assertTrue(done.get(), "ran alongside the first query");
        assertEquals(1000L, count(later));
        first.get();
    }

    // Setup waiting on a slow read: reading a named pipe waits until it is written, a stand-in for a slow
    // file system.

    private Path pipe() throws IOException, InterruptedException {
        final var pipe = directory.resolve("slow.csv");
        assertEquals(0, new ProcessBuilder("mkfifo", pipe.toString()).start().waitFor());
        return pipe;
    }

    /**
     * Write the pipe once, in {@code delay}, on a thread of its own: opening a pipe to write waits for a reader. A
     * reader whose statement ended at its deadline may close the pipe first: the write then finds it broken, and there
     * is no one left to release.
     */
    private Future<?> release(final Path pipe, final long delay) {
        return executor.submit(() -> {
            Thread.sleep(delay);
            try {
                Files.writeString(pipe, "v\n1\n2\n");
            } catch (final IOException error) {
                LOGGER.debug("The pipe's reader had gone", error);
            }
            return null;
        });
    }

    @Test
    void testExecuteTimesOutOnTime() throws Exception {
        final var pipe = pipe();
        final var start = System.nanoTime();
        failsWith(execute(engine, "SELECT COUNT(*) AS n FROM '" + pipe + "'", Duration.ofMillis(300)), Kind.TIMEOUT);
        assertTrue(elapsed(start) < 1000, "took " + elapsed(start));
        release(pipe, 0).get();
    }

    @Test
    void testExecuteStreamTimesOutOnTime() throws Exception {
        final var pipe = pipe();
        final var start = System.nanoTime();
        failsWith(last(engine, "SELECT v FROM '" + pipe + "'", Duration.ofMillis(300)), Kind.TIMEOUT);
        assertTrue(elapsed(start) < 1000, "took " + elapsed(start));
        release(pipe, 0).get();
    }

    @Test
    void testAStreamAbandonsAStalledBatchAtItsDeadline() {
        // A Parquet file of ten row groups, past the 64 KiB tail read with the footer: the reads of the later groups
        // stall, and the pull waiting on one is answered at the deadline.
        final var storage = new Stalled();
        final var root = Location.parse("mem://root").value();
        final var rows = new ArrayList<Map<String, Object>>();
        // Random, so the file does not compress below the tail.
        final var random = new Random(1);
        for (var row = 0; row < 200_000; row++) {
            rows.add(Map.of("v", random.nextLong()));
        }
        ok(ok(DataFrame.rows(rows)).write(storage.inner, Location.parse("mem://root/t.parquet").value(),
                ParquetOptions.builder().rows(20_000).build()));
        final var stalled = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                .build()));
        final var start = System.nanoTime();
        final var batches = stalled.stream("SELECT v FROM 'mem://root/t.parquet'", Duration.ofMillis(500));
        final var iterator = batches.iterator();
        var last = iterator.next();
        while (last.ok() && iterator.hasNext()) {
            last = iterator.next();
        }
        failsWith(last, Kind.TIMEOUT, "Query exceeded its deadline reading a batch");
        assertTrue(elapsed(start) < 1500, "took " + elapsed(start));
        assertFalse(iterator.hasNext());
        final var closing = System.nanoTime();
        batches.close();
        assertTrue(elapsed(closing) < 500, "the close took " + elapsed(closing));
        // Counted in flight (the stream and its abandoned read) until the read returns and the operators close.
        failsWith(stalled.dispose(Duration.ofMillis(100)), Kind.TIMEOUT, "still active");
        storage.released.countDown();
        ok(stalled.dispose(Duration.ofSeconds(30)));
    }

    /**
     * A cancel while a read is under way closes the stream once that read ends, though its reader reads no more: a
     * dispose then finds nothing running.
     */
    @Test
    void testACancelDuringAReadClosesTheStreamWhenTheReadEnds() throws Exception {
        final var storage = new Stalled();
        final var root = Location.parse("mem://root").value();
        final var rows = new ArrayList<Map<String, Object>>();
        final var random = new Random(1);
        for (var row = 0; row < 200_000; row++) {
            rows.add(Map.of("v", random.nextLong()));
        }
        ok(ok(DataFrame.rows(rows)).write(storage.inner, Location.parse("mem://root/t.parquet").value(),
                ParquetOptions.builder().rows(20_000).build()));
        final var stalled = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                .build()));
        final var iterator = stalled.stream("SELECT v FROM 'mem://root/t.parquet'").iterator();
        final var stop = new AtomicBoolean();
        // Reads until a read stalls, then, once released, reads no more and never closes the stream.
        final var reader = executor.submit(() -> {
            while (!stop.get() && iterator.hasNext()) {
                iterator.next();
            }
        });
        LockSupport.parkNanos(Duration.ofMillis(300).toNanos());
        stop.set(true);
        stalled.cancel();
        storage.released.countDown();
        reader.get(10, TimeUnit.SECONDS);
        ok(stalled.dispose(Duration.ofSeconds(2)));
    }

    @Test
    void testTheNextQueryAndDisposeWaitForTheAbandonedSetup() throws Exception {
        final var pipe = pipe();
        failsWith(execute(engine, "SELECT COUNT(*) AS n FROM '" + pipe + "'", Duration.ofMillis(300)), Kind.TIMEOUT);
        final var written = release(pipe, 500);
        final var next = engine.execute("SELECT COUNT(*) AS n FROM a");
        assertTrue(written.isDone(), "ran alongside the abandoned setup");
        assertEquals(1000L, count(next));
    }

    @Test
    void testDisposeWaitsForTheAbandonedSetup() throws Exception {
        final var pipe = pipe();
        failsWith(execute(engine, "SELECT COUNT(*) AS n FROM '" + pipe + "'", Duration.ofMillis(300)), Kind.TIMEOUT);
        final var written = release(pipe, 500);
        ok(engine.dispose(Duration.ofSeconds(30)));
        assertTrue(written.isDone(), "disposed while setup still ran");
    }

    @Test
    void testTheEngineDefaultAppliesAndAPerCallValueOverridesIt() {
        try (var timed = ok(SQLEngine.open(EngineOptions.builder().unbounded(true).timeout(Duration.ofMillis(300))
                .build()))) {
            ok(timed.register("a", ints("a", 1000)));
            failsWith(timed.execute(PRODUCT), Kind.TIMEOUT);
            assertEquals(1_000_000L, count(execute(timed, "SELECT COUNT(*) AS n FROM a x, a y",
                    Duration.ofMinutes(1))));
        }
    }

    @Test
    void testExecuteStreamStopsAtTheDeadline() {
        final var start = System.nanoTime();
        failsWith(last(engine, "SELECT x.v FROM a x, a y, a z", Duration.ofMillis(500)), Kind.TIMEOUT);
        assertTrue(elapsed(start) < 1500, "took " + elapsed(start));
    }

    // An in-memory sort, one call with no batch between its steps, checks the deadline as it compares, and a loop
    // over a build side as it goes. The timed probes are in ResourceTests.
    @Test
    void testASortAndARowLoopCheckTheDeadline() {
        final var order = new Integer[1 << 18];
        for (var i = 0; i < order.length; i++) {
            order[i] = i * 7919 % order.length;
        }
        final var past = new Deadline(Duration.ofMillis(1));
        LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
        failsWith(past.run(() -> Deadline.sort(order.clone(), Integer::compare)), Kind.TIMEOUT);
        assertTrue(past.run(() -> Deadline.check(0xFFFE)).ok());
        failsWith(past.run(() -> Deadline.check(0xFFFF)), Kind.TIMEOUT);
        ok(new Deadline(Duration.ofMinutes(1)).run(() -> Deadline.sort(order, Integer::compare)));
        assertEquals(0, order[0]);
    }

    /**
     * A timeout too long for nanoseconds is no limit, never an ArithmeticException, wherever one is taken.
     */
    @Test
    void testAForeverTimeoutIsNoLimit() {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).timeout(FOREVER)
                .lock(FOREVER).build()))) {
            assertEquals(1L, ok(engine.execute("SELECT 1 AS a")).column(0).value(0));
            assertEquals(1L, ok(engine.execute("SELECT 1 AS a", ScanOptions.defaults(), FOREVER)).column(0)
                    .value(0));
            ok(engine.dispose(FOREVER));
        }
    }

    /**
     * A framed aggregate recomputed for each row stops at its deadline, so the engine is free soon after.
     */
    @Test
    void testARecomputedFrameStopsAtItsDeadline() {
        ok(engine.register("w", ints("w", 100_000)));
        failsWith(engine.execute("SELECT MAX(d) AS m FROM (SELECT STDDEV(v) OVER (ORDER BY v ROWS BETWEEN 20000"
                + " PRECEDING AND CURRENT ROW) AS d FROM w) q", ScanOptions.defaults(), Duration.ofMillis(200)),
                Kind.TIMEOUT);
        final var start = System.nanoTime();
        assertEquals(1000L, ok(engine.execute("SELECT COUNT(*) AS n FROM a")).column(0).value(0));
        final var waited = Duration.ofNanos(System.nanoTime() - start);
        assertTrue(waited.compareTo(Duration.ofSeconds(2)) < 0, waited.toString());
    }

    /**
     * A store whose reads in the second half of a file, short of its 64 KiB tail (the footer), wait for
     * {@code released}: a read that stalls mid-stream, whether the stream's own or its read-ahead's.
     */
    private static final class Stalled implements Storage {

        private static final long TAIL = 64 << 10;

        final MemoryStorage inner = new MemoryStorage();
        final CountDownLatch released = new CountDownLatch(1);

        private void await(final long length, final long offset) {
            if (offset >= length / 2 && offset < length - TAIL) {
                try {
                    released.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> new Input() {

                @Override
                public long length() {
                    return input.length();
                }

                @Override
                public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                    await(input.length(), offset);
                    return input.read(offset, count);
                }

                @Override
                public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                    await(input.length(), offset);
                    return input.stream(offset);
                }

                @Override
                public void close() {
                    input.close();
                }
            });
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
            return inner.list(prefix, recursive);
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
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
