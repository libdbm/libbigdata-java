package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SQLEngine#cancel}: the statements and streams in flight end, through their deadlines, so a dispose after it
 * finds nothing running and removes the spill session.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CancelTests {

    private static final int ROWS = 4_000_000;

    @TempDir
    Path directory;

    /**
     * An engine spilling under the test's directory past 64 KiB, with {@code ROWS} rows in no order as {@code b}.
     */
    private SQLEngine engine() {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().directory(directory).unbounded(true)
                .threshold(1 << 16).build()));
        ok(engine.register("b", ok(Table.of("b", List.of(ok(IntegerColumn.of("v", DataType.INT64,
                LongStream.range(0, ROWS).map(i -> i * 7919 % 4000037).boxed().toList(), false))),
                new Schema(List.of(Field.of("v", DataType.INT64, true)))))));
        return engine;
    }

    /**
     * The spill sessions under the test's directory.
     */
    private long sessions() throws IOException {
        try (var paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().startsWith("libbigdata-session-")).count();
        }
    }

    /**
     * Wait until the sort has written a spill file.
     */
    private void spilling() throws IOException, InterruptedException {
        for (var wait = 0; wait < 400 && SortSpillTests.files(directory) == 0; wait++) {
            Thread.sleep(25);
        }
        assertTrue(SortSpillTests.files(directory) > 0, "the sort did not spill");
    }

    /**
     * A sort that spills, cancelled while it runs, ends with CANCELLED; a dispose then removes the spill session.
     */
    @Test
    void testACancelledSpillingSortEndsAndDisposeRemovesTheSession() throws Exception {
        final var engine = engine();
        final var running = CompletableFuture.supplyAsync(() -> engine.execute("SELECT v FROM b ORDER BY v"));
        spilling();
        engine.cancel();
        failsWith(running.get(10, TimeUnit.SECONDS), Kind.CANCELLED, "Query was cancelled");
        ok(engine.dispose(Duration.ofMillis(500)));
        assertEquals(0, sessions());
    }

    /**
     * A streamed sort, cancelled while its first batch is read, gives one Err and the stream ends.
     */
    @Test
    void testACancelledStreamedSortGivesAnErr() throws Exception {
        final var engine = engine();
        try (var batches = engine.stream("SELECT v FROM b ORDER BY v")) {
            final var iterator = batches.iterator();
            final var first = CompletableFuture.supplyAsync(iterator::next);
            spilling();
            engine.cancel();
            failsWith(first.get(10, TimeUnit.SECONDS), Kind.CANCELLED, "Query was cancelled");
            assertFalse(iterator.hasNext());
        }
        ok(engine.dispose(Duration.ofMillis(500)));
        assertEquals(0, sessions());
    }

    /**
     * A stream read but neither closed nor drained, its reader busy elsewhere, is closed by the cancel: a dispose
     * after it waits for nothing, and the stream gives no more batches.
     */
    @Test
    void testACancelClosesAnOpenStream() throws IOException {
        final var engine = engine();
        final var batches = engine.stream("SELECT v FROM b");
        final var iterator = batches.iterator();
        ok(iterator.next());
        engine.cancel();
        ok(engine.dispose(Duration.ofMillis(200)));
        assertEquals(0, sessions());
        assertFalse(iterator.hasNext());
        batches.close();
    }

    /**
     * A cancel ends what is in flight at the call; a statement after it runs.
     */
    @Test
    void testAStatementAfterACancelRuns() {
        try (var engine = engine()) {
            engine.cancel();
            assertEquals(1, ok(engine.execute("SELECT 1 AS one")).size());
        }
    }
}
