package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.sql.internal.spill.Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.BooleanSupplier;

import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.sql.SortSpillTests.data;
import static com.libdbm.bigdata.sql.SortSpillTests.engine;
import static com.libdbm.bigdata.sql.SortSpillTests.files;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A stream of {@link SQLEngine#stream} dropped unclosed and collected ends its operation: its operators close, its
 * spill files go, the engine stops counting it as in flight, so {@link SQLEngine#dispose} ends at once
 * and removes its session; a stream kept reachable through collections reads on.
 */
@Timeout(60)
class AbandonedStreamTests {

    private static final int ROWS = 8000;

    /**
     * How many collections a test waits through, {@link #ROUND} ms apart.
     */
    private static final int ROUNDS = 100;

    private static final long ROUND = 50;

    @TempDir
    Path directory;

    /**
     * Whether {@code done} holds within {@link #ROUNDS} collections.
     */
    private static boolean collected(final BooleanSupplier done) {
        for (var round = 0; round < ROUNDS && !done.getAsBoolean(); round++) {
            System.gc();
            try {
                Thread.sleep(ROUND);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return done.getAsBoolean();
    }

    /**
     * Read the first batch of a spilling sort's stream and drop the stream, unclosed.
     */
    private static void dropped(final SQLEngine engine) {
        ok(engine.stream("SELECT * FROM t ORDER BY amount, id").iterator().next());
    }

    /**
     * The spill sessions below the engine's directory.
     */
    private long sessions() throws IOException {
        try (var entries = Files.list(directory)) {
            return entries.filter(entry -> entry.getFileName().toString().startsWith(Session.PREFIX)).count();
        }
    }

    @Test
    void testAStreamDroppedUnclosedEndsItsOperationOnceCollected() throws IOException {
        final var engine = engine(2048, directory);
        ok(engine.register("t", data(ROWS)));
        dropped(engine);
        assertTrue(files(directory) > 0, "the sort spilled");
        assertTrue(collected(() -> {
            try {
                return files(directory) == 0;
            } catch (final IOException error) {
                return false;
            }
        }), "the dropped stream's spill files stayed");
        assertTrue(engine.dispose(Duration.ofSeconds(2)).ok(), "dispose waited for the dropped stream");
        assertEquals(0, sessions());
    }

    @Test
    void testAStreamKeptReachableReadsOnThroughCollections() {
        try (var engine = engine(2048, directory)) {
            ok(engine.register("t", data(ROWS)));
            final var iterator = engine.stream("SELECT * FROM t ORDER BY amount, id").iterator();
            var rows = ok(iterator.next()).size();
            for (var round = 0; round < 5; round++) {
                System.gc();
            }
            while (iterator.hasNext()) {
                rows += ok(iterator.next()).size();
            }
            assertEquals(ROWS, rows);
        }
    }
}
