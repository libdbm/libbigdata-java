package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.iceberg.ConcurrencyTests.ids;
import static com.libdbm.bigdata.format.iceberg.ConcurrencyTests.read;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writers claiming a metadata version. A publish links a complete temp file into place, so no claim marker is written.
 * A crashed writer leaves only a publish temp file, which no reader lists, so the next write commits the version it
 * held; a killed writer of another implementation leaves a zero-byte {@code v1.metadata.json}, CORRUPT and named on
 * read and write, never deleted by a writer, its version reused once it is removed by hand; and a writer in flight is
 * held inside its publish by a storage fault, so the other writer loses version 1 and retries at version 2.
 */
@Timeout(60)
class ClaimTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());

    @TempDir
    Path directory;

    private Path path;
    private Location root;

    /**
     * The CORRUPT message naming the empty metadata file {@code file}.
     */
    private static String named(final Path file) {
        return "Iceberg metadata " + Location.file(file.toString()) + " is empty: a crashed publish of an earlier "
                + "version can leave one; if no writer is running, clear it with LocalStorage.recover(location, "
                + "true)";
    }

    private static void await(final CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("a writer did not arrive");
            }
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    @BeforeEach
    void setup() {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @Nested
    class Concurrency {

        @Test
        void testACrashedWritersClaimBlocksItsVersionUntilRecover() throws IOException {
            ok(WRITER.write(STORAGE, root, ids(0L)));
            // A writer that began publishing version 1 an hour ago and was killed leaves only its temp file.
            final var temp = Files.createFile(path.resolve("metadata/v1.metadata.json.0123456789ab.tmp"));
            Files.setLastModifiedTime(temp, FileTime.from(Instant.now().minus(Duration.ofHours(1))));
            // Version 1 never took effect, so readers see version 0...
            assertEquals(List.of(0L), read(STORAGE, root));
            // ...and the next writer commits version 1 at once.
            final var start = System.nanoTime();
            assertEquals(1L, ok(WRITER.write(STORAGE, root, ids(1L))));
            assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(5)) < 0);
            assertEquals(List.of(0L, 1L), read(STORAGE, root));
            // The temp file is the storage's to recover.
            assertTrue(Files.exists(temp));
            ok(STORAGE.recover(Location.file(path.resolve("metadata/v1.metadata.json").toString())));
            assertFalse(Files.exists(temp));
            assertEquals(List.of(0L, 1L), read(STORAGE, root));
        }
    }

    @Nested
    class Selection {

        @Test
        void testAWriterKilledMidCommitBlocksWritersUntilRecover() throws IOException {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            // What a killed writer of another implementation leaves: an empty v1.metadata.json.
            final var claimed = Files.createFile(path.resolve("metadata/v1.metadata.json"));
            // It is CORRUPT and named on read and on write, and the writer leaves it.
            failsWith(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, root, ScanOptions.defaults()),
                    Kind.CORRUPT, named(claimed));
            failsWith(WRITER.write(STORAGE, root, ids(3L)), Kind.CORRUPT, named(claimed));
            assertEquals(0, Files.size(claimed));
            // The documented recovery, with no writer running: recover told it is the last; its version is then
            // reused. Not told so, recover leaves it.
            ok(STORAGE.recover(Location.file(claimed.toString())));
            assertTrue(Files.exists(claimed));
            ok(STORAGE.recover(Location.file(claimed.toString()), true));
            assertFalse(Files.exists(claimed));
            assertEquals(List.of(1L), read(STORAGE, root));
            assertEquals(1L, ok(WRITER.write(STORAGE, root, ids(3L))));
            assertEquals(List.of(1L, 3L), read(STORAGE, root));
        }

        @Test
        void testAWriterWaitsOutAnotherWritersCommitInFlight() throws Exception {
            final var paused = new CountDownLatch(1);
            final var arrived = new CountDownLatch(1);
            final var landed = new CountDownLatch(1);
            final var publishes = new AtomicInteger();
            // The first publish of version 1 waits for the second writer's to begin; that one waits for the first to
            // land, which the first writer's version hint, written after its publish, signals.
            final Fault fault = (operation, location) -> {
                if (operation == Fault.Operation.PUBLISH && location.name().equals("v1.metadata.json")) {
                    final var count = publishes.incrementAndGet();
                    if (count == 1) {
                        paused.countDown();
                        await(arrived);
                    } else if (count == 2) {
                        arrived.countDown();
                        await(landed);
                    }
                } else if (operation == Fault.Operation.CREATE && location.name().equals("version-hint.text")
                        && publishes.get() >= 2) {
                    landed.countDown();
                }
                return Optional.empty();
            };
            final var storage = new MemoryStorage(fault);
            final var at = Location.parse("mem://test/t").value();
            ok(WRITER.write(storage, at, ids(1L)));
            try (var executor = Executors.newFixedThreadPool(2)) {
                final var first = executor.submit(() -> WRITER.write(storage, at, ids(2L)));
                assertTrue(paused.await(30, TimeUnit.SECONDS));
                final var second = executor.submit(() -> WRITER.write(storage, at, ids(3L)));
                assertEquals(1L, ok(first.get(30, TimeUnit.SECONDS)));
                // The second writer lost version 1 to the first and retried at version 2.
                assertEquals(2L, ok(second.get(30, TimeUnit.SECONDS)));
            }
            assertEquals(2, publishes.get());
            assertEquals(List.of(1L, 2L, 3L), read(storage, at));
        }
    }
}
