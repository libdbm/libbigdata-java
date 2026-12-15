package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Commits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A table's reservation in the local catalog registry, held by a prepared write from its prepare to its commit or
 * abort, ported from the Dart library's {@code reservation_abort_test.dart} and {@code commits.dart}.
 */
@Timeout(20)
class ReservationTests {

    private static final String KEY = "file:///table";
    private static final ErrorDetails UNSUPPORTED = new ErrorDetails(Kind.UNSUPPORTED, "not local");

    private Path directory;
    private LocalCatalog catalog;

    @BeforeEach
    void setup() throws IOException {
        directory = Files.createTempDirectory("reservation_").toRealPath();
        catalog = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
    }

    @AfterEach
    void teardown() throws IOException {
        Directories.delete(directory);
    }

    private Result<Prepared, ErrorDetails> reserved(final String id, final long version,
            final Supplier<Result<Prepared, ErrorDetails>> prepare, final Duration timeout) {
        return Commits.reserved(new LocalStorage(), catalog, KEY, prepare, id, version, UNSUPPORTED,
                (number, cause) -> new ErrorDetails(Kind.INDETERMINATE, "version " + number, cause), timeout,
                number -> "v" + number);
    }

    private Optional<CatalogTransaction.Reservation> reservation() {
        return catalog.guarded(KEY, transaction -> Result.ok(transaction.reservation(KEY))).value();
    }

    private void put(final long version) {
        assertTrue(catalog.guarded(KEY, transaction -> {
            transaction.put(KEY, version, null);
            return Result.ok(null);
        }).ok());
    }

    @Test
    void testAFailedAbortStillClearsTheReservation() {
        final var prepared = reserved("tx1", 1, () -> Result.ok(new Write(Result.fail(Kind.IO, "the staged object "
                + "stays"))), Duration.ofSeconds(1)).value();
        assertEquals("tx1", reservation().orElseThrow().id());
        assertEquals(Kind.IO, prepared.abort().error().kind());
        assertEquals(Optional.empty(), reservation());
    }

    @Test
    void testACommitRecordsTheVersionAndClearsTheReservation() {
        final var prepared = reserved("tx1", 3, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(1))
                .value();
        assertEquals(3L, prepared.token().get("version"));
        assertTrue(prepared.commit().ok());
        assertEquals(new CatalogEntry(3, Optional.of("v3")), catalog.lookup(KEY).value().orElseThrow());
        assertEquals(Optional.empty(), reservation());
    }

    @Test
    void testACommitNeverRecordsAnOlderVersion() {
        final var prepared = reserved("tx1", 3, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(1))
                .value();
        // Another writer recorded 4 since, as a commit resumed after another moved on finds.
        assertTrue(catalog.guarded(KEY, transaction -> {
            transaction.put(KEY, 4, null);
            transaction.reserve(KEY, "tx1", 3);
            return Result.ok(null);
        }).ok());
        assertTrue(prepared.commit().ok());
        assertEquals(4, catalog.lookup(KEY).value().orElseThrow().version());
        assertEquals(Optional.empty(), reservation());
    }

    @Test
    void testAVersionRecordedAlreadyIsNotReserved() {
        put(5);
        final var prepared = reserved("tx1", 5, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(1))
                .value();
        assertEquals(Optional.empty(), reservation());
        assertTrue(prepared.commit().ok());
        assertEquals(5, catalog.lookup(KEY).value().orElseThrow().version());
    }

    @Test
    void testAnotherTransactionsReservationIsWaitedForAndTimesOut() {
        reserved("tx1", 1, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(1)).value();
        final var waited = reserved("tx2", 1, () -> Result.ok(new Write(Result.ok(null))), Duration.ofMillis(200));
        assertEquals(Kind.TIMEOUT, waited.error().kind());
        assertTrue(waited.error().message().contains("transaction tx1"), waited.error()::message);
    }

    @Test
    void testAReservationClearedDuringTheWaitIsTaken() throws InterruptedException {
        final var first = reserved("tx1", 1, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(1))
                .value();
        final var waiting = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(200);
            } catch (final InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            first.abort();
        });
        final var second = reserved("tx2", 1, () -> Result.ok(new Write(Result.ok(null))), Duration.ofSeconds(10));
        waiting.join();
        assertTrue(second.ok(), () -> second.error().toString());
        assertEquals("tx2", reservation().orElseThrow().id());
    }

    @Test
    void testAPrepareThatFailsClearsTheReservation() {
        final var failed = reserved("tx1", 1, () -> Result.fail(Kind.CONFLICT, "no"), Duration.ofSeconds(1));
        assertEquals(Kind.CONFLICT, failed.error().kind());
        assertEquals(Optional.empty(), reservation());
    }

    /**
     * A prepared write whose commit succeeds and whose abort gives {@code aborted}.
     */
    private record Write(Result<Void, ErrorDetails> aborted) implements Prepared {

        @Override
        public Location location() {
            return Location.file("/table/v1");
        }

        @Override
        public Location staged() {
            return Location.file("/table/.v1.staged");
        }

        @Override
        public Map<String, Object> token() {
            return Map.of();
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            return Result.ok(null);
        }

        @Override
        public Result<Void, ErrorDetails> abort() {
            return aborted;
        }

        @Override
        public Result<Boolean, ErrorDetails> committed() {
            return Result.ok(false);
        }
    }
}
