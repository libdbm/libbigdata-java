package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link LocalCatalog}: its registry, its locks and its contract. The tests that commit Delta and Iceberg tables
 * through it are in those modules.
 */
@Timeout(20)
class LocalCatalogTests {

    private Path directory;

    private static Result<Void, ErrorDetails> put(final LocalCatalog catalog,
            final String key, final long version) {
        return catalog.guarded(key, transaction -> {
            transaction.put(key, version, null);
            return Result.ok(null);
        });
    }

    @BeforeEach
    void setup() throws IOException {
        directory = Files.createTempDirectory("catalog_").toRealPath();
    }

    @AfterEach
    void teardown() throws IOException {
        Directories.delete(directory);
    }

    private LocalCatalog catalog(final String name) {
        return new LocalCatalog(Location.file(directory.resolve(name).toString()));
    }

    @Test
    void testDifferentTableKeysCommitConcurrently() throws Exception {
        final var catalog = catalog("shard.json");
        final var entered = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            // A holds its per-key lock across a blocked body.
            final var a = executor.submit(() -> catalog.guarded("a", transaction -> {
                entered.countDown();
                try {
                    release.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                transaction.put("a", 1, null);
                return Result.ok(null);
            }));
            entered.await();
            // B, a different key, must not wait for A's key lock.
            final var b = executor.submit(() -> put(catalog, "b", 2));
            assertTrue(b.get(3, TimeUnit.SECONDS).ok());
            assertEquals(2, catalog.lookup("b").value().orElseThrow().version());
            release.countDown();
            assertTrue(a.get().ok());
        }
        assertEquals(1, catalog.lookup("a").value().orElseThrow().version());
        assertEquals(2, catalog.lookup("b").value().orElseThrow().version());
    }

    @Test
    void testAFailedRegistryWriteLeavesNoTemp() throws IOException {
        // A directory at the registry path, so the move into place fails.
        Files.createDirectories(directory.resolve("reg.json/inner"));
        assertEquals(Kind.IO, put(catalog("reg.json"), "k", 1).error().kind());
        try (var names = Files.list(directory)) {
            assertEquals(List.of(), names.filter(path -> path.toString().endsWith(".tmp")).toList());
        }
    }

    @Test
    void testACorruptRegistryFailsClosedNamingItselfAndWhatToDo() throws IOException {
        for (final var content : List.of("", "{\"a\": {\"version\": 1}", "[1, 2, 3]", "{\"a\": [1]}")) {
            final var path = directory.resolve("catalog.json");
            Files.writeString(path, content);
            final var error = new LocalCatalog(Location.file(path.toString())).lookup("a").error();
            assertEquals(Kind.CORRUPT, error.kind(), content);
            assertTrue(error.message().contains(path.toString()), error.message());
            assertTrue(error.message().contains("Restore it"), error.message());
        }
    }

    @Test
    void testAZeroLengthRegistryFailsATransactionAndStays() throws IOException {
        final var path = directory.resolve("catalog.json");
        Files.writeString(path, "");
        final var error = put(new LocalCatalog(Location.file(path.toString())), "a", 1).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains(path.toString()));
        assertTrue(Files.exists(path));
        assertEquals(0, Files.size(path));
    }

    @Test
    void testAMissingRegistryIsAFreshOne() {
        final var catalog = catalog("absent.json");
        assertEquals(Optional.empty(), catalog.lookup("a").value());
        assertTrue(put(catalog, "a", 3).ok());
        assertEquals(3, catalog.lookup("a").value().orElseThrow().version());
    }

    @Test
    void testARegistryLostToACrashedWindowsSwapIsRecovered() throws IOException {
        // The registry missing and its only intact copy at the backup: guarded heals it before reading, so the
        // recorded versions are not lost as a fresh, empty registry.
        final var path = directory.resolve("registry.json");
        Files.writeString(Path.of(path + ".bak-tok"), "{\"a\": {\"version\": 5}}");
        final var version = new LocalCatalog(Location.file(path.toString())).guarded("a",
                transaction -> Result.ok(transaction.entry("a").orElseThrow().version()));
        assertEquals(5L, version.value());
        assertFalse(Files.exists(Path.of(path + ".bak-tok")));
    }

    @Test
    void testABodyThatPutsNothingOrFailsWritesNothing() {
        final var catalog = catalog("reg.json");
        assertEquals("seen", catalog.guarded("a", transaction -> Result.ok("seen")).value());
        assertFalse(Files.exists(directory.resolve("reg.json")));
        final var failed = catalog.guarded("a", transaction -> {
            transaction.put("a", 1, null);
            return Result.fail(Kind.CONFLICT, "lost the race");
        });
        assertEquals(Kind.CONFLICT, failed.error().kind());
        assertFalse(Files.exists(directory.resolve("reg.json")));
    }

    @Test
    void testCommitsToOneKeyAreSerialized() throws Exception {
        final var catalog = catalog("reg.json");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 10; i++) {
                executor.submit(() -> catalog.guarded("t", transaction -> {
                    final var version = transaction.entry("t").map(CatalogEntry::version).orElse(0L);
                    transaction.put("t", version + 1, null);
                    return Result.ok(null);
                }));
            }
        }
        assertEquals(10, catalog.lookup("t").value().orElseThrow().version());
    }

    @Test
    void testTheRegistryIsTheSharedJSONForm() throws IOException {
        final var catalog = catalog("reg.json");
        assertTrue(catalog.guarded("a", transaction -> {
            transaction.put("a", 1, "s3://b/t/metadata/v1.json");
            return Result.ok(null);
        }).ok());
        assertTrue(put(catalog, "b", 2).ok());
        assertEquals("{\"a\":{\"version\":1,\"pointer\":\"s3://b/t/metadata/v1.json\"},\"b\":{\"version\":2}}",
                Files.readString(directory.resolve("reg.json")));
        assertEquals(Optional.of("s3://b/t/metadata/v1.json"), catalog.lookup("a").value().orElseThrow().pointer());
        assertEquals(Optional.empty(), catalog.lookup("b").value().orElseThrow().pointer());
    }

    @Test
    void testAnEntryWrittenByAnotherProgramIsKeptWhenAnotherKeyCommits() throws IOException {
        final var path = directory.resolve("reg.json");
        Files.writeString(path, "{\"x\": {\"version\": 7, \"extra\": true}}");
        assertTrue(put(new LocalCatalog(Location.file(path.toString())), "a", 1).ok());
        assertEquals("{\"x\":{\"version\":7,\"extra\":true},\"a\":{\"version\":1}}", Files.readString(path));
    }

    @Test
    void testAnOversizedRegistryIsCorrupt() throws IOException {
        final var path = directory.resolve("reg.json");
        try (var file = new RandomAccessFile(path.toFile(), "rw")) {
            file.setLength(Limits.METADATA + 1);
        }
        final var error = new LocalCatalog(Location.file(path.toString())).lookup("a").error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("cap"), error.message());
    }

    @Test
    void testATableKeysLockNameIsShared() {
        // FNV-1a of "a" is e40c292c, so every writer that names its lock by that hash takes the same lock file for
        // one table.
        assertTrue(put(catalog("reg.json"), "a", 1).ok());
        assertTrue(Files.exists(directory.resolve("reg.json.e40c292c.lock")));
        assertTrue(Files.exists(directory.resolve("reg.json.lock")));
    }

    @Test
    void testARegistryMustBeALocalFile() {
        assertThrows(IllegalArgumentException.class,
                () -> new LocalCatalog(Location.parse("mem://n/reg.json").value()));
    }

    @Test
    void testAReservationIsRecordedBesideTheVersion() throws IOException {
        final var catalog = catalog("reg.json");
        assertTrue(put(catalog, "a", 3).ok());
        assertTrue(catalog.guarded("a", transaction -> {
            assertEquals(Optional.empty(), transaction.reservation("a"));
            transaction.reserve("a", "tx1", 4);
            return Result.ok(null);
        }).ok());
        assertEquals("{\"a\":{\"version\":3,\"reserved\":{\"id\":\"tx1\",\"version\":4}}}",
                Files.readString(directory.resolve("reg.json")));
        assertEquals(new CatalogEntry(3, Optional.empty()), catalog.lookup("a").value().orElseThrow());
        assertEquals(Optional.of(new CatalogTransaction.Reservation("tx1", 4)),
                catalog.guarded("a", transaction -> Result.ok(transaction.reservation("a"))).value());
        assertEquals(Optional.of(3L), catalog.guarded("a", transaction -> Result.ok(transaction.version("a")))
                .value());
    }

    @Test
    void testAPutClearsTheReservation() {
        final var catalog = catalog("reg.json");
        assertTrue(catalog.guarded("a", transaction -> {
            transaction.reserve("a", "tx1", 1);
            return Result.ok(null);
        }).ok());
        assertTrue(put(catalog, "a", 1).ok());
        assertEquals(Optional.empty(), catalog.guarded("a", transaction -> Result.ok(transaction.reservation("a")))
                .value());
    }

    @Test
    void testAnUnreserveKeepsTheVersion() throws IOException {
        final var catalog = catalog("reg.json");
        assertTrue(put(catalog, "a", 2).ok());
        assertTrue(catalog.guarded("a", transaction -> {
            transaction.reserve("a", "tx1", 3);
            return Result.ok(null);
        }).ok());
        assertTrue(catalog.guarded("a", transaction -> {
            transaction.unreserve("a");
            return Result.ok(null);
        }).ok());
        assertEquals("{\"a\":{\"version\":2}}", Files.readString(directory.resolve("reg.json")));
    }

    @Test
    void testAReservedTableWithNoVersionIsUnregistered() {
        final var catalog = catalog("reg.json");
        assertTrue(catalog.guarded("a", transaction -> {
            transaction.reserve("a", "tx1", 0);
            return Result.ok(null);
        }).ok());
        assertEquals(Optional.empty(), catalog.lookup("a").value());
        assertEquals(Optional.empty(), catalog.guarded("a", transaction -> Result.ok(transaction.version("a")))
                .value());
        assertEquals("tx1", catalog.guarded("a", transaction -> Result.ok(transaction.reservation("a")))
                .value().orElseThrow().id());
    }

    @Test
    void testARegistryWrittenBeforeReservationsReadsAsBefore() throws IOException {
        final var path = directory.resolve("reg.json");
        Files.writeString(path, "{\"a\": {\"version\": 7, \"pointer\": \"p\"}}");
        final var catalog = new LocalCatalog(Location.file(path.toString()));
        assertEquals(new CatalogEntry(7, Optional.of("p")), catalog.lookup("a").value().orElseThrow());
        assertEquals(Optional.empty(), catalog.guarded("a", transaction -> Result.ok(transaction.reservation("a")))
                .value());
    }
}
