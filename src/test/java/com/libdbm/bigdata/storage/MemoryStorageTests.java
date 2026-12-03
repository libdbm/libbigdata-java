package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link MemoryStorage}: its injected faults, its byte limit, and text put where a format's read finds it.
 */
class MemoryStorageTests {

    private static final Location LOG = parsed("mem://test/log/0.json");
    private static final ErrorDetails LOST = new ErrorDetails(Kind.INDETERMINATE, "lost response", null);
    private static final Location OBJECT = parsed("mem://test/a.bin");

    private static Location parsed(final String text) {
        return Location.parse(text).value();
    }

    private static byte[] bytes(final String text) {
        return StorageTests.bytes(text);
    }

    // MemoryStorage faults

    private static Fault on(final Fault.Operation operation, final boolean applied) {
        return (at, location) -> at == operation ? Optional.of(new Fault.Injection(LOST, applied)) : Optional.empty();
    }

    @Test
    void testAFailedCommitStaysFailed() {
        for (final var applied : List.of(false, true)) {
            final var storage = new MemoryStorage((at, location) -> at == Fault.Operation.COMMIT
                    && location.equals(LOG) ? Optional.of(new Fault.Injection(LOST, applied)) : Optional.empty());
            final var output = storage.create(LOG).value();
            assertTrue(output.write(bytes("x")).ok());
            assertEquals(Kind.INDETERMINATE, output.commit().error().kind());
            assertEquals(Kind.INDETERMINATE, output.commit().error().kind(),
                    "a repeated commit must not report success");
            assertEquals(applied, storage.stat(LOG).value().isPresent(), "applied: " + applied);
        }
    }

    @Test
    void testALostPublishResponseTakesEffectAndReturnsTheError() {
        final var storage = new MemoryStorage(on(Fault.Operation.PUBLISH, true));
        assertEquals(Kind.INDETERMINATE, storage.publish(LOG, bytes("x")).error().kind());
        assertEquals(1, storage.stat(LOG).value().orElseThrow().size());
    }

    @Test
    void testAPublishFailingBeforeItAppliesLeavesNothing() {
        final var storage = new MemoryStorage(on(Fault.Operation.PUBLISH, false));
        assertEquals(Kind.INDETERMINATE, storage.publish(LOG, bytes("x")).error().kind());
        assertEquals(Optional.empty(), storage.stat(LOG).value());
    }

    @Test
    void testAFaultOnCommitKeepsACreateInvisible() {
        final var storage = new MemoryStorage(on(Fault.Operation.COMMIT, false));
        final var output = storage.create(LOG).value();
        assertTrue(output.write(bytes("x")).ok());
        assertEquals(Kind.INDETERMINATE, output.commit().error().kind());
        assertEquals(Optional.empty(), storage.stat(LOG).value());
    }

    @Test
    void testAFaultIsScopedToTheLocationItNames() {
        final var storage = new MemoryStorage((at, location) -> location.equals(LOG)
                ? Optional.of(new Fault.Injection(LOST, false)) : Optional.empty());
        assertTrue(storage.publish(parsed("mem://test/log/1.json"), bytes("x")).ok());
        assertEquals(Kind.INDETERMINATE, storage.publish(LOG, bytes("x")).error().kind());
    }

    @Test
    void testCloseAfterAFailedCommitLeavesItsResultToTheCaller() {
        final var storage = new MemoryStorage(on(Fault.Operation.COMMIT, false));
        final Result<Void, ErrorDetails> result;
        try (var output = storage.create(LOG).value()) {
            assertTrue(output.write(bytes("x")).ok());
            result = output.commit();
        }
        assertEquals(LOST, result.error());
    }

    @Test
    void testAFailedWriteClosedPublishesNothing() {
        final var storage = new MemoryStorage(10);
        try (var output = storage.create(OBJECT).value()) {
            assertEquals(Kind.LIMIT, output.write(new byte[11]).error().kind());
        }
        assertEquals(Optional.empty(), storage.stat(OBJECT).value());
    }

    // MemoryStorage limit

    @Test
    void testFaultsReachEveryOperation() {
        assertTrue(new MemoryStorage().publish(LOG, bytes("x")).ok());
        for (final var operation : List.of(Fault.Operation.OPEN, Fault.Operation.CREATE, Fault.Operation.STAT,
                Fault.Operation.DELETE)) {
            final var storage = new MemoryStorage(on(operation, false));
            final var kind = switch (operation) {
                case OPEN -> storage.open(LOG).error().kind();
                case CREATE -> storage.create(LOG).error().kind();
                case STAT -> storage.stat(LOG).error().kind();
                default -> storage.delete(LOG).error().kind();
            };
            assertEquals(Kind.INDETERMINATE, kind, operation.toString());
        }
        final var listing = new MemoryStorage(on(Fault.Operation.LIST, false));
        try (var entries = listing.list(parsed("mem://test/log"))) {
            assertEquals(List.of(Kind.INDETERMINATE), entries.map(entry -> entry.error().kind()).toList());
        }
        final var reading = new MemoryStorage(on(Fault.Operation.READ, false));
        assertTrue(reading.publish(LOG, bytes("x")).ok());
        try (var input = reading.open(LOG).value()) {
            assertEquals(Kind.INDETERMINATE, input.read(0, 1).error().kind());
        }
        final var writing = new MemoryStorage(on(Fault.Operation.WRITE, false));
        final var output = writing.create(LOG).value();
        assertEquals(Kind.INDETERMINATE, output.write(bytes("x")).error().kind());
        assertEquals(Kind.INDETERMINATE, output.commit().error().kind());
    }

    @Test
    void testACommitThatRunsOutOfRoomStaysFailed() {
        final var storage = new MemoryStorage(10);
        final var first = storage.create(parsed("mem://test/one")).value();
        final var second = storage.create(parsed("mem://test/two")).value();
        assertTrue(first.write(new byte[6]).ok());
        assertTrue(second.write(new byte[6]).ok());
        assertTrue(first.commit().ok());
        assertEquals(Kind.LIMIT, second.commit().error().kind());
        assertEquals(Kind.LIMIT, second.commit().error().kind(), "a repeated commit must not report success");
        assertEquals(Optional.empty(), storage.stat(parsed("mem://test/two")).value());
    }

    @Test
    void testAPublishPastTheLimitFailsAndStoresNothing() {
        final var storage = new MemoryStorage(10);
        assertEquals(Kind.LIMIT, storage.publish(OBJECT, new byte[11]).error().kind());
        assertEquals(Optional.empty(), storage.stat(OBJECT).value());
        assertEquals(0, storage.used());
    }

    @Test
    void testAWritePastTheLimitFailsAndNothingBecomesVisible() {
        final var storage = new MemoryStorage(10);
        final var output = storage.create(OBJECT).value();
        assertTrue(output.write(new byte[6]).ok());
        assertEquals(Kind.LIMIT, output.write(new byte[6]).error().kind());
        assertEquals(Kind.LIMIT, output.commit().error().kind());
        assertEquals(Optional.empty(), storage.stat(OBJECT).value());
        assertEquals(0, storage.used());
    }

    @Test
    void testReplacingAnObjectCountsOnlyTheDifference() {
        final var storage = new MemoryStorage(10);
        assertTrue(storage.publish(OBJECT, new byte[8]).ok());
        final var output = storage.create(OBJECT).value();
        assertTrue(output.write(new byte[9]).ok());
        assertTrue(output.commit().ok());
        assertEquals(9, storage.used());
    }

    @Test
    void testDeleteFreesSpace() {
        final var storage = new MemoryStorage(10);
        assertTrue(storage.publish(OBJECT, new byte[10]).ok());
        assertTrue(storage.delete(OBJECT).ok());
        assertTrue(storage.publish(parsed("mem://test/b.bin"), new byte[10]).ok());
        assertEquals(10, storage.used());
    }

    // Text: how a caller puts a CSV or JSON string where a format's read finds it.

    @Test
    void testTextPutIsReadBackAndReplaced() {
        final var storage = new MemoryStorage();
        final var location = parsed("mem://test/t.csv");
        assertTrue(storage.put(location, "a,b\n1,\u00e9\n").ok());
        assertEquals("a,b\n1,\u00e9\n", storage.text(location).value());
        assertEquals(9, storage.stat(location).value().orElseThrow().size());
        assertTrue(storage.put(location, "a\n").ok());
        assertEquals("a\n", storage.text(location).value());
    }

    @Test
    void testTextOfNoObjectIsMissingAndOfOtherBytesCorrupt() {
        final var storage = new MemoryStorage();
        assertEquals(Kind.MISSING, storage.text(parsed("mem://test/none")).error().kind());
        final var location = parsed("mem://test/b");
        assertTrue(storage.publish(location, new byte[]{(byte) 0xC3, (byte) 0x28}).ok());
        final var error = storage.text(location).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("Not UTF-8 text: mem://test/b", error.message());
    }

    @Test
    void testAPutPastTheLimitIsALimitAndStoresNothing() {
        final var storage = new MemoryStorage(4);
        final var location = parsed("mem://test/t.csv");
        assertEquals(Kind.LIMIT, storage.put(location, "abcde").error().kind());
        assertEquals(Optional.empty(), storage.stat(location).value());
        assertEquals(0, storage.used());
    }
}
