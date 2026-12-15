package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The records of the two-phase commit, ported from the Dart library's {@code transaction_log_test.dart}.
 */
class TransactionLogTests {

    @RegisterExtension
    final Stores stores = new Stores();

    private static <T> T ok(final Result<T, ErrorDetails> result) {
        assertTrue(result.ok(), () -> result.error().toString());
        return result.value();
    }

    private static ErrorDetails fails(final Result<?, ErrorDetails> result, final Kind kind) {
        assertFalse(result.ok(), "expected " + kind);
        assertEquals(kind, result.error().kind(), result.error()::toString);
        return result.error();
    }

    private static List<Logged> pending(final TransactionLog log) {
        return log.pending().map(TransactionLogTests::ok).toList();
    }

    private static List<String> names(final Storage storage, final Location prefix) {
        try (var listed = storage.list(prefix, true)) {
            return listed.map(result -> ok(result).location().name()).sorted().toList();
        }
    }

    private Location root(final String name) {
        return stores.root(name).child("transactions").value();
    }

    /**
     * A clock a test moves.
     */
    private static final class Clock implements InstantSource {

        private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-03T00:00:00Z"));

        @Override
        public Instant instant() {
            return now.get();
        }

        void advance(final Duration duration) {
            now.updateAndGet(instant -> instant.plus(duration));
        }

        void set(final Instant instant) {
            now.set(instant);
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testEachStepIsRecorded(final String name) {
        final var storage = stores.storage(name);
        final var root = root(name);
        final var log = new StorageTransactionLog(storage, root);
        ok(log.intend("a", Map.of("keys", List.of("t1", "t2"))));
        final var first = pending(log);
        assertEquals(1, first.size());
        assertEquals("a", first.getFirst().id());
        assertEquals(Map.of("keys", List.of("t1", "t2")), first.getFirst().intent());
        assertEquals(Optional.empty(), first.getFirst().prepared());
        assertEquals(Optional.empty(), first.getFirst().decision());
        ok(log.prepare("a", Map.of("tables", 2L)));
        assertEquals(Optional.of(Map.of("tables", 2L)), pending(log).getFirst().prepared());
        assertEquals(Decision.COMMITTED, ok(log.decide("a", Decision.COMMITTED)));
        ok(log.applied("a", "t1"));
        // Recording a key twice is one record.
        ok(log.applied("a", "t1"));
        final var logged = pending(log).getFirst();
        assertEquals(Optional.of(Decision.COMMITTED), logged.decision());
        assertEquals(Set.of("t1"), logged.applied());
        ok(log.finish("a"));
        assertEquals(List.of(), pending(log));
        // A finished transaction's records are deleted, all but its decision, which still holds.
        assertEquals(List.of("decision", "finished"), names(storage, root));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testTheLayoutIsTheDartLibrarys(final String name) {
        final var storage = stores.storage(name);
        final var root = root(name);
        final var clock = new Clock();
        final var log = new StorageTransactionLog(storage, root, Duration.ofMinutes(5), clock);
        ok(log.intend("a", Map.of()));
        ok(log.lock("a", List.of("t1")));
        ok(log.prepare("a", Map.of()));
        ok(log.decide("a", Decision.COMMITTED));
        ok(log.block("a", "t1"));
        ok(log.resolve("a", "t1", Resolution.ABANDON));
        ok(log.applied("a", "t1"));
        final var hash = sha("t1");
        final var expiry = clock.instant().plus(Duration.ofMinutes(5)).toEpochMilli();
        final List<String> expected = Stream.of("a/applied/" + hash, "a/blocked/" + hash, "a/decision",
                "a/intent.json", "a/lease/" + String.format("%016d", expiry), "a/prepared.json",
                "a/resolved/" + hash, "locks/" + hash + "/" + String.format("%020d", 0)).sorted().toList();
        try (var listed = storage.list(root, true)) {
            assertEquals(expected, listed.map(result -> root.within(ok(result).location()).orElseThrow()).sorted()
                    .toList());
        }
        assertEquals("committed", text(storage, root, "a/decision"));
        assertEquals(Map.of("key", "t1", "resolution", "abandon"),
                JSON.parse(text(storage, root, "a/resolved/" + hash)).value());
        assertEquals("a", text(storage, root, "locks/" + hash + "/" + String.format("%020d", 0)));
    }

    private static String sha(final String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static String text(final Storage storage, final Location root, final String name) {
        try (var input = ok(storage.open(root.child(name).value()))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testEachTransactionIsListedApart(final String name) {
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        ok(log.intend("b", Map.of()));
        ok(log.decide("b", Decision.ABORTED));
        final var listed = pending(log);
        assertEquals(List.of("a", "b"), listed.stream().map(Logged::id).sorted().toList());
        for (final var logged : listed) {
            assertEquals(logged.id().equals("a") ? Optional.empty() : Optional.of(Decision.ABORTED),
                    logged.decision());
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testTheFirstDecisionHolds(final String name) {
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        final var commit = CompletableFuture.supplyAsync(() -> log.decide("a", Decision.COMMITTED));
        final var abort = CompletableFuture.supplyAsync(() -> log.decide("a", Decision.ABORTED));
        final var holds = ok(commit.join());
        assertEquals(holds, ok(abort.join()));
        assertEquals(Optional.of(holds), pending(log).getFirst().decision());
        // A later decision is answered with the one that holds.
        assertEquals(holds, ok(log.decide("a", Decision.ABORTED)));
        assertEquals(holds, ok(log.decide("a", Decision.COMMITTED)));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnIntentOrRecordIsWrittenOnce(final String name) {
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        fails(log.intend("a", Map.of()), Kind.CONFLICT);
        ok(log.prepare("a", Map.of()));
        fails(log.prepare("a", Map.of()), Kind.CONFLICT);
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAKeyIsAnyText(final String name) {
        final var key = "s3://bucket/a table/with ünicode and / slashes";
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        ok(log.applied("a", key));
        assertEquals(Set.of(key), pending(log).getFirst().applied());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testTheRecordsAreJSON(final String name) {
        final var storage = stores.storage(name);
        final var log = new StorageTransactionLog(storage, root(name));
        ok(log.intend("a", Map.of("lease", 5L)));
        assertEquals(Map.of("lease", 5L), JSON.parse(text(storage, root(name), "a/intent.json")).value());
    }

    /**
     * A table an outside commit took from a decided transaction is blocked until it is resolved.
     */
    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    @Timeout(30)
    void testABlockedKeyRefusesEveryLock(final String name) {
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        ok(log.lock("a", List.of("t1", "t2")));
        ok(log.prepare("a", Map.of()));
        ok(log.decide("a", Decision.COMMITTED));
        ok(log.applied("a", "t2"));
        ok(log.block("a", "t1"));
        // Blocking twice is one record.
        ok(log.block("a", "t1"));
        assertEquals(Set.of("t1"), pending(log).getFirst().blocked());
        ok(log.intend("b", Map.of()));
        // At once, though the wait has no limit: no wait unblocks it.
        final var refused = fails(log.lock("b", List.of("t1")), Kind.CONFLICT);
        assertTrue(refused.message().contains("t1") && refused.message().contains("transaction a"),
                refused::message);
        // Its holder still takes it again.
        ok(log.lock("a", List.of("t1")));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    @Timeout(30)
    void testTheFirstResolutionHolds(final String name) {
        final var log = new StorageTransactionLog(stores.storage(name), root(name));
        ok(log.intend("a", Map.of()));
        ok(log.lock("a", List.of("t1")));
        ok(log.prepare("a", Map.of()));
        ok(log.decide("a", Decision.COMMITTED));
        // Only a blocked key is resolved.
        assertTrue(fails(log.resolve("a", "t1", Resolution.COMMIT), Kind.INVALID).message().contains("not blocked"));
        ok(log.block("a", "t1"));
        assertEquals(Resolution.ABANDON, ok(log.resolve("a", "t1", Resolution.ABANDON)));
        assertEquals(Resolution.ABANDON, ok(log.resolve("a", "t1", Resolution.COMMIT)));
        assertEquals(Map.of("t1", Resolution.ABANDON), pending(log).getFirst().resolved());
        // A resolved key is still held until it is applied.
        ok(log.intend("b", Map.of()));
        fails(log.lock("b", List.of("t1"), Duration.ZERO, null), Kind.CONFLICT);
        ok(log.applied("a", "t1"));
        ok(log.finish("a"));
        ok(log.lock("b", List.of("t1")));
        fails(log.resolve("a", "t1", Resolution.COMMIT), Kind.MISSING);
    }

    /**
     * Table locks.
     */
    @Nested
    class Locks {

        private final Clock clock = new Clock();

        private StorageTransactionLog at(final String name, final Duration lease) {
            return new StorageTransactionLog(stores.storage(name), root(name), lease, clock);
        }

        private StorageTransactionLog at(final String name) {
            return at(name, Duration.ofMinutes(5));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(60)
        void testLocksTakenInOppositeOrdersDoNotDeadlock(final String name) {
            final var log = at(name);
            // Each takes its locks at once with the other, and finishes when it holds them: in a cycle both would
            // wait until their deadlines.
            final var one = CompletableFuture.supplyAsync(() -> run(log, "one", List.of("a", "b", "c")));
            final var two = CompletableFuture.supplyAsync(() -> run(log, "two", List.of("c", "b", "a")));
            ok(one.join());
            ok(two.join());
        }

        private static Result<Void, ErrorDetails> run(final TransactionLog log, final String id,
                final List<String> keys) {
            ok(log.intend(id, Map.of()));
            final var locked = log.lock(id, keys, Duration.ofSeconds(10), null);
            if (locked.ok()) {
                ok(log.finish(id));
            }
            return locked;
        }

        /**
         * A transaction waiting for a lock renews its lease, so no other engine decides it aborted while it waits.
         */
        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(60)
        void testAWaitRenewsTheLease(final String name) throws InterruptedException {
            final var storage = stores.storage(name);
            final var holder = new StorageTransactionLog(storage, root(name));
            final var waiter = new StorageTransactionLog(storage, root(name), Duration.ofMillis(300));
            ok(holder.intend("holder", Map.of()));
            ok(holder.lock("holder", List.of("t1")));
            ok(waiter.intend("waiter", Map.of()));
            final var taken = CompletableFuture.supplyAsync(() -> waiter.lock("waiter", List.of("t1"),
                    Duration.ofSeconds(20), null));
            Thread.sleep(900);
            final var logged = pending(waiter).stream().filter(item -> item.id().equals("waiter")).findFirst()
                    .orElseThrow();
            assertTrue(logged.lease().orElseThrow().isAfter(Instant.now()), () -> logged.lease().toString());
            ok(holder.finish("holder"));
            ok(taken.join());
            assertEquals(Optional.empty(), logged.decision());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(60)
        void testASecondTransactionWaitsForTheFirst(final String name) throws InterruptedException {
            final var log = at(name);
            ok(log.intend("one", Map.of()));
            ok(log.intend("two", Map.of()));
            ok(log.lock("one", List.of("a", "b")));
            final var waiting = CompletableFuture.supplyAsync(() -> log.lock("two", List.of("b", "a"),
                    Duration.ofSeconds(20), null));
            Thread.sleep(300);
            assertFalse(waiting.isDone());
            ok(log.finish("one"));
            ok(waiting.join());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(30)
        void testAWaitPastItsDeadlineIsAConflict(final String name) {
            final var log = at(name);
            ok(log.intend("one", Map.of()));
            ok(log.intend("two", Map.of()));
            ok(log.lock("one", List.of("a")));
            final var waited = fails(log.lock("two", List.of("a"), Duration.ofMillis(200), null), Kind.CONFLICT);
            assertTrue(waited.message().contains("one"), waited::message);
            // A lock held is held again at once.
            ok(log.lock("one", List.of("a")));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(30)
        void testAnAbortedHoldersLockIsFree(final String name) {
            final var log = at(name);
            ok(log.intend("one", Map.of()));
            ok(log.intend("two", Map.of()));
            ok(log.lock("one", List.of("a")));
            ok(log.decide("one", Decision.ABORTED));
            ok(log.lock("two", List.of("a"), Duration.ZERO, null));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(30)
        void testAnExpiredLeaseIsBrokenByAborting(final String name) {
            final var log = at(name, Duration.ofMinutes(1));
            ok(log.intend("one", Map.of()));
            ok(log.lock("one", List.of("a")));
            clock.advance(Duration.ofSeconds(50));
            // Renewed: still live a minute from now.
            ok(log.renew("one"));
            clock.advance(Duration.ofSeconds(50));
            ok(log.intend("two", Map.of()));
            fails(log.lock("two", List.of("a"), Duration.ofMillis(200), null), Kind.CONFLICT);
            clock.advance(Duration.ofMinutes(1));
            ok(log.lock("two", List.of("a"), Duration.ZERO, null));
            assertEquals(Decision.ABORTED, ok(log.decide("one", Decision.COMMITTED)));
        }

        /**
         * Another engine aborts a transaction past its lease and finishes it; the transaction's own late prepare and
         * decision never commit it, before or after compaction removes what is left of it.
         */
        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAFinishedAbortIsNeverCommitted(final String name) {
            final var log = at(name, Duration.ofMinutes(1));
            ok(log.intend("one", Map.of()));
            clock.advance(Duration.ofMinutes(2));
            assertEquals(Decision.ABORTED, ok(log.decide("one", Decision.ABORTED)));
            ok(log.finish("one"));
            fails(log.prepare("one", Map.of()), Kind.CONFLICT);
            fails(log.decide("one", Decision.COMMITTED), Kind.CONFLICT);
            // A decision is still answered with the one that holds.
            assertEquals(Decision.ABORTED, ok(log.decide("one", Decision.ABORTED)));
            clock.set(Instant.now().plus(log.grace().multipliedBy(2)));
            assertEquals(1, ok(log.compact()));
            fails(log.prepare("one", Map.of()), Kind.CONFLICT);
            fails(log.decide("one", Decision.COMMITTED), Kind.CONFLICT);
            assertEquals(List.of(), log.pending().toList());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testCompactionKeepsWhatIsRecentOrNotFinished(final String name) {
            final var storage = stores.storage(name);
            final var log = at(name);
            ok(log.intend("one", Map.of()));
            ok(log.intend("two", Map.of()));
            ok(log.decide("two", Decision.ABORTED));
            ok(log.finish("two"));
            clock.set(Instant.now());
            assertEquals(0, ok(log.compact()));
            clock.set(Instant.now().plus(log.grace().multipliedBy(2)));
            assertEquals(1, ok(log.compact()));
            assertEquals(List.of("one"), pending(log).stream().map(Logged::id).toList());
            assertTrue(names(storage, root(name).child("two").value()).isEmpty());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(30)
        void testAnExpiredCommittedHolderIsRolledForward(final String name) {
            final var log = at(name, Duration.ofMinutes(1));
            ok(log.intend("one", Map.of()));
            ok(log.lock("one", List.of("a")));
            ok(log.decide("one", Decision.COMMITTED));
            clock.advance(Duration.ofMinutes(2));
            ok(log.intend("two", Map.of()));
            // A committed transaction is never aborted: without a way forward the lock is waited for.
            fails(log.lock("two", List.of("a"), Duration.ofMillis(200), null), Kind.CONFLICT);
            final var forwarded = new ArrayList<String>();
            ok(log.lock("two", List.of("a"), Duration.ZERO, holder -> {
                forwarded.add(holder.id());
                return log.finish(holder.id());
            }));
            assertEquals(List.of("one"), forwarded);
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        @Timeout(30)
        void testOnlyTheLastTwoLocksOfAKeyAreKept(final String name) {
            final var log = at(name);
            for (final var id : List.of("one", "two", "three", "four")) {
                ok(log.intend(id, Map.of()));
                ok(log.lock(id, List.of("a"), Duration.ZERO, null));
                ok(log.finish(id));
            }
            assertTrue(names(stores.storage(name), root(name).child("locks").value()).size() <= 2);
        }
    }

    /**
     * Another engine reads a transaction while its {@code finish} deletes its records.
     */
    @Nested
    class Finished {

        private final Location root = Location.parse("mem://log/transactions").value();
        private Finishing storage;
        private TransactionLog log;

        @BeforeEach
        void setup() {
            storage = new Finishing(new MemoryStorage());
            log = new StorageTransactionLog(storage, root);
            storage.finish = id -> ok(log.finish(id));
        }

        @Test
        void testItsLocksAreFree() {
            ok(log.intend("a", Map.of()));
            ok(log.lock("a", List.of("t1")));
            ok(log.intend("b", Map.of()));
            storage.finishing = "a";
            ok(log.lock("b", List.of("t1"), Duration.ZERO, null));
            assertNull(storage.finishing, "the race was run");
        }

        @Test
        void testItIsNotPending() {
            ok(log.intend("a", Map.of()));
            ok(log.intend("b", Map.of()));
            storage.finishing = "b";
            assertEquals(List.of("a"), pending(log).stream().map(Logged::id).toList());
            assertNull(storage.finishing, "the race was run");
        }
    }

    @Test
    void testATransactionIdMustNameOneRecord() {
        final var log = new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions")
                .value());
        for (final var id : List.of("", "a/b", ".", "..", "locks")) {
            final List<Result<?, ErrorDetails>> calls = List.of(log.intend(id, Map.of()), log.renew(id),
                    log.lock(id, List.of("k")), log.prepare(id, Map.of()), log.decide(id, Decision.ABORTED),
                    log.applied(id, "k"), log.block(id, "k"), log.resolve(id, "k", Resolution.ABANDON),
                    log.finish(id));
            for (final var call : calls) {
                assertEquals(Kind.INVALID, call.error().kind(), "\"" + id + "\"");
            }
        }
        assertEquals(List.of(), log.pending().toList());
    }

    /**
     * A holder past its lease prepares and commits while another transaction's lock aborts it, so the abort loses
     * the decision race.
     */
    @Test
    void testALostAbortForwardsTheHolderAsItIsNow() {
        final var clock = new Clock();
        final var storage = new Racing(new MemoryStorage());
        final var log = new StorageTransactionLog(storage, Location.parse("mem://log/transactions").value(),
                Duration.ofMinutes(5), clock);
        ok(log.intend("one", Map.of()));
        ok(log.lock("one", List.of("a")));
        clock.advance(Duration.ofMinutes(10));
        storage.race = () -> {
            ok(log.prepare("one", Map.of("tables", 1L)));
            ok(log.decide("one", Decision.COMMITTED));
        };
        ok(log.intend("two", Map.of()));
        final var seen = new ArrayList<Logged>();
        ok(log.lock("two", List.of("a"), Duration.ZERO, holder -> {
            seen.add(holder);
            return log.finish(holder.id());
        }));
        assertNull(storage.race, "the race was run");
        assertEquals(Optional.of(Decision.COMMITTED), seen.getFirst().decision());
        assertEquals(Optional.of(Map.of("tables", 1L)), seen.getFirst().prepared());
    }

    @Nested
    class Lost {

        private final Location root = Location.parse("mem://log/transactions").value();

        @Test
        void testALostReplyIsReportedNotRetried() {
            final var calls = new AtomicInteger();
            final var lossy = new MemoryStorage((operation, location) -> {
                if (operation != Fault.Operation.PUBLISH || !location.name().equals("prepared.json")) {
                    return Optional.empty();
                }
                calls.incrementAndGet();
                return Optional.of(new Fault.Injection(new ErrorDetails(Kind.INDETERMINATE, "reply lost"), false));
            });
            final var log = new StorageTransactionLog(lossy, root);
            ok(log.intend("a", Map.of()));
            fails(log.prepare("a", Map.of()), Kind.INDETERMINATE);
            assertEquals(1, calls.get());
        }

        @Test
        void testALostDecisionReplyIsReadBack() {
            final var lossy = new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && location.name().equals("decision")
                            ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.INDETERMINATE, "reply lost"),
                                    true))
                            : Optional.empty());
            final var log = new StorageTransactionLog(lossy, root);
            ok(log.intend("a", Map.of()));
            assertEquals(Decision.COMMITTED, ok(log.decide("a", Decision.COMMITTED)));
        }
    }

    /**
     * A storage passing every call to {@code inner}.
     */
    private abstract static class Delegating implements Storage {

        final Storage inner;

        Delegating(final Storage inner) {
            this.inner = inner;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location);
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

    /**
     * {@code inner}, where opening the intent of transaction {@code finishing} first runs {@code finish} on it:
     * between the listing of its records and their read.
     */
    private static final class Finishing extends Delegating {

        volatile String finishing;
        Consumer<String> finish;

        Finishing(final Storage inner) {
            super(inner);
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            final var id = finishing;
            if (id != null && location.path().endsWith("/" + id + "/intent.json")) {
                finishing = null;
                finish.accept(id);
            }
            return inner.open(location);
        }
    }

    /**
     * {@code inner}, where the first publish of an {@code aborted} decision first runs {@code race}, as a holder that
     * prepared and committed just then would.
     */
    private static final class Racing extends Delegating {

        volatile Runnable race;

        Racing(final Storage inner) {
            super(inner);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            final var run = race;
            if (run != null && location.name().equals("decision")
                    && new String(bytes, StandardCharsets.UTF_8).equals("aborted")) {
                race = null;
                run.run();
            }
            return inner.publish(location, bytes);
        }
    }
}
