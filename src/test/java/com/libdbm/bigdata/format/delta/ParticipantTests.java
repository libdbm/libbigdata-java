package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Coordinators;
import com.libdbm.bigdata.format.delta.internal.DeltaParticipant;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.format.delta.UpdateTests.text;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A Delta table as a participant of a transaction's two-phase commit ({@link DeltaParticipant}), ported from the
 * Dart library's {@code participant_test.dart}: a prepared commit is written only by its commit, a commit made since
 * the pin that conflicts votes no, a disjoint one does not, a missing staged file votes no, an abort deletes what was
 * staged, each coordinator commits it, and a rebase prepares again over an outside commit.
 */
@Timeout(120)
class ParticipantTests {

    private static final DeltaCoordinator FILESYSTEM = DeltaCoordinator.filesystem(3);

    @RegisterExtension
    final Stores stores = new Stores();

    @TempDir
    Path directory;

    /**
     * A transaction's staged statements over one table, as an engine keeps them.
     */
    private record Ledger(Storage storage, Location root, Pin pin, DeltaMutations mutations) {

        static Ledger of(final Storage storage, final Location root) {
            final var pin = new Pin(storage, root, ok(new DeltaLog(storage, root).snapshot(null, null)));
            return new Ledger(storage, root, pin, Stager.mutations(storage, root, DeltaOptions.defaults(), pin));
        }

        DeltaParticipant participant(final DeltaCoordinator coordinator) {
            return DeltaParticipant.of(pin, storage, root, coordinator, "tx1");
        }
    }

    private static Location table(final Storage storage, final Location root, final long... values) {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(values)));
        return root;
    }

    private static List<Long> live(final Storage storage, final Location root) {
        final Table table = ok(new DeltaReader(DeltaOptions.defaults()).read(storage, root, ScanOptions.defaults()));
        return ids(table);
    }

    private static List<Long> versions(final Storage storage, final Location root) {
        return ok(new DeltaLog(storage, root).versions());
    }

    private static boolean exists(final Storage storage, final Location location) {
        return ok(storage.stat(location)).isPresent();
    }

    /**
     * The first line of commit {@code version}.
     */
    private static String info(final Storage storage, final Location root, final long version) {
        return commit(storage, root, version).lines().findFirst().orElseThrow();
    }

    private static String commit(final Storage storage, final Location root, final long version) {
        final var input = ok(storage.open(ok(root.child("_delta_log/" + String.format("%020d", version) + ".json"))));
        try (input) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    private Location root(final String name) {
        return ok(stores.root(name).child("t"));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAPreparedParticipantHasWrittenNothing(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        ok(transaction.mutations().delete(id(value -> value == 1), null));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        assertEquals(List.of(0L), versions(storage, root));
        assertFalse(ok(participant.committed()));
        ok(participant.commit());
        assertEquals(List.of(0L, 1L), versions(storage, root));
        assertTrue(ok(participant.committed()));
        final var first = info(storage, root, 1);
        assertTrue(first.contains("\"transaction\":\"tx1\""), first);
        assertTrue(first.contains("\"isBlindAppend\":false"), first);
        assertTrue(commit(storage, root, 1).contains("\"appId\":\"tx1\""));
        // Again changes nothing.
        ok(participant.commit());
        assertEquals(List.of(0L, 1L), versions(storage, root));
        assertEquals(List.of(2L), live(storage, root));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAConflictingCommitVotesNo(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().update(id(value -> value == 1), Map.of("name", text("name", "x")), null));
        // Another writer deletes the row the transaction read.
        ok(new DeltaMutations(storage, root, DeltaOptions.defaults()).delete(id(value -> value == 1), null));
        final var participant = transaction.participant(FILESYSTEM);
        failsWith(participant.prepare(), Kind.CONFLICT);
        ok(participant.abort());
        assertEquals(List.of(0L, 1L), versions(storage, root));
        for (final var file : transaction.pin().written()) {
            assertFalse(exists(storage, file));
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testARowAStatementWouldHaveReadVotesNo(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        // Matches nothing, so removes nothing: only what it read conflicts.
        ok(transaction.mutations().delete(id(value -> value == 5), null));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(5)));
        final var error = failsWith(transaction.participant(FILESYSTEM).prepare(), Kind.CONFLICT);
        assertEquals("Transaction tx1 aborted: a commit added a row this mutation would have read since the "
                + "transaction read " + root, error.message());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testADisjointCommitDoesNotConflict(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(3)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.commit());
        assertEquals(List.of(0L, 1L, 2L), versions(storage, root));
        assertEquals(List.of(1L, 2L, 3L), live(storage, root));
        assertTrue(info(storage, root, 2).contains("\"isBlindAppend\":true"));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAMissingStagedFileVotesNo(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        ok(storage.delete(transaction.pin().written().getFirst()));
        failsWith(transaction.participant(FILESYSTEM).prepare(), Kind.MISSING);
        assertEquals(List.of(0L), versions(storage, root));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAbortDeletesTheStagedFiles(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.abort());
        assertEquals(List.of(0L), versions(storage, root));
        for (final var file : transaction.pin().written()) {
            assertFalse(exists(storage, file));
        }
        // So does an abort without a prepare.
        final var other = Ledger.of(storage, table(storage, ok(stores.root(name).child("u")), 1));
        ok(other.mutations().insert(rows(2)));
        ok(other.participant(FILESYSTEM).abort());
        assertFalse(exists(storage, other.pin().written().getFirst()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testAParticipantCommitsThroughEachCoordinator(final String kind) {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var coordinator = switch (kind) {
            case "filesystem" -> FILESYSTEM;
            case "locked" -> DeltaCoordinator.locked(FILESYSTEM, null);
            default -> DeltaCoordinator.catalog(new LocalCatalog(Location.file(directory.resolve("registry.json")
                    .toString())), FILESYSTEM);
        };
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(coordinator);
        ok(participant.prepare());
        assertEquals(List.of(0L), versions(storage, root));
        ok(participant.commit());
        ok(participant.commit());
        assertEquals(List.of(0L, 1L), versions(storage, root));
        final var first = info(storage, root, 1);
        assertTrue(first.contains("\"transaction\":\"tx1\""), first);
        assertTrue(first.contains("\"isBlindAppend\":true"), first);
    }

    @Test
    void testARebaseOverAnOutsideCommitPreparesTheNextVersion() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        // A writer outside the transaction takes the version the commit was prepared for.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(3)));
        failsWith(participant.commit(), Kind.CONFLICT);
        ok(participant.rebase());
        assertEquals(2L, participant.version());
        ok(participant.commit());
        assertEquals(List.of(0L, 1L, 2L), versions(storage, root));
        assertEquals(List.of(1L, 2L, 3L), live(storage, root));
        assertTrue(commit(storage, root, 2).contains("\"appId\":\"tx1\""));
        // The commit prepared first is staged no more.
        try (var entries = storage.list(ok(root.child("_delta_log")))) {
            assertTrue(entries.map(entry -> ok(entry).location().name()).noneMatch(file -> file.endsWith(".staged")));
        }
    }

    @Test
    void testARebaseThatConflictsKeepsTheFirstCommit() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().delete(id(value -> value == 5), null));
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        final var token = participant.record().get("token");
        // A writer outside the transaction adds the row the transaction's delete read.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(5)));
        failsWith(participant.commit(), Kind.CONFLICT);
        failsWith(participant.rebase(), Kind.CONFLICT);
        assertEquals(token, participant.record().get("token"));
        assertEquals(1L, participant.version());
    }

    @Test
    void testTheRecordNamesTheCoordinatorAndThePreparedWrite() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(DeltaCoordinator.locked(FILESYSTEM, null));
        assertEquals(Map.of("key", root.toString(), "kind", "delta", "backend",
                Coordinators.describe(DeltaCoordinator.locked(FILESYSTEM, null))), participant.record());
        ok(participant.prepare());
        assertEquals("tx1", ((Map<?, ?>) participant.record().get("token")).get("id"));
        ok(participant.abort());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> token(final DeltaParticipant participant) {
        return (Map<String, Object>) participant.record().get("token");
    }

    @Test
    void testAResolvedCommitLandsOverAnOutsideCommit() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.release());
        final var token = token(participant);
        // A writer outside the transaction takes the version the commit was prepared for.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(3)));
        final var log = new DeltaLog(storage, root);
        final var resolved = ok(DeltaParticipant.resolved(storage, root, FILESYSTEM, "tx1",
                ok(FILESYSTEM.resume(log, token)))).orElseThrow();
        ok(resolved.prepare());
        ok(resolved.commit());
        assertEquals(List.of(0L, 1L, 2L), versions(storage, root));
        assertEquals(List.of(1L, 2L, 3L), live(storage, root));
        final var text = commit(storage, root, 2);
        assertTrue(text.contains("\"appId\":\"tx1\""), text);
        assertEquals(1, text.lines().filter(line -> line.contains("\"txn\"")).count(), text);
    }

    @Test
    void testAResolvedCommitDoesNotRunTheConflictRule() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().delete(id(value -> value == 1), null));
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.release());
        final var token = token(participant);
        // A writer outside the transaction removes the file the transaction removes.
        ok(new DeltaMutations(storage, root, DeltaOptions.defaults()).delete(id(value -> value == 1), null));
        // The decision was to commit: the conflict rule is not run again.
        final var resolved = ok(DeltaParticipant.resolved(storage, root, FILESYSTEM, "tx1",
                ok(FILESYSTEM.resume(new DeltaLog(storage, root), token)))).orElseThrow();
        ok(resolved.prepare());
        ok(resolved.commit());
        assertEquals(List.of(2L), live(storage, root));
    }

    @Test
    void testACommitTheTableAlreadyHoldsResolvesToNothing() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), 1);
        final var transaction = Ledger.of(storage, root);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        final var token = token(participant);
        // Another transaction's commit since does not count.
        ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, root, rows(3)));
        final var other = Ledger.of(storage, root);
        ok(other.mutations().insert(rows(4)));
        final var them = DeltaParticipant.of(other.pin(), storage, root, FILESYSTEM, "tx2");
        ok(them.prepare());
        ok(them.commit());
        final var resumed = ok(FILESYSTEM.resume(new DeltaLog(storage, root), token));
        assertTrue(ok(DeltaParticipant.resolved(storage, root, FILESYSTEM, "tx1", resumed)).isPresent());
        // Its own does.
        ok(participant.rebase());
        ok(participant.commit());
        assertTrue(ok(DeltaParticipant.resolved(storage, root, FILESYSTEM, "tx1", resumed)).isEmpty());
    }
}
