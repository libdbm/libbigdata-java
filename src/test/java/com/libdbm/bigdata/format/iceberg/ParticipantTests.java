package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.IcebergParticipant;
import com.libdbm.bigdata.format.iceberg.internal.Pin;
import com.libdbm.bigdata.format.iceberg.internal.Stager;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An Iceberg table as a participant of a transaction's two-phase commit ({@link IcebergParticipant}), ported from the
 * Dart library's {@code participant_test.dart}: a prepared commit is published only by its commit, one staged
 * snapshot per statement each naming the transaction; a commit since the pin that changes rows a statement read votes
 * no, and a disjoint one is rebased onto; a missing staged file votes no; an abort deletes what was staged; each
 * backend commits it; and a rebase prepares again over an outside commit.
 */
@Timeout(120)
class ParticipantTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    private static final IcebergBackend FILESYSTEM = IcebergBackend.filesystem();

    @RegisterExtension
    final Stores stores = new Stores();

    @TempDir
    Path directory;

    /**
     * A transaction's staged statements over one table, as an engine keeps them.
     */
    private record Ledger(Storage storage, Location root, Pin pin, IcebergMutations mutations) {

        static Ledger of(final Storage storage, final Location root, final IcebergBackend backend) {
            final var pin = new Pin(ok(backend.current(storage, root, false)).orElseThrow());
            return new Ledger(storage, root, pin, Stager.mutations(storage, root, DEFAULTS, pin));
        }

        IcebergParticipant participant(final IcebergBackend backend) {
            return IcebergParticipant.of(pin, storage, root, backend, DEFAULTS.toBuilder().backend(backend).build(),
                    "tx1");
        }
    }

    private static Location table(final Storage storage, final Location root, final IcebergBackend backend,
            final long... values) {
        ok(new IcebergWriter(DEFAULTS.toBuilder().backend(backend).build()).write(storage, root, rows(values)));
        return root;
    }

    private static void append(final Storage storage, final Location root, final IcebergBackend backend,
            final long... values) {
        table(storage, root, backend, values);
    }

    private static List<Long> live(final Storage storage, final Location root, final IcebergBackend backend) {
        return ok(new IcebergReader(DEFAULTS.toBuilder().backend(backend).build()).read(storage, root,
                ScanOptions.defaults())).rows().stream().map(row -> (Long) row.get("id")).sorted().toList();
    }

    private static IcebergMetadata head(final Storage storage, final Location root, final IcebergBackend backend) {
        return ok(backend.current(storage, root, false)).orElseThrow();
    }

    private static long version(final Storage storage, final Location root, final IcebergBackend backend) {
        return head(storage, root, backend).version();
    }

    private static List<Map<?, ?>> snapshots(final IcebergMetadata metadata) {
        return ((List<?>) metadata.json().get("snapshots")).stream().<Map<?, ?>>map(item -> (Map<?, ?>) item).toList();
    }

    private static List<String> names(final Storage storage, final Location root) {
        try (var entries = storage.list(ok(root.child("metadata")))) {
            return entries.map(entry -> ok(entry).location().name()).toList();
        }
    }

    private Location root(final String name) {
        return ok(stores.root(name).child("t"));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAPreparedParticipantPublishesNothing(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        final var start = version(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        ok(transaction.mutations().delete(ids(id -> id == 1), null));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        assertEquals(start, version(storage, root, FILESYSTEM));
        assertEquals(List.of(1L), live(storage, root, FILESYSTEM));
        assertFalse(ok(participant.committed()));
        ok(participant.commit());
        assertEquals(start + 1, version(storage, root, FILESYSTEM));
        assertTrue(ok(participant.committed()));
        // One staged snapshot per statement, as Iceberg's own transactions commit, each naming the transaction.
        final var current = head(storage, root, FILESYSTEM);
        final var pinned = transaction.pin().pinned().json();
        final var added = snapshots(current).subList(((List<?>) pinned.get("snapshots")).size(),
                snapshots(current).size());
        assertEquals(2, added.size());
        for (final var snapshot : added) {
            assertEquals("tx1", ((Map<?, ?>) snapshot.get("summary")).get("transaction"));
        }
        assertEquals(added.getLast().get("snapshot-id"), current.json().get("current-snapshot-id"));
        assertEquals(pinned.get("current-snapshot-id"), added.getFirst().get("parent-snapshot-id"));
        assertEquals(List.of(2L), live(storage, root, FILESYSTEM));
        // Again changes nothing.
        ok(participant.commit());
        assertEquals(start + 1, version(storage, root, FILESYSTEM));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAConflictingCommitVotesNo(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().delete(ids(id -> id == 5), null));
        append(storage, root, FILESYSTEM, 5);
        final var error = failsWith(transaction.participant(FILESYSTEM).prepare(), Kind.CONFLICT);
        assertEquals("Transaction tx1 aborted: " + root + " had a commit that changes rows the transaction read "
                + "since the transaction read it", error.message());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testADisjointCommitIsRebased(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().delete(ids(id -> id == 1), null));
        ok(transaction.mutations().insert(rows(2)));
        append(storage, root, FILESYSTEM, 3);
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.commit());
        assertEquals(List.of(2L, 3L), live(storage, root, FILESYSTEM));
        // The staged lists the rebased ones replace are gone.
        final var current = head(storage, root, FILESYSTEM);
        for (final var snapshot : snapshots(transaction.pin().metadata())) {
            final var list = (String) snapshot.get("manifest-list");
            if (snapshots(current).stream().noneMatch(kept -> list.equals(kept.get("manifest-list")))) {
                assertTrue(names(storage, root).stream().noneMatch(list::endsWith), list);
            }
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAMissingStagedFileVotesNo(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        ok(storage.delete(transaction.pin().written().getFirst()));
        failsWith(transaction.participant(FILESYSTEM).prepare(), Kind.MISSING);
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnAbortDeletesWhatWasStaged(final String name) {
        final var storage = stores.storage(name);
        final var root = table(storage, root(name), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        final var start = version(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.abort());
        for (final var file : transaction.pin().written()) {
            assertFalse(ok(storage.stat(file)).isPresent(), file.toString());
        }
        assertTrue(names(storage, root).stream().noneMatch(file -> file.endsWith(".staged")));
        assertEquals(start, version(storage, root, FILESYSTEM));
        assertEquals(List.of(1L), live(storage, root, FILESYSTEM));
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "locked", "catalog"})
    void testAParticipantCommitsThroughEachBackend(final String kind) {
        final var storage = new LocalStorage();
        final var backend = switch (kind) {
            case "filesystem" -> FILESYSTEM;
            case "locked" -> IcebergBackend.locked(null);
            default -> IcebergBackend.catalog(new LocalCatalog(Location.file(directory.resolve("registry.json")
                    .toString())));
        };
        final var root = table(storage, Location.file(directory.resolve("t").toString()), backend, 1);
        final var transaction = Ledger.of(storage, root, backend);
        final var start = version(storage, root, backend);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(backend);
        ok(participant.prepare());
        assertEquals(start, version(storage, root, backend));
        ok(participant.commit());
        ok(participant.commit());
        assertEquals(start + 1, version(storage, root, backend));
        assertEquals(List.of(1L, 2L), live(storage, root, backend));
    }

    @Test
    void testARebaseOverAnOutsideCommitPreparesTheNextVersion() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        final var start = version(storage, root, FILESYSTEM);
        // A writer outside the transaction takes the version the commit was prepared for.
        append(storage, root, FILESYSTEM, 3);
        failsWith(participant.commit(), Kind.CONFLICT);
        ok(participant.rebase());
        ok(participant.commit());
        assertEquals(start + 2, version(storage, root, FILESYSTEM));
        assertEquals(List.of(1L, 2L, 3L), live(storage, root, FILESYSTEM));
        assertTrue(names(storage, root).stream().noneMatch(file -> file.endsWith(".staged")));
    }

    @Test
    void testTheRecordNamesTheBackendAndThePreparedWrite() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        assertEquals(Map.of("key", root.toString(), "kind", "iceberg", "backend", Backends.describe(FILESYSTEM)),
                participant.record());
        ok(participant.prepare());
        final var token = (Map<?, ?>) participant.record().get("token");
        assertEquals(transaction.pin().pinned().file(), token.get("base"));
        assertEquals(version(storage, root, FILESYSTEM) + 1, ((Number) token.get("version")).longValue());
        ok(participant.abort());
    }

    /**
     * A transaction's commit prepared over the table at {@code name}, whose {@code write.metadata.previous-versions-max}
     * is {@code max}, then released, and a commit outside it that takes its version: the token its record keeps.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> blocked(final Storage storage, final Location root, final String max) {
        table(storage, root, FILESYSTEM, 1);
        WriterTests.edit(storage, root, json -> json.put("properties", Map.of("write.metadata.previous-versions-max",
                max)));
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.release());
        final var token = new HashMap<>((Map<String, Object>) participant.record().get("token"));
        assertEquals(transaction.pin().pinned().file(), token.get("base"));
        append(storage, root, FILESYSTEM, 3);
        return token;
    }

    private static Result<Optional<IcebergParticipant>, ErrorDetails> resolve(final Storage storage,
            final Location root, final Prepared prepared, final Map<String, Object> token) {
        return IcebergParticipant.resolved(storage, root, FILESYSTEM, DEFAULTS, "tx1", prepared, token);
    }

    @Test
    void testAResolvedCommitIsPinnedToItsBase() {
        final var storage = new LocalStorage();
        final var root = Location.file(directory.resolve("t").toString());
        final var token = blocked(storage, root, "0");
        final var prepared = ok(FILESYSTEM.resume(storage, root, token));
        // A token without a base, as one recorded before it was kept, is corrupt when the metadata-log names none
        // either.
        final var bare = new HashMap<>(token);
        bare.remove("base");
        failsWith(resolve(storage, root, prepared, bare), Kind.CORRUPT);
        final var resolved = ok(resolve(storage, root, prepared, token)).orElseThrow();
        ok(resolved.prepare());
        ok(resolved.commit());
        assertEquals(List.of(1L, 2L, 3L), live(storage, root, FILESYSTEM));
        // Once the table holds its snapshots, there is nothing to resolve.
        assertTrue(ok(resolve(storage, root, prepared, token)).isEmpty());
        // With a metadata-log, it resolves over its last entry.
        final var other = Location.file(directory.resolve("u").toString());
        final var legacy = blocked(storage, other, "100");
        legacy.remove("base");
        assertTrue(ok(resolve(storage, other, ok(FILESYSTEM.resume(storage, other, legacy)), legacy)).isPresent());
    }

    @Test
    void testAResolvedCommitDoesNotRunTheConflictRule() {
        final var storage = new LocalStorage();
        final var root = table(storage, Location.file(directory.resolve("t").toString()), FILESYSTEM, 1);
        final var transaction = Ledger.of(storage, root, FILESYSTEM);
        ok(transaction.mutations().delete(ids(id -> id == 5), null));
        ok(transaction.mutations().insert(rows(2)));
        final var participant = transaction.participant(FILESYSTEM);
        ok(participant.prepare());
        ok(participant.release());
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) participant.record().get("token");
        // A writer outside the transaction adds the row the transaction's delete read.
        append(storage, root, FILESYSTEM, 5);
        final var resolved = ok(resolve(storage, root, ok(FILESYSTEM.resume(storage, root, token)), token))
                .orElseThrow();
        ok(resolved.prepare());
        ok(resolved.commit());
        assertEquals(List.of(1L, 2L, 5L), live(storage, root, FILESYSTEM));
    }
}
