package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-phase writes in {@link Storage}: nothing is visible at the target until the prepared write commits.
 */
class PreparedTests {

    @RegisterExtension
    final Stores stores = new Stores();

    private static String content(final Storage storage, final Location location) {
        if (storage.stat(location).value().isEmpty()) {
            return null;
        }
        try (var input = storage.open(location).value()) {
            return new String(input.read(0, (int) input.length()).value(), StandardCharsets.UTF_8);
        }
    }

    private static Prepared prepared(final Storage storage, final Location target, final String text,
            final boolean exclusive, final String id) {
        try (var pending = storage.prepare(target, id, exclusive).value()) {
            assertTrue(pending.write(text.getBytes(StandardCharsets.UTF_8)).ok());
            return pending.stage().value();
        }
    }

    private static void put(final Storage storage, final Location target, final String text) {
        try (var output = storage.create(target).value()) {
            assertTrue(output.write(text.getBytes(StandardCharsets.UTF_8)).ok());
            assertTrue(output.commit().ok());
        }
    }

    private static Path real(final Path path) {
        try {
            return path.toRealPath();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static List<Object[]> forms() {
        final var forms = new ArrayList<Object[]>();
        Stores.names().forEach(name -> {
            forms.add(new Object[]{name, true});
            forms.add(new Object[]{name, false});
        });
        return forms;
    }

    private Location target(final String name) {
        return stores.root(name).child("dir").value().child("t.json").value();
    }

    @ParameterizedTest
    @MethodSource("forms")
    void testNothingIsVisibleUntilCommit(final String name, final boolean exclusive) {
        final var storage = stores.storage(name);
        final var target = target(name);
        final var write = prepared(storage, target, "new", exclusive, "tx1");
        assertNull(content(storage, target));
        assertEquals(".t.json.tx1.staged", write.staged().name());
        assertEquals(target.parent(), write.staged().parent());
        assertEquals("new", content(storage, write.staged()));
        assertFalse(write.committed().value());
        assertTrue(write.commit().ok(), () -> write.commit().error().toString());
        assertEquals("new", content(storage, target));
        assertNull(content(storage, write.staged()));
        assertTrue(write.committed().value());
        // Again is Ok, and changes nothing.
        assertTrue(write.commit().ok());
        assertEquals("new", content(storage, target));
    }

    @ParameterizedTest
    @MethodSource("forms")
    void testAbortLeavesTheTarget(final String name, final boolean exclusive) {
        final var storage = stores.storage(name);
        final var target = target(name);
        if (!exclusive) {
            put(storage, target, "old");
        }
        final var write = prepared(storage, target, "new", exclusive, "tx1");
        assertTrue(write.abort().ok());
        assertTrue(write.abort().ok());
        assertEquals(exclusive ? null : "old", content(storage, target));
        assertNull(content(storage, write.staged()));
        assertFalse(write.committed().value());
        assertEquals(Kind.MISSING, write.commit().error().kind());
    }

    @ParameterizedTest
    @MethodSource("forms")
    void testAWriteResumesFromItsToken(final String name, final boolean exclusive) {
        final var storage = stores.storage(name);
        final var target = target(name);
        final var write = prepared(storage, target, "new", exclusive, "tx1");
        @SuppressWarnings("unchecked")
        final var token = (Map<String, Object>) JSON.parse(JSON.write(write.token())).value();
        final var resumed = storage.resume(token).value();
        assertEquals(target, resumed.location());
        assertFalse(resumed.committed().value());
        assertTrue(resumed.commit().ok());
        assertEquals("new", content(storage, target));
        assertTrue(storage.resume(token).value().committed().value());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAReplacingCommitReplacesTheTargetWhole(final String name) {
        final var storage = stores.storage(name);
        final var target = target(name);
        put(storage, target, "old and longer");
        final var write = prepared(storage, target, "new", false, "tx1");
        assertTrue(write.commit().ok());
        assertEquals("new", content(storage, target));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnExclusiveCommitOntoATakenTargetIsAConflict(final String name) {
        final var storage = stores.storage(name);
        final var target = target(name);
        final var write = prepared(storage, target, "new", true, "tx1");
        put(storage, target, "other");
        assertEquals(Kind.CONFLICT, write.commit().error().kind());
        assertEquals("other", content(storage, target));
        assertFalse(write.committed().value());
        // The staged object stays until the write is aborted.
        assertEquals("new", content(storage, write.staged()));
        assertTrue(write.abort().ok());
        assertNull(content(storage, write.staged()));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnExclusiveCommitOntoItsOwnTargetIsOk(final String name) {
        // A commit that moved the object into place and stopped before it deleted the staged one.
        final var storage = stores.storage(name);
        final var target = target(name);
        final var write = prepared(storage, target, "new", true, "tx1");
        assertTrue(storage.publish(target, "new".getBytes(StandardCharsets.UTF_8)).ok());
        assertTrue(write.committed().value());
        assertTrue(write.commit().ok());
        assertNull(content(storage, write.staged()));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAStagedObjectThatChangedIsCorrupt(final String name) {
        final var storage = stores.storage(name);
        final var target = target(name);
        final var write = prepared(storage, target, "new", true, "tx1");
        put(storage, write.staged(), "changed");
        assertEquals(Kind.CORRUPT, write.commit().error().kind());
        assertNull(content(storage, target));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testTwoTransactionsStageApart(final String name) {
        final var storage = stores.storage(name);
        final var target = target(name);
        final var one = prepared(storage, target, "one", true, "a");
        final var two = prepared(storage, target, "two", true, "b");
        assertNotEquals(one.staged(), two.staged());
        assertTrue(one.commit().ok());
        assertEquals(Kind.CONFLICT, two.commit().error().kind());
        assertEquals("one", content(storage, target));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAnIdThatIsNoNameIsInvalid(final String name) {
        assertEquals(Kind.INVALID, stores.storage(name).prepare(target(name), "a/b", false).error().kind());
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testATokenOfAnotherStoreIsInvalid(final String name) {
        final var storage = stores.storage(name);
        final var write = prepared(storage, target(name), "new", false, "tx1");
        final var token = new LinkedHashMap<>(write.token());
        token.put("location", "other://x/y");
        assertEquals(Kind.INVALID, storage.resume(token).error().kind());
        assertEquals(Kind.INVALID, storage.resume(Map.of("id", "tx1")).error().kind());
    }

    @Nested
    class Local {

        @TempDir
        Path directory;

        @Test
        void testAReplacingCommitRenamesTheStagedFileAndSyncsItsDirectory() throws IOException {
            final var synced = new ArrayList<Path>();
            final var storage = new LocalStorage(null, true, synced::add);
            final var target = Location.file(directory.resolve("t.json").toString());
            put(storage, target, "old");
            final var write = prepared(storage, target, "new", false, "tx1");
            final var key = Files.readAttributes(Path.of(write.staged().path()), BasicFileAttributes.class).fileKey();
            synced.clear();
            assertTrue(write.commit().ok());
            assertEquals(key, Files.readAttributes(Path.of(target.path()), BasicFileAttributes.class).fileKey());
            assertEquals(List.of(directory.toRealPath()), synced.stream().map(PreparedTests::real).toList());
            assertEquals("new", content(storage, target));
        }
    }

    @Nested
    class Lost {

        private final Location target = Location.parse("mem://lake/t.json").value();

        private MemoryStorage storage(final boolean applied) {
            return new MemoryStorage((operation, location) -> operation == Fault.Operation.PUBLISH
                    && location.equals(target)
                            ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.INDETERMINATE, "reply lost"),
                                    applied))
                            : Optional.empty());
        }

        @Test
        void testALostCommitReplyIsResolvedByTheTarget() {
            final var storage = storage(true);
            final var write = prepared(storage, target, "new", true, "tx1");
            assertTrue(write.commit().ok());
            assertTrue(write.committed().value());
        }

        @Test
        void testALostCommitThatDidNotLandIsIndeterminate() {
            final var storage = storage(false);
            final var write = prepared(storage, target, "new", true, "tx1");
            assertEquals(Kind.INDETERMINATE, write.commit().error().kind());
            assertFalse(write.committed().value());
        }
    }
}
