package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.s3.LiveStores;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * The storage conformance suite, and confinement. {@link Contract} runs against every store: each nested class
 * supplies one (memory, local and the first live S3 store).
 */
class StorageTests {

    private final MemoryStorage memory = new MemoryStorage();
    private final Location table = Location.parse("mem://n/t").value();

    static byte[] bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static Location parsed(final String text) {
        return Location.parse(text).value();
    }

    @Test
    void testConfinedReturnsALocationInsideTheRoot() {
        assertEquals(parsed("mem://n/t/x"), Storage.confined(memory, table, parsed("mem://n/t/x"), "x", false).value());
    }

    // confined

    @Test
    void testConfinedDeniesALocationOutsideTheRoot() {
        assertEquals(Kind.DENIED, Storage.confined(memory, table, parsed("mem://n/u/x"), "x", false).error().kind());
        assertEquals(Kind.DENIED, Storage.confined(memory, table, parsed("s3://n/t/x"), "x", false).error().kind());
        assertEquals(Kind.DENIED, Storage.confined(memory, table, null, "x", false).error().kind());
    }

    @Test
    void testWithExternalLocationsAnotherStorageIsUnsupported() {
        assertEquals(parsed("mem://n/u/x"), Storage.confined(memory, table, parsed("mem://n/u/x"), "x", true).value());
        assertEquals(Kind.UNSUPPORTED,
                Storage.confined(memory, table, parsed("s3://n/t/x"), "x", true).error().kind());
    }

    @Test
    void testAnEntryIsWritten() {
        final var location = parsed("mem://n/t/x");
        assertEquals("mem://n/t/x (3 bytes)", Entry.object(location, 3, Instant.EPOCH).toString());
        assertEquals("mem://n/t/x/", Entry.directory(location, Instant.EPOCH).toString());
    }

    /**
     * The conformance suite. A subclass gives each test a fresh, empty {@link #root} in its {@link #storage}.
     */
    public abstract static class Contract {

        /**
         * The storage under test.
         *
         * @return the storage
         */
        protected abstract Storage storage();

        /**
         * A fresh, empty location within {@link #storage} for this test.
         *
         * @return the root
         */
        protected abstract Location root();

        Location at(final String name) {
            return root().child(name).value();
        }

        void put(final String name, final String text) {
            final var output = storage().create(at(name)).value();
            assertTrue(output.write(bytes(text)).ok());
            assertTrue(output.commit().ok());
        }

        String get(final String name) {
            try (var input = storage().open(at(name)).value()) {
                return new String(input.read(0, (int) input.length()).value(), StandardCharsets.UTF_8);
            }
        }

        Set<String> names(final Location prefix, final boolean recursive) {
            try (var entries = storage().list(prefix, recursive)) {
                return entries.map(Result::value)
                        .map(entry -> root().within(entry.location()).orElseThrow() + (entry.directory() ? "/" : ""))
                        .collect(Collectors.toSet());
            }
        }

        @Test
        void testACreatedObjectReadsBackWithItsLength() {
            put("a.bin", "hello world");
            try (var input = storage().open(at("a.bin")).value()) {
                assertEquals(11, input.length());
                assertEquals("world", new String(input.read(6, 5).value(), StandardCharsets.UTF_8));
            }
        }

        @Test
        void testAReadAtTheEndIsEmptyAndPastTheEndIsTruncated() {
            put("a.bin", "hello");
            try (var input = storage().open(at("a.bin")).value()) {
                assertEquals(0, input.read(5, 10).value().length);
                assertEquals("lo", new String(input.read(3, 10).value(), StandardCharsets.UTF_8));
            }
        }

        @Test
        void testAReadBeforeTheStartOrAfterTheEndIsInvalid() {
            put("a.bin", "hello");
            try (var input = storage().open(at("a.bin")).value()) {
                assertEquals(Kind.INVALID, input.read(-1, 2).error().kind());
                assertEquals(Kind.INVALID, input.read(6, 1).error().kind());
                assertEquals(Kind.INVALID, input.read(0, -1).error().kind());
            }
        }

        @Test
        void testConcurrentReadsReturnTheirOwnRanges() throws Exception {
            final var text = new StringBuilder();
            for (var i = 0; i < 1000; i++) {
                text.append(i % 10);
            }
            put("a.bin", text.toString());
            try (var input = storage().open(at("a.bin")).value();
                    var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var reads = new ArrayList<Future<byte[]>>();
                for (var offset = 0; offset < 1000; offset += 100) {
                    final var start = offset;
                    reads.add(executor.submit(() -> input.read(start, 100).value()));
                }
                final var joined = new StringBuilder();
                for (final var read : reads) {
                    joined.append(new String(read.get(), StandardCharsets.UTF_8));
                }
                assertEquals(text.toString(), joined.toString());
            }
        }

        @Test
        void testStreamReturnsTheBytesFromAnOffsetToTheEnd() {
            put("a.bin", "x".repeat(200000));
            try (var input = storage().open(at("a.bin")).value()) {
                try (var whole = input.stream()) {
                    assertEquals(200000, whole.mapToLong(chunk -> chunk.value().length).sum());
                }
                try (var tail = input.stream(199990)) {
                    assertEquals(10, tail.mapToLong(chunk -> chunk.value().length).sum());
                }
            }
        }

        @Test
        void testOpeningAMissingObjectIsMissing() {
            assertEquals(Kind.MISSING, storage().open(at("none")).error().kind());
        }

        @Test
        void testAWriteIsNotVisibleUntilCommit() {
            final var output = storage().create(at("a.bin")).value();
            assertTrue(output.write(bytes("partial")).ok());
            assertEquals(Optional.empty(), storage().stat(at("a.bin")).value());
            assertEquals(7, output.position());
            assertTrue(output.commit().ok());
            assertEquals(7, storage().stat(at("a.bin")).value().orElseThrow().size());
        }

        @Test
        void testCreateReplacesAnExistingObjectOnCommit() {
            put("a.bin", "old");
            put("a.bin", "newer");
            assertEquals("newer", get("a.bin"));
        }

        @Test
        void testAnAbortedWriteLeavesThePreviousObjectIntact() {
            put("a.bin", "old");
            final var output = storage().create(at("a.bin")).value();
            assertTrue(output.write(bytes("new")).ok());
            output.abort();
            assertEquals("old", get("a.bin"));
        }

        @Test
        void testAnAbortedFirstWriteLeavesNothingBehind() {
            final var output = storage().create(at("a.bin")).value();
            assertTrue(output.write(bytes("new")).ok());
            output.abort();
            assertEquals(Optional.empty(), storage().stat(at("a.bin")).value());
            assertEquals(Set.of(), names(root(), true));
        }

        /**
         * Close abandons a write that was not committed; only commit publishes.
         */
        @Test
        void testCloseAbortsAPendingWrite() {
            try (var output = storage().create(at("a.bin")).value()) {
                assertTrue(output.write(bytes("closed")).ok());
            }
            assertEquals(Optional.empty(), storage().stat(at("a.bin")).value());
            assertEquals(Set.of(), names(root(), true));
        }

        /**
         * A close after an abort fails, and publishes nothing.
         */
        @Test
        void testACloseAfterAnAbortFails() {
            final var output = storage().create(at("f")).value();
            assertTrue(output.write(bytes("ab")).ok());
            output.abort();
            final var closed = output.commit();
            assertEquals(Kind.INVALID, closed.error().kind());
            assertEquals("Close after abort: " + at("f"), closed.error().message());
            assertEquals(Optional.empty(), storage().stat(at("f")).value());
        }

        @Test
        void testCloseAfterCommitOrAbortDoesNothing() {
            try (var output = storage().create(at("a.bin")).value()) {
                assertTrue(output.write(bytes("one")).ok());
                assertTrue(output.commit().ok());
            }
            assertEquals("one", get("a.bin"));
            try (var output = storage().create(at("b.bin")).value()) {
                assertTrue(output.write(bytes("two")).ok());
                output.abort();
            }
            assertEquals(Optional.empty(), storage().stat(at("b.bin")).value());
        }

        /**
         * A throw inside try-with-resources publishes nothing and leaves nothing.
         */
        @Test
        void testCloseAfterTheCallerThrowsPublishesNothing() {
            assertThrows(IllegalStateException.class, () -> {
                try (var output = storage().create(at("a.bin")).value()) {
                    assertTrue(output.write(bytes("head")).ok());
                    throw new IllegalStateException("the caller failed");
                }
            });
            assertEquals(Optional.empty(), storage().stat(at("a.bin")).value());
            assertEquals(Set.of(), names(root(), true));
        }

        @Test
        void testAWriteAfterCommitIsInvalid() {
            final var output = storage().create(at("a.bin")).value();
            assertTrue(output.commit().ok());
            assertEquals(Kind.INVALID, output.write(bytes("late")).error().kind());
            assertTrue(output.commit().ok());
        }

        @Test
        void testPublishCreatesAnAbsentObject() {
            assertTrue(storage().publish(at("log/0.json"), bytes("{}")).ok());
            assertEquals("{}", get("log/0.json"));
        }

        @Test
        void testTheCallerChangingItsBytesAfterwardsDoesNotChangeTheObject() {
            final var content = bytes("first");
            assertTrue(storage().publish(at("log/0.json"), content).ok());
            content[0] = 'F';
            final var written = bytes("second");
            final var output = storage().create(at("a.bin")).value();
            assertTrue(output.write(written).ok());
            written[0] = 'S';
            assertTrue(output.commit().ok());
            assertEquals("first", get("log/0.json"));
            assertEquals("second", get("a.bin"));
        }

        @Test
        void testPublishOfAnExistingObjectConflictsAndKeepsIt() {
            assertTrue(storage().publish(at("log/0.json"), bytes("first")).ok());
            assertEquals(Kind.CONFLICT, storage().publish(at("log/0.json"), bytes("second")).error().kind());
            assertEquals("first", get("log/0.json"));
        }

        @Test
        void testPublishOverAnEmptyObjectConflictsAndKeepsIt() {
            final var output = storage().create(at("empty")).value();
            assertTrue(output.commit().ok());
            assertEquals(Kind.CONFLICT, storage().publish(at("empty"), bytes("x")).error().kind());
            assertEquals("", get("empty"));
        }

        @Test
        void testAnEmptyPublishCreatesAnEmptyObject() {
            assertTrue(storage().publish(at("empty"), new byte[0]).ok());
            assertEquals(0, storage().stat(at("empty")).value().orElseThrow().size());
            assertEquals(Kind.CONFLICT, storage().publish(at("empty"), new byte[0]).error().kind());
        }

        @Test
        void testConcurrentPublishesOfOneLocationExactlyOneWins() throws Exception {
            final var start = new CountDownLatch(1);
            final var results = new ArrayList<Future<Result<Void, ErrorDetails>>>();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                for (var i = 0; i < 8; i++) {
                    final var content = bytes("writer " + i);
                    results.add(executor.submit(() -> {
                        start.await();
                        return storage().publish(at("log/0.json"), content);
                    }));
                }
                start.countDown();
            }
            var wins = 0;
            for (final var result : results) {
                switch (result.get()) {
                    case Ok<Void, ErrorDetails> ignored -> wins++;
                    case Err<Void, ErrorDetails>(var error) -> assertEquals(Kind.CONFLICT, error.kind());
                }
            }
            assertEquals(1, wins);
            assertTrue(get("log/0.json").startsWith("writer "));
        }

        @Test
        void testAFlatListingShowsChildrenAndCommonPrefixes() {
            put("a.bin", "a");
            put("d/b.bin", "b");
            put("d/e/c.bin", "c");
            assertEquals(Set.of("a.bin", "d/"), names(root(), false));
            assertEquals(Set.of("d/b.bin", "d/e/"), names(at("d"), false));
        }

        @Test
        void testARecursiveListingShowsEveryObjectAndNoPrefixes() {
            put("a.bin", "a");
            put("d/b.bin", "b");
            put("d/e/c.bin", "c");
            assertEquals(Set.of("a.bin", "d/b.bin", "d/e/c.bin"), names(root(), true));
        }

        @Test
        void testListingAMissingPrefixListsNothing() {
            assertEquals(Set.of(), names(at("none"), false));
            assertEquals(Set.of(), names(at("none"), true));
        }

        @Test
        void testAListingDoesNotMatchASiblingSharingANamePrefix() {
            put("d/a.bin", "a");
            put("dd/b.bin", "b");
            assertEquals(Set.of("d/a.bin"), names(at("d"), true));
        }

        @Test
        void testStatReportsTheSizeAndEmptyWhenAbsent() {
            put("a.bin", "abc");
            assertEquals(3, storage().stat(at("a.bin")).value().orElseThrow().size());
            assertEquals(Optional.empty(), storage().stat(at("none")).value());
        }

        @Test
        void testDeleteRemovesAnObjectAndIsIdempotent() {
            put("a.bin", "abc");
            assertTrue(storage().delete(at("a.bin")).ok());
            assertEquals(Optional.empty(), storage().stat(at("a.bin")).value());
            assertTrue(storage().delete(at("a.bin")).ok());
        }

        @Test
        void testConfineAcceptsALocationInsideTheRoot() {
            put("t/a.bin", "a");
            assertEquals("a.bin", storage().confine(at("t"), at("t/a.bin")).value().name());
        }

        @Test
        void testConfineDeniesALocationOutsideTheRoot() {
            put("u/a.bin", "a");
            assertEquals(Kind.DENIED, storage().confine(at("t"), at("u/a.bin")).error().kind());
        }

        @Test
        void testALocationOfAnotherSchemeIsInvalid() {
            final var foreign = Location.parse(storage().scheme().equals("mem") ? "s3://b/k" : "mem://b/k").value();
            assertEquals(Kind.INVALID, storage().open(foreign).error().kind());
            assertEquals(Kind.INVALID, storage().stat(foreign).error().kind());
        }
    }

    @Nested
    class MemoryTests extends Contract {

        private final MemoryStorage storage = new MemoryStorage();

        @Override
        protected Storage storage() {
            return storage;
        }

        @Override
        protected Location root() {
            return Location.parse("mem://test/root").value();
        }
    }

    @Nested
    class LocalTests extends Contract {

        private final LocalStorage storage = new LocalStorage();
        private Path directory;

        @BeforeEach
        void setup() throws IOException {
            directory = Files.createTempDirectory("storage_").toRealPath();
        }

        @AfterEach
        void teardown() throws IOException {
            Directories.delete(directory);
        }

        @Override
        protected Storage storage() {
            return storage;
        }

        @Override
        protected Location root() {
            return Location.file(directory.resolve("root").toString());
        }
    }

    /**
     * The contract over a configured S3 store: the first store {@link LiveStores#names} gives, a fresh root each
     * test, emptied after it; skipped with a help text when there is none.
     */
    @Nested
    @Tag("s3")
    class S3Tests extends Contract {

        private LiveStores.Live store;
        private Location root;

        @BeforeEach
        void setup() {
            final var names = LiveStores.names();
            assumeFalse(names.isEmpty(), LiveStores.HELP);
            store = LiveStores.store(names.getFirst());
            root = store.fresh();
        }

        @AfterEach
        void teardown() {
            if (root != null) {
                LiveStores.empty(store.storage(), root);
            }
        }

        @Override
        protected Storage storage() {
            return store.storage();
        }

        @Override
        protected Location root() {
            return root;
        }
    }
}
