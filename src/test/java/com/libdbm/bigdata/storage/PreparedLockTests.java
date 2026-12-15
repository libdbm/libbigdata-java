package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Commits;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The OS file lock a prepared write holds from its prepare to its commit or abort, ported from the Dart library's
 * {@code commits_test.dart}.
 */
@Timeout(20)
class PreparedLockTests {

    private static final ErrorDetails UNSUPPORTED = new ErrorDetails(Kind.UNSUPPORTED, "not local");

    private Path directory;
    private Location lock;

    @BeforeEach
    void setup() throws IOException {
        directory = Files.createTempDirectory("held_").toRealPath();
        lock = Location.file(directory.resolve("table.lock").toString());
    }

    @AfterEach
    void teardown() throws IOException {
        Directories.delete(directory);
    }

    private Result<Long, ErrorDetails> locked() {
        return StorageInternals.access().lock(lock, Duration.ofMillis(100), () -> Result.ok(1L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"commit", "abort", "release"})
    void testAThrowingInnerStepReleasesTheLock(final String step) {
        final var prepared = Commits.held(new LocalStorage(), lock,
                () -> Result.ok(new Commits.Holding(new Throwing(lock), null, null, inner -> {
                    throw new IllegalStateException("release threw");
                }, null)), UNSUPPORTED, null).value();
        assertEquals(Kind.TIMEOUT, locked().error().kind());
        assertThrows(IllegalStateException.class, () -> {
            switch (step) {
                case "commit" -> prepared.commit();
                case "abort" -> prepared.abort();
                default -> ((Commits.Holding) prepared).release();
            }
        });
        assertEquals(1L, locked().value());
    }

    @Test
    void testAFailedCommitKeepsTheLockForRecovery() {
        final var prepared = Commits.held(new LocalStorage(), lock, () -> Result.ok(new Failing(lock)), UNSUPPORTED,
                null).value();
        assertEquals(Kind.IO, prepared.commit().error().kind());
        assertEquals(Kind.TIMEOUT, locked().error().kind());
        assertTrue(prepared.abort().ok());
        assertEquals(1L, locked().value());
    }

    @Test
    void testAPrepareThatFailsReleasesTheLock() {
        final var held = Commits.held(new LocalStorage(), lock,
                () -> Result.fail(Kind.CONFLICT, "no"), UNSUPPORTED, null);
        assertEquals(Kind.CONFLICT, held.error().kind());
        assertEquals(1L, locked().value());
    }

    @Test
    void testAStorageButLocalIsUnsupported() {
        assertEquals(UNSUPPORTED, Commits.held(new MemoryStorage(), lock, () -> Result.ok(new Failing(lock)),
                UNSUPPORTED, null).error());
    }

    /**
     * A prepared write whose every step throws.
     */
    private record Throwing(Location location) implements Prepared {

        @Override
        public Location staged() {
            return location;
        }

        @Override
        public Map<String, Object> token() {
            return Map.of();
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            throw new IllegalStateException("commit threw");
        }

        @Override
        public Result<Void, ErrorDetails> abort() {
            throw new IllegalStateException("abort threw");
        }

        @Override
        public Result<Boolean, ErrorDetails> committed() {
            throw new IllegalStateException("committed threw");
        }
    }

    /**
     * A prepared write whose commit fails and whose abort succeeds.
     */
    private record Failing(Location location) implements Prepared {

        @Override
        public Location staged() {
            return location;
        }

        @Override
        public Map<String, Object> token() {
            return Map.of();
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            return Result.fail(Kind.IO, "the commit failed");
        }

        @Override
        public Result<Void, ErrorDetails> abort() {
            return Result.ok(null);
        }

        @Override
        public Result<Boolean, ErrorDetails> committed() {
            return Result.ok(false);
        }
    }
}
