package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Ids;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * An engine's own spill directory, {@code <base>/libbigdata-session-<token>}, and the budget its spill files share.
 * Each engine spills only under its own session, so no engine's {@link #sweep} touches another live engine's files. The
 * session's {@code .live} marker is kept fresh by every spill write and read, so a sibling's sweep sees the session as
 * live; a session whose marker is missing or older than the {@link #TTL} is one a crashed process left, and the sweep
 * removes it.
 *
 * <p>The engine's session is carried as a {@link ScopedValue}, bound while a statement plans and executes. An
 * operator that may spill reads it with {@link #current} when it is built and keeps it, since a stream reads its
 * batches outside that scope.
 *
 * @param directory the session directory
 * @param budget    the cap on the session's live spill files
 */
public record Session(Path directory, SpillBudget budget) {

    /**
     * The prefix of a session directory's name. It does not contain the {@code spill-} prefix of spill files, so a
     * listing of leaked spill files does not match the session itself.
     */
    public static final String PREFIX = "libbigdata-session-";
    /**
     * The name of a session's live marker.
     */
    public static final String MARKER = ".live";
    /**
     * How old a session's marker may be before a sweep removes the session: one hour.
     */
    public static final Duration TTL = Duration.ofHours(1);
    private static final Logger LOGGER = LoggerFactory.getLogger(Session.class);
    private static final ScopedValue<Session> CURRENT = ScopedValue.newInstance();
    /**
     * The prefix of a session directory's name while it is made: a sweep never matches it.
     */
    private static final String STAGING = "libbigdata-staging-";
    /**
     * The least time between two refreshes of one session's marker, in nanoseconds: one second.
     */
    private static final long THROTTLE = 1_000_000_000L;
    /**
     * When each session's marker was last refreshed, by directory: a session's entry goes with it. Far below the
     * sweep's age limit of an hour, so a throttled session is never taken for an orphan.
     */
    private static final Map<Path, Long> TOUCHED = new ConcurrentHashMap<>();

    /**
     * Checks the components. Throws {@link NullPointerException} for a null one.
     *
     * @param directory the session directory
     * @param budget    the cap on the session's live spill files
     */
    public Session {
        Objects.requireNonNull(directory, "directory");
        Objects.requireNonNull(budget, "budget");
    }

    /**
     * Where an engine with no spill directory of its own keeps its sessions: {@code libbigdata-spill} under the
     * system temporary directory, a directory of its own so a sweep lists only this library's sessions.
     *
     * @return the directory
     */
    public static Path base() {
        return Path.of(System.getProperty("java.io.tmpdir"), "libbigdata-spill");
    }

    /**
     * Create a new session under {@code base}, with its live marker. The base is created when it does not exist. The
     * session is made under a staging name and renamed into place with its marker, so a sibling's concurrent sweep
     * never sees it without one (a sweep removes a staging directory only once it is older than its ttl, which only
     * a crash leaves behind).
     *
     * @param base   the directory sessions live under
     * @param budget the cap on the session's live spill files
     * @return the session, or an Err of kind IO when its directory cannot be created
     */
    public static Result<Session, ErrorDetails> open(final Path base, final SpillBudget budget) {
        final var token = Ids.token();
        final var directory = base.resolve(PREFIX + token);
        final var staging = base.resolve(STAGING + token);
        try {
            Files.createDirectories(staging);
            Files.write(staging.resolve(MARKER), new byte[0]);
            Files.move(staging, directory, StandardCopyOption.ATOMIC_MOVE);
        } catch (final IOException error) {
            try {
                delete(staging);
            } catch (final IOException | UncheckedIOException failure) {
                LOGGER.debug("Failed to remove the staged spill session {}", staging, failure);
            }
            return Result.fail(Kind.IO, "Failed to create spill session directory \"" + directory
                    + "\" (set spillDir to a writable location): " + error, error);
        }
        return Result.ok(new Session(directory, budget));
    }

    /**
     * The session in force.
     *
     * @return the session, or empty outside {@link #run}
     */
    public static Optional<Session> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * Refresh the live marker of the session holding spill files in {@code directory}, creating it, and the
     * directory, when they are missing: a sweep may have removed the session while it was idle, and without a marker
     * a session that spills again could be removed under a query. Best effort; a failure is logged.
     *
     * @param directory the directory of the spill files
     */
    public static void touch(final Path directory) {
        // At most once a second a session: every batch a spill adds calls this, and a refresh is a file system call.
        final var now = System.nanoTime();
        final var last = TOUCHED.get(directory);
        if (last != null && now - last < THROTTLE) {
            return;
        }
        TOUCHED.put(directory, now);
        final var marker = directory.resolve(MARKER);
        try {
            Files.setLastModifiedTime(marker, FileTime.from(Instant.now()));
        } catch (final NoSuchFileException missing) {
            try {
                Files.createDirectories(directory);
                Files.write(marker, new byte[0]);
            } catch (final IOException error) {
                LOGGER.debug("Failed to create the spill session marker {}", marker, error);
            }
        } catch (final IOException error) {
            LOGGER.debug("Failed to refresh the spill session marker {}", marker, error);
        }
    }

    /**
     * Remove the sessions under {@code base} that crashed processes left. A session goes when its marker is missing or
     * older than {@code ttl}, and a staging directory a crashed {@link #open} left when it is older than {@code ttl};
     * other entries are never touched. Best effort: a missing base, a racing writer or a directory that vanishes is
     * skipped, and a failure is logged.
     *
     * @param base the directory sessions live under
     * @param ttl  how old a marker may be
     */
    public static void sweep(final Path base, final Duration ttl) {
        // The base itself is never one of its own entries, so this keeps every session to the rules above.
        sweep(base, ttl, base);
    }

    private static void sweep(final Path base, final Duration ttl, final Path keep) {
        if (!Files.isDirectory(base)) {
            return;
        }
        final var now = Instant.now();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(base)) {
            for (final var entry : entries) {
                final var name = entry.getFileName().toString();
                final var staging = name.startsWith(STAGING);
                if (!staging && !name.startsWith(PREFIX) || !Files.isDirectory(entry) || entry.equals(keep)) {
                    continue;
                }
                try {
                    final var marker = entry.resolve(MARKER);
                    // A staging directory is renamed as soon as it has its marker, so only one a crash left is
                    // older than the ttl.
                    final var stale = staging ? Duration.between(Files.getLastModifiedTime(entry).toInstant(), now)
                            .compareTo(ttl) > 0 : !Files.exists(marker)
                                    || Duration.between(
                                            Files.getLastModifiedTime(marker).toInstant(), now).compareTo(ttl) > 0;
                    if (stale) {
                        delete(entry);
                        TOUCHED.remove(entry);
                    }
                } catch (final IOException | UncheckedIOException error) {
                    LOGGER.debug("Skipped spill session {} in the sweep", entry, error);
                }
            }
        } catch (final IOException | UncheckedIOException error) {
            LOGGER.debug("Failed to sweep spill sessions under {}", base, error);
        }
    }

    /**
     * {@link #sweep} {@code base} with the {@link #TTL} on a virtual thread, for a caller with no session of its own.
     *
     * @param base the directory sessions live under
     * @return the thread, started
     */
    public static Thread sweeper(final Path base) {
        return Thread.startVirtualThread(() -> sweep(base, TTL));
    }

    /**
     * Delete {@code path} and everything under it; a path already gone is skipped.
     */
    private static void delete(final Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (var paths = Files.walk(path)) {
            for (final var item : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(item);
            }
        } catch (final NoSuchFileException missing) {
            LOGGER.debug("Spill session {} was removed concurrently", path, missing);
        }
    }

    /**
     * Remove the session directory and anything left in it. A directory already removed, by a sibling's sweep, is
     * not a failure.
     *
     * @return Ok, or an Err of kind IO when the directory cannot be removed
     */
    public Result<Void, ErrorDetails> remove() {
        TOUCHED.remove(directory);
        try {
            delete(directory);
            return Result.ok(null);
        } catch (final IOException | UncheckedIOException error) {
            return Result.fail(Kind.IO, "Failed to remove spill session directory \"" + directory + "\": " + error,
                    error);
        }
    }

    /**
     * Run {@code body} with this session in force for the operators it builds and runs.
     *
     * @param <T>  the body's result type
     * @param body the work to run
     * @return what {@code body} returns
     */
    public <T> T run(final Supplier<T> body) {
        return ScopedValue.where(CURRENT, this).call(body::get);
    }

    /**
     * {@link #sweep} the directory this session lives under with the {@link #TTL} on a virtual thread, so it never
     * holds up the caller. This session is kept whatever its marker: it is live, and a caller (or test) that removes
     * its marker would otherwise race the sweep.
     *
     * @return the thread, started
     */
    public Thread sweeper() {
        return Thread.startVirtualThread(() -> sweep(directory.getParent(), TTL, directory));
    }
}
