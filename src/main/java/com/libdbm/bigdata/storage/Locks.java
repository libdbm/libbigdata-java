package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Durations;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Exclusive locks on local lock files, for serializing commits. Each lock is an OS file lock, which excludes other
 * processes on a filesystem that honors it, held under a per-file lock within this JVM, which excludes the other
 * threads of this process (the JVM refuses a second OS lock on a file it already locks). Paths are keyed by their
 * canonical form, so two paths to one file through a symlink share a lock. Locks are not reentrant.
 */
final class Locks {

    /**
     * One permit per canonical lock path; entries are kept, one per lock file a process uses.
     */
    private static final ConcurrentHashMap<Path, Semaphore> HELD = new ConcurrentHashMap<>();

    private Locks() {
    }

    /**
     * Runs {@code body} holding the exclusive lock on {@code location} (created if absent).
     *
     * @param location the lock file
     * @param timeout  how long to wait for the lock in all; null to wait as long as it takes
     * @param body     what to run while holding the lock
     * @param <T>      the body's value type
     * @return what {@code body} returns, or an Err of kind TIMEOUT when the lock was not acquired in time, or of kind
     * IO when the lock file cannot be opened or locked
     */
    static <T> Result<T, ErrorDetails> lock(final Location location, final Duration timeout,
                                            final Supplier<Result<T, ErrorDetails>> body) {
        if (!location.scheme().equals("file")) {
            return Result.fail(Kind.INVALID, "Location " + location + " is not served by file storage");
        }
        final var path = Path.of(location.path());
        final Path key;
        try {
            key = LocalStorage.canonical(path);
        } catch (final IOException error) {
            return Result.err(LocalStorage.map(error, location));
        }
        final var deadline = timeout == null ? 0 : System.nanoTime() + Durations.nanos(timeout);
        final var permit = HELD.computeIfAbsent(key, ignored -> new Semaphore(1, true));
        try {
            if (timeout == null) {
                permit.acquire();
            } else if (!permit.tryAcquire(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                return Result.fail(Kind.TIMEOUT, "Timed out waiting for another holder of \"" + location
                        + "\" in this process", timeout);
            }
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return Result.fail(Kind.TIMEOUT, "Interrupted waiting for the lock on \"" + location + "\"", error);
        }
        try {
            final var parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            // Opened without truncating: locking is on the handle, independent of the content.
            try (var channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                final var acquired = acquire(channel, location, timeout, deadline);
                if (!(acquired instanceof Ok<FileLock, ErrorDetails>(var held))) {
                    return acquired.cast();
                }
                try {
                    return body.get();
                } finally {
                    held.release();
                }
            }
        } catch (final IOException error) {
            return Result.err(LocalStorage.map(error, location));
        } finally {
            permit.release();
        }
    }

    /**
     * The OS lock on {@code channel}: waited for without a timeout; with one, tried with jittered backoff until the
     * deadline, so a hung or orphaned holder (a crashed pod on NFS) fails loud instead of stranding the caller.
     */
    private static Result<FileLock, ErrorDetails> acquire(final FileChannel channel, final Location location,
                                                          final Duration timeout, final long deadline) throws IOException {
        if (timeout == null) {
            return Result.ok(channel.lock());
        }
        final var random = new Random();
        for (var attempt = 0; ; attempt++) {
            final var held = channel.tryLock();
            if (held != null) {
                return Result.ok(held);
            }
            final var left = deadline - System.nanoTime();
            if (left <= 0) {
                return Result.fail(Kind.TIMEOUT, "Timed out acquiring the OS lock on \"" + location + "\"", timeout);
            }
            try {
                Thread.sleep(Duration.ofNanos(Math.min(Backoff.delay(attempt, random).toNanos(), left)));
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return Result.fail(Kind.TIMEOUT, "Interrupted waiting for the lock on \"" + location + "\"", error);
            }
        }
    }
}
