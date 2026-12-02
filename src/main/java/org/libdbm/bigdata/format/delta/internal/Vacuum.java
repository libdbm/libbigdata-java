package org.libdbm.bigdata.format.delta.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.delta.DeltaLog.Action;
import org.libdbm.bigdata.format.delta.DeltaLog.Add;
import org.libdbm.bigdata.format.delta.DeltaLog.Remove;
import org.libdbm.bigdata.format.delta.DeltaLog.Vector;
import org.libdbm.bigdata.format.delta.internal.Checkpoints.Checkpoint;
import org.libdbm.bigdata.storage.Entry;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The removal of crash-orphaned data files. A writer that died between writing its data files and committing them
 * leaves {@code part-*.parquet} and {@code deletion_vector_*.bin} files no version names; once older than the
 * retention, they are deleted. Any doubt keeps a file.
 */
public final class Vacuum {

    /**
     * How old an unreferenced data file must be to count as orphaned: Delta's standard 7-day retention. There is no
     * writer heartbeat to tell a live writer's staged file from a dead one's, so the window is generous.
     */
    public static final Duration RETENTION = Duration.ofDays(7);
    private static final Logger LOGGER = LoggerFactory.getLogger(Vacuum.class);
    private static final Pattern DATA = Pattern.compile("(^|/)(part-.*\\.parquet|deletion_vector_.*\\.bin)$");

    private Vacuum() {
    }

    /**
     * Deletes the data files under {@code root} outside {@code _delta_log/} that no {@code add} or {@code remove} of
     * any commit or checkpoint names, and that are older than {@code older}. Files are compared by identity, each
     * referenced path and each listed file resolved through {@link Storage#confine} (which follows links on local
     * storage), so a committed file listed or logged through a link is kept. When the referenced set cannot be built,
     * nothing is deleted; a file that cannot be resolved, or whose deletion fails, is kept.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param versions every commit version of the log
     * @param listed   the checkpoints the same listing of the log found ({@link Checkpoints#of})
     * @param older    the retention
     * @return the deleted files
     */
    public static List<Location> run(final Storage storage, final Location root, final List<Long> versions,
                                     final List<Checkpoint> listed, final Duration older) {
        final Set<Location> referenced;
        try {
            referenced = referenced(storage, root, versions, listed);
        } catch (final Malformed error) {
            // The live set cannot be determined: delete nothing.
            LOGGER.warn("Delta vacuum of {} deleted nothing: the referenced files could not be read: {}", root,
                    error.details());
            return List.of();
        }
        final var now = Instant.now();
        final var deleted = new ArrayList<Location>();
        try (var entries = storage.list(root, true)) {
            final var iterator = entries.iterator();
            while (iterator.hasNext()) {
                // An entry the listing failed to give is kept.
                if (!(iterator.next() instanceof Ok<Entry, ErrorDetails>(var entry)) || entry.directory()) {
                    continue;
                }
                final var relative = root.within(entry.location()).orElse(null);
                if (relative == null || relative.startsWith("_delta_log/") || !DATA.matcher(relative).find()) {
                    continue;
                }
                final var identity = storage.confine(root, entry.location());
                if (!(identity instanceof Ok<Location, ErrorDetails>(var resolved)) || referenced.contains(resolved)) {
                    continue;
                }
                // Best effort: a racing writer or a vanished file is fine.
                if (Duration.between(entry.modified(), now).compareTo(older) > 0
                        && storage.delete(entry.location()) instanceof Ok) {
                    deleted.add(entry.location());
                }
            }
        }
        return deleted;
    }

    /**
     * The identity of every data file and deletion vector an {@code add} or {@code remove} names, in every
     * checkpoint and every commit. A {@code remove} counts: the file it tombstones is still the data every version
     * before it reads. Every commit counts, those a checkpoint covers included, since a checkpoint records no
     * tombstones; every checkpoint counts, since it is the only record of commits another engine has cleaned up.
     */
    private static Set<Location> referenced(final Storage storage, final Location root, final List<Long> versions,
                                            final List<Checkpoint> listed) {
        final var out = new HashSet<Location>();
        final var log = Malformed.unwrap(root.child("_delta_log"));
        for (final var checkpoint : Checkpoints.find(storage, root, listed)) {
            if (checkpoint.json()) {
                Replay.lines(storage, checkpoint.files().getFirst(), line -> collect(storage, root, line, out));
            } else {
                Checkpoints.actions(storage, root, checkpoint, action -> Actions.read(action)
                        .ifPresent(read -> collect(storage, root, read, out)));
            }
        }
        // A commit listed but unreadable would leave the set incomplete, and live files deleted: it fails closed.
        for (final var version : versions) {
            Replay.commit(storage, Malformed.unwrap(log.child(Replay.name(version))), line -> collect(storage, root,
                    line, out));
        }
        return out;
    }

    private static void collect(final Storage storage, final Location root, final String line,
                                final Set<Location> out) {
        if (!line.isBlank()) {
            Actions.parse(line).ifPresent(action -> collect(storage, root, action, out));
        }
    }

    /**
     * Adds the identity of the file and the deletion vector {@code action} names, when it is an add or remove.
     */
    private static void collect(final Storage storage, final Location root, final Action action,
                                final Set<Location> out) {
        final String path;
        final Vector vector;
        switch (action) {
            case Add add -> {
                path = add.path();
                vector = add.vector();
            }
            case Remove remove -> {
                path = remove.path();
                vector = remove.vector();
            }
            default -> {
                return;
            }
        }
        // Resolved as the reader resolves it: a relative path is URL-decoded, so city=50%2525/... is the file under
        // city=50%25. Comparing the logged text made vacuum delete live files.
        identity(storage, root, Malformed.unwrap(root.resolve(path, true))).ifPresent(out::add);
        if (vector != null) {
            identity(storage, root, Vectors.locate(root, vector)).ifPresent(out::add);
        }
    }

    /**
     * {@code location} as the storage resolves it within the table, or empty when it lies outside the table.
     */
    private static Optional<Location> identity(final Storage storage, final Location root,
                                               final Optional<Location> location) {
        if (location.isEmpty() || root.within(location.get()).isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(Malformed.unwrap(storage.confine(root, location.get())));
    }
}
