package org.libdbm.bigdata.format.iceberg.internal;

import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.storage.Entry;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.time.Instant;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * The current metadata file of an Iceberg table found by listing its {@code metadata/} directory. A
 * {@code version-hint.text} is never needed: the listing finds
 * the highest version.
 */
public final class Listing {

    /**
     * An Iceberg metadata file name, capturing its version: {@code v<n>} (the Hadoop catalog form this library
     * writes) or {@code <n>-<uuid>} (the form other catalogs write), with an optional {@code .gz} before
     * {@code .metadata.json} or after it.
     */
    public static final Pattern NAME =
            Pattern.compile("^(?:v(\\d+)|(\\d+)-.*?)(?:\\.gz)?\\.metadata\\.json(?:\\.gz)?$");

    private Listing() {
    }

    /**
     * The highest-versioned metadata file in {@code directory}. A publish that has not finished is a temporary file
     * the {@link #NAME} pattern never matches, so it is not listed at all.
     *
     * @param storage   where the table is
     * @param directory the table's {@code metadata/} directory
     * @return the file and its version, or empty when the directory holds no metadata file
     * @throws Malformed CORRUPT on a split-brain (two files claiming the highest version, which picking by listing
     *                   order would resolve nondeterministically), on an empty highest file (never valid metadata, and
     *                   skipping it would silently serve an older snapshot), or on a version past a 64-bit integer; or the
     *                   listing's own failure
     */
    public static Optional<Latest> latest(final Storage storage, final Location directory) {
        Entry best = null;
        var highest = -1L;
        var collision = false;
        try (var entries = storage.list(directory)) {
            for (final var iterator = entries.iterator(); iterator.hasNext(); ) {
                final var entry = Malformed.unwrap(iterator.next());
                if (entry.directory()) {
                    continue;
                }
                final var match = NAME.matcher(entry.location().name());
                if (!match.matches()) {
                    continue;
                }
                final var version = version(match.group(1) != null ? match.group(1) : match.group(2),
                        entry.location());
                if (version > highest) {
                    highest = version;
                    best = entry;
                    collision = false;
                } else if (version == highest) {
                    collision = true;
                }
            }
        }
        if (collision) {
            throw Malformed.corrupt("Iceberg split-brain: multiple metadata files share version " + highest
                    + " under " + directory + " (concurrent writers published the same version). Resolve manually, "
                    + "or use a catalog-backed IcebergBackend for fenced compare-and-swap.");
        }
        if (best == null) {
            return Optional.empty();
        }
        if (best.size() == 0) {
            throw empty(best.location());
        }
        return Optional.of(new Latest(best.location(), highest, best.size(), best.modified(), best.tag()));
    }

    /**
     * The failure for an empty metadata file at {@code location}: a crashed publish of an earlier version can leave
     * one. The message names {@code LocalStorage.recover(location, true)}, which deletes an empty newest file.
     *
     * @param location the empty file
     * @return the CORRUPT failure, to throw
     */
    public static Malformed empty(final Location location) {
        return Malformed.corrupt("Iceberg metadata " + location + " is empty: a crashed publish of an earlier "
                + "version can leave one; if no writer is running, clear it with LocalStorage.recover(location, "
                + "true)");
    }

    /**
     * The version {@code digits} names, CORRUPT past a long.
     */
    private static long version(final String digits, final Location location) {
        try {
            return Long.parseLong(digits);
        } catch (final NumberFormatException error) {
            throw Malformed.corrupt("Iceberg metadata " + location + " has a version past a 64-bit integer");
        }
    }

    /**
     * The highest-versioned metadata file in a {@code metadata/} directory.
     *
     * @param location the file
     * @param version  its version
     * @param size     its size, as the listing gives it
     * @param modified its modification time, as the listing gives it
     * @param tag      its version tag, as the listing gives it; empty for a storage with none
     */
    public record Latest(Location location, long version, long size, Instant modified, String tag) {
    }
}
