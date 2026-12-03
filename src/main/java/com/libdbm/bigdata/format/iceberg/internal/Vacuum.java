package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The removal of orphaned files, as Delta's {@code Vacuum} does: a writer that died before its
 * commit, or a commit that lost, can leave data files, manifests, manifest lists and metadata files no live metadata
 * names. Once older than the retention, they are deleted. Any doubt keeps a file.
 */
public final class Vacuum {

    /**
     * How old an unreferenced file must be to count as orphaned: the standard 7-day retention, Delta's and Iceberg's
     * {@code deleteOrphanFiles} default. There is no writer heartbeat to tell a live writer's staged file from a dead
     * one's, so the window is generous.
     */
    public static final Duration RETENTION = Duration.ofDays(7);
    private static final Logger LOGGER = LoggerFactory.getLogger(Vacuum.class);
    /**
     * The table's own directories the sweep covers.
     */
    private static final List<String> SWEPT = List.of("data/", "metadata/");

    private Vacuum() {
    }

    /**
     * Deletes the files under the table's {@code data/} and {@code metadata/} that nothing referenced names and that
     * are older than {@code older}. Referenced are the current metadata file, every file its {@code metadata-log}
     * names, {@code metadata/version-hint.text}, the statistics files the metadata lists, and every file a snapshot
     * of the current metadata reaches: its manifest list, the list's manifests, and every data, delete and Puffin
     * file they name, DELETED entries included. Files are compared by identity, each resolved as the reader resolves
     * it and through {@link Storage#confine} (which follows links on local storage). When the referenced set cannot
     * be built (no table, unreadable metadata, a missing manifest list or manifest), nothing is deleted; a file that
     * cannot be listed, resolved or deleted is kept, as is a hidden file (its name starting with {@code .} or
     * {@code _}). Each such failure is logged at WARN.
     *
     * @param storage where the table is
     * @param root    the table's root, absolute
     * @param options the backend, the Avro caps and {@link IcebergOptions#oversized}
     * @param older   the retention
     * @return the deleted files
     */
    public static List<Location> run(final Storage storage, final Location root, final IcebergOptions options,
            final Duration older) {
        final Set<Location> referenced;
        try {
            referenced = referenced(storage, root, options);
        } catch (final Malformed error) {
            // The live set cannot be determined: delete nothing.
            LOGGER.warn("Iceberg vacuum of {} deleted nothing: the referenced files could not be read: {}", root,
                    error.details());
            return List.of();
        }
        final var now = Instant.now();
        final var deleted = new ArrayList<Location>();
        try (var entries = storage.list(root, true)) {
            final var iterator = entries.iterator();
            while (iterator.hasNext()) {
                if (!(iterator.next() instanceof Ok<Entry, ErrorDetails>(var entry))) {
                    LOGGER.warn("Iceberg vacuum of {} kept an entry it could not list", root);
                    continue;
                }
                final var relative = root.within(entry.location()).orElse(null);
                // A hidden file, such as a Hadoop checksum (.v1.metadata.json.crc), is kept, as Iceberg's
                // deleteOrphanFiles keeps it.
                final var hidden = entry.location().name().startsWith(".") || entry.location().name().startsWith("_");
                if (entry.directory() || hidden || relative == null || SWEPT.stream().noneMatch(relative::startsWith)) {
                    continue;
                }
                final var identity = storage.confine(root, entry.location());
                if (!(identity instanceof Ok<Location, ErrorDetails>(var resolved)) || referenced.contains(resolved)
                        || Duration.between(entry.modified(), now).compareTo(older) <= 0) {
                    continue;
                }
                // A racing writer or a vanished file is fine: the file is kept, or already gone.
                if (storage.delete(entry.location()) instanceof Err<Void, ErrorDetails>(var error)) {
                    LOGGER.warn("Iceberg vacuum of {} kept {}: it could not be deleted: {}", root, entry.location(),
                            error);
                } else {
                    deleted.add(entry.location());
                }
            }
        }
        return deleted;
    }

    /**
     * The identity of every file the table's live metadata names.
     */
    private static Set<Location> referenced(final Storage storage, final Location root,
            final IcebergOptions options) {
        final var name = root.toString();
        final IcebergMetadata metadata = Malformed.unwrap(Backends.of(options, storage).current(storage, root,
                options.oversized())).orElseThrow(
                        () -> new Malformed(new ErrorDetails(Kind.MISSING,
                                "Not an Iceberg table (no current metadata): " + root)));
        final var json = metadata.json();
        final var out = new HashSet<Location>();
        add(storage, root, metadata.file(), out);
        add(storage, root, "metadata/version-hint.text", out);
        for (final var entry : Metadata.objects(json, "metadata-log", name)) {
            if (entry.get("metadata-file") instanceof String file) {
                add(storage, root, file, out);
            }
        }
        // Table and partition statistics are Puffin and Parquet files the metadata lists outside any manifest.
        for (final var key : List.of("statistics", "partition-statistics")) {
            for (final var file : Metadata.objects(json, key, name)) {
                if (file.get("statistics-path") instanceof String path) {
                    add(storage, root, path, out);
                }
            }
        }
        final var manifests = new HashSet<Location>();
        for (final var snapshot : Metadata.objects(json, "snapshots", name)) {
            for (final var manifest : manifests(storage, root, options, snapshot, out)) {
                final var path = Paths.resolve(storage, root, manifest);
                if (!manifests.add(path)) {
                    continue;
                }
                add(storage, root, path, out);
                try (var entries = Manifests.entries(storage, path, options.avro(), 0)) {
                    entries.forEach(entry -> add(storage, root, entry.file().path(), out));
                }
            }
        }
        return out;
    }

    /**
     * The manifests {@code snapshot} lists, as recorded: its manifest list's records, recorded in {@code out}, or a
     * version 1 snapshot's inline {@code manifests}.
     */
    private static List<String> manifests(final Storage storage, final Location root, final IcebergOptions options,
            final Map<String, Object> snapshot, final Set<Location> out) {
        final var name = root.toString();
        if (!(snapshot.get("manifest-list") instanceof String list)) {
            return snapshot.get("manifests") == null ? List.of()
                    : Manifests.inline(snapshot, name).stream().map(manifest -> manifest.path()).toList();
        }
        final var path = Paths.resolve(storage, root, list);
        add(storage, root, path, out);
        try (var records = Manifests.list(storage, path, options.avro())) {
            return records.map(record -> record.path()).toList();
        }
    }

    /**
     * Adds the identity of the file {@code path} names, as recorded, resolved as the reader resolves it.
     */
    private static void add(final Storage storage, final Location root, final String path, final Set<Location> out) {
        add(storage, root, Paths.resolve(storage, root, path), out);
    }

    /**
     * Adds the identity of {@code location}, when it lies within the table.
     */
    private static void add(final Storage storage, final Location root, final Location location,
            final Set<Location> out) {
        if (root.within(location).isPresent()
                && storage.confine(root, location) instanceof Ok<Location, ErrorDetails>(var resolved)) {
            out.add(resolved);
        }
    }
}
